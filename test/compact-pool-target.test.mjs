/**
 * compact 池的取活入口必须是业务后端（target），不是同步壳（db）。
 *
 * 背景（2026-12-03 0c07002 之后）：claimChannelOps 的入参统一成 BackendTarget，
 * ingest/curate 两路都改传 target，compact 还传同步壳。pg 下同步壳要先被
 * backendTarget() 套一层 sqlite 适配器，探表走 sqlite_master/PRAGMA 模拟，
 * 探表一异常就被 tableExists 吞成 false → ready()=false → Ledger.claim 静默返回 []
 * （日志里既没有「领活失败」也没有「领 N 条」）。2026-12-04 起每轮 `[compact] … op 0`
 * 就是这条路径；2026-12-11 t-mxhrewn7-unc5 把 compact 也切到 target。
 *
 * 这个测试把「db 那份库看不到活、target 那份能看到」固定下来：改回只传 db 就红。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applySchema } from '../scripts/apply-pipeline-schema.mjs';
import { enqueue, claimChannelOps } from '../lib/ingest-index.js';
import { kindsOfPool } from '../lib/kind-handlers.js';
import { backendTarget } from '../lib/store/backend-target.js';
import { createPool } from '../lib/sleep/pool.js';

function freshDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-compact-target-'));
  const dbPath = path.join(dir, 'memory.db');
  new DatabaseSync(dbPath).close();
  applySchema(dbPath, { logger: () => {} });
  return new DatabaseSync(dbPath);
}

test('compact 池按 target 领活：同步壳看到空库时也能领到活（0c07002 回归）', async () => {
  const work = freshDb();
  // 模拟 pg 同步壳那一路：探表失败/看不到队列，claim 只能拿到空
  const shell = freshDb();
  const now = Date.now();
  const kinds = kindsOfPool('compact');
  for (const [kind, key] of [['merge_op', 'm1'], ['merge_op', 'm2'], ['dedupe_check', 'd1']]) {
    await enqueue(work, kind, `${kind}-${key}`, { quote: key, op: 'merge' }, { now: now - 1000 });
  }
  const target = backendTarget(work);

  // 两条路各领一次（claim 会标 running，领完放回 pending 再给池子领）
  const viaTarget = await claimChannelOps(target, 'compact', 5, { kinds, exclude: [] });
  assert.equal(viaTarget.length, 3, 'target 这一路能领到三条');
  const viaShell = await claimChannelOps(shell, 'compact', 5, { kinds, exclude: [] });
  assert.equal(viaShell.length, 0, '同步壳这一路是空的（0c07002 之后 compact 只传 db 就卡在这）');
  work.prepare("UPDATE pending_ops SET status='pending' WHERE status='running'").run();

  const replayed = [];
  const env = {
    ctx: {},
    store: { backend: target, db: () => shell, typeOf: () => 'world', metas: () => [] },
    cfg: { storePath: os.tmpdir(), splitMaxChars: 200, provider: '', model: '' },
    stateStore: { load: () => ({}), file: '' },
    log: () => {},
    ledger: { pendingDb: () => shell },
    agentOps: { applyAgentOps: async () => ({ merged: [], updated: [], archived: [], added: [], split: [], rejected: [] }) },
    replay: { replayPendingOps: async ({ onlyOps }) => { replayed.push(onlyOps?.[0]?.kind); return {}; } },
    actions: { revocationPass: async () => ({ scanned: 0, archived: [], skipped: [], orphan: [] }) },
    scheduler: { putMergeResult: () => {}, putItemReview: () => {} },
    activeSnap: () => ({ list: [], byId: new Map(), vecOf: new Map() }),
    budgetOf: () => ({ window: 0, budget: 0 }),
    batchPlannerOf: () => ({ plan: () => ({ batches: [], picked: [], cached: 0, funnel: {} }) }),
    ingest: { shortErr: (e) => String((e && e.message) || e) },
  };
  const compact = createPool(env).startCompactPool({ dryRun: true, db: shell, target });
  const state = await compact.pool.drain();

  assert.equal(state.errors, 0);
  assert.equal(state.claimed, 3, 'compact 池这一轮要真领到 3 条（改回只传 db 会变 0）');
  assert.equal(compact.stats.ops, 3);
  assert.deepEqual(replayed.sort(), ['dedupe_check', 'merge_op', 'merge_op']);
  work.close();
  shell.close();
});
