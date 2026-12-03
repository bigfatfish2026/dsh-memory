/**
 * 合并簇硬上限 + 重放保留组边界（2026-12-03，t-mx7ijtl9-e9qx）。
 *
 * 背景：merge_batch 64770 有 3286 成员、2746 变化项，增量复审按 n(n-1)/2 扫对
 * （约 9,020,610 对、18M 次 SHA1），一轮整理跑不完。这里钉四件事：
 *   1) token 预算为 0（窗口未知）时，切批仍按 clusterMaxSize=30 封顶；
 *   2) 3286 条全命中 / 部分变化的 pairReviewed 次数有上界、测试秒级跑完；
 *   3) 缺组/残组 + 超限：只淘汰残组、按完整组切包重排，不猜原边界；
 *   4) replay 读 payload.groups：组内成员失活只淘汰该组，groups 真的进 prompt。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applySchema } from '../scripts/apply-pipeline-schema.mjs';
import { createStore } from '../lib/store.js';
import { setupSleep } from '../lib/sleep.js';
import { splitAgentBatches } from '../lib/sleep/batching.js';
import { itemReviewGroupKey, itemReviewKey, shrinkClusterForReview } from '../lib/item-review-cache.js';
import { enqueueReplans, replanOversized } from '../lib/sleep/merge-groups.js';

const N = 3286;
/** 64770 那笔的成员规模（合成 id 同形，够钉上界）。 */
const items = Array.from({ length: N }, (_, i) => ({
  id: `m_64770_${String(i).padStart(4, '0')}`,
  text: `树莓派状态 ${i}：温度与风扇记录`,
  entities: ['树莓派'],
  type: 'world',
  ts: '2026-12-01',
}));
const CHUNKS = Math.ceil(N / 30);

function settledAll(seed) {
  const g = itemReviewGroupKey(seed);
  const cache = {};
  for (const item of seed) cache[itemReviewKey(item)] = { v: 'noop', t: 1, g };
  return cache;
}

test('切批：token 预算为 0 时仍按 30 条封顶（3286 → 110 批，一条不丢）', () => {
  const parts = splitAgentBatches({
    queue: [{ cluster: items, score: 0.9 }],
    vecOf: null,
    budgetTokens: 0,
    minScore: 0,
    maxItems: 30,
  });
  assert.equal(parts.length, CHUNKS, `3286 条应切成 ${CHUNKS} 批，实际 ${parts.length}`);
  assert.ok(parts.every((p) => p.cluster.length >= 2 && p.cluster.length <= 30), '每批 2..30 条');
  assert.equal(new Set(parts.flatMap((p) => p.cluster.map((m) => m.id))).size, N, '成员一条不丢');
  assert.equal(parts[0].parentSize, N, 'parentSize 仍是原簇大小');

  // 显式 0 = 不限（回滚口子）：token 预算 0 时整簇一批
  const unlimited = splitAgentBatches({ queue: [{ cluster: items, score: 0.9 }], vecOf: null, budgetTokens: 0, minScore: 0, maxItems: 0 });
  assert.equal(unlimited.length, 1, 'clusterMaxSize=0 显式不限');
});

test('增量复审：3286 条全命中，扫描对数有上界且秒级跑完（不再 n(n-1)/2）', () => {
  const cache = settledAll(items);
  const started = Date.now();
  const shrunk = shrinkClusterForReview(items, cache, { maxItems: 30 });
  const ms = Date.now() - started;
  assert.equal(shrunk.isolated, true, '超限按块隔离复审');
  assert.equal(shrunk.cluster.length, 0, '同一组键的批内关系都判过，一条不送');
  // 109 个满 30 条块 + 最后 16 条：109×435 + C(16,2) = 47,535
  assert.equal(shrunk.pairsScanned, 109 * (30 * 29 / 2) + (16 * 15 / 2), '扫描对数 = 各块 C(n,2) 之和');
  assert.ok(ms < 2000, `3286 条全命中应在 2s 内跑完，实测 ${ms}ms`);
});

test('增量复审：3286 条里 2746 条变化，扫描对数仍受 块数×30×30 约束', () => {
  const cache = settledAll(items.slice(0, N - 2746));
  const started = Date.now();
  const shrunk = shrinkClusterForReview(items, cache, { maxItems: 30, neighborLimit: 2 });
  const ms = Date.now() - started;
  assert.equal(shrunk.isolated, true);
  assert.ok(shrunk.changed.length === 2746, `变化项应为 2746，实际 ${shrunk.changed.length}`);
  assert.ok(shrunk.pairsScanned <= CHUNKS * 30 * 30, `扫描对数 ${shrunk.pairsScanned} 应 <= ${CHUNKS * 30 * 30}`);
  assert.ok(shrunk.cluster.length >= 2746, '变化项必须都送审');
  assert.ok(ms < 3000, `3286 条部分变化应在 3s 内跑完，实测 ${ms}ms`);
});

test('超限重排：无组按原顺序切块，不猜原边界；有组按完整组切包、组不拆', () => {
  const plain = replanOversized(items, null, 30, 'op64770');
  assert.equal(plain.length, CHUNKS);
  assert.ok(plain.every((p) => p.ids.length <= 30 && !p.groups));
  assert.equal(plain[0].label, 'op64770#r1');
  assert.deepEqual(plain[0].ids, items.slice(0, 30).map((m) => m.id).sort(), '原顺序切块（排序只影响 payload）');

  const pairs = Array.from({ length: 100 }, (_, i) => [items[i * 2], items[i * 2 + 1]]);
  const grouped = replanOversized(pairs.flat(), pairs, 30, 'opg');
  assert.equal(grouped.length, 7, '100 个两条组、上限 30 → 15 组/包共 7 包');
  assert.ok(grouped.every((p) => p.groups && p.groups.every((g) => g.length === 2)), '组本身不拆');
  assert.ok(grouped.every((p) => p.ids.length <= 30), '每包成员数 <=30');
});

test('重排入队：子批写进 pending_ops，dedupe_key 用 #rN，一次一条不重复', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-oversized-replan-'));
  const dbPath = path.join(dir, 'memory.db');
  new DatabaseSync(dbPath).close();
  applySchema(dbPath, { logger: () => {} });
  const db = new DatabaseSync(dbPath);
  try {
    const plans = replanOversized(items, null, 30, 'op64770').slice(0, 3);
    const n = await enqueueReplans(db, plans, () => {});
    assert.equal(n, 3);
    const rows = db.prepare("SELECT dedupe_key, payload_json, status FROM pending_ops WHERE kind='merge_batch' ORDER BY id").all();
    assert.equal(rows.length, 3);
    assert.deepEqual(rows.map((r) => r.dedupe_key), ['op64770#r1', 'op64770#r2', 'op64770#r3']);
    assert.deepEqual(rows.map((r) => r.status), ['pending', 'pending', 'pending']);
    const payload = JSON.parse(rows[0].payload_json);
    assert.equal(payload.reason, 'oversized_replan');
    assert.ok(payload.ids.length <= 30);
  } finally {
    db.close();
  }
});

// ---- replay 的组边界：残组只淘汰该组，groups 真的进 prompt ----

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');

const MEMORY_DDL = `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);`;

const SEEDS = [
  { id: 'm_1', text: '树莓派温度 45 度。', vec: [1, 0, 0, 0], status: 'active' },
  { id: 'm_2', text: '树莓派温度 46 度。', vec: [0.8, 0.6, 0, 0], status: 'active' },
  { id: 'm_3', text: '风扇转速 3000 转。', vec: [0.8, 0, 0.6, 0], status: 'active' },
  { id: 'm_4', text: '风扇转速 3100 转。', vec: [0.8, 0, 0.5, 0.1], status: 'active' },
  { id: 'm_5', text: '日志目录清了一遍。', vec: [0.7, 0.1, 0.1, 0.6], status: 'active' },
  // 组 3 的成员已被并掉：这一组应被淘汰，但另外两个完整组照常重放（不许把整包摊平）
  { id: 'm_6', text: '日志目录又清了一遍。', vec: [0.6, 0.1, 0.1, 0.7], status: 'merged' },
];

async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

async function makeStore() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-replay-groups-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(MEMORY_DDL);
  db.exec('CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);');
  db.exec("INSERT INTO meta (key, value) VALUES ('dim', '4');");
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  let seq = 1;
  const insertMemory = db.prepare(
    'INSERT INTO memories (id, text, tags, type, status, ts, entities, rowSeq) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
  );
  const insertVecMap = db.prepare('INSERT INTO vec_map (rowid, id) VALUES (?, ?)');
  const insertVec = db.prepare('INSERT INTO vec_items (rowid, embedding) VALUES (?, ?)');
  for (const row of SEEDS) {
    insertMemory.run(row.id, row.text, '[]', 'world', row.status, '2026-11-01T00:00:00Z', JSON.stringify(['树莓派']), seq);
    insertVecMap.run(seq, row.id);
    insertVec.run(BigInt(seq), new Uint8Array(Float32Array.from(row.vec).buffer));
    seq += 1;
  }
  db.close();
  applySchema(dbPath, { logger: () => {} });

  const cfg = {
    storePath: dir,
    storeLogFile: path.join(dir, 'store.log'),
    sleepLogFile: path.join(dir, 'sleep.log'),
    stateFile: path.join(dir, 'sleep.state.json'),
    apiUrl: 'http://127.0.0.1:1',
    timeoutMs: 50,
    provider: 'fake',
    model: 'fake',
    rrfK: 60,
    opinionAlpha: 0.1,
    splitMaxChars: 200,
    embed: async (texts) => texts.map(() => [0.9, 0.2, 0.2, 0]),
    pipeline: { agentPipeline: true, writeGate: false, textLint: false },
    clusterMaxSize: 30,
    clusterNearDup: 0.9,
    // 阈值 0.9 > 组内两两余弦 0.8：本轮规划阶段不另挑批，只看这条老账怎么被消费
    clusterThreshold: 0.9,
    clusterQuestionMin: 0.99,
    organizeConcurrency: 2,
    logger: { info() {}, warn() {} },
  };
  const store = await readyStore(cfg);
  return { store, cfg, dir, dbPath };
}

function fakeLlm(ops) {
  const calls = [];
  const args = JSON.stringify({ ops });
  return {
    calls,
    stream(options) {
      calls.push(options);
      return (async function* streamChunks() {
        yield { type: 'tool-call-delta', index: 0, id: 'call_1', name: 'submit_ops', argumentsDelta: args };
        yield { type: 'finish', reason: { kind: 'stop' } };
      })();
    },
  };
}

const userTextOf = (options) => {
  const content = options?.messages?.[0]?.content;
  const part = Array.isArray(content) ? content.find((c) => c?.type === 'text') : content;
  return String(part?.text ?? part ?? '');
};

function seedPending(dbPath) {
  const label = 'grp0000000000001';
  const db = new DatabaseSync(dbPath);
  try {
    db.prepare(
      `INSERT INTO pending_ops (kind, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts)
       VALUES ('merge_batch', ?, ?, 0, ?, 'call_fail', 'pending', ?, ?)`,
    ).run(
      label,
      JSON.stringify({
        batch: label,
        ids: SEEDS.map((s) => s.id).sort(),
        items: SEEDS.map((s) => ({ id: s.id, text: s.text })),
        groups: [['m_1', 'm_2'], ['m_3', 'm_4'], ['m_5', 'm_6']],
      }),
      Date.now() - 1000,
      Date.now(),
      Date.now(),
    );
  } finally {
    db.close();
  }
  return label;
}

const MERGE_OP = {
  op: 'merge',
  ids: ['m_1', 'm_2'],
  text: '树莓派温度 45 度。',
  evidence: [{ id: 'm_1', quote: '树莓派温度 45 度。' }, { id: 'm_2', quote: '树莓派温度 46 度。' }],
  needsSplit: false,
  reason: '同一事实的两种措辞',
};

test('replay 组边界：组 3 成员失活只淘汰该组，另两组装审且 groups 进 prompt', async () => {
  const { store, cfg, dbPath } = await makeStore();
  seedPending(dbPath);
  const llm = fakeLlm([MERGE_OP]);
  const sleep = setupSleep({ llm, provide() {}, effect: () => () => {}, tools: { register() {} } }, store, cfg);

  await sleep.organizePass({ dryRun: false });

  const groupCall = llm.calls.map(userTextOf).find((text) => text.includes('"group"'));
  assert.ok(groupCall, '合批包重放时 groups 必须进 prompt');
  assert.match(groupCall, /"group":1/);
  assert.match(groupCall, /"group":2/, '两个完整组都要进 prompt');
  assert.ok(groupCall.includes('m_1') && groupCall.includes('m_2'), '完整组 1 两条都要送');
  assert.ok(groupCall.includes('m_3') && groupCall.includes('m_4'), '完整组 2 两条都要送');
  assert.ok(!groupCall.includes('m_5') && !groupCall.includes('m_6'), '残组成员一律不再送');

  const db = new DatabaseSync(dbPath);
  try {
    const [row] = db.prepare("SELECT status, last_error, attempts FROM pending_ops WHERE dedupe_key = 'grp0000000000001'").all();
    assert.equal(row.status, 'done', '合并落地后原账收口 done');
  } finally {
    db.close();
  }
  const sleepLog = fs.readFileSync(cfg.sleepLogFile, 'utf8');
  assert.match(sleepLog, /缺组淘汰 1 组/, '残组淘汰要留可 grep 的日志');
});
