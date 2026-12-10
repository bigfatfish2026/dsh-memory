#!/usr/bin/env node
/**
 * 存量「超限 merge_batch 账」归档 + 重排（2026-12-03，t-mx7ijtl9-e9qx）。
 *
 * 背景：整理卡死前留下的 merge_batch 老账成员数远超 clusterMaxSize（默认 30）：
 *   64770(3286)、63595(3244)、61292(2843)、64966(48)、64796(38)。
 * 这些账每被领一次就要整簇复审/问模型，靠新代码的「隔离重排」虽然能跑，但先把存量清干净：
 *
 *   1) 归档：把原行完整快照（payload / status / attempts / last_error / 时间戳）写进
 *      pending_op_archive，审计用；**原账标 done 并写 last_error=archived_oversized:…，
 *      不当成已判 noop**（归档 ≠ 判过，活跃记忆还要重新规划）。
 *   2) 重排：只拿「当前 active 的记忆」重建成员；有 groups 时按完整组保留（残组只淘汰该组），
 *      按 clusterMaxSize 切成 <=30 的子批，以 `<原 dedupe_key>#rN` 重新入 merge_batch。
 *      缺组/成员已失活时不猜原边界，按现库原顺序切块。
 *
 * 用法：
 *   node scripts/archive-oversized-merge-ops.mjs                 # dry-run（默认，只打印）
 *   node scripts/archive-oversized-merge-ops.mjs --apply         # 备份 + 单事务写库
 *   node scripts/archive-oversized-merge-ops.mjs --verify        # 断言 apply 结果
 *   公共参数：--backend <sqlite|pg>（默认 sqlite）  --db <sqlite 副本库>  --limit 30  --json  --no-backup
 *   pg 参数：--schema <名字>  --password-file <路径>（默认复用 pg-mirror 的连接参数）
 *
 * 存储后端（2026-12-03，t-mx7jduly-g1nv）：事实源已切 pg（storage.backend=pg），
 * 这个脚本按 --backend 选库；pg 下用 createPgBackend().connect() 的同步壳，
 * SQL 仍按 sqlite 的占位符写，只有 DDL / INSERT OR IGNORE / 备份三处按方言分支。
 * 内存里「active」的口径跟运行时一致：COALESCE(NULLIF(status,''),'active')='active'
 * （pg 迁移后有 11965 行 status IS NULL，按运行时算 active，写死 status='active' 会漏）。
 *
 * 只动 pending_ops / pending_op_archive 两张表；memories 一个字节都不写。
 * 归档行是唯一 undo 凭据：按 op_id 找回原 payload/status/attempts 即可还原。
 * pg 没有文件级备份：--apply 时把 5 条原行落一份 /tmp/archive-oversized-<ts>.json。
 */
import fs from 'node:fs';
import path from 'node:path';
import { resolveDbPath, openMemoryBackend } from './lib/db.mjs';
import { replanOversized } from '../lib/sleep/merge-groups.js';

const DEFAULT_DB = resolveDbPath();
const argv = process.argv.slice(2);
const has = (flag) => argv.includes(flag);
function arg(name, fallback = '') {
  const i = argv.indexOf(name);
  return i >= 0 ? String(argv[i + 1] || '') : fallback;
}

const DB = path.resolve(arg('--db', DEFAULT_DB));
const BACKEND = String(arg('--backend', has('--pg') ? 'pg' : 'sqlite')).toLowerCase();
const PG_SCHEMA = arg('--schema', '');
const PG_PASSWORD_FILE = arg('--password-file', '');
const LIMIT = Math.max(2, Math.floor(Number(arg('--limit', '30')) || 30));
const APPLY = has('--apply');
const DRY = has('--dry-run');
const VERIFY = has('--verify');
const JSON_OUT = has('--json');
const NO_BACKUP = has('--no-backup');
const NOW = Date.now();
const REASON = 'archived_oversized';
if (!['sqlite', 'pg'].includes(BACKEND)) {
  console.error(`[archive] 未知 --backend：${BACKEND}（只认 sqlite / pg）`);
  process.exit(2);
}
if (APPLY && DRY) {
  console.error('[archive] --apply 与 --dry-run 只能给一个');
  process.exit(2);
}

const ARCHIVE_DDL = (kind, t) => kind === 'pg'
  ? `CREATE TABLE IF NOT EXISTS ${t('pending_op_archive')} (
  archive_id   BIGSERIAL PRIMARY KEY,
  op_id        BIGINT NOT NULL UNIQUE,
  kind         TEXT NOT NULL,
  dedupe_key   TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  attempts     INTEGER NOT NULL,
  status       TEXT NOT NULL,
  last_error   TEXT,
  created_ts   BIGINT,
  updated_ts   BIGINT,
  archived_ts  BIGINT NOT NULL,
  reason       TEXT NOT NULL
)`
  : `CREATE TABLE IF NOT EXISTS ${t('pending_op_archive')} (
  archive_id   INTEGER PRIMARY KEY AUTOINCREMENT,
  op_id        INTEGER NOT NULL,
  kind         TEXT NOT NULL,
  dedupe_key   TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  attempts     INTEGER NOT NULL,
  status       TEXT NOT NULL,
  last_error   TEXT,
  created_ts   INTEGER,
  updated_ts   INTEGER,
  archived_ts  INTEGER NOT NULL,
  reason       TEXT NOT NULL,
  UNIQUE(op_id)
)`;

const INSERT_ARCHIVE = (kind, t) => kind === 'pg'
  ? `INSERT INTO ${t('pending_op_archive')}
       (op_id, kind, dedupe_key, payload_json, attempts, status, last_error, created_ts, updated_ts, archived_ts, reason)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT (op_id) DO NOTHING`
  : `INSERT OR IGNORE INTO ${t('pending_op_archive')}
       (op_id, kind, dedupe_key, payload_json, attempts, status, last_error, created_ts, updated_ts, archived_ts, reason)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`;

/** 运行时口径的 active：NULL / '' / 'active' 都算。 */
const ACTIVE_PREDICATE = `COALESCE(NULLIF(status, ''), 'active') = 'active'`;

function openConn() {
  try {
    return openMemoryBackend({
      backend: BACKEND,
      dbPath: DB,
      pg: {
        ...(PG_SCHEMA ? { schema: PG_SCHEMA } : {}),
        ...(PG_PASSWORD_FILE ? { passwordFile: PG_PASSWORD_FILE } : {}),
      },
    });
  } catch (error) {
    console.error(`[archive] 打不开库（${BACKEND}）：${error?.message || error}`);
    process.exit(1);
  }
}

function parsePayload(row) {
  try {
    const payload = JSON.parse(String(row.payload_json || '{}'));
    return payload && typeof payload === 'object' ? payload : {};
  } catch {
    return {};
  }
}

const sizeof = (payload) => {
  const ids = Array.isArray(payload.ids) ? payload.ids.length : 0;
  const items = Array.isArray(payload.items) ? payload.items.length : 0;
  const groups = Array.isArray(payload.groups)
    ? payload.groups.reduce((n, g) => n + (Array.isArray(g) ? g.length : 0), 0)
    : 0;
  return Math.max(ids, items, groups);
};

/** 待处理：成员数 > LIMIT 的 merge_batch（pending/running/dead 都算，done 不再碰）。 */
function oversizedRows(db, t) {
  const rows = db.prepare(
    `SELECT * FROM ${t('pending_ops')} WHERE kind = 'merge_batch' AND status IN ('pending','running','dead') ORDER BY id`,
  ).all();
  return rows
    .map((row) => ({ row, payload: parsePayload(row), n: sizeof(parsePayload(row)) }))
    .filter((x) => x.n > LIMIT);
}

/** 当前 active 记忆：id -> { id, text }（只读；口径与运行时 countActive 一致）。 */
function activeMembers(db, t) {
  const out = new Map();
  const rows = db.prepare(`SELECT id, text FROM ${t('memories')} WHERE ${ACTIVE_PREDICATE}`).all();
  for (const row of rows) out.set(String(row.id), { id: String(row.id), text: String(row.text || '') });
  return out;
}

/** 按 payload 重建重排计划：有组保留完整组（残组淘汰），无组按 active 原顺序。 */
function plansOf(payload, active, dedupeKey) {
  const groups = Array.isArray(payload.groups) && payload.groups.length > 1
    ? payload.groups.map((g) => (Array.isArray(g) ? g.map(String) : []))
    : null;
  if (groups) {
    const complete = groups
      .map((ids) => ids.map((id) => active.get(id)).filter(Boolean))
      .filter((members, i) => members.length === groups[i].length && members.length >= 2);
    const cluster = [...new Map(complete.flat().map((m) => [m.id, m])).values()];
    return replanOversized(cluster, complete, LIMIT, String(dedupeKey || ''));
  }
  const ids = Array.isArray(payload.ids) ? payload.ids.map(String) : [];
  const cluster = ids.map((id) => active.get(id)).filter(Boolean);
  const plans = replanOversized(cluster, null, LIMIT, String(dedupeKey || ''));
  if (!plans.length && cluster.length >= 2) {
    // 现库成员已 <=LIMIT：也重排一版（原账要归档收口，不能原地留着超限快照）
    const members = cluster.slice(0, LIMIT);
    return [{
      label: `${String(dedupeKey || '')}#r1`,
      ids: members.map((m) => m.id).sort(),
      items: members.map((m) => ({ id: m.id, text: m.text })).sort((a, b) => (a.id < b.id ? -1 : 1)),
    }];
  }
  return plans;
}

function pendingColumns(conn) {
  return new Set(conn.columnNames('pending_ops').map((name) => String(name)));
}

/**
 * 幂等入队：存在且 pending/running 就跳过；done/dead 复活成 pending。
 * pg 侧 pending_ops.id 是 bigint 且没有 sequence（见 src/store/pg-queues.ts:5-7），
 * 必须自己取 MAX(id)+1；sqlite 侧仍交给 AUTOINCREMENT。
 */
function enqueueReplan(db, cols, plan, t, needsId) {
  const now = Date.now();
  const payload = JSON.stringify({
    batch: plan.label,
    ids: plan.ids,
    items: plan.items,
    ...(plan.groups ? { groups: plan.groups } : {}),
    reason: 'oversized_replan',
  });
  const existing = db.prepare(`SELECT id, status FROM ${t('pending_ops')} WHERE kind='merge_batch' AND dedupe_key = ?`).get(plan.label);
  if (existing) {
    if (existing.status === 'pending' || existing.status === 'running') return false;
    db.prepare(`UPDATE ${t('pending_ops')} SET payload_json=?, attempts=0, next_try_at=?, last_error=NULL, status='pending', updated_ts=? WHERE id=?`)
      .run(payload, now, now, existing.id);
    return true;
  }
  const names = ['kind', 'dedupe_key', 'payload_json', 'attempts', 'next_try_at', 'last_error', 'status', 'created_ts', 'updated_ts'];
  const values = ['merge_batch', plan.label, payload, 0, now, null, 'pending', now, now];
  if (needsId) {
    const next = Number(db.prepare(`SELECT COALESCE(MAX(id),0) + 1 AS n FROM ${t('pending_ops')}`).get()?.n) || 1;
    names.unshift('id');
    values.unshift(next);
  }
  if (cols.has('channel')) {
    names.splice(1, 0, 'channel');
    values.splice(1, 0, 'curate');
  }
  db.prepare(`INSERT INTO ${t('pending_ops')} (${names.join(', ')}) VALUES (${names.map(() => '?').join(', ')})`).run(...values);
  return true;
}

function fmt(op) {
  return `op=${op.row.id} key=${String(op.row.dedupe_key).slice(0, 16)} n=${op.n} status=${op.row.status} attempts=${op.row.attempts}`;
}

function printReport(result) {
  if (JSON_OUT) {
    console.log(JSON.stringify(result, null, 2));
    return;
  }
  console.log(`[archive] 后端 ${result.backend}  库 ${result.db}  上限 ${LIMIT}  模式 ${APPLY ? 'apply' : 'dry-run'}`);
  console.log(`[archive] 超限 merge_batch ${result.ops.length} 条：`);
  for (const op of result.ops) {
    console.log(`  ${fmt(op)} → 归档，重排 ${op.plans.length} 批（active ${op.active} 条${op.droppedGroups ? `，残组淘汰 ${op.droppedGroups}` : ''}）`);
  }
  console.log(`[archive] 合计归档 ${result.archived} 条，重排入队 ${result.enqueued} 条`);
}

/** pg 没有 sqlite 文件级备份：把待归档原行落 JSON，undo 时按 op_id 还原。 */
function writePgSnapshot(ops) {
  const file = `/tmp/archive-oversized-${NOW}.json`;
  const rows = ops.map((op) => op.row);
  fs.writeFileSync(file, `${JSON.stringify({ backend: 'pg', at: new Date(NOW).toISOString(), reason: REASON, rows }, null, 2)}\n`);
  console.log(`[archive] 快照 ${file}（${rows.length} 行）`);
}

/** 主流程：dry-run 只算不动；apply 备份 + 单事务。 */
function run() {
  if (BACKEND === 'sqlite' && !fs.existsSync(DB)) {
    console.error(`[archive] 库不存在：${DB}`);
    process.exit(1);
  }
  let conn = openConn();
  let t = conn.table;
  const ops = oversizedRows(conn.db, t);
  const active = activeMembers(conn.db, t);
  const cols = pendingColumns(conn);
  const report = { backend: conn.kind, db: conn.location, limit: LIMIT, apply: APPLY, ops: [], archived: 0, enqueued: 0 };

  for (const op of ops) {
    const payload = op.payload;
    const originalGroups = Array.isArray(payload.groups) && payload.groups.length > 1
      ? payload.groups.map((g) => (Array.isArray(g) ? g.map(String) : []))
      : null;
    let droppedGroups = 0;
    if (originalGroups) {
      droppedGroups = originalGroups.filter((ids) => ids.some((id) => !active.has(id))).length;
    }
    const plans = plansOf(payload, active, String(op.row.dedupe_key || ''));
    const activeCount = new Set(plans.flatMap((p) => p.ids)).size;
    report.ops.push({ ...op, plans, active: activeCount, droppedGroups });
  }

  if (APPLY) {
    if (!NO_BACKUP) {
      if (conn.kind === 'sqlite') {
        conn.close();
        const backup = `${DB}.bak-oversized-${NOW}`;
        fs.copyFileSync(DB, backup);
        console.log(`[archive] 备份 ${backup}`);
        conn = openConn();
        t = conn.table;
      } else {
        writePgSnapshot(report.ops);
      }
    }
    const db = conn.db;
    db.exec(ARCHIVE_DDL(conn.kind, t));
    db.exec('BEGIN IMMEDIATE');
    try {
      for (const op of report.ops) {
        db.prepare(INSERT_ARCHIVE(conn.kind, t)).run(
          op.row.id, op.row.kind, op.row.dedupe_key, op.row.payload_json, op.row.attempts, op.row.status,
          op.row.last_error ?? null, op.row.created_ts ?? null, op.row.updated_ts ?? null, NOW, REASON,
        );
        report.archived += 1;
        for (const plan of op.plans) {
          if (enqueueReplan(db, cols, plan, t, conn.kind === 'pg')) report.enqueued += 1;
        }
        db.prepare(`UPDATE ${t('pending_ops')} SET status=?, last_error=?, updated_ts=? WHERE id=?`).run(
          'done',
          `${REASON}:n=${op.n} active=${op.active} replan=${op.plans.length}${op.droppedGroups ? ` dropped_groups=${op.droppedGroups}` : ''}`,
          NOW,
          op.row.id,
        );
        console.log(`[archive] ${fmt(op)} → 已归档 + 收口 done（active ${op.active}，重排 ${op.plans.length}）`);
      }
      db.exec('COMMIT');
    } catch (error) {
      db.exec('ROLLBACK');
      console.error(`[archive] 写库失败已回滚：${error?.message || error}`);
      conn.close();
      process.exit(1);
    }
  }
  conn.close();
  printReport(report);
  if (!APPLY) console.log('[archive] dry-run：加 --apply 才写库');
}

/** 断言 apply 结果：归档齐、超限 pending 清零、重排账存在。 */
function verify() {
  const conn = openConn();
  try {
    const db = conn.db;
    const t = conn.table;
    const archived = Number(db.prepare(`SELECT count(*) AS n FROM ${t('pending_op_archive')} WHERE reason = ?`).get(REASON)?.n || 0);
    const left = oversizedRows(db, t).length;
    const replans = Number(db.prepare(`SELECT count(*) AS n FROM ${t('pending_ops')} WHERE kind='merge_batch' AND payload_json LIKE '%oversized_replan%'`).get()?.n || 0);
    const integrity = conn.integrity();
    const ok = archived > 0 && left === 0 && integrity === 'ok';
    console.log(`[verify] 后端 ${conn.kind} 库 ${conn.location}：归档 ${archived} 条，剩余超限账 ${left} 条，重排账 ${replans} 条，integrity=${integrity} → ${ok ? 'OK' : 'FAIL'}`);
    if (!ok) process.exitCode = 1;
  } finally {
    conn.close();
  }
}

if (VERIFY) verify();
else run();
