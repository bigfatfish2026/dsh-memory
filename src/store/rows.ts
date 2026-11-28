/**
 * memories 表的行级映射与 rowSeq 记账。
 *
 * 这里只做「SQL 行 ↔ 内存记录」和取号/读表，不碰业务判断（那在 records.js）。
 * rowSeq 取号必须在写事务**里面**（2026-11-06 t-fix-quality）：
 * 以前 `maxRowSeq + 1` 在进程内存里算，--live 的另一个写入者同时也在算同一个数，
 * 真库因此出现 82 对重复 rowSeq（164 行）。BEGIN IMMEDIATE 已经拿了写锁，
 * 事务里 SELECT MAX(rowSeq)+1 就是全局唯一的下一个号。
 */
import { clamp01, dateOnly, entityList, normalizeType } from './types.js';
import type { MemoryRecord, MemoryRow, Row, StoreState } from './types.js';
import type { DatabaseSync } from 'node:sqlite';

/* ── rows ↔ 内存记录 ────────────────────────────────────────────────────
 * memories 表的列就是 jsonl 那 15 个 key + extra / present / rowSeq。
 * 读进来尽量还原成 jsonl 记录的形状（缺的键就不出现，status 缺失仍是 active），
 * 下游 normalizeRecord 及所有工具都不用改。
 */
export const MEMORY_COLUMNS = [
  'id', 'text', 'tags', 'source', 'ts', 'type', 'entities', 'validFrom',
  'supersedes', 'updatedAt', 'status', 'reason', 'supersededBy', 'validTo',
  'confidence', 'scope', 'extra', 'present', 'rowSeq',
];
const MEMORY_PLAIN_COLUMNS = [
  'source', 'ts', 'type', 'validFrom', 'updatedAt', 'status', 'reason', 'supersededBy', 'validTo', 'scope',
];
const MEMORY_JSON_COLUMNS = ['tags', 'entities', 'supersedes'];
export const UPSERT_MEMORY_SQL = `INSERT INTO memories (${MEMORY_COLUMNS.join(', ')})
VALUES (${MEMORY_COLUMNS.map(() => '?').join(', ')})
ON CONFLICT(id) DO UPDATE SET ${MEMORY_COLUMNS.filter((c) => c !== 'id').map((c) => `${c}=excluded.${c}`).join(', ')}`;

/* ── memories.scope 列的存在性 ────────────────────────────────────────────
 * S4 给 memories 加了 scope 列（apply-memory-scope.mjs）。老库/测试库可能还没跑脚本，
 * 这里照 entityGraph.hasOriginColumn 的口径做一次探测：没有列就按老列集读写，
 * 记忆照常落库，只是 scope 不生效——不许因为缺一列把整条记忆写失败。
 * 探测结果按连接缓存；脚本跑完要重载插件（本进程内连接不会自己知道加了列）。
 */
const SCOPE_COLUMN = new WeakMap<DatabaseSync, boolean>();
const UPSERT_SQL_CACHE = new Map<string, string>();

export function hasMemoryScopeColumn(db: DatabaseSync): boolean {
  const hit = SCOPE_COLUMN.get(db);
  if (hit !== undefined) return hit;
  let ok = false;
  try {
    ok = (db.prepare("PRAGMA table_info('memories')").all() as Array<{ name?: unknown }>)
      .some((r) => String(r.name) === 'scope');
  } catch {
    ok = false;
  }
  SCOPE_COLUMN.set(db, ok);
  return ok;
}

/** 当前库里 memories 实际可用的列（老库少 scope 一列）。 */
export function memoryColumnsOf(db: DatabaseSync): string[] {
  return hasMemoryScopeColumn(db) ? MEMORY_COLUMNS : MEMORY_COLUMNS.filter((c) => c !== 'scope');
}

/** 按列集取 UPSERT 语句（同一列集只拼一次）。 */
export function upsertMemorySqlOf(db: DatabaseSync): string {
  const cols = memoryColumnsOf(db);
  const key = cols.join(',');
  let sql = UPSERT_SQL_CACHE.get(key);
  if (!sql) {
    sql = `INSERT INTO memories (${cols.join(', ')})
VALUES (${cols.map(() => '?').join(', ')})
ON CONFLICT(id) DO UPDATE SET ${cols.filter((c) => c !== 'id').map((c) => `${c}=excluded.${c}`).join(', ')}`;
    UPSERT_SQL_CACHE.set(key, sql);
  }
  return sql;
}


function parseJsonColumn(value: unknown, fallback: unknown): unknown {
  if (value === null || value === undefined || value === '') return fallback;
  if (typeof value !== 'string') return value;
  try {
    return JSON.parse(value);
  } catch {
    return fallback;
  }
}

export function rowToRecord(row: Row): MemoryRecord {
  const rec: MemoryRecord = { id: row.id as string, text: row.text as string };
  for (const key of MEMORY_PLAIN_COLUMNS) {
    if (row[key] !== null && row[key] !== undefined) rec[key] = row[key];
  }
  for (const key of MEMORY_JSON_COLUMNS) {
    if (row[key] !== null && row[key] !== undefined) rec[key] = parseJsonColumn(row[key], []);
  }
  if (row.confidence !== null && row.confidence !== undefined) rec.confidence = Number(row.confidence);
  if (row.extra) {
    const extra = parseJsonColumn(row.extra, {}) as Row;
    for (const key of Object.keys(extra)) if (!(key in rec)) rec[key] = extra[key];
  }
  return rec;
}

export function recordToRow(rec: MemoryRecord, rowSeq: number): MemoryRow {
  const extra: Row = {};
  for (const key of Object.keys(rec)) {
    if (key === 'id' || MEMORY_COLUMNS.includes(key)) continue;
    extra[key] = rec[key];
  }
  const row = {
    id: rec.id,
    text: rec.text,
    tags: rec.tags === undefined ? null : JSON.stringify(rec.tags),
    source: rec.source ?? null,
    ts: rec.ts ?? null,
    type: rec.type ?? null,
    entities: rec.entities === undefined ? null : JSON.stringify(rec.entities),
    validFrom: rec.validFrom ?? null,
    supersedes: rec.supersedes === undefined ? null : JSON.stringify(rec.supersedes),
    updatedAt: rec.updatedAt ?? null,
    status: rec.status ?? null,
    reason: rec.reason ?? null,
    supersededBy: rec.supersededBy ?? null,
    validTo: rec.validTo ?? null,
    confidence: rec.confidence === undefined ? null : Number(rec.confidence),
    scope: rec.scope === undefined || rec.scope === null ? null : String(rec.scope),
    extra: Object.keys(extra).length > 0 ? JSON.stringify(extra) : null,
    present: JSON.stringify(Object.keys(rec)),
    rowSeq,
  };
  return row;
}

/** 从 memories 表按 rowSeq 读出全部记录，内存结构跟原来的 jsonl 记录一致 */
export function loadMemories(state: StoreState): MemoryRecord[] {
  const d = state.connect();
  const rows = d.prepare(
    `SELECT ${memoryColumnsOf(d).join(', ')} FROM memories ORDER BY rowSeq, id`,
  ).all();
  const out = [];
  state.rowSeqById.clear();
  state.maxRowSeq = 0;
  for (const row of rows) {
    const seq = Number(row.rowSeq);
    state.rowSeqById.set(row.id as string, seq);
    if (seq > state.maxRowSeq) state.maxRowSeq = seq;
    out.push(normalizeRecord(rowToRecord(row)));
  }
  return out;
}

export function upsertRow(state: StoreState, rec: MemoryRecord, rowSeq: number): void {
  const row = recordToRow(rec, rowSeq);
  const d = state.connect();
  const cols = memoryColumnsOf(d);
  d.prepare(upsertMemorySqlOf(d)).run(...cols.map((c) => row[c]));
  syncMetaRowCount(state, d);
}

/* ── meta.rows：让它跟着 memories 真实行数走（2026-11-24，t-mwuaarcz-ere0） ──────────
 * 毛病：库里的 meta.rows 是「建库时写一次的向量条数」（scripts/migrate-jsonl-to-sqlite.mjs:419、
 * scripts/rebuild_vectors.mjs:107），运行时每次写记忆都不碰它，越用越旧（本机运行时差 13057）。
 *
 * 口径：meta.rows = SELECT count(*) FROM memories。
 *   - meta.rows_basis = 'memories' 标记新口径；两个重建脚本只在自己写的时候覆盖 meta.rows，
 *     重建向量以后要重跑一次校准（scripts/... 或启动诊断会把它拉回来）。
 *   - 没有 meta 表的老库/测试库：只跑一条 count，不写（keepMissing 的容错口径）。
 *   - 每个写事务里多一条便宜 count + 一条 upsert，跟正文同一笔提交，不会出现「行写了、数没变」。
 */
export const META_ROWS_KEY = 'rows';
export const META_ROWS_BASIS_KEY = 'rows_basis';
export const META_ROWS_BASIS = 'memories';

/** meta 表在不在（老库/测试库可能没有）。 */
function hasMetaTable(d: DatabaseSync): boolean {
  try {
    return Boolean(d.prepare("SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name='meta'").get());
  } catch {
    return false;
  }
}

/** memories 真实行数。 */
export function metaRowCountOf(d: DatabaseSync): number {
  return Number((d.prepare('SELECT count(*) AS n FROM memories').get() as { n?: unknown } | undefined)?.n ?? 0);
}

/** 读当前 meta.rows（没表/没键返回 null）。 */
export function readMetaRows(d: DatabaseSync): number | null {
  if (!hasMetaTable(d)) return null;
  const row = d.prepare('SELECT value FROM meta WHERE key = ?').get(META_ROWS_KEY) as { value?: unknown } | undefined;
  if (row === undefined || row.value === null || row.value === undefined) return null;
  const n = Number(row.value);
  return Number.isFinite(n) ? n : null;
}

/**
 * 把 meta.rows 写成 memories 的真实行数，并打上 rows_basis='memories'。
 * 调用方必须已在写事务里（upsertRow 就是这么调的）。返回写入的值；库没有 meta 表、写失败都返回 null，
 * 绝不挡正文落库。
 */
export function syncMetaRowCount(state: StoreState, d: DatabaseSync = state.connect()): number | null {
  try {
    if (!hasMetaTable(d)) return null;
    const actual = metaRowCountOf(d);
    const write = d.prepare('INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value');
    write.run(META_ROWS_KEY, String(actual));
    write.run(META_ROWS_BASIS_KEY, META_ROWS_BASIS);
    state.metaRows = actual;
    state.metaRowsBasis = META_ROWS_BASIS;
    return actual;
  } catch {
    return null;
  }
}

export function allocRowSeq(d: DatabaseSync): number {
  const row = d.prepare('SELECT COALESCE(MAX(rowSeq), 0) + 1 AS n FROM memories').get();
  return Number(row?.n) || 1;
}

/** 老条改正文时保住它原来的 rowSeq；内存映射没这条（别的进程插的）就现查一次。 */
export function existingRowSeq(state: StoreState, d: DatabaseSync, id: string): number | null | undefined {
  if (state.rowSeqById.has(id)) return state.rowSeqById.get(id);
  const row = d.prepare('SELECT rowSeq FROM memories WHERE id = ?').get(String(id));
  return row ? Number(row.rowSeq) : null;
}

export function normalizeRecord(m: MemoryRecord): MemoryRecord {
  const tags = Array.isArray(m.tags) ? m.tags.map(String) : [];
  const type = normalizeType(m.type, tags, m.text);
  const rec: MemoryRecord = { ...m, tags, type };
  if (type === 'opinion') rec.confidence = clamp01(m.confidence, 0.7);
  else if (m.confidence !== undefined && m.confidence !== null) rec.confidence = clamp01(m.confidence, 1);
  const entities = entityList(m.entities);
  if (entities.length) rec.entities = entities;
  const from = dateOnly(m.validFrom) || dateOnly(m.ts) || '';
  if (from) rec.validFrom = from;
  const to = dateOnly(m.validTo);
  if (to) rec.validTo = to;
  if (Array.isArray(m.supersedes) && m.supersedes.length) rec.supersedes = m.supersedes.map(String);
  return rec;
}

export function isActive(m: MemoryRecord): boolean {
  return (m.status || 'active') === 'active';
}

