#!/usr/bin/env node
/**
 * Kysely pg 后端回环对照（2026-12-03，t-mx7cwj5x-7zwy）。
 *
 * 目的：在不动 `memory` 主 schema 的前提下，用现导的测试库把
 * `lib/store/kysely-pg.js` 与 `lib/store/kysely-sqlite.js` 跑同一套回环，逐项对比。
 *
 * 步骤：
 *   1. 主 sqlite 库（默认 ~/fatfish/memory/memory.db）用 node:sqlite 的
 *      backup() 做一致快照到 /tmp，sqlite 侧只连副本；
 *   2. pg 侧建独立 schema（默认 memory_kysely_test，先 DROP CASCADE），按
 *      MIRROR_TABLES 清单 `CREATE TABLE <测试 schema>.<t> (LIKE memory.<t> INCLUDING ALL)`
 *      克隆 28 张表结构，再把副本里的数据按「两边共有的列」导进去；
 *      vec_items 是 1024 维向量，只导前 2000 行（性能），vec_map 全量；
 *   3. 两个后端跑同一个 roundTrip()：meta、记忆插查改删、link、entity/mount/surface、
 *      queue（observe/pending/ingest/curate）、people（名字/关系/态度）、discards、
 *      向量 top5（限定 allow 集合，保证两边候选一致）、事务回滚；
 *   4. 可观察结果投影成 JSON 逐项对比，差异逐条打印，退出码 0/1。
 *
 * 用法：
 *   node scripts/check-kysely-pg.mjs            # 建库→导数据→跑回环→打印对照
 *   node scripts/check-kysely-pg.mjs --keep     # 保留 /tmp 副本与测试 schema 便于翻查
 *   node scripts/check-kysely-pg.mjs --schema my_test --sqlite /path/to/sqlite-copy.db
 *
 * 连接参数全部来自 src/store/pg-mirror.ts 的 DEFAULT_PG_MIRROR，密码只读
 * passwordFile 里的 POSTGRES_PASSWORD（值不打印）。
 */
import fs from 'node:fs';
import path from 'node:path';
import pg from 'pg';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { materializeReplica } from './lib/snapshot.mjs';
import { createKyselySqliteBackend, nodeSqliteDriver } from '../lib/store/kysely-sqlite.js';
import { createKyselyPgBackend } from '../lib/store/kysely-pg.js';
import { DEFAULT_PG_MIRROR, MIRROR_TABLES, readPasswordFile } from '../lib/store/pg-mirror.js';

const repo = path.resolve(import.meta.dirname, '..');
const args = process.argv.slice(2);
const opt = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
};
const keep = args.includes('--keep');
const mainDb = opt('--sqlite', resolveDbPath());
const schema = opt('--schema', 'memory_kysely_test');
const VEC_LIMIT = 2000;
const DIM = 1024;
const NOW = 1796342400000; // 2026-12-03T00:00:00Z，写死让两边回环可复现

if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(schema)) throw new Error(`非法 schema：${schema}`);
const q = (name) => `"${String(name).replace(/"/g, '""')}"`;
const log = (...line) => console.log(...line);

/* ────────────────────────────── 工具 ────────────────────────────── */

function blobVector(value) {
  const view = new DataView(value.buffer, value.byteOffset, value.byteLength);
  const n = Math.floor(value.byteLength / 4);
  const parts = new Array(n);
  for (let i = 0; i < n; i += 1) parts[i] = view.getFloat32(i * 4, true);
  return `[${parts.join(',')}]`;
}

/** 确定性向量：同一个 seed 两个后端拿到同一组 float32。 */
function makeVector(seed) {
  const vec = new Float32Array(DIM);
  let norm = 0;
  for (let i = 0; i < DIM; i += 1) {
    vec[i] = Math.sin((i + 1) * (seed + 1) * 0.017) + Math.cos((i + 3) * (seed + 2) * 0.011);
    norm += vec[i] * vec[i];
  }
  const scale = Math.sqrt(norm) || 1;
  for (let i = 0; i < DIM; i += 1) vec[i] /= scale;
  return vec;
}

const round = (value, digits = 3) => {
  const n = Number(value);
  return Number.isFinite(n) ? Number(n.toFixed(digits)) : null;
};

/* ────────────────────────── 1. sqlite 副本 ────────────────────────── */

// 副本来源：--sqlite 指到现存 sqlite 库就照旧拷；memory.db 已删（pg 事实源）就从 pg 导快照。
const tmp = fs.mkdtempSync('/tmp/dsh-kysely-pg-');
const copyPath = path.join(tmp, 'memory.db');
const replica = materializeReplica(mainDb, copyPath, { vectors: true });
const sqliteDb = openDb(copyPath, { allowExtension: true });
sqliteDb.exec('PRAGMA busy_timeout = 5000;');
const vecExt = path.join(repo, 'node_modules/sqlite-vec-linux-arm64/vec0.so');
if (typeof sqliteDb.loadExtension === 'function' && fs.existsSync(vecExt)) sqliteDb.loadExtension(vecExt);
const sqlite = createKyselySqliteBackend({ dbPath: copyPath, driver: nodeSqliteDriver(sqliteDb) });
await sqlite.connect();
log(`[setup] sqlite 副本 ${copyPath} (${(fs.statSync(copyPath).size / 1024 / 1024).toFixed(0)} MB，来源 ${replica.from})`);

/* ────────────────────────── 2. pg 测试 schema ────────────────────────── */

const password = readPasswordFile(DEFAULT_PG_MIRROR.passwordFile);
if (!password) throw new Error(`pg 密码文件读不到 POSTGRES_PASSWORD：${DEFAULT_PG_MIRROR.passwordFile}`);
const admin = new pg.Client({
  host: DEFAULT_PG_MIRROR.host,
  port: DEFAULT_PG_MIRROR.port,
  database: DEFAULT_PG_MIRROR.database,
  user: DEFAULT_PG_MIRROR.user,
  password,
});
await admin.connect();
const adapter = `pg://${DEFAULT_PG_MIRROR.host}:${DEFAULT_PG_MIRROR.port}/${DEFAULT_PG_MIRROR.database}#${schema}`;
log(`[setup] pg 测试 schema ${adapter}（主 schema memory 只读）`);
await admin.query(`drop schema if exists ${q(schema)} cascade`);
await admin.query(`create schema ${q(schema)}`);

const sqliteTables = new Set(
  sqliteDb.prepare("select name from sqlite_master where type='table'").all().map((row) => String(row.name)),
);
const cloned = MIRROR_TABLES.map((spec) => spec.name).filter((name) => sqliteTables.has(name));
for (const name of cloned) {
  await admin.query(`create table ${q(schema)}.${q(name)} (like ${q('memory')}.${q(name)} including all)`);
}
log(`[setup] 克隆表结构 ${cloned.length} 张（memory 主 schema → ${schema}）`);

const colRows = await admin.query(
  'select table_name, column_name, udt_name from information_schema.columns where table_schema = $1',
  [schema],
);
const pgCols = new Map();
for (const row of colRows.rows) {
  let map = pgCols.get(row.table_name);
  if (!map) {
    map = new Map();
    pgCols.set(row.table_name, map);
  }
  map.set(String(row.column_name), String(row.udt_name));
}

const SHADOW = new Set(['vec_items_chunks', 'vec_items_info', 'vec_items_rowids', 'vec_items_vector_chunks00']);
let copiedRows = 0;
for (const name of cloned) {
  const target = pgCols.get(name);
  if (!target || SHADOW.has(name)) continue;
  let cols;
  let rows;
  if (name === 'vec_items') {
    cols = ['rowid', 'embedding'].filter((col) => target.has(col));
    rows = sqliteDb.prepare(`select rowid as rowid, embedding from vec_items order by rowid limit ${VEC_LIMIT}`).all();
  } else if (name === 'vec_map') {
    cols = ['rowid', 'id'].filter((col) => target.has(col));
    rows = sqliteDb.prepare('select rowid as rowid, id as id from vec_map order by rowid').all();
  } else {
    const sqliteCols = sqliteDb.prepare(`pragma table_info(${q(name)})`).all().map((col) => String(col.name));
    cols = sqliteCols.filter((col) => target.has(col));
    if (!cols.length) continue;
    const spec = MIRROR_TABLES.find((item) => item.name === name);
    const order = spec && cols.includes(spec.pk[0]) ? spec.pk[0] : cols[0];
    rows = sqliteDb
      .prepare(`select ${cols.map((col) => q(col)).join(', ')} from ${q(name)} order by ${q(order)}`)
      .all();
  }
  if (!rows.length) {
    log(`[copy] ${name.padEnd(24)} 0`);
    continue;
  }
  const chunk = name === 'vec_items' ? 100 : 400;
  for (let i = 0; i < rows.length; i += chunk) {
    const slice = rows.slice(i, i + chunk);
    const params = [];
    const tuples = [];
    for (const row of slice) {
      const marks = cols.map((col) => {
        const udt = target.get(col);
        let value = row[col];
        if (udt === 'vector') value = value instanceof Uint8Array ? blobVector(value) : String(value);
        else if (value instanceof Uint8Array) value = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
        // pg 的 text 不接受 NUL 字节（SQLite TEXT 允许）：主库实测 memories.text 有 1 行带 NUL，
        // 导入时剔掉；这一行不参与回环断言（只影响正文，不影响 id / 向量 / 计数）。
        else if (typeof value === 'string' && value.includes('\u0000')) value = value.replace(/\u0000/g, '');
        params.push(value ?? null);
        return udt === 'vector' ? `$${params.length}::vector` : `$${params.length}`;
      });
      tuples.push(`(${marks.join(', ')})`);
    }
    await admin.query(
      `insert into ${q(schema)}.${q(name)} (${cols.map((col) => q(col)).join(', ')}) values ${tuples.join(', ')}`,
      params,
    );
  }
  copiedRows += rows.length;
  log(`[copy] ${name.padEnd(24)} ${rows.length}${name === 'vec_items' ? `（前 ${VEC_LIMIT} 行）` : ''}`);
}
log(`[setup] 导入数据 ${copiedRows} 行`);

// 测试 schema 的探针与主 schema 隔离：只影响 admin 这条连接的裸 SQL。
await admin.query(`set search_path to ${q(schema)}`);

/* ────────────────────────── 3. pg 后端 ────────────────────────── */

const pgBackend = createKyselyPgBackend({
  host: DEFAULT_PG_MIRROR.host,
  port: DEFAULT_PG_MIRROR.port,
  database: DEFAULT_PG_MIRROR.database,
  user: DEFAULT_PG_MIRROR.user,
  schema,
  password,
  dim: DIM,
});
await pgBackend.connect();
log(`[setup] pg 后端 connect() ok（vectors.dim=${pgBackend.vectors.dim}）`);

/* ────────────────────────── 4. 回环 ────────────────────────── */

const relationKindRow = await admin.query('select kind from relation_kinds order by kind limit 1');
if (!relationKindRow.rows.length) throw new Error('relation_kinds 没数据，person_relations 的 FK 没法测');
const relationKind = String(relationKindRow.rows[0].kind);

async function roundTrip(backend, ctx) {
  const { tag, qual, probe } = ctx;
  const out = {};
  const id = `m_ky_${tag}`;
  const rowSeq = await backend.memories.allocRowSeq();
  const iso = '2026-12-03T00:00:00.000Z';

  // 原语
  out.tableExists_meta = await backend.tableExists('meta');
  out.tableExists_missing = await backend.tableExists('no_such_table');
  out.columns_has_rowSeq = (await backend.columnNames('memories')).includes('rowSeq');
  out.integrity = await backend.integrityCheck();
  await backend.checkpoint();

  // meta
  await backend.meta.set('kysely_test_key', 'kysely_test_value');
  out.meta_value = (await backend.meta.get('kysely_test_key'))?.value;
  out.meta_memoryCount = await backend.meta.memoryCount();
  out.meta_maxRowSeq = await backend.meta.maxRowSeq();

  // memories：插 / 查 / 改
  await backend.memories.upsert(
    { id, text: '回环测试正文', type: 'world', status: 'active', ts: iso, source: 'kysely-test', rowSeq },
    ['id', 'text', 'type', 'status', 'ts', 'source', 'rowSeq'],
  );
  out.mem_text = await backend.memories.textById(id);
  out.mem_status = await backend.memories.statusById(id);
  out.mem_find = (await backend.memories.findById(id, ['id', 'text']))?.text;
  out.mem_rowsByIds = (await backend.memories.rowsByIds([id])).length;
  out.mem_countActive = await backend.memories.countActive();
  out.mem_setStatus = await backend.memories.setStatus(id, 'archived', 'kysely-test', iso);
  out.mem_statusAfter = await backend.memories.statusById(id);
  out.mem_cas = await backend.memories.setStatusIf(id, 'archived', 'active', null, iso);
  out.mem_activeIdsOf = (await backend.memories.activeIdsOf([id])).length;
  out.mem_listFiltered = (await backend.memories.listFiltered({
    status: 'active', limit: 5, columns: ['id', 'status'],
  })).some((row) => row.id === id);
  out.mem_countFiltered = await backend.memories.countFiltered({ type: 'world' });
  out.mem_valueOf = await backend.memories.valueOf(id, 'status');

  // reviewObservation：只在 pending_review 上生效
  const reviewId = `${id}_rev`;
  await backend.memories.upsert(
    { id: reviewId, text: 'review', type: 'world', status: 'pending_review', rowSeq: rowSeq + 1 },
    ['id', 'text', 'type', 'status', 'rowSeq'],
  );
  out.mem_review = await backend.memories.reviewObservation(reviewId, {
    status: 'active', reason: 'ok', validTo: null, updatedAt: iso, extra: { from: 'kysely-test' },
  });
  await backend.exec(`delete from ${qual}memories where id = '${reviewId}'`);
  out.mem_deleted = (await backend.memories.textById(reviewId)) === null;

  // links
  const edge = { src: id, dst: `${id}_dst`, rel: 'derived_from', origin: 'kysely-test', attrKey: 'k', ts: iso, createdTs: NOW };
  out.link_insert = await backend.links.insertEdge(edge);
  out.link_insert_dup = await backend.links.insertEdge(edge);
  out.link_evidence = await backend.links.evidenceOf(id);
  out.link_edges = await backend.links.edgesOf(id, 'derived_from');
  out.link_touching = (await backend.links.touching([`${id}_dst`])).length;
  out.link_delete = await backend.links.delete(id, `${id}_dst`, 'derived_from');
  out.link_deleteMatching = await backend.links.deleteMatching(id, `${id}_dst`, 'derived_from', 'kysely-test');
  out.link_targetActive = await backend.links.targetActive(id);

  // entities / mount / surface
  const norm = `ky_norm_${tag}`;
  const entityId = await backend.entities.upsert({ norm, display: '回环实体', etype: 'concept', now: NOW, attrs: { role: 'test' } });
  out.entity_idPositive = entityId > 0;
  out.entity_etype = await backend.entities.etypeByNorm(norm);
  out.entity_idByNorm = (await backend.entities.idByNorm(norm)) === entityId;
  out.entity_memCount0 = (await backend.entities.findByNorm(norm))?.mem_count;
  await backend.entities.bumpMemCount(entityId, 2);
  out.entity_memCount2 = Number((await backend.entities.findByNorm(norm))?.mem_count);
  await backend.entities.touch(entityId, NOW + 1000);
  out.entity_norm = await backend.entities.normById(entityId);
  const mount = { memoryId: id, entityId, role: 'about', ts: iso, attrs: { via: 'test' }, origin: 'kysely-test' };
  out.mount_first = await backend.entities.insertMount(mount);
  out.mount_second = await backend.entities.insertMount(mount);
  out.mount_keys = await backend.entities.mountKeysOfMemory(id);
  out.mount_count = await backend.entities.mountCount(entityId);
  out.mount_ids = await backend.entities.mountEntityIds(id);
  out.mount_df = await backend.entities.df(entityId);
  out.mount_origin_column = await backend.entities.hasOriginColumn();
  out.mount_deleted = await backend.entities.deleteMounts(id, 'kysely-test');
  const surface = `ky_surface_${tag}`;
  out.surface_insert = await backend.entities.insertSurface({ surface, norm, entityId, stamp: iso, seedCount: 2 });
  out.surface_touch = (await backend.entities.surfaceRows()).some((row) => row.surface === surface);
  await backend.entities.touchSurface(surface, iso);
  out.surface_bumpRows = await backend.entities.bumpSurfaceCount(entityId, -5);
  out.surface_countClamped = await probe(
    'select "count" as c from entity_surface where surface = $1',
    'select "count" as c from entity_surface where surface = $1',
    [surface],
  ).then((rows) => Number(rows[0]?.c));
  out.entity_issue = await backend.entities.entityIssue({ memoryId: id, norm, raw: 'raw', reason: 'test', now: NOW })
    .then(() => true);
  out.coarseWords = Array.isArray(await backend.entities.coarseWords());
  out.linkCandidates = Array.isArray(await backend.entities.linkCandidates(id, 3));

  // queues：observe_task / pending_ops / ingest_files / curate_*
  const key = `ek_${tag}`;
  const first = await backend.queues.enqueueObserveTask({ entityKey: key, entityId: String(entityId), reason: 'test', now: NOW });
  out.observe_created = first.created;
  out.observe_pending = (await backend.queues.observeTaskPending(NOW + 1, 50)).some((row) => row.entity_key === key);
  out.observe_lease = await backend.queues.leaseObserveTask({ entityKey: key, version: first.version, owner: 'w1', leaseUntil: NOW + 60000, now: NOW });
  out.observe_versionAfterLease = await backend.queues.observeTaskVersion(key);
  out.observe_complete = await backend.queues.completeObserveTask(key, first.version, NOW + 2, 'w1');

  const opKey = `dk_${tag}`;
  await backend.queues.insertPendingOp({ kind: 'entity_extract', dedupeKey: opKey, payload: '{"a":1}', nextTryAt: NOW, now: NOW, channel: 'curate' });
  const op = await backend.queues.pendingOpByKindKey('entity_extract', opKey);
  out.pending_exists = Boolean(op);
  out.pending_status = op?.status;
  out.pending_due = (await backend.queues.duePendingOps({ now: NOW + 1, kind: 'entity_extract', limit: 200 })).some((row) => row.dedupe_key === opKey);
  out.pending_running = await backend.queues.markRunningOp(op.id, NOW + 3);
  out.pending_update = await backend.queues.updatePendingOp(op.id, { attempts: 2, nextTryAt: NOW + 9, lastError: 'e', updatedTs: NOW + 4 });
  out.pending_after = await backend.queues.pendingOpStatusAttempts(op.id);
  out.pending_lastError = await backend.queues.pendingOpLastError(op.id);
  await backend.queues.enqueueMergeOp({ dedupeKey: `${tag}_merge`, payload: '{}', nextTryAt: NOW, createdTs: NOW, updatedTs: NOW });
  out.pending_merge = Boolean(await backend.queues.pendingOpByKindKey('merge_op', `${tag}_merge`));

  const ingestPath = `/tmp/kysely-pg-${tag}.md`;
  await backend.queues.insertIngestFileIfMissing({ path: ingestPath, mtime: 1, size: 2, lastAcked: 0, updatedTs: NOW });
  out.ingest_exists = (await backend.queues.ingestFile(ingestPath))?.status;
  out.ingest_update = await backend.queues.updateIngestPending(ingestPath, NOW, NOW + 1);
  out.ingest_acked = await backend.queues.ingestFileLastAcked(ingestPath);
  await backend.queues.upsertIngestFile({
    path: ingestPath, mtime: 3, size: 4, lastAcked: NOW + 2, status: 'done', attempts: 1, lastError: null, updatedTs: NOW + 2, mode: 'ack',
  });
  out.ingest_afterAck = (await backend.queues.ingestFile(ingestPath))?.status;
  out.ingest_count = (await backend.queues.ingestFileCount()) > 0;

  out.curate_tables = await backend.queues.hasCurateTables();
  const curateKey = `cq_${tag}`;
  await backend.queues.enqueueCurate({ channel: 'curate', kind: 'merge_batch', dedupeKey: curateKey, payload: '{"x":1}', priority: 1, now: NOW });
  const cq = await backend.queues.curateQueueRow('curate', 'merge_batch', curateKey);
  out.curate_rowState = cq?.state;
  const ops = await backend.queues.curateOps({ channel: 'curate', kind: 'merge_batch', leaseMs: 60000 });
  out.curate_ready = await ops.ready();
  out.curate_markRunning = cq ? await ops.markRunning({ id: cq.id, dedupe_key: curateKey, payload_json: '{}', attempts: 0, next_try_at: NOW }, { now: NOW + 1, owner: 'w1', leaseMs: 60000 }) : 0;
  const counts = await ops.counts({ channel: 'curate', kinds: ['merge_batch'] });
  out.curate_counts = { ready: Number(counts.ready), leased: Number(counts.leased), done: Number(counts.done), total: Number(counts.total) };
  out.curate_done = cq ? await ops.setDone(cq.id, { now: NOW + 2, message: null }) : 0;
  // curate 账本其余状态迁移（back → 重新领 → 租约过期回收 → dead / skipped）
  out.curate_setBack = cq ? await ops.setBack(cq.id, { message: 'back', attempts: 1, nextTryAt: NOW + 1000, now: NOW + 3 }) : 0;
  out.curate_reclaim = cq ? await ops.markRunning({ id: cq.id, dedupe_key: curateKey, payload_json: '{}', attempts: 1, next_try_at: NOW + 1000 }, { now: NOW + 4, owner: 'w2', leaseMs: 1000 }) : 0;
  out.curate_reap = cq ? await ops.reap({ now: NOW + 999999, channel: 'curate', kinds: ['merge_batch'], maxAttempts: 5 }) : 0;
  out.curate_setDead = cq ? await ops.setDead(cq.id, { message: 'dead', attempts: 5, now: NOW + 6 }) : 0;
  out.curate_setSkipped = cq ? await ops.setSkipped(cq.id, { message: 'skip', now: NOW + 7 }) : 0;
  out.curate_mapClaimed = cq ? String(ops.mapClaimed({ id: cq.id, dedupe_key: curateKey, payload_json: '{}', attempts: 0, next_try_at: NOW }, 2).attempts) : 'x';
  out.channel_column = await backend.queues.ensureChannelColumn();
  out.pending_ops_ready = await (await backend.queues.pendingOpsOps({ channel: 'curate', kinds: ['entity_extract'], leaseMs: 60000 })).ready();

  // pending_ops 账本状态机（select / claim / back / dead / reap / counts）
  const pendingOps = await backend.queues.pendingOpsOps({ channel: 'curate', kinds: ['entity_extract'], leaseMs: 1000 });
  const picked = await pendingOps.select({ limit: 3, exclude: [], now: NOW + 100, kinds: ['entity_extract'], channel: 'curate' });
  out.pending_select_nonEmpty = picked.length > 0;
  if (picked.length) {
    const head = picked[0];
    out.pending_claimed = await pendingOps.markRunning(head, { now: NOW + 101, owner: 'w1', leaseMs: 1000 });
    out.pending_claimed_payload = pendingOps.mapClaimed(head, 2).payload !== undefined;
    out.pending_setBack = await pendingOps.setBack(head.id, { message: 'retry', attempts: 1, nextTryAt: NOW + 5000, now: NOW + 102 });
    out.pending_setDead = await pendingOps.setDead(head.id, { message: 'dead', attempts: 5, now: NOW + 103 });
    out.pending_setDone = await pendingOps.setDone(head.id, { now: NOW + 104, message: null });
    out.pending_counts = await pendingOps.counts({ channel: 'curate', kinds: ['entity_extract'] })
      .then((counts) => ({ total: Number(counts.total) > 0, dead: Number(counts.dead) >= 0 }));
  }

  // people：名字 / 关系 / 态度
  await backend.entities.upsert({ norm: `ky_person_${tag}`, display: '回环人物', etype: 'person', now: NOW });
  const personId = await backend.entities.idByNorm(`ky_person_${tag}`);
  out.name_inserted = await backend.people.recordName({ entityId: personId, scope: 'global', norm: `pn_${tag}`, display: '名字', kind: 'alias' });
  out.name_exists = await backend.people.recordName({ entityId: personId, scope: 'global', norm: `pn_${tag}`, display: '名字', kind: 'alias' });
  await backend.people.recordName({ entityId: null, scope: 'global', norm: `pn_pending_${tag}`, display: '待定', kind: 'alias' });
  const pendingName = (await backend.people.pendingNameRows()).find((row) => String(row.display) === '待定');
  out.name_pending = Boolean(pendingName);
  out.name_resolved = pendingName
    ? await backend.people.resolveName(Number(pendingName.id), personId, 0.9, 'ev', iso, '待定', 'global')
    : -1;
  const rel = {
    src: personId, dst: null, dstLabel: `某人_${tag}`, kind: relationKind, direction: 'directed', scope: 'global',
    evidence: ['ev'], confidence: 0.7, validFrom: iso, source: 'asserted', status: 'active', now: iso,
  };
  const relationId = await backend.people.insertRelation(rel);
  out.relation_idPositive = relationId > 0;
  out.relation_kind = (await backend.people.relationKind(relationKind))?.kind;
  out.relation_live = Boolean(await backend.people.findLiveRelation({ src: personId, dst: null, dstLabel: `某人_${tag}`, kind: relationKind, scope: 'global' }));
  out.relation_hasActive = await backend.people.hasActiveRelation(personId, relationKind);
  out.relation_edges = (await backend.people.relationEdges(personId)).length;
  out.relation_superseded = await backend.people.supersedeRelation(relationId, iso, iso);
  out.personsProbeBeforeMetrics = await probe(
    'select count(*) as n from entities where etype = $1 and status = $2',
    'select count(*) as n from entities where etype = $1 and status = $2',
    ['person', 'active'],
  ).then((rows) => Number(rows[0]?.n));
  out.name_stats = await backend.people.nameStats();
  // metrics 内部把错误折成 0；这里取具体数值，pg 侧 jsonb 改写失效会直接和 sqlite 对不上。
  out.people_metrics = await backend.people.metrics()
    .then((m) => ({
      ambiguous: m.ambiguous, needsConfirm: m.needsConfirm, personIssue: m.personIssue,
      resolved: m.resolved, pendingNames: m.pendingNames, persons: m.persons,
    }))
    .catch((error) => `error:${error.message}`);
  const dstId = await backend.entities.upsert({ norm: `ky_fish_${tag}`, display: '回环鱼', etype: 'person', now: NOW });
  await backend.people.upsertAffect({
    srcEntityId: personId, dstEntityId: dstId, valence: 0.5, intensity: 0.4, confidence: 'medium',
    basis: 'test', evidence: ['ev'], algoVersion: `v_${tag}`, updatedAt: iso,
  });
  out.affect_valence = (await backend.people.readAffect(personId, dstId, `v_${tag}`))?.valence;
  out.affect_rows = (await backend.people.affectRows(dstId, `v_${tag}`)).length;
  out.affect_exists = await backend.people.affectTableExists();
  out.affect_deleted = await backend.people.deleteAffect(personId, dstId, `v_${tag}`);
  out.affect_count = await backend.people.affectCount(dstId, `v_${tag}`);

  // 更多读路径（本轮方言改写的落点：ANY 数组、别名排序、jsonb、string_agg）
  out.mem_writeReview = await (async () => {
    await backend.memories.writeReview({ id, status: 'active', reason: '', updatedAt: iso, extra: { reviewed: true } });
    return await backend.memories.statusById(id);
  })();
  out.mem_findByIds = (await backend.memories.findByIds([id], ['id'])).length;
  out.mem_rowsBySource = (await backend.memories.rowsBySource('kysely-test', ['id'])).length;
  out.mem_gateRows = (await backend.memories.gateRows()).some((row) => row.id === id);
  out.mem_allIdText = (await backend.memories.allIdText()).some((row) => row.id === id);
  out.mem_loadAll = (await backend.memories.loadAll(['id', 'rowSeq'])).length;
  out.link_deleteOf = await backend.links.deleteOf(`${id}_obs`);
  out.link_observations = (await backend.links.observationsOf([id], 'derived_from')).length;
  out.link_evidenceRows = (await backend.links.evidenceRows([id])).length;
  out.entity_byNorms = (await backend.entities.findByNorms([norm])).length;
  out.entity_normDisplay = (await backend.entities.normDisplayOf(entityId))?.norm === norm;
  out.entity_surfaceVersion = typeof (await backend.entities.surfaceVersion()) === 'string';
  out.people_playRoleVersion = typeof (await backend.people.playRoleVersion()) === 'string';
  out.people_relationCounts = [...(await backend.people.relationCountByKind()).entries()].sort();
  out.people_identifierKinds = [...(await backend.people.identifierCountByKind()).entries()].sort();
  out.people_entityRowsLike = (await backend.people.entityRowsLike('person', 'active', 3)).length;
  out.people_nameDisplays = (await backend.people.nameDisplaysOf(personId)).length;
  out.people_surfaces = (await backend.people.surfacesOfEntity(entityId, 3)).length;
  out.people_relationTouching = (await backend.people.relationRowsTouching([personId])).length;
  out.people_playCamps = (await backend.people.playCamps()).length;
  out.people_playActors = (await backend.people.playActorsOfRole('x')).length;
  out.people_entityType = (await backend.people.entityTypeStatus(personId))?.etype;
  out.people_idsByName = (await backend.people.entityIdsByNameNorm(`pn_${tag}`)).length;
  out.people_identifierByKey = Boolean(await backend.people.identifierByNamespaceKey('nope', 'nope'));

  // string_agg 口径：同一 scope+norm 挂两个实体 → scopeConflictRows / multiGlobalRows 命中
  await backend.people.recordName({ entityId: dstId, scope: 'global', norm: `pn_conflict_${tag}`, display: '冲突', kind: 'alias' });
  await backend.people.recordName({ entityId: personId, scope: 'global', norm: `pn_conflict_${tag}`, display: '冲突', kind: 'alias' });
  out.people_scopeConflicts = (await backend.people.scopeConflictRows()).some((row) => row.norm === `pn_conflict_${tag}`);
  out.people_multiGlobal = (await backend.people.multiGlobalRows())
    .some((row) => Number(row.entity_id) === personId || Number(row.entity_id) === dstId);

  // attitude 派生边：staleAttitudeEdges / countDerivedRelations / deleteDerivedRelations
  await backend.people.insertRelation({
    src: personId, dst: dstId, dstLabel: '', kind: 'attitude', direction: 'directed', scope: 'global',
    evidence: ['ev'], confidence: 0.5, validFrom: iso, source: 'derived', status: 'active', now: iso,
  });
  out.people_stale = (await backend.people.staleAttitudeEdges(dstId)).length;
  out.people_derivedCount = await backend.people.countDerivedRelations('attitude', 'derived', true);
  out.people_derivedDeleted = await backend.people.deleteDerivedRelations('attitude', 'derived');

  // candidateCount / candidateMemories：同一记忆挂 person + fish 两个实体
  const candId = `${id}_cand`;
  await backend.memories.upsert(
    { id: candId, text: '见到某人_回环', type: 'world', status: 'active', rowSeq: rowSeq + 4 },
    ['id', 'text', 'type', 'status', 'rowSeq'],
  );
  await backend.entities.insertMount({ memoryId: candId, entityId: personId, role: 'about', ts: iso, attrs: {}, origin: 'test' });
  await backend.entities.insertMount({ memoryId: candId, entityId: dstId, role: 'about', ts: iso, attrs: {}, origin: 'test' });
  out.people_candidateCount = await backend.people.candidateCount(personId, dstId, ['某人']);
  out.people_candidateMemories = (await backend.people.candidateMemories(personId, dstId, ['某人'], 5)).length;

  // discards（insert 在 sqlite 侧还写已不存在的 ts 列，口径用 record 对齐）
  out.discard_id = (await backend.discards.record({
    hash: `hash_${tag}`, text: '丢弃正文', matchedId: null, verdict: 'DUPLICATE', reason: null, sourceFile: null,
  })) > 0;
  out.discard_count = (await backend.discards.count()) > 0;

  // vectors：top5 用 allow 集合限定候选，保证两边可比
  const allow = (await probe(
    'select m.id as id from vec_map m join vec_items i on i.rowid = m.rowid order by m.rowid limit 40',
    'select m.id as id from vec_map m join vec_items i on i.rowid = m.rowid order by m.rowid limit 40',
    [],
  )).map((row) => String(row.id));
  out.vec_allow_size = allow.length;
  out.vec_dim = backend.vectors.dim;
  const vecIds = ['v1', 'v2', 'v3', 'v4', 'v5', 'v6'].map((suffix) => `${tag}_${suffix}`);
  for (let i = 0; i < vecIds.length; i += 1) await backend.vectors.insert(vecIds[i], makeVector(i + 1));
  out.vec_insert_rows = (await backend.vectors.viewAll()).size > 0;
  const query = makeVector(9);
  const top5 = await backend.vectors.search(query, 5, { allow: [...allow, ...vecIds] });
  out.vec_top5 = top5.map((hit) => hit.id);
  out.vec_top5_sim = top5.map((hit) => round(hit.similarity, 3));
  const onlyNew = await backend.vectors.search(makeVector(1), 3, { allow: vecIds });
  out.vec_allow_top3 = onlyNew.map((hit) => hit.id);
  const replaced = await backend.vectors.replace(vecIds[2], makeVector(7));
  out.vec_replace_rowid = replaced > 0;
  out.vec_removed = await backend.vectors.remove([vecIds[3]]);
  out.vec_gaps = await backend.vectors.gaps().then((g) => ({ orphans: g.orphans >= 0, missing: g.missing >= 0 }));
  out.vec_withVectors = (await backend.vectors.memoryRowsWithVectors(['id'])).length > 0;

  // 事务：失败回滚 / 成功提交
  const txId = `${id}_tx`;
  await backend.transaction(async (trx) => {
    await trx.selectFrom('memories').select('id').limit(1).execute();
    await backend.memories.upsert({ id: txId, text: 'tx', type: 'world', status: 'active', rowSeq: rowSeq + 2 }, ['id', 'text', 'type', 'status', 'rowSeq']);
    throw new Error('rollback-on-purpose');
  }).catch(() => undefined);
  out.tx_rollback_hidden = (await backend.memories.textById(txId)) === null;
  const txOkId = `${id}_txok`;
  await backend.transaction(async () => {
    await backend.memories.upsert({ id: txOkId, text: 'tx-ok', type: 'world', status: 'active', rowSeq: rowSeq + 3 }, ['id', 'text', 'type', 'status', 'rowSeq']);
  });
  out.tx_commit_visible = (await backend.memories.textById(txOkId)) === 'tx-ok';

  return out;
}

// sqlite 用 ? 占位符，pg 用 $n；探针 SQL 统一按 $n 写，这里换回 ?。
const sqliteProbe = async (sql, _pgSql, params = []) => sqliteDb.prepare(sql.replace(/\$\d+/g, '?')).all(...params);
const pgProbe = async (_sql, pgSql, params = []) => (await admin.query(pgSql, params)).rows;

log('[loop] sqlite 回环…');
// 两边用同一个 tag：测试库互相隔离，id/norm 完全一致，对照才只暴露实现差异。
const sqliteOut = await roundTrip(sqlite, { tag: 'loop', qual: '', probe: sqliteProbe });
log('[loop] pg 回环…');
log(`[loop] sqlite tableSql=DDL / kind=${sqlite.kind}`);
const pgOut = await roundTrip(pgBackend, { tag: 'loop', qual: `${q(schema)}.`, probe: pgProbe });
log(`[loop] pg tableSql=undefined / kind=${pgBackend.kind}（pg 没有 sqlite_master，按设计差异不参与逐项对比）`);

/* ────────────────────────── 5. 对照 ────────────────────────── */

// 已知差异：sqlite 版 people.metrics 用 eb.lit('$.resolve') 拼 JSON path，
// Kysely 编译期抛 unsafe immediate value，被 per-metric catch 折成 0；pg 版走参数绑定，
// 给的是真实值（needsConfirm 28 = resolve_confidence=0.5 的那批）。属 sqlite 版旧缺口，本票不改。
const knownDiffs = new Map([
  ['people_metrics', 'kysely-sqlite.ts:2506 的 eb.lit JSON path 编译期抛错被吞成 0，pg 版是真实值'],
]);
const keys = [...new Set([...Object.keys(sqliteOut), ...Object.keys(pgOut)])].sort();
const diffs = [];
const known = [];
for (const key of keys) {
  const a = JSON.stringify(sqliteOut[key]);
  const b = JSON.stringify(pgOut[key]);
  if (a === b) continue;
  if (knownDiffs.has(key)) known.push(`  ${key}: sqlite=${a} pg=${b}  ← 已知差异：${knownDiffs.get(key)}`);
  else diffs.push(`  ${key}: sqlite=${a} pg=${b}`);
}

log('');
log(`[result] 对照项 ${keys.length}，差异 ${diffs.length}（另有已知差异 ${known.length}）`);
for (const line of known) log(line);
if (diffs.length) {
  for (const line of diffs) log(line);
} else {
  log('[result] sqlite 副本与 pg 测试库回环输出逐项一致（已知差异除外）');
}
log(`[result] 向量 top5=${JSON.stringify(pgOut.vec_top5)} sim=${JSON.stringify(pgOut.vec_top5_sim)}`);

// discards.insert 只在 pg 侧跑：sqlite 版（kysely-sqlite.ts:3081）仍写 schema 里已没有的 ts 列，
// 属于实现对齐的已知缺口，不在本票共享回环里调（record 两条路都走）。
const pgInsertOnly = await pgBackend.discards.insert({ text: 'insert-only', sourceFile: 'check', verdict: 'DUPLICATE', reason: 'pg-only' })
  .then(() => true)
  .catch(() => false);
log(`[note] pg discards.insert=${pgInsertOnly}（sqlite 版写 ts 列，现行 sqlite schema 无此列，未在共享回环调用）`);

/* ────────────────────────── 6. 收尾 ────────────────────────── */

await sqlite.close();
sqliteDb.close();
await pgBackend.close();
await admin.end();
if (!keep) {
  fs.rmSync(tmp, { recursive: true, force: true });
  await (async () => {
    const cleanup = new pg.Client({
      host: DEFAULT_PG_MIRROR.host,
      port: DEFAULT_PG_MIRROR.port,
      database: DEFAULT_PG_MIRROR.database,
      user: DEFAULT_PG_MIRROR.user,
      password,
    });
    await cleanup.connect();
    await cleanup.query(`drop schema if exists ${q(schema)} cascade`);
    await cleanup.end();
  })();
  log('[cleanup] 已删 /tmp 副本与测试 schema（--keep 可保留）');
} else {
  log(`[cleanup] 保留 ${tmp} 与 ${schema}`);
}

process.exit(diffs.length ? 1 : 0);
