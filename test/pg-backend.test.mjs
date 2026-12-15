/**
 * pg 后端真库用例（2026-12-03，t-mx6yige1-mj9f）。
 *
 * 前提：127.0.0.1:5433 / dsh / schema memory 已有镜像数据，密码在 ~/pg.env。
 * 没有 pg 或没有 sqlite 生产库时跳过（不打红测试）；所有写都用 m_pgtest_* 临时 id 并清理。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createPgBackend } from '../lib/store/pg-backend.js';
import { createSqliteBackend } from '../lib/store/sqlite-backend.js';
import { readPasswordFile } from '../lib/store/pg-mirror.js';

const MEMORY_DB = process.env.DSH_MEMORY_DB || path.join(os.homedir(), 'fatfish/memory/memory.db');
const PASSWORD_FILE = path.join(os.homedir(), 'pg.env');
const COLS = ['id', 'text', 'tags', 'source', 'ts', 'type', 'entities', 'validFrom', 'supersedes', 'updatedAt', 'status', 'reason', 'supersededBy', 'validTo', 'confidence', 'scope', 'extra', 'present', 'rowSeq'];

function pgReady() {
  if (!fs.existsSync(PASSWORD_FILE)) return false;
  try {
    const backend = createPgBackend({ timeoutMs: 5000 });
    backend.memories.count();
    backend.close();
    return true;
  } catch {
    return false;
  }
}

const hasPg = pgReady();

function pg() {
  return createPgBackend({ timeoutMs: 5000, dim: 1024 });
}

function baseRow(id, rowSeq, text = 'pg 后端测试') {
  return {
    id, text, tags: '["pgtest"]', source: 'pgtest', ts: new Date().toISOString(), type: 'experience',
    entities: null, validFrom: '2026-12-03', supersedes: null, updatedAt: new Date().toISOString(),
    status: 'active', reason: null, supersededBy: null, validTo: null, confidence: 1,
    scope: 'unknown', extra: null, present: '', rowSeq,
  };
}

test('pg：按 id 取一条（真库）', { skip: !hasPg }, async () => {
  const backend = pg();
  try {
    const first = backend.memories.loadAll(['id', 'rowSeq'])[0];
    const row = backend.memories.findById(String(first.id), COLS);
    assert.equal(String(row.id), String(first.id));
    assert.ok(String(row.text).length > 0);
    assert.equal(backend.memories.rowSeqOf(String(first.id)), Number(first.rowSeq));
  } finally {
    backend.close();
  }
});

test('pg：写一条新记忆再读回，向量可被 top5 命中，结束后清理', { skip: !hasPg }, async () => {
  const backend = pg();
  const id = `m_pgtest_${Date.now().toString(36)}_w`;
  let rowid;
  try {
    const seq = backend.memories.allocRowSeq();
    backend.memories.upsert(baseRow(id, seq), COLS);
    const back = backend.memories.findById(id, COLS);
    assert.equal(back.text, 'pg 后端测试');
    const vec = new Float32Array(1024);
    vec[0] = 1;
    rowid = backend.vectors.insert(id, vec);
    const hits = backend.vectorSearch(vec, 5);
    assert.ok(hits.some((h) => h.id === id), '新写入的向量应在 top5 里');
  } finally {
    backend.exec(`DELETE FROM memory.memories WHERE id = '${id}'`);
    backend.exec(`DELETE FROM memory.vec_map WHERE id = '${id}'`);
    backend.exec(`DELETE FROM memory.vec_items WHERE rowid = ${rowid}`);
    backend.close();
  }
});

// 已知差异（2026-12-03）：insert 后立刻 vectorSearch 时 pg 镜像尚未同步到新行，
// 与 sqlite 侧多一条是数据新鲜度差异；本票只标注，不动 pg 镜像。
test('pg：vectorSearch top5 与 sqlite 侧 id 集合与顺序一致', { skip: !hasPg || !fs.existsSync(MEMORY_DB) }, async (t) => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'pg-backend-case-'));
  const copy = path.join(tmp, 'memory.db');
  for (const suf of ['', '-wal', '-shm']) if (fs.existsSync(MEMORY_DB + suf)) fs.copyFileSync(MEMORY_DB + suf, copy + suf);
  const sqlite = createSqliteBackend({ dbPath: copy, allowExtension: true, dim: 1024 });
  const backend = pg();
  try {
    // sqlite 已退成回退副本时可能只剩 memories，没有 vec_items/vec_map；这种环境没得比，按前提跳过。
    if (!sqlite.tableExists('vec_items')) {
      t.skip('sqlite 副本没有 vec_items，跳过向量对照');
      return;
    }
    const sample = backend.memories.loadAll(['id'])[0];
    const vec = sqlite.vectors.viewAll().get(String(sample.id));
    const pgIds = backend.vectorSearch(vec, 5).map((h) => h.id);
    const sqIds = sqlite.vectorSearch(vec, 5).map((h) => h.id);
    assert.deepEqual(pgIds, sqIds);
  } finally {
    sqlite.close();
    backend.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test('pg：事务中途抛错回滚干净', { skip: !hasPg }, async () => {
  const backend = pg();
  const id = `m_pgtest_${Date.now().toString(36)}_tx`;
  try {
    assert.throws(() => backend.transaction(() => {
      backend.memories.upsert(baseRow(id, backend.memories.allocRowSeq(), 'rollback'), COLS);
      assert.ok(backend.memories.findById(id, ['id']));
      throw new Error('故意失败');
    }), /故意失败/);
    assert.equal(backend.memories.findById(id, ['id']), undefined);
  } finally {
    backend.exec(`DELETE FROM memory.memories WHERE id = '${id}'`);
    backend.close();
  }
});

test('pg：同步壳 queues 守卫与表存在性同口径（真库）', { skip: !hasPg }, async () => {
  const backend = pg();
  try {
    // 守卫不许再恒 false：口径必须跟 kysely-pg / pg-queues 一样按表判。
    assert.equal(
      backend.queues.hasCurateTables(),
      backend.tableExists('curate_queue') && backend.tableExists('curate_run'),
    );
    assert.equal(
      backend.queues.hasIngestTables(),
      backend.tableExists('ingest_files') && backend.tableExists('pending_ops'),
    );
    // 生产 schema 已建 curate 表时必须判真（entity-queue 不挂的根因）
    if (backend.tableExists('curate_queue') && backend.tableExists('curate_run')) {
      assert.equal(backend.queues.hasCurateTables(), true);
    }
  } finally {
    backend.close();
  }
});

test('pg：readTransaction 能读且不吞错', { skip: !hasPg }, async () => {
  const backend = pg();
  try {
    const count = backend.readTransaction(() => backend.memories.count());
    assert.ok(count > 0);
  } finally {
    backend.close();
  }
});
