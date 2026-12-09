/**
 * pg 事务保存点 + 同步壳 search_path（2026-12-03，t-mx7l849r-n95c）。
 *
 * 背景：pg 后端在 sleep 整理轮暴露两个写入失败——
 *   1. 实体写路径 withAsyncSavepoint 报 “SAVEPOINT can only be used in transaction blocks”：
 *      kysely-pg 的 exec() 走 pool.query，拿到事务外的另一条连接；
 *   2. split_item / merge_op 入队报 relation "pending_ops" does not exist：
 *      pg-worker 的连接没设 search_path，同步壳里的裸 SQL 找错 schema。
 *
 * 用例在独立 schema（memory_test_*）里跑：从 memory 主 schema 克隆表结构（不搬数据），
 * 建 3 条记忆走与 entity-worker 相同的「事务 + 逐条 savepoint」路径，再用同步壳调
 * enqueueSplitItem / recordInvalidOps。没有 pg 时跳过，不打红测试。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import test from 'node:test';
import { createKyselyPgBackend } from '../lib/store/kysely-pg.js';
import { createPgBackend } from '../lib/store/pg-backend.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from '../lib/store/pg-mirror.js';
import { withAsyncSavepoint, withAsyncTransaction } from '../lib/shared/tx.js';
import { insertMemoryEntity, upsertEntity } from '../lib/entity-gate.js';
import { enqueueSplitItem } from '../lib/split-queue.js';
import { recordInvalidOps } from '../lib/agents/merge.js';

const PASSWORD_FILE = path.join(os.homedir(), 'pg.env');
const password = fs.existsSync(PASSWORD_FILE) ? readPasswordFile(PASSWORD_FILE) : null;
const hasPg = Boolean(password);
const SCHEMA = `memory_test_tx_${process.pid}`;
const COLS = ['id', 'text', 'tags', 'source', 'ts', 'type', 'entities', 'validFrom', 'supersedes', 'updatedAt', 'status', 'reason', 'supersededBy', 'validTo', 'confidence', 'scope', 'extra', 'present', 'rowSeq'];

function memoryRow(id, rowSeq) {
  return {
    id, text: `${id} 验证实体写入`, tags: '[]', source: 'pgtest', ts: '2026-12-03T00:00:00.000Z',
    type: 'experience', entities: null, validFrom: '2026-12-03', supersedes: null,
    updatedAt: '2026-12-03T00:00:00.000Z', status: 'active', reason: null, supersededBy: null,
    validTo: null, confidence: 1, scope: 'unknown', extra: null, present: '', rowSeq,
  };
}

test('pg：事务内 savepoint 与同步壳 search_path（独立 schema）', { skip: !hasPg, timeout: 120000 }, async (t) => {
  const admin = new pg.Client({
    host: DEFAULT_PG_MIRROR.host,
    port: DEFAULT_PG_MIRROR.port,
    database: DEFAULT_PG_MIRROR.database,
    user: DEFAULT_PG_MIRROR.user,
    password,
  });
  const sync = createPgBackend({ schema: SCHEMA, timeoutMs: 10000 });
  const backend = createKyselyPgBackend({ schema: SCHEMA, password, dim: 1024 });
  try {
    await admin.connect();
    await admin.query(`DROP SCHEMA IF EXISTS "${SCHEMA}" CASCADE`);
    await admin.query(`CREATE SCHEMA "${SCHEMA}"`);
    // 表结构照主 schema 克隆：内存里的 pg 主库是本机唯一权威形状，不另写一份 DDL。
    const tables = await admin.query(
      "SELECT table_name FROM information_schema.tables WHERE table_schema = 'memory' AND table_type = 'BASE TABLE' ORDER BY table_name",
    );
    if (!tables.rows.length) {
      t.skip('pg 主 schema memory 不存在，跳过');
      return;
    }
    for (const row of tables.rows) {
      await admin.query(`CREATE TABLE "${SCHEMA}"."${row.table_name}" (LIKE "memory"."${row.table_name}" INCLUDING ALL)`);
    }

    await backend.connect();
    const ids = ['m_pgtest_tx_1', 'm_pgtest_tx_2', 'm_pgtest_tx_3'];
    for (const [i, id] of ids.entries()) await backend.memories.upsert(memoryRow(id, i + 1), COLS);

    // ① 实体写：entity-worker 的第一笔事务 = withAsyncTransaction + 每条一个 savepoint。
    await withAsyncTransaction(backend, async () => {
      for (const [i, id] of ids.entries()) {
        await withAsyncSavepoint(backend, 'entity_row', async () => {
          const ent = await upsertEntity(backend, {
            norm: `pgtest-entity-${i}`, display: `验证实体${i}`, etype: 'concept',
            attrs: {}, ts: memoryRow(id, i + 1).ts, now: Date.now(),
          });
          await insertMemoryEntity(backend, {
            memoryId: id, entityId: ent.id, ts: memoryRow(id, i + 1).ts, attrs: {}, origin: 'pgtest',
          });
        });
      }
    });
    const mountRows = await backend.entities.mountEntityIds(ids[0]);
    assert.equal(mountRows.length, 1, '第一条记忆应挂上 1 个实体');
    for (const [i] of ids.entries()) {
      const norm = `pgtest-entity-${i}`;
      const entId = await backend.entities.idByNorm(norm);
      assert.ok(entId, `实体 ${norm} 应已落库`);
      assert.equal(await backend.entities.mountCount(Number(entId)), 1, `实体 ${norm} mem_count 应为 1`);
    }

    // ② split_item / merge_op 入队：生产路径给的是 store.db()（同步壳），SQL 里表名不带 schema。
    const queued = await enqueueSplitItem(sync.connect(), {
      sourceId: 'm_pgtest_tx_1', text: '验证超长正文入队', ids: ['m_pgtest_tx_1'], batch: 'pgtest',
    });
    assert.ok(queued?.row, 'split_item 应成功入队');
    const written = recordInvalidOps(sync.connect(), [
      { op: 'update', ids: ['m_pgtest_tx_1'], reason: 'pgtest', quote: '验证', text: '验证正文' },
    ], { batchId: 'pgtest' });
    assert.equal(written.length, 1, 'merge_op 应成功入队');

    const counts = sync.connect().prepare(
      'SELECT "kind", count(*) AS n FROM pending_ops WHERE "kind" IN (?, ?) GROUP BY "kind" ORDER BY "kind"',
    ).all('split_item', 'merge_op');
    const byKind = Object.fromEntries(counts.map((row) => [String(row.kind), Number(row.n)]));
    assert.equal(byKind.split_item, 1, 'pending_ops 应有 1 条 split_item');
    assert.equal(byKind.merge_op, 1, 'pending_ops 应有 1 条 merge_op');
  } finally {
    backend.close();
    sync.close();
    try { await admin.query(`DROP SCHEMA IF EXISTS "${SCHEMA}" CASCADE`); } catch { /* schema 可能没建起来 */ }
    await admin.end();
  }
});
