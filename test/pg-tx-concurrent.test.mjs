/**
 * pg 并发事务隔离 + 嵌套 savepoint（2026-12-03，t-mx7n4h6g-qhpf）。
 *
 * 背景：实体队列并发 5 路领批，kysely-pg 原来用一个模块级 activeClient 记「当前事务连接」，
 * 并发批互相顶掉：A 的 SAVEPOINT 发到 B 的 trx 上，B 先 RELEASE 掉，
 * A 再 RELEASE 就报 savepoint "entity_row" does not exist；某条语句失败后 trxB 留在
 * aborted，后续写全报 current transaction is aborted，外层提交变成
 * “Transaction was rolled back instead of committed”（2026-12-03 14:06 领 14 落 4 失败 27）。
 *
 * 用例在独立 schema（memory_test_tx_conc_*）里跑，克隆 memory 主 schema 的表结构：
 *   ① 4 路并发、每路一笔事务、每步一个 savepoint，4 批在每一步对齐后再继续；
 *      20 条里第 7 条故意抛错，确认它只回滚自己、同事务后续条目照样落库，19 条全在；
 *   ② 事务里再开 transaction：内层失败只回滚保存点，外层前面写的行还在、后面还能继续写。
 * 没有 pg 时跳过，不打红测试。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import test from 'node:test';
import { createKyselyPgBackend } from '../lib/store/kysely-pg.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from '../lib/store/pg-mirror.js';
import { withAsyncSavepoint, withAsyncTransaction } from '../lib/shared/tx.js';
import { insertMemoryEntity, upsertEntity } from '../lib/entity-gate.js';

const PASSWORD_FILE = path.join(os.homedir(), 'pg.env');
const password = fs.existsSync(PASSWORD_FILE) ? readPasswordFile(PASSWORD_FILE) : null;
const hasPg = Boolean(password);
const SCHEMA = `memory_test_tx_conc_${process.pid}`;
const COLS = ['id', 'text', 'tags', 'source', 'ts', 'type', 'entities', 'validFrom', 'supersedes', 'updatedAt', 'status', 'reason', 'supersededBy', 'validTo', 'confidence', 'scope', 'extra', 'present', 'rowSeq'];

function memoryRow(id, rowSeq) {
  return {
    id, text: `${id} 并发事务验证`, tags: '[]', source: 'pgtest', ts: '2026-12-03T00:00:00.000Z',
    type: 'experience', entities: null, validFrom: '2026-12-03', supersedes: null,
    updatedAt: '2026-12-03T00:00:00.000Z', status: 'active', reason: null, supersededBy: null,
    validTo: null, confidence: 1, scope: 'unknown', extra: null, present: '', rowSeq,
  };
}

/** 等 n 方都到齐再一起往下走：把并发事务的重叠窗口固定住。 */
function barrierOf(n) {
  let arrived = 0;
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  return async () => {
    arrived += 1;
    if (arrived === n) release();
    await gate;
  };
}

test('pg：并发事务各占各的连接，savepoint 不串台（独立 schema）', { skip: !hasPg, timeout: 180000 }, async (t) => {
  const admin = new pg.Client({
    host: DEFAULT_PG_MIRROR.host,
    port: DEFAULT_PG_MIRROR.port,
    database: DEFAULT_PG_MIRROR.database,
    user: DEFAULT_PG_MIRROR.user,
    password,
  });
  const backend = createKyselyPgBackend({ schema: SCHEMA, password, dim: 1024 });
  const ITEMS = 20;
  const WORKERS = 4;
  const STEPS = ITEMS / WORKERS;
  const ids = Array.from({ length: ITEMS }, (_, i) => `m_pgtest_conc_${i}`);
  try {
    await admin.connect();
    await admin.query(`DROP SCHEMA IF EXISTS "${SCHEMA}" CASCADE`);
    await admin.query(`CREATE SCHEMA "${SCHEMA}"`);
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
    for (const [i, id] of ids.entries()) await backend.memories.upsert(memoryRow(id, i + 1), COLS);

    // ① 4 路并发：4 笔事务同时开着（进事务后对齐一次），每步一个 savepoint；
    // 老代码的全局 activeClient 会在这 4 笔之间串台。
    const startGate = barrierOf(WORKERS);
    const landed = [];
    const failed = [];
    const unexpected = [];
    await Promise.all(Array.from({ length: WORKERS }, (_, w) => withAsyncTransaction(backend, async () => {
      await startGate();
      for (let k = 0; k < STEPS; k += 1) {
        const i = w * STEPS + k;
        const id = ids[i];
        try {
          await withAsyncSavepoint(backend, `entity_row_${i}`, async () => {
            const ent = await upsertEntity(backend, {
              norm: `pgtest-conc-${i}`, display: `并发实体${i}`, etype: 'concept',
              attrs: {}, ts: memoryRow(id, i + 1).ts, now: Date.now(),
            });
            await insertMemoryEntity(backend, {
              memoryId: id, entityId: ent.id, ts: memoryRow(id, i + 1).ts, attrs: {}, origin: 'pgtest',
            });
            // 第 7 条模拟脏数据：这里抛错，只许回滚它自己的 savepoint。
            if (i === 7) throw new Error('dirty row (intentional)');
          });
          landed.push(id);
        } catch (error) {
          const message = String((error && error.message) || error);
          if (i === 7) failed.push({ id, message });
          else unexpected.push({ id, message });
        }
      }
    })));

    assert.equal(failed.length, 1, `只许第 7 条按预期失败，实际失败 ${JSON.stringify(failed)}`);
    assert.match(failed[0].message, /dirty row \(intentional\)/, `第 7 条的失败原因应是故意抛的脏数据：${failed[0].message}`);
    assert.deepEqual(unexpected, [], `除第 7 条外不许有失败（串台会在这里冒出 aborted / savepoint 不存在）`);
    assert.equal(landed.length, ITEMS - 1, `应落 ${ITEMS - 1} 条，实测 ${landed.length}`);
    t.diagnostic(`并发实体写 ${ITEMS} 条（${WORKERS} 路并发）：落 ${landed.length}，预期失败 ${failed.length}，意外失败 ${unexpected.length}`);

    for (let i = 0; i < ITEMS; i += 1) {
      const id = ids[i];
      const mounts = await backend.entities.mountEntityIds(id);
      if (i === 7) {
        assert.equal(mounts.length, 0, '第 7 条整条回滚，不该挂实体');
        assert.equal(await backend.entities.idByNorm(`pgtest-conc-${i}`), null, '第 7 条的实体也应回滚');
        continue;
      }
      assert.equal(mounts.length, 1, `第 ${i} 条应挂 1 个实体（第 7 条失败后同事务仍要继续写）`);
      const entId = await backend.entities.idByNorm(`pgtest-conc-${i}`);
      assert.ok(entId, `第 ${i} 条的实体应已落库`);
      assert.equal(await backend.entities.mountCount(Number(entId)), 1, `实体 pgtest-conc-${i} mem_count 应为 1`);
    }

    // ② 嵌套 transaction：内层走 SAVEPOINT，失败只回滚内层，外层前后两行都在。
    const outerIds = ['m_pgtest_nested_1', 'm_pgtest_nested_2', 'm_pgtest_nested_3'];
    let innerError = '';
    await withAsyncTransaction(backend, async () => {
      await backend.memories.upsert(memoryRow(outerIds[0], 101), COLS);
      await withAsyncTransaction(backend, async () => {
        await backend.memories.upsert(memoryRow(outerIds[1], 102), COLS);
        throw new Error('nested fail (intentional)');
      }).catch((error) => { innerError = String((error && error.message) || error); });
      await backend.memories.upsert(memoryRow(outerIds[2], 103), COLS);
    });
    assert.match(innerError, /nested fail \(intentional\)/, '内层错误应原样抛回');
    const nested = await backend.memories.findByIds(outerIds, ['id']);
    assert.deepEqual(nested.map((r) => String(r.id)).sort(), [outerIds[0], outerIds[2]].sort(), '内层回滚只撤内层那一行');
  } finally {
    backend.close();
    try { await admin.query(`DROP SCHEMA IF EXISTS "${SCHEMA}" CASCADE`); } catch { /* schema 可能没建起来 */ }
    await admin.end();
  }
});
