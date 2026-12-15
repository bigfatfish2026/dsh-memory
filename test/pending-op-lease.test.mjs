/**
 * pending_ops 租约续租回归（2026-12-15）。
 *
 * 钉两件事：
 *   1) 同一 dedupe_key 重规划入队（ON CONFLICT）时，running 行的 updated_ts 是租约起点，
 *      不能被刷成 now；否则进程崩掉后长期挂在 running，reap 永远捞不到。
 *   2) 按原租约起点超时的 running 行，reap 照常回收为 pending（attempts+1，lease_expired）。
 *
 * sqlite 走 Kysely 异步后端；pg 在独立 schema 里克隆 pending_ops / ingest_files 跑，不碰生产库。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applySchema } from '../scripts/apply-pipeline-schema.mjs';
import { createKyselySqliteBackend, nodeSqliteDriver } from '../lib/store/kysely-sqlite.js';
import { createKyselyPgBackend } from '../lib/store/kysely-pg.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from '../lib/store/pg-mirror.js';
import { enqueue, claimChannelOps, reapChannelOps } from '../lib/ingest-index.js';

const MEMORY_DDL = `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);`;

const PASSWORD_FILE = path.join(os.homedir(), 'pg.env');
const password = fs.existsSync(PASSWORD_FILE) ? readPasswordFile(PASSWORD_FILE) : null;
const hasPg = Boolean(password);

async function assertLeaseNotRenewed(backend) {
  const key = `fp-lease-${Date.now().toString(36)}`;
  await enqueue(backend, 'merge_batch', key, { batch: key }, { now: 1000 });
  const [op] = await claimChannelOps(backend, 'curate', 1, { kinds: ['merge_batch'], now: 2000, leaseMs: 1000 });
  assert.ok(op, '应先领到刚入队的 merge_batch');
  assert.equal(op.attempts, 0);

  // 重规划同一 dedupe_key：payload 刷新，但 running 行的 updated_ts 保持领取时刻
  await enqueue(backend, 'merge_batch', key, { batch: key, refreshed: true }, { now: 500000 });
  const mid = await backend.queues.pendingOpByKindKey('merge_batch', key);
  assert.equal(mid.status, 'running');
  assert.equal(Number(mid.updated_ts), 2000, 'ON CONFLICT 不许给 running 行续租');
  assert.match(String(mid.payload_json), /refreshed/);

  // 按原租约 2000 + 1000ms 判过期；若被续租到 500000，这里的 reap 会捞不到
  assert.equal(await reapChannelOps(backend, { now: 2000 + 60000, leaseMs: 1000, channel: 'curate' }), 1);
  const row = await backend.queues.pendingOpByKindKey('merge_batch', key);
  assert.equal(row.status, 'pending');
  assert.equal(Number(row.attempts), 1);
  assert.equal(row.last_error, 'lease_expired');
}

test('sqlite(Kysely)：ON CONFLICT 不续租 running 行，超租约仍被 reap 回收', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-lease-sqlite-'));
  const dbPath = path.join(dir, 'memory.db');
  const db0 = new DatabaseSync(dbPath);
  db0.exec(MEMORY_DDL);
  db0.close();
  applySchema(dbPath, { logger: () => {} });
  const db = new DatabaseSync(dbPath);
  const backend = createKyselySqliteBackend({ dbPath, driver: nodeSqliteDriver(db) });
  try {
    await backend.connect();
    await assertLeaseNotRenewed(backend);
  } finally {
    await backend.close();
    db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('pg(Kysely)：ON CONFLICT 不续租 running 行，超租约仍被 reap 回收（独立 schema）', { skip: !hasPg, timeout: 60000 }, async (t) => {
  const schema = `memory_test_lease_${process.pid}_${Date.now().toString(36)}`;
  const admin = new pg.Client({
    host: DEFAULT_PG_MIRROR.host,
    port: DEFAULT_PG_MIRROR.port,
    database: DEFAULT_PG_MIRROR.database,
    user: DEFAULT_PG_MIRROR.user,
    password,
  });
  const backend = createKyselyPgBackend({ schema, password, dim: 1024 });
  try {
    await admin.connect();
    await admin.query(`CREATE SCHEMA "${schema}"`);
    const tables = await admin.query(
      "SELECT table_name FROM information_schema.tables WHERE table_schema = 'memory' AND table_type = 'BASE TABLE' AND table_name IN ('pending_ops','ingest_files')",
    );
    if (tables.rows.length < 2) {
      t.skip('pg 主 schema memory 缺 pending_ops/ingest_files，跳过');
      return;
    }
    for (const row of tables.rows) {
      await admin.query(`CREATE TABLE "${schema}"."${row.table_name}" (LIKE "memory"."${row.table_name}" INCLUDING ALL)`);
    }
    await backend.connect();
    await assertLeaseNotRenewed(backend);
  } finally {
    await backend.close();
    try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } catch { /* schema 可能没建起来 */ }
    await admin.end().catch(() => {});
  }
});
