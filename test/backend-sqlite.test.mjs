/**
 * database backend 契约回归（2026-12-02，t-mx5l0t0n-o5si）。
 *
 * 钉四件事：
 *   1) backendOf 对同一连接只返回一个后端，不会多开库；
 *   2) memories 仓储的 upsert / loadAll / rowSeq 与旧 upsertRow 口径一致；
 *   3) transaction 抛错整笔回滚；
 *   4) vec_items/vec_map 的读取走 vectorSearch，调用方不用碰 vec0 SQL。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { backendOf, createSqliteBackend } from '../lib/store/sqlite-backend.js';

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');

const DDL = `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);`;

function tmpDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-backend-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.exec(DDL);
  return { db, dbPath };
}

test('backendOf：同一连接返回同一个后端，裸连接也能用仓储', async () => {
  const { db } = tmpDb();
  const a = backendOf(db);
  const b = backendOf(db);
  assert.equal(a, b);
  assert.equal(a.kind, 'sqlite');
  assert.equal(a.tableExists('memories'), true);
  assert.equal(a.memories.count(), 0);
  db.close();
});

test('memories 仓储：upsert / loadAll / allocRowSeq 口径与旧路径一致', async () => {
  const { db } = tmpDb();
  const backend = backendOf(db);
  const columns = backend.memories.columns().filter((c) => c !== 'scope');
  const seq = backend.memories.allocRowSeq();
  backend.memories.upsert({
    id: 'm_1', text: '树莓派温度 45 度', tags: '[]', source: 'test', ts: '2026-12-02T00:00:00Z',
    type: 'world', entities: null, validFrom: null, supersedes: null, updatedAt: null, status: 'active',
    reason: null, supersededBy: null, validTo: null, confidence: null, extra: null,
    present: JSON.stringify(['id', 'text']), rowSeq: seq,
  }, columns);
  assert.equal(backend.memories.count(), 1);
  assert.equal(backend.memories.allocRowSeq(), seq + 1);
  assert.equal(backend.memories.loadAll(columns).length, 1);
  assert.equal(backend.memories.findById('m_1', columns).text, '树莓派温度 45 度');
  db.close();
});

test('transaction：fn 抛错整笔回滚', async () => {
  const { db } = tmpDb();
  const backend = backendOf(db);
  const columns = backend.memories.columns().filter((c) => c !== 'scope');
  const row = {
    id: 'm_tx', text: '回滚', tags: '[]', source: 'test', ts: null, type: 'world', entities: null,
    validFrom: null, supersedes: null, updatedAt: null, status: 'active', reason: null, supersededBy: null,
    validTo: null, confidence: null, extra: null, present: '[]', rowSeq: 1,
  };
  assert.throws(() => backend.transaction(() => {
    backend.memories.upsert(row, columns);
    throw new Error('boom');
  }), /boom/);
  assert.equal(backend.memories.count(), 0);
  db.close();
});

test('vectorSearch：vec0 的读取收在后端，allow 白名单仍然生效', async () => {
  const { db, dbPath } = tmpDb();
  db.loadExtension(VEC_SO);
  db.exec("INSERT INTO meta(key, value) VALUES ('dim', '4')");
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine)');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT)');
  db.close();

  const backend = createSqliteBackend({ dbPath, allowExtension: true });
  backend.vectors.insert('m_a', Float32Array.from([0.9, Math.sqrt(1 - 0.81), 0, 0]));
  backend.vectors.insert('m_b', Float32Array.from([0.2, Math.sqrt(1 - 0.04), 0, 0]));
  const hits = backend.vectorSearch(Float32Array.from([1, 0, 0, 0]), 5, { allow: ['m_a'] });
  assert.deepEqual(hits.map((h) => h.id), ['m_a']);
  backend.close();
});
