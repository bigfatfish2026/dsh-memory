/**
 * 只读公共接口 createMemoryReader（2026-12-10，t-mxhgfx00-6i60 批次 3a）。
 *
 * 钉三件事：
 *   1) 显式给了非默认库路径（--db 副本）→ 照旧读 sqlite，不被 pg 抢走；
 *   2) sqlite 副本文件不在 → 照旧 ENOENT（错误码不变，调用方 catch 得到）；
 *   3) 后端 pg 时走适配器，不再拿 memory.db 做 existsSync 判据（以前恒 ENOENT）。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createMemoryReader, MemoryReaderError } from '../lib/public.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from '../lib/store/pg-mirror.js';

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');
const MEMORY_DDL = `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);`;

/** 造一份最小 sqlite 副本（一条 active 记忆 + 空向量表）。 */
function sqliteCopy() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-reader-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(MEMORY_DDL);
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  db.prepare(`INSERT INTO memories
      (id, text, tags, source, ts, type, entities, validFrom, supersedes, updatedAt, status, reason,
       supersededBy, validTo, confidence, extra, present, rowSeq)
      VALUES (?, ?, '[]', 'test', '2026-12-10', 'world', '[]', '2026-12-10', '[]', '2026-12-10',
              'active', '', '', '', 0.9, '{}', '1', 1)`).run('m_reader_test', '只读接口的测试记忆');
  db.close();
  return { dir, dbPath };
}

const pgSkip = readPasswordFile(DEFAULT_PG_MIRROR.passwordFile) === null
  ? `连不上 pg：${DEFAULT_PG_MIRROR.passwordFile} 没有 POSTGRES_PASSWORD`
  : false;

test('显式副本路径照旧读 sqlite（auto 不被 pg 抢走）', () => {
  const { dbPath } = sqliteCopy();
  const reader = createMemoryReader({ dbPath });
  assert.equal(reader.dbPath, path.resolve(dbPath));
  assert.equal(reader.count(), 1);
  assert.equal(reader.get('m_reader_test').text, '只读接口的测试记忆');
  reader.close();
});

test('显式 sqlite 但库文件不在：照旧抛 ENOENT', () => {
  const missing = path.join(os.tmpdir(), `dsh-reader-missing-${process.pid}`, 'memory.db');
  const reader = createMemoryReader({ dbPath: missing, backend: 'sqlite' });
  assert.throws(
    () => reader.count(),
    (error) => error instanceof MemoryReaderError && error.code === 'ENOENT',
  );
  reader.close();
});

test('pg 后端：走适配器，能返回条数（不再恒 ENOENT）', { skip: pgSkip }, () => {
  const reader = createMemoryReader({ backend: 'pg' });
  const n = reader.count();
  assert.match(reader.dbPath, /^pg:\/\//);
  assert.ok(Number.isFinite(n) && n >= 0, `pg 条数应该是数字，实际 ${n}`);
  const rows = reader.list({ limit: 1 });
  assert.ok(Array.isArray(rows) && rows.length <= 1);
  reader.close();
});
