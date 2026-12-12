/**
 * memory 域仓储回归（2026-12-12，repository 层重构第二步，t-mxjq408c-svxf）。
 *
 * 钉四件事：
 *   1) memories 仓储的 upsert / 读回 / rowSeq 取号 / 状态 CAS 与旧实现一致；
 *   2) listFiltered / countFiltered 的「空串与 NULL 按 active」口径不变；
 *   3) memory_link 的边写入幂等、按来源删除、按 id 批量查边；
 *   4) 同一套 SQL 在 Kysely 异步后端（sqlite）也走通，不是只给同步壳用。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { backendOf } from '../lib/store/sqlite-backend.js';
import { createKyselySqliteBackend, nodeSqliteDriver } from '../lib/store/kysely-sqlite.js';

const DDL = `
CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, scope TEXT, extra TEXT, present TEXT,
  rowSeq INTEGER NOT NULL
);
CREATE TABLE memory_link (
  src TEXT NOT NULL, dst TEXT NOT NULL, rel TEXT NOT NULL,
  origin TEXT NOT NULL DEFAULT '', attr_key TEXT NOT NULL DEFAULT '',
  ts TEXT NOT NULL DEFAULT '', created_ts INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX uq_memory_link_edge ON memory_link(src, dst, rel);
`;

const COLS = [
  'id', 'text', 'tags', 'source', 'ts', 'type', 'entities', 'validFrom', 'supersedes', 'updatedAt',
  'status', 'reason', 'supersededBy', 'validTo', 'confidence', 'scope', 'extra', 'present', 'rowSeq',
];

function tmpDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-memory-repo-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(DDL);
  return { db, dbPath };
}

function memoryRow(id, rowSeq, input = {}) {
  return {
    id, text: `${id} 正文`, tags: '[]', source: input.source ?? 'test', ts: '2026-12-12T00:00:00.000Z',
    type: 'world', entities: null, validFrom: null, supersedes: null, updatedAt: null,
    status: input.status ?? null, reason: null, supersededBy: null, validTo: null,
    confidence: null, scope: input.scope ?? null, extra: null, present: '[]', rowSeq,
  };
}

test('同步 memories：upsert / 读回 / 取号 / CAS 状态', () => {
  const { db } = tmpDb();
  const backend = backendOf(db);
  const m = backend.memories;

  assert.equal(m.allocRowSeq(), 1);
  m.upsert(memoryRow('m_1', 1, { status: 'active' }), COLS);
  m.upsert(memoryRow('m_2', 2, { source: 'sleep:split:p1' }), COLS);

  assert.equal(m.count(), 2);
  assert.equal(m.countActive(), 2, 'NULL / 空串 status 都算 active');
  assert.equal(m.rowSeqOf('m_2'), 2);
  assert.equal(m.textById('m_1'), 'm_1 正文');
  assert.equal(m.findById('m_1', COLS).rowSeq, 1);
  assert.equal(m.rowsBySource('sleep:split:p1', COLS).length, 1);
  assert.equal(m.valueOf('m_1', 'text'), 'm_1 正文');
  assert.equal(m.valueOf('m_1', 'bad-column'), undefined, '非法列名不进 SQL');
  assert.throws(() => m.valueOf('m_1', 'no_such_column'), /no such column/);
  assert.equal(m.hasColumn('scope'), true);
  assert.deepEqual(m.columns().sort(), [...COLS].sort());

  // 重写同一条：整行覆盖，不新增
  m.upsert({ ...memoryRow('m_1', 1, { status: 'archived' }), text: '改过的正文' }, COLS);
  assert.equal(m.count(), 2);
  assert.equal(m.findById('m_1', COLS).text, '改过的正文');
  assert.equal(m.countActive(), 1);

  // CAS：expected 对才改
  assert.equal(m.setStatusIf('m_1', 'active', 'archived', 'r', '2026-12-12T01:00:00Z'), 0);
  assert.equal(m.setStatusIf('m_1', 'archived', 'merged', 'r', '2026-12-12T01:00:00Z'), 1);
  assert.equal(m.statusById('m_1'), 'merged');
  assert.equal(m.setStatus('m_1', 'active', '', '2026-12-12T02:00:00Z'), 1);

  assert.deepEqual(m.activeIdsOf(['m_1', 'm_2']), ['m_1', 'm_2']);

  db.close();
});

test('同步 memories：listFiltered / countFiltered 的空状态口径', () => {
  const { db } = tmpDb();
  const backend = backendOf(db);
  backend.memories.upsert(memoryRow('m_null', 1), COLS);
  backend.memories.upsert(memoryRow('m_empty', 2, { status: '' }), COLS);
  backend.memories.upsert(memoryRow('m_arch', 3, { status: 'archived' }), COLS);

  assert.equal(backend.memories.countFiltered({ status: 'active' }), 2, 'NULL 与空串都按 active 算');
  assert.equal(backend.memories.countFiltered({ status: 'archived' }), 1);
  assert.equal(backend.memories.countFiltered({}), 3);
  const active = backend.memories.listFiltered({ status: 'active', columns: ['id', 'status'] });
  assert.deepEqual(active.map((r) => r.id), ['m_null', 'm_empty']);
  const limited = backend.memories.listFiltered({ limit: 1, columns: ['id'] });
  assert.deepEqual(limited.map((r) => r.id), ['m_null']);

  db.close();
});

test('同步 memory_link：边幂等、按来源删除、批量查边', () => {
  const { db } = tmpDb();
  const backend = backendOf(db);
  backend.memories.upsert(memoryRow('m_a', 1, { status: 'active' }), COLS);
  const l = backend.links;

  assert.equal(l.hasTable(), true);
  assert.equal(l.targetActive('m_a'), true);
  assert.equal(l.targetActive('m_missing'), false);

  const edge = { src: 'm_new', dst: 'm_a', rel: 'supersedes', origin: 'queue' };
  assert.equal(l.insertEdge({ ...edge, attrKey: '', ts: 't1', createdTs: 1 }), 1);
  assert.equal(l.insertEdge({ ...edge, attrKey: '', ts: 't2', createdTs: 2 }), 0, '同一 (src,dst,rel) 只留一份');
  l.insertEdge({ src: 'm_new', dst: 'm_a', rel: 'derived_from', origin: 'observe', attrKey: '', ts: 't3', createdTs: 3 });
  l.insertEdge({ src: 'm_obs', dst: 'm_a', rel: 'derived_from', origin: 'observe', attrKey: '', ts: 't4', createdTs: 4 });

  assert.deepEqual(l.evidenceOf('m_obs'), ['m_a']);
  assert.deepEqual(l.touching(['m_new']).map((e) => `${e.src}>${e.dst}:${e.rel}`).sort(),
    ['m_new>m_a:derived_from', 'm_new>m_a:supersedes']);
  assert.deepEqual(l.edgesOf('m_new', 'supersedes'), [{ dst: 'm_a', origin: 'queue' }]);
  assert.deepEqual(l.observationsOf(['m_a'], 'derived_from').sort(), ['m_new', 'm_obs']);
  assert.equal(l.evidenceRows(['m_obs']).length, 1);

  // origin 空串 = 不限来源，两个来源的 supersedes 边都删
  l.insertEdge({ src: 'm_x', dst: 'm_a', rel: 'supersedes', origin: 'curate', attrKey: '', ts: 't5', createdTs: 5 });
  assert.equal(l.deleteMatching('m_new', 'm_a', 'supersedes', ''), 1);
  assert.equal(l.deleteMatching('m_x', 'm_a', 'supersedes', 'curate'), 1);
  assert.equal(l.deleteMatching('m_x', 'm_a', 'supersedes', 'other'), 0, '来源不符不删');
  assert.equal(l.move('m_obs', 'm_a', 'm_b', 'derived_from'), 1);
  assert.deepEqual(l.evidenceOf('m_obs'), ['m_b']);
  assert.equal(l.delete('m_obs', 'm_b', 'derived_from'), 1);
  assert.equal(l.deleteOf('m_new'), 1);
  assert.equal(l.evidenceOf('m_new').length, 0);

  db.close();
});

test('异步 memories / links：Kysely 端口走同一份 SQL', async () => {
  const { db, dbPath } = tmpDb();
  const backend = createKyselySqliteBackend({ dbPath, driver: nodeSqliteDriver(db) });
  try {
    assert.equal(await backend.memories.count(), 0);
    await backend.memories.upsert(memoryRow('m_asy', 1, { status: 'active' }), COLS);
    assert.equal(await backend.memories.findById('m_asy', COLS).then((r) => r.text), 'm_asy 正文');
    assert.equal(await backend.memories.rowSeqOf('m_asy'), 1);
    assert.equal(await backend.memories.setStatusIf('m_asy', 'active', 'archived', 'r', 'now'), 1);
    assert.equal(await backend.memories.statusById('m_asy'), 'archived');
    assert.equal(await backend.memories.countFiltered({}), 1);
    assert.equal((await backend.memories.listFiltered({ columns: ['id'] })).length, 1);

    assert.equal(await backend.links.insertEdge({
      src: 'm_asy', dst: 'm_old', rel: 'supersedes', origin: 'curate', attrKey: '', ts: 't', createdTs: 9,
    }), 1);
    assert.deepEqual(await backend.links.edgesOf('m_asy', 'supersedes'), [{ dst: 'm_old', origin: 'curate' }]);
    assert.deepEqual(await backend.links.touching(['m_old']), [{ src: 'm_asy', dst: 'm_old', rel: 'supersedes' }]);
    assert.equal(await backend.links.deleteMatching('m_asy', 'm_old', 'supersedes', ''), 1);
    assert.equal(await backend.links.targetActive('m_asy'), false, 'archived 不算 active');
  } finally {
    await backend.close();
    db.close();
  }
});
