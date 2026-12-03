/**
 * S4 记忆来源 scope：写入落列 / 会话判据 / 合并与拆分继承 / 老库无列容错。
 *
 * 全程离线：tmpdir 建最小库，embedding 用假函数。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createStore, registerStoreTools } from '../lib/store.js';
import { scopeOfSession, scopeKindOf, inheritScope, sessionIdOf } from '../lib/shared/scope.js';

/** 异步初始化：构造返回后等 ready()，测试里的同步读才有数据。 */
async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');

const MEMORY_DDL = (scope) => `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, ${scope ? 'scope TEXT NOT NULL DEFAULT \'unknown\', ' : ''}extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);`;

const ENTITY_DDL = `
CREATE TABLE entities (
  id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', attrs TEXT NOT NULL DEFAULT '{}',
  first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE memory_entity (
  memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  ts TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active',
  attrs TEXT NOT NULL DEFAULT '{}', version INTEGER NOT NULL DEFAULT 0,
  prev_memory_id TEXT NOT NULL DEFAULT '', PRIMARY KEY (memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE entity_surface (
  surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL,
  source TEXT NOT NULL, count INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL DEFAULT '',
  last_seen TEXT NOT NULL DEFAULT '', flag TEXT NOT NULL DEFAULT '', UNIQUE(norm, surface)) WITHOUT ROWID;
CREATE TABLE entity_issue (
  memory_id TEXT NOT NULL DEFAULT '', entity_norm TEXT NOT NULL, raw_name TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
  PRIMARY KEY (memory_id, entity_norm, reason)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
INSERT INTO meta(key, value) VALUES ('dim', '4');
`;

async function makeStore({ withScope = true } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-memscope-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(MEMORY_DDL(withScope));
  db.exec(ENTITY_DDL);
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  db.close();
  const cfg = {
    storePath: dir,
    storeLogFile: path.join(dir, 'store.log'),
    apiUrl: 'http://127.0.0.1:1',
    timeoutMs: 50,
    splitMaxChars: 200000,
    embed: async (texts) => texts.map(() => [1, 0, 0, 0]),
    logger: { info() {}, warn() {} },
    pipeline: { writeGate: false },
    entityQueue: { enqueue: false },
  };
  return { store: await readyStore(cfg), cfg, dir, dbPath };
}

function readScope(dbPath, id) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    return db.prepare('SELECT scope FROM memories WHERE id=?').get(id)?.scope ?? null;
  } finally {
    db.close();
  }
}

test('写入落 scope：meta.scope 原样进 memories.scope', async () => {
  const { store, dbPath } = await makeStore();
  const rec = await store.save('2026-11-28 群里说的一句话', [], 'agent', { type: 'world', scope: 'g:BD816D36C5D621AB29FFB148BC33A175' });
  assert.ok(!rec.discarded);
  assert.equal(readScope(dbPath, rec.id), 'g:BD816D36C5D621AB29FFB148BC33A175');
  assert.equal(store.metas().find((m) => m.id === rec.id).scope, 'g:BD816D36C5D621AB29FFB148BC33A175');
});

test('没给 scope 时落 unknown，不留空', async () => {
  const { store, dbPath } = await makeStore();
  const rec = await store.save('2026-11-28 后台轮写的一条', [], 'sleep');
  assert.equal(readScope(dbPath, rec.id), 'unknown');
});

test('合并继承：源条 scope 一致就跟着，不一致落 unknown', async () => {
  const { store, dbPath } = await makeStore();
  const a = await store.save('2026-11-28 团里第一句', [], 'agent', { type: 'world', scope: 'c:sky-post' });
  const b = await store.save('2026-11-28 团里第二句', [], 'agent', { type: 'world', scope: 'c:sky-post' });
  const merged = await store.merge([a.id, b.id], '2026-11-28 团里两句合成一句', [], { type: 'world' });
  assert.ok(!merged.discarded);
  assert.equal(readScope(dbPath, merged.id), 'c:sky-post');

  const c = await store.save('2026-11-28 群里一句', [], 'agent', { type: 'world', scope: 'g:GROUPA' });
  const d = await store.save('2026-11-28 本机一句', [], 'agent', { type: 'world', scope: 's:session-1' });
  const mixed = await store.merge([c.id, d.id], '2026-11-28 跨场合合成一句', [], { type: 'world' });
  assert.equal(readScope(dbPath, mixed.id), 'unknown', '来源不一致不猜');
});

test('老库没有 scope 列：写入照常成功，不因为缺列失败', async () => {
  const { store, dbPath } = await makeStore({ withScope: false });
  const rec = await store.save('2026-11-28 老库写一条', [], 'agent', { type: 'world', scope: 'g:GROUPA' });
  assert.ok(!rec.discarded);
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const row = db.prepare('SELECT text FROM memories WHERE id=?').get(rec.id);
    assert.ok(row, '记忆照样落库');
  } finally {
    db.close();
  }
  assert.equal(store.metas().length, 1, '读侧也照常');
});

test('会话判据：群 / 私聊 / 本机会话 / 无会话', async () => {
  const prefs = {
    get(name) {
      if (name !== 'qqbot/prefs') return undefined;
      return {
        payload: () => ({
          sessionIds: {
            'qqbot:1905918172:group:BD816D36C5D621AB29FFB148BC33A175': 'session-ef6a8de0',
            'qqbot:1905918172:c2c:64532D871A10E466D163FD001524AD83': 'session-6b203898',
          },
        }),
      };
    },
  };
  assert.equal(scopeOfSession(prefs, 'session-ef6a8de0').scope, 'g:BD816D36C5D621AB29FFB148BC33A175');
  assert.equal(scopeOfSession(prefs, 'session-ef6a8de0').kind, 'group');
  assert.equal(scopeOfSession(prefs, 'session-6b203898').scope, 'c2c:64532D871A10E466D163FD001524AD83');
  assert.equal(scopeOfSession(prefs, 'session-unknown').scope, 's:session-unknown', '查不到会话头按会话级兜底');
  assert.equal(scopeOfSession(prefs, '').scope, 'unknown', '没有会话就 unknown，不瞎填');
  assert.equal(sessionIdOf(null, { agent: { session: { id: 'session-x' } } }), 'session-x');
  assert.deepEqual(scopeKindOf('c:sky-post'), { kind: 'camp', value: 'sky-post' });
  assert.deepEqual(scopeKindOf('g:ABC'), { kind: 'group', value: 'ABC' });
  assert.equal(inheritScope(['c:a', 'c:a', 'unknown']), 'c:a');
  assert.equal(inheritScope(['c:a', 'g:b']), 'unknown');
});

test('memory_save 工具：按 qqbot/prefs 的会话来源填 scope', async () => {
  const { store, cfg, dbPath } = await makeStore();
  const tools = [];
  const ctx = {
    tools: { register: (t) => tools.push(t) },
    logger: { info() {}, warn() {} },
    get(name) {
      if (name !== 'qqbot/prefs') return undefined;
      return {
        payload: () => ({
          sessionIds: { 'qqbot:1905918172:group:BD816D36C5D621AB29FFB148BC33A175': 'session-ef6a8de0' },
        }),
      };
    },
  };
  registerStoreTools(ctx, store, cfg);
  const tool = tools.find((t) => t.name === 'memory_save');
  const out = await tool.execute(
    { text: '2026-11-28 群里说要早点睡' },
    { agent: { session: { id: 'session-ef6a8de0' } } },
  );
  assert.ok(out.saved);
  assert.equal(readScope(dbPath, out.id), 'g:BD816D36C5D621AB29FFB148BC33A175');
});
