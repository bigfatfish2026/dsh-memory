/**
 * S4-2：抽取出来的 person 先过 resolve(name, scope) 再落 memory_entity。
 *
 * 跑真队列路径（enqueue → runEntityQueueOnce → consumeEntityBatch），假 llm 只回 items：
 *   1) 已有的人：按 memories.scope 解析到正确实体（不是只按名字猜）；
 *   2) 证据链：memory_entity.attrs 里留 resolve / resolve_confidence / resolve_scope；
 *   3) 库里没有的 person：不建实体，走 entity_issue + 待审名字行；
 *   4) 非 person：照旧 upsertEntity，行为不变。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createStore } from '../lib/store.js';
import { applyCurateSchema } from '../scripts/apply-curate-schema.mjs';
import { enqueueEntityExtract } from '../lib/entity-queue.js';
import { runEntityQueueOnce } from '../lib/entity-worker.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';

/** 异步初始化：构造返回后等 ready()，测试里的同步读才有数据。 */
async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');

const DDL = (scope) => `
CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, ${scope ? "scope TEXT NOT NULL DEFAULT 'unknown', " : ''}extra TEXT, present TEXT, rowSeq INTEGER NOT NULL);
CREATE TABLE entities (
  id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', attrs TEXT NOT NULL DEFAULT '{}',
  first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE memory_entity (
  memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  ts TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active', attrs TEXT NOT NULL DEFAULT '{}',
  version INTEGER NOT NULL DEFAULT 0, prev_memory_id TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE entity_surface (
  surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL, source TEXT NOT NULL,
  count INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  flag TEXT NOT NULL DEFAULT '', UNIQUE(norm, surface)) WITHOUT ROWID;
CREATE TABLE entity_issue (
  memory_id TEXT NOT NULL DEFAULT '', entity_norm TEXT NOT NULL, raw_name TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
  PRIMARY KEY (memory_id, entity_norm, reason)) WITHOUT ROWID;
CREATE TABLE person_identifiers (
  id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, namespace TEXT NOT NULL, scope TEXT NOT NULL DEFAULT '',
  key TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 1.0,
  valid_from TEXT NOT NULL DEFAULT '', valid_to TEXT NOT NULL DEFAULT '', UNIQUE(namespace, scope, key));
CREATE TABLE person_names (
  id INTEGER PRIMARY KEY, entity_id INTEGER REFERENCES entities(id), scope TEXT NOT NULL, norm TEXT NOT NULL,
  display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 0.5, first_seen TEXT, last_seen TEXT);
CREATE TABLE person_plays (
  id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL, role_norm TEXT NOT NULL,
  role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
INSERT INTO meta(key, value) VALUES ('dim', '4'), ('person_schema_version', '1');
`;

const norm = (s) => normalizeEntity(String(s)).norm;

async function makeStore() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-entity-person-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(DDL(true));
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  const ent = db.prepare('INSERT INTO entities(id, norm, display, etype) VALUES (?, ?, ?, ?)');
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person');
  ent.run(141, norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'person');
  const name = db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (?, ?, ?, ?, ?, '', ?)`,
  );
  name.run(99, 'global', norm('鱼鱼'), '鱼鱼', 'nickname', 0.9);
  name.run(141, 'c:sky-post', norm('鱼鱼'), '鱼鱼', 'speaker', 0.8);
  db.close();
  applyCurateSchema(dbPath, { logger: { info() {}, warn() {} } });

  const cfg = {
    storePath: dir,
    storeLogFile: path.join(dir, 'store.log'),
    apiUrl: 'http://127.0.0.1:1',
    timeoutMs: 50,
    splitMaxChars: 200000,
    embed: async (texts) => texts.map(() => [1, 0, 0, 0]),
    logger: { info() {}, warn() {} },
    pipeline: { writeGate: false },
    entityQueue: {
      enqueue: true, batch: 8, leaseMs: 180000, genericDf: 0.05, genericDfMin: 20,
      coarseMaxWords: 4000, coarseBudgetMs: 3, logFile: path.join(dir, 'entity.log'),
    },
  };
  return { store: await readyStore(cfg), cfg, dir, dbPath };
}

function fakeLlm(reply, seen = []) {
  return {
    calls: seen,
    stream: (opts) => {
      seen.push(JSON.parse(opts.messages[0].content[0].text));
      return (async function* fake() {
        yield { type: 'text-delta', text: JSON.stringify(reply) };
      })();
    },
  };
}

function q(dbPath, sql, ...params) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    return db.prepare(sql).all(...params);
  } finally {
    db.close();
  }
}

test('person 抽取先 resolve：c:sky-post 的「鱼鱼」挂 Jellyfish，证据链进 attrs', async () => {
  const { store, cfg, dbPath } = await makeStore();
  const mem = await store.save('2026-11-28 鱼鱼在天空邮局里跑了詹妮', ['trpg'], 'agent', { type: 'world', scope: 'c:sky-post' });
  await store.flushEntityQueue();
  await runEntityQueueOnce({
    store, cfg, log: () => {},
    llm: fakeLlm({ items: [{ i: 1, name: '鱼鱼', etype: 'person' }], links: [] }),
  });

  // 粗实体（rule）与 agent 抽取是两条独立路径：这里只认 agent 落的那一行
  const mounts = q(dbPath, 'SELECT entity_id, attrs FROM memory_entity WHERE memory_id=?', mem.id);
  const agentMount = mounts.find((r) => JSON.parse(r.attrs).resolve);
  assert.ok(agentMount, 'person 挂载要带解析证据');
  assert.equal(Number(agentMount.entity_id), 141, '按 scope 落到 Jellyfish，不是 global 女仆');
  const attrs = JSON.parse(agentMount.attrs);
  assert.equal(attrs.resolve, 'hit_name');
  assert.equal(attrs.resolve_scope, 'c:sky-post');
  assert.ok(Number(attrs.resolve_confidence) > 0);
});

test('库里没有的 person：不建实体，entity_issue + 待审名字行', async () => {
  const { store, cfg, dbPath } = await makeStore();
  const mem = await store.save('2026-11-28 阿猫说周末一起吃饭', ['日常'], 'agent', { type: 'world', scope: 'g:GROUPA' });
  await store.flushEntityQueue();
  await runEntityQueueOnce({
    store, cfg, log: () => {},
    llm: fakeLlm({ items: [{ i: 1, name: '阿猫', etype: 'person' }], links: [] }),
  });

  assert.equal(q(dbPath, 'SELECT id FROM entities WHERE norm=?', norm('阿猫')).length, 0, '不硬建人');
  assert.equal(q(dbPath, 'SELECT entity_id FROM memory_entity WHERE memory_id=?', mem.id).length, 0, '不硬塞挂载');
  const issues = q(dbPath, 'SELECT reason FROM entity_issue WHERE memory_id=?', mem.id);
  assert.deepEqual(issues.map((r) => String(r.reason)), ['person_unresolved']);
  const pending = q(dbPath, "SELECT scope FROM person_names WHERE norm=? AND entity_id IS NULL", norm('阿猫'));
  assert.equal(pending.length, 1, '待审名字行落 scope，等人工/夜间');
  assert.equal(String(pending[0].scope), 'g:GROUPA');
});

test('非 person 不受影响：device 照旧 upsertEntity 并挂载', async () => {
  const { store, cfg, dbPath } = await makeStore();
  const mem = await store.save('2026-11-28 树莓派温度 45 度', ['infra'], 'agent', { type: 'world', scope: 's:session-x' });
  await store.flushEntityQueue();
  await runEntityQueueOnce({
    store, cfg, log: () => {},
    llm: fakeLlm({ items: [{ i: 1, name: '树莓派', etype: 'device' }], links: [] }),
  });
  const ent = q(dbPath, 'SELECT id, etype FROM entities WHERE norm=?', norm('树莓派'));
  assert.equal(ent.length, 1);
  assert.equal(String(ent[0].etype), 'device');
  const mounts = q(dbPath, 'SELECT attrs FROM memory_entity WHERE memory_id=?', mem.id);
  assert.equal(mounts.length, 1);
  assert.equal(JSON.parse(mounts[0].attrs).resolve, undefined, '非 person 不写解析证据');
});

test('歧义：两个同名候选、场合都对不上 → entity_issue 记 person_ambiguous', async () => {
  const { store, cfg, dbPath } = await makeStore();
  const db = new DatabaseSync(dbPath);
  db.exec("INSERT INTO entities(id, norm, display, etype) VALUES (777, '阿明', '阿明', 'person')");
  db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (99, 'c:camp-a', ?, '阿明', 'nickname', '', 0.7), (777, 'c:camp-b', ?, '阿明', 'nickname', '', 0.7)`,
  ).run(norm('阿明'), norm('阿明'));
  db.close();

  const mem = await store.save('2026-11-28 阿明昨天来了一下', ['日常'], 'agent', { type: 'world', scope: 'c:camp-c' });
  await store.flushEntityQueue();
  await runEntityQueueOnce({
    store, cfg, log: () => {},
    llm: fakeLlm({ items: [{ i: 1, name: '阿明', etype: 'person' }], links: [] }),
  });
  const issues = q(dbPath, 'SELECT reason, detail FROM entity_issue WHERE memory_id=?', mem.id);
  assert.deepEqual(issues.map((r) => String(r.reason)), ['person_ambiguous']);
  assert.match(String(issues[0].detail), /camp-a|camp-b/);
  // agent 路径一行都不落（粗实体 rule 路径不看 resolve，行为保持原样）
  const mounts = q(dbPath, 'SELECT attrs FROM memory_entity WHERE memory_id=?', mem.id);
  assert.equal(mounts.filter((r) => JSON.parse(r.attrs).resolve).length, 0, '歧义时不硬塞挂载');
});
