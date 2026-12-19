/**
 * 记忆生命周期第三段：recall 记效用（useCount / lastUsedAt）、SUPERSEDES 继承、
 * 零命中超龄归档规则、迁移脚本幂等、老库缺列容错。
 *
 * 全程离线：tmpdir 建最小库，embedding 用假函数。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createStore } from '../lib/store.js';
import { createAgentOps } from '../lib/sleep/agent-ops.js';
import { isStaleZeroUse, staleArchiveCandidates, STALE_USE_DAYS } from '../lib/sleep/constants.js';
import { applyMemoryUse, verifyMemoryUse } from '../scripts/apply-memory-use.mjs';

async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');
const DAY = 86400000;

const MEMORY_DDL = (withUse = true) => `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL,
  scope TEXT NOT NULL DEFAULT 'unknown',
  ${withUse ? 'useCount INTEGER NOT NULL DEFAULT 0, lastUsedAt TEXT, ' : ''}extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);`;

const BASE_DDL = `
CREATE TABLE entities (
  id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', attrs TEXT NOT NULL DEFAULT '{}',
  first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
INSERT INTO meta(key, value) VALUES ('dim', '4');
`;

function fakeLlm(handler) {
  const calls = [];
  return {
    calls,
    stream(options) {
      calls.push(options);
      return (async function* streamChunks() {
        for (const chunk of handler(options)) yield chunk;
      })();
    },
  };
}

const toolChunks = (args) => [
  { type: 'tool-call-delta', index: 0, id: 'call_1', name: 'submit_verdict', argumentsDelta: args },
  { type: 'finish', reason: { kind: 'stop' } },
];

async function makeStore({ withUse = true, writeGate = false, llm = null } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-memuse-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(MEMORY_DDL(withUse));
  db.exec(BASE_DDL);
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
    pipeline: { writeGate, writeGateThreshold: 0.9, textLint: false },
    entityQueue: { enqueue: false },
  };
  const store = await readyStore(cfg);
  if (llm) store.attachLlm(llm);
  return { store, cfg, dir, dbPath };
}

function rowOf(dbPath, id) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return db.prepare('SELECT * FROM memories WHERE id=?').get(id); } finally { db.close(); }
}

test('recall 命中记效用：useCount 每次 +1、lastUsedAt 非空，未命中的条目不涨', async () => {
  const { store, dbPath } = await makeStore();
  const hit = await store.save('树莓派温度 45 度，风扇 3000 转，运行稳定', ['树莓派'], 'test', { type: 'world' });
  const other = await store.save('完全不相关的另一条记录：mikan 的番剧订阅改成 1080p 了', [], 'test', { type: 'world' });

  const hits = await store.recall('树莓派温度 45 度，风扇转速', 1);
  assert.ok(hits.length >= 1);
  const first = rowOf(dbPath, hit.id);
  assert.equal(first.useCount, 1);
  assert.ok(first.lastUsedAt && Number.isFinite(Date.parse(first.lastUsedAt)), 'lastUsedAt 是 ISO 时间');
  const meta = store.metas().find((m) => m.id === hit.id);
  assert.equal(meta.useCount, 1, '内存快照同步更新');

  await store.recall('树莓派温度 45 度，风扇转速', 1);
  const second = rowOf(dbPath, hit.id);
  assert.equal(second.useCount, 2);
  assert.ok(Date.parse(second.lastUsedAt) >= Date.parse(first.lastUsedAt));

  const untouched = rowOf(dbPath, other.id);
  assert.equal(untouched.useCount, 0);
  assert.equal(untouched.lastUsedAt, null);
});

test('老库没有 useCount / lastUsedAt：recall 照常返回，不因为缺列报错', async () => {
  const { store, dbPath } = await makeStore({ withUse: false });
  const rec = await store.save('老库里的树莓派温度 45 度', [], 'test', { type: 'world' });
  const hits = await store.recall('树莓派温度', 8);
  assert.ok(hits.length >= 1, '召回照常');
  const row = rowOf(dbPath, rec.id);
  assert.equal(row.text, '老库里的树莓派温度 45 度');
});

test('SUPERSEDES / merge：旧条 useCount 并给新条', async () => {
  const { store, dbPath } = await makeStore();
  const old = await store.save('旧说法：树莓派温度 45 度', [], 'test', { type: 'world' });
  await store.recall('树莓派温度 45 度', 8);
  await store.recall('树莓派温度 45 度', 8);
  assert.equal(rowOf(dbPath, old.id).useCount, 2);

  const fresh = await store.save('新说法：树莓派温度 50 度', [], 'test', {
    type: 'world', __gateChecked: true, supersedes: [old.id],
  });
  assert.ok(!fresh.discarded);
  assert.equal(rowOf(dbPath, fresh.id).useCount, 2, '旧条 useCount 并给新条');
  assert.equal(rowOf(dbPath, old.id).supersededBy, fresh.id);

  const { store: s2, dbPath: p2 } = await makeStore();
  const x = await s2.save('合并源 X：树莓派风扇 3000 转，噪声正常', [], 'test', { type: 'world' });
  const y = await s2.save('合并源 Y：树莓派风扇 3200 转，噪声正常', [], 'test', { type: 'world' });
  await s2.recall('树莓派风扇转速噪声', 2);
  assert.equal(rowOf(p2, x.id).useCount, 1);
  assert.equal(rowOf(p2, y.id).useCount, 1);
  const merged = await s2.merge([x.id, y.id], '合并后：风扇 3000 到 3200 转', [], {
    type: 'world', __gateChecked: true,
  });
  assert.ok(!merged.discarded);
  assert.equal(rowOf(p2, merged.id).useCount, 2, '1 + 1 并给新条');
});

test('写入闸 SUPERSEDES：被取代的旧条 useCount 并给新条', async () => {
  const llm = fakeLlm(() => toolChunks(JSON.stringify({ verdict: 'DISTINCT', matchedId: null, reason: 'first' })));
  const { store, dbPath } = await makeStore({ writeGate: true, llm });
  const old = await store.save('树莓派温度 45 度，风扇 3000 转，运行稳定', [], 'test', { type: 'world' });
  // 假 llm 要指向实际生成的 id
  llm.calls.length = 0;
  const fixed = fakeLlm(() => toolChunks(JSON.stringify({ verdict: 'SUPERSEDES', matchedId: old.id, reason: '温度改成 50 度' })));
  store.attachLlm(fixed);
  await store.recall('树莓派温度 45 度', 1);
  await store.recall('树莓派温度 45 度', 1);
  assert.equal(rowOf(dbPath, old.id).useCount, 2);
  const fresh = await store.save('树莓派温度改成 50 度，风扇 3000 转，运行稳定', [], 'test', { type: 'world' });
  assert.ok(!fresh.discarded);
  assert.deepEqual(fresh.supersedes, [old.id]);
  assert.equal(rowOf(dbPath, fresh.id).useCount, 2, '闸判 SUPERSEDES 也继承旧条 useCount');
  assert.equal(rowOf(dbPath, old.id).status, 'archived');
});

test('零命中超龄归档规则：active + useCount=0 + ts 早于 90 天，边界与排除项', () => {
  const now = Date.parse('2026-12-19T00:00:00Z');
  const old = new Date(now - 91 * DAY).toISOString();
  const edge = new Date(now - STALE_USE_DAYS * DAY).toISOString();
  const base = { status: 'active', useCount: 0, ts: old };
  assert.equal(isStaleZeroUse(base, now), true);
  assert.equal(isStaleZeroUse({ ...base, ts: edge }, now), false, '正好 90 天不早于 90 天');
  assert.equal(isStaleZeroUse({ ...base, ts: new Date(now - 89 * DAY).toISOString() }, now), false);
  assert.equal(isStaleZeroUse({ ...base, useCount: 1 }, now), false, '命中过不淘汰');
  assert.equal(isStaleZeroUse({ ...base, status: 'archived' }, now), false, '非 active 不重复归档');
  assert.equal(isStaleZeroUse({ ...base, ts: '不是日期' }, now), false);
  const list = [base, { ...base, id: 'keep', useCount: 2 }, { ...base, id: 'old2', ts: new Date(now - 120 * DAY).toISOString() }];
  assert.deepEqual(staleArchiveCandidates(list, now), [base, list[2]]);
});

test('sleep agent 归档放行零命中超龄条，仍拒 useCount>0 / 受保护 / opinion', async () => {
  const archived = [];
  const items = [
    { id: 'stale', text: '一条普通的旧事实', ts: new Date(Date.now() - 100 * DAY).toISOString(), status: 'active', useCount: 0, type: 'world', entities: [] },
    { id: 'used', text: '一条普通的旧事实二', ts: new Date(Date.now() - 100 * DAY).toISOString(), status: 'active', useCount: 2, type: 'world', entities: [] },
    { id: 'protected', text: '受保护条目', ts: new Date(Date.now() - 100 * DAY).toISOString(), status: 'active', useCount: 0, type: 'world', entities: [], tags: ['identity'] },
  ];
  const ops = createAgentOps({
    store: {
      listAll: () => items,
      typeOf: (m) => m.type,
      save: async () => ({}), update: async () => ({}), merge: async () => ({}),
      archive: async (id) => { archived.push(id); return {}; },
    },
    cfg: {},
    log: () => {},
    actions: { tagsOf: (m) => (Array.isArray(m.tags) ? m.tags : []) },
    ledger: { queueMergeAgentSplit: async () => null },
  });
  const result = await ops.applyAgentOps([
    { op: 'archive', ids: ['stale'], reason: '零命中超龄' },
    { op: 'archive', ids: ['used'], reason: '不该放行' },
    { op: 'archive', ids: ['protected'], reason: '不该放行' },
  ], { cluster: items, dryRun: false, fp: 'test' });
  assert.deepEqual(result.archived.map((x) => x.id), ['stale']);
  assert.deepEqual(archived, ['stale']);
  assert.equal(result.rejected.filter((x) => x.kind === 'archive').length, 2);
});

test('迁移脚本 apply-memory-use.mjs：补两列、幂等、老数据默认 0、dry-run 不落库、verify 通过', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-memuse-mig-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(`CREATE TABLE memories (
    id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
    entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
    supersededBy TEXT, validTo TEXT, confidence REAL, scope TEXT NOT NULL DEFAULT 'unknown',
    extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
  );`);
  db.exec("INSERT INTO memories (id, text, rowSeq) VALUES ('m1', '旧记录', 1)");
  db.close();

  const dry = applyMemoryUse(dbPath, { dryRun: true, logger: () => {} });
  assert.equal(dry.dryRun, true);
  assert.deepEqual(dry.added, []);
  assert.deepEqual(dry.skipped, []);
  assert.equal(verifyMemoryUse(dbPath).ok, false, 'dry-run 不写库');

  const first = applyMemoryUse(dbPath, { logger: () => {} });
  assert.deepEqual(first.added, ['useCount', 'lastUsedAt']);
  assert.ok(first.columns.includes('useCount') && first.columns.includes('lastUsedAt'));

  const second = applyMemoryUse(dbPath, { logger: () => {} });
  assert.deepEqual(second.added, []);
  assert.deepEqual(second.skipped, ['useCount', 'lastUsedAt']);

  const check = new DatabaseSync(dbPath, { readOnly: true });
  const row = check.prepare('SELECT useCount, lastUsedAt FROM memories WHERE id=?').get('m1');
  check.close();
  assert.equal(row.useCount, 0);
  assert.equal(row.lastUsedAt, null);
  const ok = verifyMemoryUse(dbPath);
  assert.equal(ok.ok, true);
  assert.equal(ok.total, 1);
  assert.equal(ok.nullUse, 0);
});
