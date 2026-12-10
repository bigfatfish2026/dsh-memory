/**
 * 二期「态度」：抽事件 / 衰减算分 / person_affect / attitude 边投影。
 *
 * 全程离线：tmpdir 里手写最小库（entities + person_* + memories + memory_entity +
 * entity_surface + relation 两表 + person_affect），模型用假 llm，不上向量、不碰真库。
 *
 * 钉七件事：
 *   1) 四类事件各一条 → 计数、valence、evidence 字段齐全；
 *   2) 30 天半衰期：同强度事件早 30 天，权重减半；
 *   3) tease 强度 ×0.4（tanh(0.4) 而不是 tanh(1)）；
 *   4) 样本不足 → low / medium / high，两次判不一致 → unknown 且不计分；
 *   5) 重算幂等：同一 now 连跑两次，行数/数值/边数不变；
 *   6) attitude 边 src=该 person、dst=鱼鱼、origin=derived、evidence 带记忆 id 与原句；
 *   7) 角色名不算 actor（只在 person_plays 角色名集合里的 person 实体不参与）。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { AFFECT_DDL, RELATION_DDL, RELATION_KINDS } from '../scripts/apply-person-schema.mjs';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';
import { createPool } from '../lib/sleep/pool.js';
import { enqueue } from '../lib/ingest-index.js';
import {
  recalcAffect, readAffect, resolveFishEntity, scoreEvents, decayWeight,
  AFFECT_ALGO_VERSION, AFFECT_EVENT_WEIGHTS,
} from '../lib/person-affect.js';

const norm = (s) => normalizeEntity(String(s)).norm;
const NOW = Date.parse('2026-11-29T00:00:00Z');
const iso = (ms) => new Date(ms).toISOString();

const DDL = `
CREATE TABLE entities (id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', attrs TEXT NOT NULL DEFAULT '{}',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE person_identifiers (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, namespace TEXT NOT NULL,
  scope TEXT NOT NULL DEFAULT '', key TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 1.0,
  valid_from TEXT NOT NULL DEFAULT '', valid_to TEXT NOT NULL DEFAULT '', UNIQUE(namespace, scope, key));
CREATE TABLE person_names (id INTEGER PRIMARY KEY, entity_id INTEGER REFERENCES entities(id), scope TEXT NOT NULL,
  norm TEXT NOT NULL, display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 0.5, first_seen TEXT, last_seen TEXT);
CREATE TABLE person_plays (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL,
  role_norm TEXT NOT NULL, role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
CREATE TABLE entity_surface (surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL,
  source TEXT NOT NULL, count INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL DEFAULT '',
  last_seen TEXT NOT NULL DEFAULT '', flag TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT 'global', UNIQUE(norm, surface)) WITHOUT ROWID;
CREATE TABLE memories (id TEXT PRIMARY KEY, text TEXT NOT NULL, ts TEXT, status TEXT DEFAULT 'active',
  validFrom TEXT, entities TEXT);
CREATE TABLE memory_entity (memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  ts TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active', attrs TEXT NOT NULL DEFAULT '{}',
  version INTEGER NOT NULL DEFAULT 0, prev_memory_id TEXT NOT NULL DEFAULT '', origin TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE ingest_files (path TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending');
CREATE TABLE pending_ops (id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL,
  channel TEXT NOT NULL DEFAULT '', dedupe_key TEXT NOT NULL, payload_json TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0, next_try_at INTEGER NOT NULL, last_error TEXT,
  status TEXT NOT NULL DEFAULT 'pending', created_ts INTEGER NOT NULL, updated_ts INTEGER NOT NULL,
  UNIQUE(kind, dedupe_key));`;

function makeDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-affect-'));
  const db = new DatabaseSync(path.join(dir, 'memory.db'));
  db.exec(DDL);
  for (const sql of RELATION_DDL) db.exec(sql);
  for (const sql of AFFECT_DDL) db.exec(sql);
  const k = db.prepare('INSERT INTO relation_kinds(kind,label,direction,source,note,version) VALUES(?,?,?,?,?,1)');
  for (const x of RELATION_KINDS) k.run(x.kind, x.label, x.direction, x.source, x.note);
  db.exec("INSERT INTO meta(key,value) VALUES('person_schema_version','3')");

  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype,mem_count) VALUES(?,?,?,?,?)');
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person', 50);
  ent.run(1, norm('Julia'), 'Julia', 'person', 30);
  ent.run(102, norm('Anri'), 'Anri', 'person', 20);
  ent.run(104, norm('Bob'), 'Bob', 'person', 10);
  // 纯角色：norm 只在 person_plays.role_norm 里、没有硬键
  ent.run(6517, norm('安娜'), '安娜', 'person', 5);
  db.prepare('INSERT INTO person_plays(entity_id,camp_id,role_norm,role_disp,source,confidence) VALUES(?,?,?,?,?,?)')
    .run(102, 'little-witch', norm('安娜'), '安娜', 'speaker', 0.8);

  const name = db.prepare(`INSERT INTO person_names(entity_id,scope,norm,display,kind,confidence) VALUES(?,?,?,?,?,?)`);
  name.run(99, 'global', norm('鱼鱼'), '鱼鱼', 'nickname', 0.9);
  const surf = db.prepare("INSERT INTO entity_surface(surface,norm,entity_id,source,count) VALUES(?,?,?,'gate',1)");
  surf.run('鱼鱼', norm('鱼鱼'), 99);
  return db;
}

/** 造一条记忆，挂到 persons 上；fish=true 时同时挂到鱼鱼。 */
function addMemory(db, id, text, { at = NOW, persons = [], fish = true, fishMount = true } = {}) {
  db.prepare('INSERT INTO memories(id,text,ts,status,validFrom) VALUES(?,?,?,?,NULL)').run(id, text, iso(at), 'active');
  const mount = db.prepare('INSERT INTO memory_entity(memory_id,entity_id,role,ts) VALUES(?,?,?,?)');
  for (const p of persons) mount.run(id, p, 'about', iso(at));
  if (fish && fishMount) mount.run(id, 99, 'about', iso(at));
}

/**
 * 假 llm：按 memory id 回标签。labelOf(id, call) 可依调用次数给不同答案（测两次不一致）。
 * quote 默认用「原句: <id>」，便于断言 evidence 带原句；quoteOf(id) 可给同 quote（测去重）或只有代词的引句。
 */
function fakeLlm(labelOf, quoteOf = null) {
  const usage = { calls: 0, promptTokens: 0, completionTokens: 0 };
  return {
    usage,
    stream(req) {
      usage.calls += 1;
      const call = usage.calls;
      const payload = JSON.parse(String(req.messages[0].content[0].text));
      const results = payload.items.map((it) => ({
        id: it.id,
        event: labelOf(it.id, call),
        quote: quoteOf ? quoteOf(it.id) : `原句: ${it.id}`,
      }));
      const body = JSON.stringify({ results });
      return {
        async *[Symbol.asyncIterator]() {
          yield { type: 'text-delta', text: body };
          yield { type: 'finish', reason: { kind: 'stop' } };
        },
      };
    },
  };
}

const labels = (map) => (id) => map[id] || 'none';
const run = (db, llm, opts = {}) => recalcAffect({ db, now: NOW, llm, ...opts });

test('四类事件各一条：计数、valence、evidence 字段', async () => {
  const db = makeDb();
  addMemory(db, 'm_crit', 'Julia 数落了鱼鱼一顿', { persons: [1] });
  addMemory(db, 'm_praise', 'Julia 夸鱼鱼做得好', { persons: [1] });
  addMemory(db, 'm_tease', 'Julia 拿鱼鱼开玩笑', { persons: [1] });
  addMemory(db, 'm_help', 'Julia 帮鱼鱼把活干完了', { persons: [1] });
  const out = await run(db, fakeLlm(labels({ m_crit: 'criticize', m_praise: 'praise', m_tease: 'tease', m_help: 'help' })));
  assert.equal(out.persons, 1);
  const row = readAffect(db, 1, 99);
  assert.ok(row, 'person_affect 要有一行');
  assert.equal(row.valence, Number(((1 + 1 - 1 - 0.4) / 3.4).toFixed(4)));
  assert.equal(row.confidence, 'medium', '四条但方向不一致 → medium');
  assert.deepEqual(Object.fromEntries(row.evidence.map((e) => [e.memory_id, e.event])), {
    m_crit: 'criticize', m_praise: 'praise', m_tease: 'tease', m_help: 'help',
  });
  for (const e of row.evidence) {
    assert.ok(e.quote.length <= 40, 'quote 截到 40 字内');
    assert.equal(e.at, iso(NOW));
    assert.equal(e.weight, AFFECT_EVENT_WEIGHTS[e.event]);
  }
  assert.match(row.basis, /被训 1 次/);
  assert.match(row.basis, /被夸 1 次/);
  assert.match(row.basis, /被开玩笑 1 次/);
  assert.match(row.basis, /被帮忙 1 次/);
  db.close();
});

test('30 天半衰期：早 30 天的那条权重减半', async () => {
  const db = makeDb();
  addMemory(db, 'm_now', 'Julia 夸鱼鱼', { persons: [1], at: NOW });
  addMemory(db, 'm_old', 'Julia 也夸过鱼鱼', { persons: [1], at: NOW - 30 * 86400000 });
  const out = await run(db, fakeLlm(labels({ m_now: 'praise', m_old: 'praise' })));
  assert.equal(out.persons, 1);
  const row = readAffect(db, 1, 99);
  // 带符号和 = 1 + 0.5；绝对值和也 = 1.5 → valence 1；intensity = tanh(1.5)
  assert.equal(row.valence, 1);
  assert.equal(row.intensity, Number(Math.tanh(1.5).toFixed(4)));
  assert.ok(row.intensity < Math.tanh(2), '衰减后强度小于两条全权重');
  // 函数口径单独钉：半衰期 30 天正好 0.5
  assert.equal(decayWeight(NOW - 30 * 86400000, NOW), 0.5);
  db.close();
});

test('tease 强度 ×0.4：单条玩笑的 intensity 是 tanh(0.4)，不是 tanh(1)', async () => {
  const db = makeDb();
  addMemory(db, 'm_tease', 'Julia 打趣鱼鱼', { persons: [1] });
  addMemory(db, 'm_crit', 'Anri 训鱼鱼', { persons: [102] });
  const out = await run(db, fakeLlm(labels({ m_tease: 'tease', m_crit: 'criticize' })));
  assert.equal(out.persons, 2);
  const tease = readAffect(db, 1, 99);
  const crit = readAffect(db, 102, 99);
  assert.equal(tease.valence, -1, '方向还是负的');
  assert.equal(tease.intensity, Number(Math.tanh(0.4).toFixed(4)));
  assert.equal(crit.intensity, Number(Math.tanh(1).toFixed(4)));
  assert.ok(tease.intensity < crit.intensity / 2, '玩笑的强度明显低于训斥');
  db.close();
});

test('样本不足的 confidence：1 条 low、2 条 medium、≥3 同向 high、两次不一致 unknown', async () => {
  // 1 条 → low
  {
    const db = makeDb();
    addMemory(db, 'm1', 'Julia 夸鱼鱼', { persons: [1] });
    await run(db, fakeLlm(labels({ m1: 'praise' })));
    assert.equal(readAffect(db, 1, 99).confidence, 'low');
    db.close();
  }
  // 2 条同向 → medium
  {
    const db = makeDb();
    addMemory(db, 'm1', 'Julia 夸鱼鱼', { persons: [1] });
    addMemory(db, 'm2', 'Julia 又夸鱼鱼', { persons: [1] });
    await run(db, fakeLlm(labels({ m1: 'praise', m2: 'praise' })));
    assert.equal(readAffect(db, 1, 99).confidence, 'medium');
    db.close();
  }
  // 3 条同向 → high
  {
    const db = makeDb();
    for (const id of ['m1', 'm2', 'm3']) addMemory(db, id, `Julia 夸鱼鱼 ${id}`, { persons: [1] });
    await run(db, fakeLlm(labels({ m1: 'praise', m2: 'praise', m3: 'praise' })));
    const row = readAffect(db, 1, 99);
    assert.equal(row.confidence, 'high');
    assert.equal(row.valence, 1);
    db.close();
  }
  // 同一句同一次双判给出不同答案 → needs_review，这条不计入
  {
    const db = makeDb();
    addMemory(db, 'm_shared', 'Julia 这条判不准', { persons: [1] });
    addMemory(db, 'm_ok', 'Julia 夸鱼鱼', { persons: [1] });
    const llm = fakeLlm((id, call) => {
      if (id !== 'm_shared') return 'praise';
      return call % 2 === 1 ? 'criticize' : 'praise'; // 同一批的两次请求不一致
    });
    const out = await run(db, llm);
    assert.equal(out.review.length, 1, '一条 needs_review');
    assert.deepEqual(out.review[0].labels.sort(), ['criticize', 'praise']);
    const row = readAffect(db, 1, 99);
    assert.equal(row.confidence, 'unknown', '有 review，置信度 unknown');
    assert.ok(!row.evidence.some((e) => e.memory_id === 'm_shared'), '不一致那条不计入证据');
    assert.ok(row.evidence.some((e) => e.memory_id === 'm_ok'), '一致那条照常计入');
    db.close();
  }
});

test('重算幂等：同一 now 连跑两次，行数/数值/边数不变', async () => {
  const db = makeDb();
  addMemory(db, 'm1', 'Julia 夸鱼鱼', { persons: [1] });
  addMemory(db, 'm2', 'Anri 训鱼鱼', { persons: [102] });
  const llm = fakeLlm(labels({ m1: 'praise', m2: 'criticize' }));
  const first = await run(db, llm);
  assert.equal(first.rows, 2);
  const count = () => Number(db.prepare('SELECT count(*) AS n FROM person_affect').get().n);
  const edges = () => Number(db.prepare("SELECT count(*) AS n FROM person_relations WHERE kind='attitude' AND valid_to='' AND status='active'").get().n);
  const superseded = () => Number(db.prepare("SELECT count(*) AS n FROM person_relations WHERE kind='attitude' AND status='superseded'").get().n);
  const before = { rows: count(), edges: edges(), v: readAffect(db, 1, 99).valence, i: readAffect(db, 1, 99).intensity };
  const second = await run(db, llm);
  assert.equal(second.edgesInserted, 0, '内容没变不插新边');
  assert.equal(second.edgesSuperseded, 0, '内容没变也不撤');
  assert.deepEqual({ rows: count(), edges: edges(), v: readAffect(db, 1, 99).valence, i: readAffect(db, 1, 99).intensity }, before);
  assert.equal(first.rows, second.rows);
  db.close();
});

test('attitude 边：src=该 person、dst=鱼鱼、derived、evidence 带记忆 id 与原句', async () => {
  const db = makeDb();
  addMemory(db, 'm1', 'Julia 帮鱼鱼搬东西', { persons: [1] });
  const out = await run(db, fakeLlm(labels({ m1: 'help' })));
  assert.equal(out.fishEntityId, 99);
  const edges = db.prepare("SELECT * FROM person_relations WHERE kind='attitude'").all();
  assert.equal(edges.length, 1);
  const e = edges[0];
  assert.equal(e.src_entity_id, 1);
  assert.equal(e.dst_entity_id, 99);
  assert.equal(e.source, 'derived');
  assert.equal(e.status, 'active');
  assert.equal(e.scope, 'global');
  assert.equal(e.confidence, 0.5, 'low → 0.5');
  const ev = JSON.parse(e.evidence);
  assert.ok(ev.some((x) => x.includes('m1')), 'evidence 带记忆 id');
  assert.ok(ev.some((x) => x.includes('原句: m1')), 'evidence 带原句');
  assert.ok(ev.includes(`recalc_affect:${AFFECT_ALGO_VERSION}`), '带算法版本标记');
  // 鱼鱼实体是解析出来的，不是硬编码
  assert.deepEqual(await resolveFishEntity(db), { entityId: 99, display: '鱼鱼', norm: '鱼鱼' });
  assert.equal(readAffect(db, 1, 99).dstEntityId, 99);
  db.close();
});

test('角色名不算 actor：只在角色名集合里的 person 实体不参与计算', async () => {
  const db = makeDb();
  addMemory(db, 'm_role', '安娜 训了鱼鱼', { persons: [6517] });
  addMemory(db, 'm_human', 'Julia 夸鱼鱼', { persons: [1] });
  const out = await run(db, fakeLlm(labels({ m_role: 'criticize', m_human: 'praise' })));
  assert.equal(out.persons, 1, '只算 Julia，不算角色实体安娜');
  assert.equal(readAffect(db, 6517, 99), null);
  assert.ok(readAffect(db, 1, 99));
  // 直接指定角色实体当 --entity 要报错，别静默返回空
  await assert.rejects(() => run(db, fakeLlm(labels({})), { entityId: 6517 }), /不是可算的 actor/);
  db.close();
});

test('自边跳过：与鱼鱼共用同一名字的实体（Jellyfish也是鱼）不算 actor', async () => {
  const db = makeDb();
  db.prepare("INSERT INTO entities(id,norm,display,etype,mem_count) VALUES(142,?,?, 'person', 10)")
    .run(norm('Jellyfish也是鱼'), 'Jellyfish也是鱼');
  // 跑团场合也叫「鱼鱼」：与鱼鱼共用名字 norm → 同一个人，自边不算
  db.prepare("INSERT INTO person_names(entity_id,scope,norm,display,kind,confidence) VALUES(142,'c:sky-post',?,?, 'speaker', 0.9)")
    .run(norm('鱼鱼'), '鱼鱼');
  addMemory(db, 'm_self', 'Jellyfish也是鱼 指出鱼鱼搞错了', { persons: [142] });
  addMemory(db, 'm_j', 'Julia 夸鱼鱼', { persons: [1] });
  const out = await run(db, fakeLlm(labels({ m_self: 'criticize', m_j: 'praise' })));
  assert.equal(out.persons, 1, '只算 Julia');
  assert.equal(readAffect(db, 142, 99), null, '鱼鱼自己不出 actor 行');
  assert.equal(Number(db.prepare("SELECT count(*) AS n FROM person_relations WHERE kind='attitude' AND src_entity_id=142").get().n), 0);
  await assert.rejects(() => run(db, fakeLlm(labels({})), { entityId: 142 }), /鱼鱼自己/);
  db.close();
});

test('scoreEvents：空证据返回 null，方向全一致时 valence 取 ±1', async () => {
  assert.equal(scoreEvents([], { now: NOW }), null);
  const ev = (event, at) => ({ memory_id: 'm', event, quote: '', at, weight: AFFECT_EVENT_WEIGHTS[event] });
  assert.equal(scoreEvents([ev('praise', iso(NOW)), ev('help', iso(NOW))], { now: NOW }).valence, 1);
  assert.equal(scoreEvents([ev('criticize', iso(NOW)), ev('tease', iso(NOW))], { now: NOW }).valence, -1);
});

test('同一句被两条记忆各记一次：按 (actor, 归一 quote) 去重，只留最早那条、只计一次权', async () => {
  const db = makeDb();
  const EARLY = NOW - 2000;
  const LATE = NOW;
  // 候选按 at 倒序进来：先 LATE 后 EARLY，去重时换成更早那条
  addMemory(db, 'm_late', '同轮 11:38 Anri 说「免费了以后笨笨的」，鱼鱼先嘴硬', { at: LATE, persons: [102] });
  addMemory(db, 'm_early', '2026-11-25 11:38 Anri 说「免费了以后笨笨的」，鱼鱼先顶嘴', { at: EARLY, persons: [102] });
  const out = await run(db, fakeLlm(
    labels({ m_late: 'criticize', m_early: 'criticize' }),
    () => '免费了以后笨笨的',
  ));
  assert.equal(out.dedupedEvents, 1, '重复句只报一次');
  const row = readAffect(db, 102, 99);
  assert.equal(row.evidence.length, 1, 'evidence 不重复');
  assert.equal(row.evidence[0].memory_id, 'm_early', '留最早那条');
  assert.equal(row.evidence[0].at, iso(EARLY));
  // 只计一次权：单条 -1 的 tanh 是 0.76 左右，两条重复会到 0.96
  assert.ok(row.intensity < 0.8, `intensity=${row.intensity} 应是单条权重的量级`);
  db.close();
});

test('引句只有代词、既没指名 actor 也没提鱼鱼：主体消解不了，剔除并报数', async () => {
  const db = makeDb();
  addMemory(db, 'm_pron', '2026-11-23 鱼鱼对《长颈鹿窃案》阿丽莎策略的诊断，Anri 用「你俩在非洲区浪费了多久」点破', { persons: [102] });
  const out = await run(db, fakeLlm(labels({ m_pron: 'criticize' }), () => '你俩在非洲区浪费了多久'));
  assert.equal(out.pronounSkipped, 1);
  assert.equal(out.persons, 0, '剔完没有有效证据就不落行');
  assert.equal(readAffect(db, 102, 99), null);
  db.close();
});

test('引句指名了 actor、但用复数代词指第三方：对象不是鱼鱼，剔除（A20）', async () => {
  const db = makeDb();
  addMemory(db, 'm_pron2', '2026-11-23 Anri 用「你俩在非洲区浪费了多久」点破阿丽莎与吉诺', { persons: [102] });
  const out = await run(db, fakeLlm(labels({ m_pron2: 'criticize' }), () => 'Anri 用「你俩在非洲区浪费了多久」点破'));
  assert.equal(out.pronounSkipped, 1, '复数指代的对象是阿丽莎/吉诺，不是鱼鱼');
  assert.equal(readAffect(db, 102, 99), null);
  db.close();
});

test('周级入口：recalc_affect 入队后由 compact 池消费，op 收口 done', async () => {
  const db = makeDb();
  addMemory(db, 'm_crit', 'Julia 数落了鱼鱼一顿', { persons: [1] });
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-affect-pool-'));
  const logs = [];
  const llm = fakeLlm(labels({ m_crit: 'criticize' }));
  const pool = createPool({
    ctx: { get: (name) => (name === 'llm' ? llm : undefined) },
    store: { db: () => db, typeOf: () => 'world', gateStats: () => ({ llm: 0 }) },
    cfg: { sessionsRoot: path.join(dir, 'sessions'), storePath: dir, splitMaxChars: 200, provider: 'fake', model: 'fake' },
    stateStore: { load: () => ({}) },
    log: (line) => logs.push(String(line)),
    ledger: { pendingDb: () => db, candidateListFor: () => [] },
    agentOps: { applyAgentOps: async () => ({}) },
    replay: { replayPendingOps: async () => ({}) },
    actions: { revocationPass: async () => ({ scanned: 0, archived: [], skipped: [], orphan: [] }) },
    scheduler: { putMergeResult: () => ({}) },
    activeSnap: () => ({ list: [], byId: new Map(), vecOf: new Map() }),
    budgetOf: () => ({ window: 0, reserve: 0, budget: 0 }),
    batchPlannerOf: () => ({ plan: () => ({ batches: [], picked: [], cached: 0, funnel: {} }) }),
    ingest: { shortErr: (e) => String((e && e.message) || e) },
  });
  await enqueue(db, 'recalc_affect', 'recalc_affect:2026-W49', { week: '2026-W49' });
  const compact = pool.startCompactPool({ dryRun: false, db });
  compact.pool.start();
  await compact.pool.drain();
  const row = db.prepare("SELECT status FROM pending_ops WHERE kind='recalc_affect'").get();
  assert.equal(String(row.status), 'done', 'affect 周级活由 compact 池收口 done');
  assert.equal(compact.stats.affect?.persons, 1, '池真调了 recalcAffect（算出 1 个人）');
  assert.ok(readAffect(db, 1, 99), '库里有 person_affect 行');
  assert.ok(logs.some((l) => l.includes('[affect] 汇总')), '有汇总日志');
  db.close();
});
