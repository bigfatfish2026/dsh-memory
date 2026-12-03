/**
 * S6 关系网：写边 / whois 读边 / 夜间待审 / 合并搬边 / 抽取拦截。
 *
 * 钉五件事：
 *   1) recordRelation 幂等、dst_label 无名端点、kind 字典校验、角色端点拦截（plays 例外）；
 *   2) 合并事务（applyEntityTidy）src、dst 两列都改指，撞 uq_rel_live 时合并、无 src 残留；
 *   3) undo 把边搬回 src；
 *   4) 夜间 scanRelationSuspects 两类只报不写；
 *   5) 抽取拦截：角色名（安奇/安娜）不建 person 实体、不落边；真人（Anri）照建实体、能边落。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createStore } from '../lib/store.js';
import { applyCurateSchema } from '../scripts/apply-curate-schema.mjs';
import { applyEntityTidy, undoEntityMerge } from '../lib/entity-tidy.js';
import { enqueueEntityExtract } from '../lib/entity-queue.js';
import { runEntityQueueOnce } from '../lib/entity-worker.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';
import { RELATION_DDL } from '../scripts/apply-person-schema.mjs';
import {

  RELATION_KINDS, recordRelation, liveRelationsOf, whoisRelationsOf, scanRelationSuspects, formatRelationEdge,
  formatRelationForViewer, sliceRelationLines, WHOIS_RELATION_LIMIT,
} from '../lib/person-relation.js';
/** 异步初始化：构造返回后等 ready()，测试里的同步读才有数据。 */
async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');
const norm = (s) => normalizeEntity(String(s)).norm;

const BASE_DDL = `
CREATE TABLE entities (id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', aliases_note TEXT NOT NULL DEFAULT '',
  attrs TEXT NOT NULL DEFAULT '{}', first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE (norm));
CREATE TABLE memories (id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, scope TEXT NOT NULL DEFAULT 'unknown',
  extra TEXT, present TEXT, rowSeq INTEGER NOT NULL DEFAULT 0);
CREATE TABLE memory_entity (memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  ts TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active', attrs TEXT NOT NULL DEFAULT '{}',
  version INTEGER NOT NULL DEFAULT 0, prev_memory_id TEXT NOT NULL DEFAULT '', origin TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE entity_surface (surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL,
  source TEXT NOT NULL CHECK (source IN ('migrate','gate','coarse','extract','model','manual','text')),
  count INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  flag TEXT NOT NULL DEFAULT '', UNIQUE (norm, surface)) WITHOUT ROWID;
CREATE TABLE entity_merge (id INTEGER PRIMARY KEY AUTOINCREMENT, src_entity INTEGER NOT NULL,
  dst_entity INTEGER NOT NULL, reason TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '{}',
  run_id TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, undone_at TEXT NOT NULL DEFAULT '');
CREATE UNIQUE INDEX uq_entity_merge_src ON entity_merge(src_entity) WHERE undone_at='';
CREATE TABLE person_identifiers (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, namespace TEXT NOT NULL,
  scope TEXT NOT NULL DEFAULT '', key TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 1.0,
  valid_from TEXT NOT NULL DEFAULT '', valid_to TEXT NOT NULL DEFAULT '', UNIQUE(namespace, scope, key));
CREATE TABLE person_names (id INTEGER PRIMARY KEY, entity_id INTEGER REFERENCES entities(id), scope TEXT NOT NULL,
  norm TEXT NOT NULL, display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 0.5, first_seen TEXT, last_seen TEXT);
CREATE TABLE person_plays (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL,
  role_norm TEXT NOT NULL, role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);`;

function makeDb({ withRelations = true } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-rel-'));
  const db = new DatabaseSync(path.join(dir, 'memory.db'));
  db.exec(BASE_DDL);
  if (withRelations) {
    for (const sql of RELATION_DDL) db.exec(sql);
    const ins = db.prepare('INSERT INTO relation_kinds(kind,label,direction,source,note,version) VALUES(?,?,?,?,?,1)');
    for (const k of RELATION_KINDS) ins.run(k.kind, k.label, k.direction, k.source, k.note);
  }
  return db;
}

function seedPeople(db) {
  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype,mem_count) VALUES(?,?,?,?,?)');
  ent.run(1, norm('julia'), 'Julia', 'person', 10);
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person', 5);
  ent.run(102, norm('anri'), 'Anri', 'person', 3);
  ent.run(4668, norm('memata'), 'Memata', 'account', 2);
  const pl = db.prepare('INSERT INTO person_plays(entity_id,camp_id,role_norm,role_disp,source,confidence) VALUES(?,?,?,?,?,?)');
  pl.run(4668, 'little-witch', norm('安娜'), '安娜', 'speaker', 0.8);
}

test('recordRelation：幂等、dst_label、字典校验、角色端点拦截（plays 例外）', async () => {
  const db = makeDb();
  seedPeople(db);
  db.prepare("INSERT INTO memories(id,text,ts,status) VALUES('m_1','“主人”身份只按 Julia 的 openid 认定','2026-11-25T00:00:00Z','active')").run();
  const first = recordRelation(db, {
    srcEntityId: 1, dstEntityId: 99, kind: 'master-servant', source: 'asserted', confidence: 0.9,
    evidence: ['m_1', '主人'], validFrom: '2026-11-28',
  });
  assert.equal(first.inserted, 1);
  const again = recordRelation(db, {
    srcEntityId: 1, dstEntityId: 99, kind: 'master-servant', source: 'asserted', confidence: 0.9,
    evidence: ['m_1', '主人'], validFrom: '2026-11-28',
  });
  assert.equal(again.inserted, 0, '同键同内容重跑不插行');
  assert.equal(again.id, first.id);

  const label = recordRelation(db, { srcEntityId: 1, dstLabel: '妹妹', kind: 'kin', source: 'asserted', evidence: ['m_2', '妹妹'] });
  assert.equal(label.inserted, 1, 'dst_entity_id 为空、dst_label 有值也能写');
  const noDst = recordRelation(db, { srcEntityId: 1, kind: 'kin', source: 'asserted' });
  assert.equal(noDst.skipped, 'dst_missing');

  assert.equal(recordRelation(db, { srcEntityId: 1, dstEntityId: 99, kind: '朋友', source: 'asserted' }).skipped, 'unknown_kind:朋友');
  const actorEdge = recordRelation(db, { srcEntityId: 1, dstEntityId: 4668, kind: 'kin', source: 'asserted' });
  assert.equal(actorEdge.inserted, 1, '真人端点的现实关系照写');
  // 安娜（4668 演的角色）当端点：role_norm=安娜 在角色集合里
  const roleEdge = recordRelation(db, { srcEntityId: 1, dstEntityId: 4668, kind: 'kin', source: 'asserted', scope: 'x' });
  assert.equal(roleEdge.inserted, 1);
  const playersEdge = recordRelation(db, { srcEntityId: 4668, dstLabel: '安娜', kind: 'kin', source: 'asserted' });
  assert.equal(playersEdge.inserted, 1, '无名端点不查角色集合');

  // 角色端点：安娜建成 person 实体、没有硬键 → 现实关系被拦；plays 饰演桥放行
  db.prepare("INSERT INTO entities(id,norm,display,etype) VALUES(6517,?, '安娜', 'person')").run(norm('安娜'));
  const blocked = recordRelation(db, { srcEntityId: 4668, dstEntityId: 6517, kind: 'kin', source: 'asserted', scope: 'c:little-witch' });
  assert.equal(blocked.skipped, 'dst_role_endpoint');
  const bridge = recordRelation(db, {
    srcEntityId: 4668, dstEntityId: 6517, kind: 'plays', source: 'asserted', scope: 'c:little-witch', evidence: ['m_3', '演安娜'],
  });
  assert.equal(bridge.inserted, 1, 'plays 是唯一的角色端点例外');

  const edges = liveRelationsOf(db, 99);
  assert.equal(edges.length, 1);
  assert.equal(edges[0].source, 'asserted');
  assert.match(formatRelationEdge(edges[0]), /主人-从属/);
  assert.match(formatRelationEdge(edges[0]), /\[asserted\]（m_1）/);
  db.close();
});

test('whois 关系行前缀：与 <对方 display>，不再一律写「与鱼鱼」', async () => {
  const db = makeDb();
  seedPeople(db);
  db.prepare("INSERT INTO entities(id,norm,display,etype,mem_count) VALUES(141,?, 'Jellyfish也是鱼', 'person', 2)").run(norm('Jellyfish也是鱼'));
  const mk = (src, dst, kind, evidence, conf, scope = 'g:GROUPX') => recordRelation(db, {
    srcEntityId: src, dstEntityId: dst, kind, scope, source: 'asserted', confidence: conf, evidence,
  });
  mk(102, 1, 'group-owner', ['m_owner', '主群群主是 Anri'], 0.7);
  mk(1, 99, 'master-servant', ['m_master', '主人'], 0.9);
  recordRelation(db, {
    srcEntityId: 1, dstEntityId: 141, kind: 'co-player', scope: 'c:giraffe-case',
    source: 'derived', confidence: 0.4, evidence: ['giraffe-case'],
  });

  const juliaEdges = liveRelationsOf(db, 1);
  const byKind = (kind) => juliaEdges.find((e) => e.kind === kind);
  assert.match(formatRelationForViewer(byKind('group-owner'), 1), /^与 Anri：群主-群友/);
  assert.match(formatRelationForViewer(byKind('master-servant'), 1), /^与 鱼鱼：主人-从属/);
  assert.match(formatRelationForViewer(byKind('co-player'), 1), /^与 Jellyfish也是鱼：同团玩家↔/);
  const anriEdge = liveRelationsOf(db, 102).find((e) => e.kind === 'group-owner');
  assert.match(formatRelationForViewer(anriEdge, 102), /^与 Julia：群主-群友/, '同一行换视角前缀跟着换');
  db.close();
});

test('evidence 首项校验：含 kind 关键词的原句提到首位；缺原句落 pending 且显示待核', async () => {
  const db = makeDb();
  seedPeople(db);
  const mem = db.prepare('INSERT INTO memories(id,text,ts,status) VALUES(?,?,?,?)');
  mem.run('m_pos', '自由睡觉者让鱼鱼排本群地位，主人第一、自由睡觉者第二', '2026-11-28T00:00:00Z', 'active');
  mem.run('m_owner', '主群 BD816D36 的群主是 Anri（群昵称自由睡觉者）', '2026-11-09T00:00:00Z', 'active');
  const out = recordRelation(db, {
    srcEntityId: 102, dstEntityId: 1, kind: 'group-owner', scope: 'g:GROUPX', source: 'asserted',
    confidence: 0.7, evidence: ['m_pos', 'm_owner'],
  });
  assert.equal(out.status, 'active');
  const edge = liveRelationsOf(db, 102).find((e) => e.kind === 'group-owner');
  assert.deepEqual(edge.evidence.slice(0, 2), ['m_owner', 'm_pos'], '含「群主」的原句排到首位');

  const weak = recordRelation(db, {
    srcEntityId: 102, dstEntityId: 99, kind: 'group-owner', scope: 'g:GROUPX', source: 'asserted',
    confidence: 0.7, evidence: ['m_pos'],
  });
  assert.equal(weak.status, 'pending', 'evidence 里没有群主句 → 待核，不硬算 active');
  const pending = liveRelationsOf(db, 102).find((e) => e.id === weak.id);
  assert.equal(pending.status, 'pending');
  assert.match(formatRelationForViewer(pending, 102), /（待核）$/, 'pending 在 whois 行尾标待核');
  db.close();
});

test('gm-of：dst 只有团名也显示成团；whois 关系段不含 attitude', async () => {
  const db = makeDb();
  seedPeople(db);
  db.prepare("INSERT INTO memories(id,text,ts,status) VALUES('m_gm','Anri 在 SBI 语料中主持多个团，至少包括《天空邮局》','2026-11-22T00:00:00Z','active')").run();
  const gm = recordRelation(db, {
    srcEntityId: 102, dstLabel: '天空邮局', kind: 'gm-of', scope: 'c:sky-post', source: 'asserted',
    confidence: 0.9, evidence: ['m_gm', '至少包括《天空邮局》'],
  });
  assert.equal(gm.status, 'active');
  const gmEdge = liveRelationsOf(db, 102).find((e) => e.kind === 'gm-of');
  const line = formatRelationForViewer(gmEdge, 102);
  assert.match(line, /^与 团《天空邮局》：GM 带的团→ @ c:sky-post/);
  assert.match(line, /\[asserted\]（m_gm）/);

  // 态度边：liveRelationsOf 读得到，whois 关系段（whoisRelationsOf）过滤掉
  recordRelation(db, {
    srcEntityId: 1, dstEntityId: 99, kind: 'attitude', source: 'derived', confidence: 0.7, evidence: ['m_x'],
  });
  assert.equal(liveRelationsOf(db, 99).some((e) => e.kind === 'attitude'), true);
  assert.equal(whoisRelationsOf(db, 99).some((e) => e.kind === 'attitude'), false, '关系段不再重复「对鱼鱼的态度」');
  db.close();
});

test('whois 关系段截断：最多 5 条，其余折成剩余条数', async () => {
  const lines = Array.from({ length: 7 }, (_, i) => `与 P${i}：同团玩家↔ @ c:x [derived]`);
  const { shown, remaining } = sliceRelationLines(lines);
  assert.equal(shown.length, WHOIS_RELATION_LIMIT);
  assert.equal(WHOIS_RELATION_LIMIT, 5);
  assert.equal(remaining, 2);
  assert.deepEqual(shown, lines.slice(0, 5), '按传入顺序取前 5 条');
  assert.equal(sliceRelationLines(lines.slice(0, 3)).remaining, 0, '不足上限不报剩余');
});

test('夜间待审：活边端点是角色 / person 实体只在角色名集合，各报一类', async () => {
  const db = makeDb();
  seedPeople(db);
  // 安娜是角色（person_plays.role_norm），把它建成 person 实体 → role_person_entity
  db.prepare("INSERT INTO entities(id,norm,display,etype) VALUES(6517,?, '安娜', 'person')").run(norm('安娜'));
  const before = scanRelationSuspects(db);
  assert.equal(before.counts.role_person_entity, 1, 'person 实体只在角色名集合里');
  assert.match(before.items[0].detail, /安娜/);
  // 边端点是角色：手工插一行（绕过拦截），扫描要报出来，行不许被删
  db.prepare(`INSERT INTO person_relations(src_entity_id,dst_entity_id,kind,direction,scope,source,confidence,evidence,created_at,updated_at)
    VALUES(1,6517,'kin','directed','global','asserted',0.5,'[]','','')`).run();
  const after = scanRelationSuspects(db);
  assert.equal(after.counts.role_endpoint, 1);
  assert.equal(Number(db.prepare('SELECT count(*) AS n FROM person_relations').get().n), 1, '只报不删');
  db.close();
});

test('合并事务搬关系边：src、dst 两列都改指，撞 uq_rel_live 时合并，undo 搬回', async () => {
  const db = makeDb();
  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype,mem_count) VALUES(?,?,?,?,?)');
  ent.run(1, 'anri', 'Anri', 'person', 5);
  ent.run(2, 'anri_old', 'Anri Old', 'person', 1);
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person', 5);
  const mk = (src, dst, kind, evidence, conf) => recordRelation(db, {
    srcEntityId: src, dstEntityId: dst, kind, source: 'asserted', confidence: conf, evidence,
  });
  mk(2, 99, 'master-servant', ['m_a'], 0.5); // src 端是 2
  // dst 端是 2 的边：借用 99→2
  recordRelation(db, { srcEntityId: 99, dstEntityId: 2, kind: 'kin', source: 'asserted', evidence: ['m_b'] });
  // dst 本来就挂着 1 的同键边：合并后撞 uq_rel_live → evidence 合并、confidence 取高
  mk(99, 1, 'kin', ['m_c'], 0.6);
  const before = Number(db.prepare('SELECT count(*) AS n FROM person_relations').get().n);
  assert.equal(before, 3);

  const dst = { id: 1, norm: 'anri', display: 'Anri', etype: 'person', memCount: 5 };
  const src = { id: 2, norm: 'anri_old', display: 'Anri Old', etype: 'person', memCount: 1 };
  const out = await applyEntityTidy(db, {
    plan: [{
      key: 'manual:x', basis: ['manual'], note: '测试', entities: [dst, src], dst,
      planned: [{ src: 2, dst: 1, srcName: 'Anri Old', dstName: 'Anri' }],
      surfaceRows: 0, mountRows: 0, surfaceMoves: 0, mountMoves: 0,
    }],
    runId: 'test',
  });
  assert.equal(out.merged, 1);
  const left = Number(db.prepare('SELECT count(*) AS n FROM person_relations WHERE src_entity_id=2 OR dst_entity_id=2').get().n);
  assert.equal(left, 0, 'src 一个端点都不许剩');
  const kinEdge = db.prepare("SELECT src_entity_id, dst_entity_id, evidence, confidence FROM person_relations WHERE kind='kin' AND src_entity_id=99").get();
  assert.equal(Number(kinEdge.dst_entity_id), 1, 'dst 端改指合并后的实体');
  assert.equal(Number(kinEdge.confidence), 0.6, 'confidence 取高');
  assert.deepEqual(JSON.parse(kinEdge.evidence).sort(), ['m_b', 'm_c'], 'evidence 合并');
  const mergedEdge = db.prepare("SELECT src_entity_id FROM person_relations WHERE kind='master-servant'").get();
  assert.equal(Number(mergedEdge.src_entity_id), 1, 'src 端改指合并后的实体');

  const mergeId = Number(db.prepare('SELECT max(id) AS id FROM entity_merge').get().id);
  const undone = await undoEntityMerge(db, { mergeId });
  assert.equal(undone.ok, true);
  const back = db.prepare("SELECT src_entity_id, dst_entity_id FROM person_relations WHERE kind='master-servant'").get();
  assert.equal(Number(back.src_entity_id), 2, 'undo 把 src 端搬回');
  assert.equal(Number(db.prepare('SELECT count(*) AS n FROM person_relations WHERE kind=\'kin\' AND dst_entity_id=2').get().n), 1, 'undo 把 dst 端搬回');
  db.close();
});

/* ---------- 抽取拦截（跑真队列） ---------- */

const QUEUE_DDL = (scope) => `
CREATE TABLE entity_issue (
  memory_id TEXT NOT NULL DEFAULT '', entity_norm TEXT NOT NULL, raw_name TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
  PRIMARY KEY (memory_id, entity_norm, reason)) WITHOUT ROWID;
INSERT INTO meta(key, value) VALUES ('dim', '4'), ('person_schema_version', '2');`;

async function makeStore() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-rel-queue-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(BASE_DDL);
  db.exec(QUEUE_DDL(true));
  for (const sql of RELATION_DDL) db.exec(sql);
  const ins = db.prepare('INSERT INTO relation_kinds(kind,label,direction,source,note,version) VALUES(?,?,?,?,?,1)');
  for (const k of RELATION_KINDS) ins.run(k.kind, k.label, k.direction, k.source, k.note);
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype) VALUES(?,?,?,?)');
  ent.run(102, norm('Anri'), 'Anri', 'person');
  ent.run(4668, norm('Memata'), 'Memata', 'account');
  db.prepare('INSERT INTO person_plays(entity_id,camp_id,role_norm,role_disp,source,confidence) VALUES(?,?,?,?,?,?)')
    .run(4668, 'little-witch', norm('安娜'), '安娜', 'speaker', 0.8);
  db.prepare(`INSERT INTO person_names(entity_id,scope,norm,display,kind,evidence,confidence)
    VALUES(102,'global',?, 'Anri','nickname','',0.9)`).run(norm('Anri'));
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

function fakeLlm(reply) {
  return {
    stream: () => (async function* fake() { yield { type: 'text-delta', text: JSON.stringify(reply) }; })(),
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

test('抽取拦截：角色关系不产 person 实体、不产边；真人关系照产实体与边', async () => {
  const { store, cfg, dbPath } = await makeStore();
  const mem = await store.save('2026-11-28 安奇是安娜的猫姐姐', ['trpg'], 'agent', { type: 'world', scope: 'c:little-witch' });
  await store.flushEntityQueue();
  await runEntityQueueOnce({
    store, cfg, log: () => {},
    llm: fakeLlm({ items: [{ i: 1, name: '安奇', etype: 'person' }, { i: 1, name: '安娜', etype: 'person' }], links: [] }),
  });
  assert.equal(q(dbPath, 'SELECT id FROM entities WHERE norm IN (?,?)', norm('安奇'), norm('安娜')).length, 0, '角色名不建 person 实体');
  const mount = q(dbPath, "SELECT entity_id, attrs FROM memory_entity WHERE memory_id=? AND role='about'", mem.id)
    .map((r) => ({ id: Number(r.entity_id), attrs: JSON.parse(r.attrs) }))
    .find((r) => r.attrs.role_mention);
  assert.ok(mount, '角色提及走饰演桥挂到演员');
  assert.equal(mount.id, 4668, '安娜由 Memata 演，挂演员');
  assert.equal(q(dbPath, 'SELECT count(*) AS n FROM person_relations').filter((r) => Number(r.n) > 0).length, 0, '角色关系不产边');

  const mem2 = await store.save('2026-11-28 Anri 是群主', ['群聊'], 'agent', { type: 'world', scope: 'g:GROUPX' });
  await store.flushEntityQueue();
  await runEntityQueueOnce({
    store, cfg, log: () => {},
    llm: fakeLlm({ items: [{ i: 1, name: 'Anri', etype: 'person' }], links: [] }),
  });
  assert.equal(q(dbPath, 'SELECT id FROM entities WHERE norm=?', norm('Anri')).length, 1, '真人照落实体');
  const db = new DatabaseSync(dbPath);
  const edge = recordRelation(db, {
    srcEntityId: 102, dstLabel: '主群', kind: 'group-owner', scope: 'g:GROUPX', source: 'asserted',
    confidence: 0.9, evidence: ['m_x', 'Anri 是群主'],
  });
  db.close();
  assert.equal(edge.inserted, 1, '真人关系边落得下');
  assert.equal(q(dbPath, 'SELECT count(*) AS n FROM person_relations').filter((r) => Number(r.n) === 1).length, 1);
  assert.ok(mem2.id);
});
