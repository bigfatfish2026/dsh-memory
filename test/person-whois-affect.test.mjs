/**
 * 二期 S8/S9：whois 态度段 + co-player 夜间重算。
 *
 * 全程离线：tmpdir 里手写最小库，不碰真库、不上向量、不调模型。
 * 钉四件事：
 *   1) 态度文案：偏负面/中性/正面 + confidence low/unknown 的两句样本不足；
 *   2) at 参数按指定时刻用同一套 scoreEvents 重算，展示值变、库里不变；
 *   3) 开关关掉 whois 回到一期输出（没有态度段）；
 *   4) co-player 全量重算幂等、只连 person 实体（纯角色端点剔除）、两端同一人跳过。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createStore, registerStoreTools } from '../lib/store.js';
import { AFFECT_DDL, RELATION_DDL, RELATION_KINDS } from '../scripts/apply-person-schema.mjs';
import {
  attitudeLabelOf, formatWhoisAttitude, isFishSelfEntity, whoisAttitudeOf,
} from '../lib/person-affect.js';
import { deriveCoPlayer, recalcCoPlayer } from '../lib/person-co-player.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';

/** 异步初始化：构造返回后等 ready()，测试里的同步读才有数据。 */
async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');
const norm = (s) => normalizeEntity(String(s)).norm;
const iso = (s) => new Date(s).toISOString();

const DDL = `
CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, scope TEXT NOT NULL DEFAULT 'unknown',
  extra TEXT, present TEXT, rowSeq INTEGER NOT NULL);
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
  last_seen TEXT NOT NULL DEFAULT '', flag TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT 'global', UNIQUE(norm, surface)) WITHOUT ROWID;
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
INSERT INTO meta(key, value) VALUES ('dim', '4'), ('person_schema_version', '3');
`;

function seedPeople(db) {
  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype) VALUES(?,?,?,?)');
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person');
  ent.run(1, norm('Julia'), 'Julia', 'person');
  ent.run(141, norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'person');
  ent.run(102, norm('Anri'), 'Anri', 'person');
  ent.run(142, norm('LowPerson'), 'LowPerson', 'person');
  // 跑团库把「鱼鱼」玩家名的硬键挂在 Jellyfish 实体上：它就是鱼鱼的 sbi 身份。
  db.prepare(
    "INSERT INTO person_identifiers(entity_id,namespace,scope,key,source) VALUES(141,'sbi:player','','鱼鱼','test')",
  ).run();
  const name = db.prepare(
    `INSERT INTO person_names(entity_id,scope,norm,display,kind,evidence,confidence)
     VALUES(?,?,?,?,?,'',?)`,
  );
  name.run(99, 'global', norm('鱼鱼'), '鱼鱼', 'nickname', 0.9);
  name.run(1, 'global', norm('Julia'), 'Julia', 'nickname', 0.9);
  name.run(141, 'global', norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'nickname', 0.9);
  name.run(102, 'global', norm('Anri'), 'Anri', 'nickname', 0.9);
  name.run(142, 'global', norm('LowPerson'), 'LowPerson', 'nickname', 0.9);
}

function affectRow(db, src, { evidence, confidence, valence, intensity = 0.2 }) {
  db.prepare(
    `INSERT INTO person_affect(src_entity_id,dst_entity_id,valence,intensity,confidence,basis,evidence,algo_version,updated_at)
     VALUES(?,?,?,?,?,'test',?,'affect-v1','2026-11-29T00:00:00.000Z')`,
  ).run(src, 99, valence, intensity, confidence, JSON.stringify(evidence));
}

async function makeWhoisStore({ whoisAttitude = true } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-whois-affect-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(DDL);
  for (const sql of RELATION_DDL) db.exec(sql);
  for (const sql of AFFECT_DDL) db.exec(sql);
  const k = db.prepare('INSERT INTO relation_kinds(kind,label,direction,source,note,version) VALUES(?,?,?,?,?,1)');
  for (const x of RELATION_KINDS) k.run(x.kind, x.label, x.direction, x.source, x.note);
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  seedPeople(db);
  // Julia：一条 10 月的正事件 + 11 月的负事件。现在偏负面，10-15 时点正面。
  affectRow(db, 1, {
    evidence: [
      { memory_id: 'm_1', event: 'praise', quote: 'Julia 夸鱼鱼', at: iso('2026-10-01T00:00:00Z'), weight: 1 },
      { memory_id: 'm_2', event: 'criticize', quote: 'Julia 训鱼鱼', at: iso('2026-11-20T00:00:00Z'), weight: -1 },
      { memory_id: 'm_3', event: 'tease', quote: 'Julia 逗鱼鱼', at: iso('2026-11-25T00:00:00Z'), weight: -0.4 },
      { memory_id: 'm_4', event: 'criticize', quote: 'Julia 又说鱼鱼', at: iso('2026-11-26T00:00:00Z'), weight: -1 },
    ],
    confidence: 'medium', valence: -0.31, intensity: 0.7,
  });
  // Jellyfish：故意留一条 affect 行（它和鱼鱼共用「鱼鱼」名字），用来钉 whois 不再展示自评。
  affectRow(db, 141, {
    evidence: [{ memory_id: 'm_5', event: 'praise', quote: 'Jellyfish 夸鱼鱼', at: iso('2026-11-27T00:00:00Z'), weight: 1 }],
    confidence: 'low', valence: 1, intensity: 0.6,
  });
  // LowPerson：只有一条证据 → low，文案带「样本不足，仅供参考」。
  affectRow(db, 142, {
    evidence: [{ memory_id: 'm_6', event: 'praise', quote: 'LowPerson 夸鱼鱼', at: iso('2026-11-27T00:00:00Z'), weight: 1 }],
    confidence: 'low', valence: 1, intensity: 0.6,
  });
  // Anri：判过但两次不一致 → unknown 且无证据，文案「样本不足」。
  affectRow(db, 102, { evidence: [], confidence: 'unknown', valence: 0, intensity: 0 });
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
    whoisAttitude,
  };
  const store = await readyStore(cfg);
  const tools = [];
  const ctx = { tools: { register: (t) => tools.push(t) }, logger: { info() {}, warn() {} } };
  registerStoreTools(ctx, store, cfg);
  const tool = tools.find((t) => t.name === 'memory_entity');
  return { store, tool, dbPath, dir };
}

test('态度三档与样本不足文案', async () => {
  assert.equal(attitudeLabelOf(0.6), '正面');
  assert.equal(attitudeLabelOf(-0.6), '偏负面');
  assert.equal(attitudeLabelOf(0.02), '中性');
  const line = formatWhoisAttitude({
    label: '偏负面', valence: -0.3123, intensity: 0.5, confidence: 'low',
    evidenceCount: 2, latestAt: '2026-11-20', algoVersion: 'affect-v1', at: '',
  });
  assert.match(line, /^偏负面（valence -0\.31，证据 2 条，最近 2026-11-20）/);
  assert.match(line, /样本不足，仅供参考/);
  assert.match(formatWhoisAttitude({
    label: '中性', valence: 0, intensity: 0, confidence: 'unknown',
    evidenceCount: 0, latestAt: '', algoVersion: 'affect-v1', at: '',
  }), /样本不足$/);
  // high / medium 不补样本不足，四档文案各走各的
  for (const confidence of ['high', 'medium']) {
    const text = formatWhoisAttitude({
      label: '正面', valence: 0.8, intensity: 0.9, confidence,
      evidenceCount: 3, latestAt: '2026-11-28', algoVersion: 'affect-v1', at: '',
    });
    assert.ok(!text.includes('样本不足'), `${confidence} 不该写样本不足`);
  }
});

test('whois 态度段：低/未知置信文案、没行写还没有足够记录、at 重算不改库', async () => {
  const { store, tool, dbPath } = await makeWhoisStore();
  const now = await tool.execute({ name: 'Julia' }, {});
  const nowText = tool.output.render({}, now)[0].text;
  assert.match(nowText, /态度 偏负面（valence -0\.31/);
  assert.match(nowText, /证据 4 条/);
  assert.ok(now.identity.attitude);
  assert.equal(now.identity.attitude.label, '偏负面');
  // attitude 边若存在也不混进关系清单（这里没建边，只钉「态度单独成行」）
  assert.ok(!now.identity.relations.some((r) => r.kind === 'attitude'));

  // 鱼鱼自己的实体（主实体 + sbi:player 鱼鱼 的 Jellyfish）：不出态度段，不显示自评。
  assert.equal(await isFishSelfEntity(store.db(), 141, 99), true);
  const jelly = await tool.execute({ name: 'Jellyfish也是鱼' }, {});
  const jellyText = tool.output.render({}, jelly)[0].text;
  assert.equal(jelly.identity.attitude, undefined, 'Jellyfish 是鱼鱼的 sbi 身份，不出态度段');
  assert.ok(!jellyText.includes('态度'));
  const fish = await tool.execute({ name: '鱼鱼' }, {});
  const fishText = tool.output.render({}, fish)[0].text;
  assert.equal(fish.identity.attitude, undefined, '查鱼鱼本人不出态度段');
  assert.ok(!fishText.includes('态度'));

  const low = await tool.execute({ name: 'LowPerson' }, {});
  const lowText = tool.output.render({}, low)[0].text;
  assert.match(lowText, /态度 正面（valence 1\.00，证据 1 条/);
  assert.match(lowText, /样本不足，仅供参考/);

  const anri = await tool.execute({ name: 'Anri' }, {});
  const anriText = tool.output.render({}, anri)[0].text;
  assert.match(anriText, /态度 中性/);
  assert.match(anriText, /样本不足/);

  // 没有 affect 行的人：不硬造，写「还没有足够记录」
  const db = new DatabaseSync(dbPath);
  db.prepare("INSERT INTO entities(id,norm,display,etype) VALUES(7,?, 'Nobody','person')").run(norm('Nobody'));
  db.prepare("INSERT INTO person_names(entity_id,scope,norm,display,kind,confidence) VALUES(7,'global',?,'Nobody','nickname',0.9)").run(norm('Nobody'));
  db.close();
  const nobody = await tool.execute({ name: 'Nobody' }, {});
  const nobodyText = tool.output.render({}, nobody)[0].text;
  assert.match(nobodyText, /态度 还没有足够记录/);
  assert.equal(nobody.identity.attitude.label, '还没有足够记录');

  // at：10-15 只有 10-01 的正事件 → 正面，与现在不同；库里 valence 仍是 -0.31。
  const past = await tool.execute({ name: 'Julia', at: '2026-10-15T00:00:00Z' }, {});
  const pastText = tool.output.render({}, past)[0].text;
  assert.match(pastText, /态度 正面（valence 1\.00，证据 1 条，最近 2026-10-01/);
  assert.match(pastText, /按 2026-10-15T00:00:00\.000Z 时点重算/);
  assert.notEqual(past.identity.attitude.valence, now.identity.attitude.valence);
  const check = new DatabaseSync(dbPath, { readOnly: true });
  try {
    const row = check.prepare('SELECT valence, confidence FROM person_affect WHERE src_entity_id=1 AND dst_entity_id=99').get();
    assert.equal(Number(row.valence), -0.31, 'at 只展示，不写库');
    assert.equal(String(row.confidence), 'medium');
  } finally {
    check.close();
  }
});

test('开关关：whois 回到一期输出，不出现态度段', async () => {
  const { tool } = await makeWhoisStore({ whoisAttitude: false });
  const out = await tool.execute({ name: 'Julia' }, {});
  const text = tool.output.render({}, out)[0].text;
  assert.equal(out.identity.attitude, undefined);
  assert.ok(!text.includes('态度'));
});

/* ---------- co-player ---------- */

function makeCoPlayerDb({ withSbi = true } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-co-player-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(DDL);
  for (const sql of RELATION_DDL) db.exec(sql);
  const k = db.prepare('INSERT INTO relation_kinds(kind,label,direction,source,note,version) VALUES(?,?,?,?,?,1)');
  for (const x of RELATION_KINDS) k.run(x.kind, x.label, x.direction, x.source, x.note);
  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype) VALUES(?,?,?,?)');
  ent.run(1, norm('Julia'), 'Julia', 'person');
  ent.run(2, norm('Anri'), 'Anri', 'person');
  ent.run(3, norm('十字'), '十字', 'person');
  ent.run(4, norm('红白'), '红白', 'person');
  // 纯角色实体：norm 在 person_plays.role_norm 里，没有硬键 → 不该成为 co-player 端点
  ent.run(9, norm('安娜'), '安娜', 'person');
  const name = db.prepare(
    `INSERT INTO person_names(entity_id,scope,norm,display,kind,evidence,confidence)
     VALUES(?,?,?,?,?,'',?)`,
  );
  name.run(1, 'global', norm('Julia'), 'Julia', 'nickname', 0.9);
  name.run(2, 'global', norm('Anri'), 'Anri', 'nickname', 0.9);
  name.run(3, 'global', norm('十字'), '十字', 'nickname', 0.9);
  name.run(4, 'global', norm('红白'), '红白', 'nickname', 0.9);
  const play = db.prepare('INSERT INTO person_plays(entity_id,camp_id,role_norm,role_disp,source) VALUES(?,?,?,?,\'speaker\')');
  play.run(1, 'camp-a', norm('甲'), '甲');
  play.run(2, 'camp-a', norm('乙'), '乙');
  play.run(9, 'camp-a', norm('安娜'), '安娜'); // 纯角色混进 person_plays：要剔除
  play.run(1, 'camp-b', norm('甲二'), '甲二');
  play.run(3, 'camp-b', norm('丙'), '丙');
  play.run(2, 'camp-c', norm('乙二'), '乙二');
  // 两端同一人：同一团里同一个人两个角色 → 不产生自环
  play.run(1, 'camp-d', norm('甲三'), '甲三');
  play.run(1, 'camp-d', norm('甲四'), '甲四');
  // 空 camp_id 不算同团
  play.run(1, '', norm('空'), '空');
  play.run(3, '', norm('空二'), '空二');
  let sbiPath = '';
  if (withSbi) {
    sbiPath = path.join(dir, 'kb.db');
    const sbi = new DatabaseSync(sbiPath);
    sbi.exec('CREATE TABLE chunks(id INTEGER PRIMARY KEY, camp_id TEXT, kind TEXT, text TEXT)');
    const ins = sbi.prepare('INSERT INTO chunks(camp_id,kind,text) VALUES(?,?,?)');
    ins.run('camp-a', 'post', '甲|Julia: 一\n乙|Anri: 二\n安娜|红白: 三\n大义灭亲|bug骰: 四');
    sbi.close();
  }
  return { db, dbPath, dir, sbiPath };
}

test('co-player：全量重算幂等、只连 person 实体、两端同一人跳过', async () => {
  const { db, sbiPath } = makeCoPlayerDb();
  const derived = await deriveCoPlayer(db, { sbiDbPath: sbiPath, storePath: '' });
  const keys = derived.pairs.map((p) => `${p.a}|${p.b}|${p.camps.join(',')}`);
  // camp-a: 1-2（9 是纯角色剔除；sbi 把 4 红白补进来 → 1-4、2-4）
  // camp-b: 1-3；camp-c 只有 1 人；camp-d 同一人两角色 → 不产生自环；空 camp 不算
  assert.deepEqual(keys, ['1|2|camp-a', '1|3|camp-b', '1|4|camp-a', '2|4|camp-a']);
  assert.equal(derived.sbiPlayers, 1);
  assert.equal(derived.sbiCamps, 1);

  const first = await recalcCoPlayer(db, { sbiDbPath: sbiPath, log: null });
  assert.equal(first.inserted, 4);
  assert.equal(first.rows, 4);
  const again = await recalcCoPlayer(db, { sbiDbPath: sbiPath, log: null });
  assert.equal(again.inserted, 4);
  assert.equal(again.rows, first.rows, '跑两次行数一致');
  assert.equal(again.pairs.length, first.pairs.length);

  const rows = db.prepare("SELECT src_entity_id, dst_entity_id, scope FROM person_relations WHERE kind='co-player'").all();
  assert.equal(rows.length, 4);
  for (const r of rows) {
    assert.notEqual(Number(r.src_entity_id), 9, '纯角色不当端点');
    assert.notEqual(Number(r.dst_entity_id), 9, '纯角色不当端点');
    assert.notEqual(Number(r.src_entity_id), Number(r.dst_entity_id), '没有自环');
  }
  assert.ok(!rows.some((r) => String(r.scope) === ''), '空 camp_id 不算同团');
  db.close();
});

test('co-player：sbi 库不在也能按 person_plays 重算，纯角色仍被剔除', async () => {
  const { db, dir } = makeCoPlayerDb({ withSbi: false });
  const derived = await deriveCoPlayer(db, { sbiDbPath: path.join(dir, 'missing.db') });
  assert.deepEqual(derived.pairs.map((p) => `${p.a}|${p.b}`), ['1|2', '1|3']);
  const out = await recalcCoPlayer(db, { sbiDbPath: path.join(dir, 'missing.db') });
  assert.equal(out.rows, 2);
  db.close();
});
