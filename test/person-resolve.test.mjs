/**
 * 人物解析 S4：resolve 各分支 / scope 隔离 / 歧义 / 缓存失效 / 角色反查。
 *
 * 全程离线：tmpdir 里手写最小库（entities + person_* + memory_entity），不碰真库、不调模型。
 * 库是「Jellyfish 案例 + 女仆」的缩样：两个实体都叫「鱼鱼」，但落在不同 scope。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { resolvePerson, personResolverOf, PersonResolver } from '../lib/person-resolve.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';

const DDL = `
CREATE TABLE entities (
  id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', attrs TEXT NOT NULL DEFAULT '{}',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE person_identifiers (
  id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, namespace TEXT NOT NULL,
  scope TEXT NOT NULL DEFAULT '', key TEXT NOT NULL, source TEXT NOT NULL,
  confidence REAL NOT NULL DEFAULT 1.0, valid_from TEXT NOT NULL DEFAULT '', valid_to TEXT NOT NULL DEFAULT '',
  UNIQUE(namespace, scope, key));
CREATE TABLE person_names (
  id INTEGER PRIMARY KEY, entity_id INTEGER REFERENCES entities(id), scope TEXT NOT NULL,
  norm TEXT NOT NULL, display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 0.5, first_seen TEXT, last_seen TEXT);
CREATE TABLE person_plays (
  id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL,
  role_norm TEXT NOT NULL, role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
CREATE TABLE memory_entity (
  memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  attrs TEXT NOT NULL DEFAULT '{}', PRIMARY KEY (memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
`;

const norm = (s) => normalizeEntity(String(s)).norm;

function makeDb({ personTables = true } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-presolve-'));
  const db = new DatabaseSync(path.join(dir, 'memory.db'));
  db.exec(DDL);
  db.exec("INSERT INTO meta(key,value) VALUES('person_schema_version','1'),('entity_surface_epoch','3')");
  const ent = db.prepare('INSERT INTO entities(id, norm, display, etype) VALUES (?, ?, ?, ?)');
  ent.run(1, norm('Julia'), 'Julia', 'person');
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person');            // 女仆：global「鱼鱼」
  ent.run(141, norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'person'); // 跑团：c: 下叫「鱼鱼」
  ent.run(638, norm('凯瑟琳'), '凯瑟琳', 'person');        // 角色实体（饰演表里是名字，不是人）
  const name = db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (?, ?, ?, ?, ?, '', ?)`,
  );
  name.run(99, 'global', norm('鱼鱼'), '鱼鱼', 'nickname', 0.9);
  name.run(99, 'global', norm('小鱼'), '小鱼', 'alias', 0.7);
  name.run(141, 'global', norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'nickname', 0.9);
  name.run(141, 'global', norm('肥黄'), '肥黄', 'epithet', 0.6);
  name.run(141, 'c:sky-post', norm('鱼鱼'), '鱼鱼', 'speaker', 0.8);
  name.run(141, 'c:white-feather', norm('鱼鱼'), '鱼鱼', 'speaker', 0.8);
  const ident = db.prepare(
    `INSERT INTO person_identifiers(entity_id, namespace, scope, key, source, confidence) VALUES (?, ?, ?, ?, ?, ?)`,
  );
  ident.run(1, 'qq:group', 'BD816D36C5D621AB29FFB148BC33A175', '64532D871A10E466D163FD001524AD83', 'members.json', 1.0);
  ident.run(141, 'qq:group', 'BD816D36C5D621AB29FFB148BC33A175', '787F4EB67CFE2708BD1962BB6AB75BB1', 'members.json', 1.0);
  ident.run(141, 'sbi:player', '', '鱼鱼', 'pc_player.json', 0.9);
  const play = db.prepare(
    'INSERT INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES (?, ?, ?, ?, ?, ?)',
  );
  play.run(141, 'old-fashioned', norm('凯瑟琳-库珀'), '凯瑟琳-库珀', 'sbi:speaker', 0.8);
  play.run(141, 'sky-post', norm('小笨蛋'), '小笨蛋', 'sbi:speaker', 0.8);
  play.run(638, 'old-fashioned', norm('凯瑟琳'), '凯瑟琳', 'sbi:speaker', 0.8);
  const me = db.prepare('INSERT INTO memory_entity(memory_id, entity_id) VALUES (?, ?)');
  me.run('m1', 99);
  me.run('m2', 141);
  me.run('m3', 141);
  if (!personTables) {
    db.exec('DROP TABLE person_identifiers; DROP TABLE person_names; DROP TABLE person_plays;');
  }
  return db;
}

test('硬键：群 openid 命中，哪怕名字指向别人', async () => {
  const db = makeDb();
  const r = await resolvePerson(db, '随便什么写法', 'global', {
    openid: '787F4EB67CFE2708BD1962BB6AB75BB1',
    groupOpenid: 'BD816D36C5D621AB29FFB148BC33A175',
  });
  assert.equal(r.path, 'hit_identifier');
  assert.equal(r.entityId, 141);
  assert.match(r.reason, /qq:group/);
});

test('scope 隔离：同叫「鱼鱼」，global 是女仆，c:sky-post 是 Jellyfish', async () => {
  const db = makeDb();
  const global = await resolvePerson(db, '鱼鱼', 'global');
  assert.equal(global.entityId, 99, 'global 的「鱼鱼」归女仆');
  assert.equal(global.path, 'hit_name');

  const camp = await resolvePerson(db, '鱼鱼', 'c:sky-post');
  assert.equal(camp.entityId, 141, '跑团场合的「鱼鱼」归 Jellyfish');
  assert.equal(camp.path, 'hit_name');
  assert.match(camp.reason, /in scope/);

  // 没有该场合的名字行：退回 global 唯一命中，但把别的场合候选一起列出来
  const other = await resolvePerson(db, '鱼鱼', 'c:no-such-camp');
  assert.equal(other.entityId, 99);
  assert.equal(other.candidates.length, 2, '别的场合也叫这个名字的人要列出来');
  assert.ok(other.candidates.some((c) => c.entityId === 141));
});

test('歧义：同名两实体、场合都对不上 → ambiguous，不静默选一个', async () => {
  const db = makeDb();
  // 把「阿明」放进两个不同团的 scope，再用第三个团去查
  const ins = db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (?, ?, ?, ?, 'nickname', '', 0.7)`,
  );
  ins.run(99, 'c:camp-a', norm('阿明'), '阿明');
  ins.run(141, 'c:camp-b', norm('阿明'), '阿明');
  const r = await resolvePerson(db, '阿明', 'c:camp-c');
  assert.equal(r.path, 'ambiguous');
  assert.equal(r.entityId, null);
  assert.equal(r.candidates.length, 2);
  assert.deepEqual(r.candidates.map((c) => c.scope).sort(), ['c:camp-a', 'c:camp-b']);
});

test('歧义按场合定：同一写法在两个团各指一人，用 c:camp-b 查落到第二个人', async () => {
  const db = makeDb();
  const ins = db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (?, ?, ?, ?, 'nickname', '', 0.7)`,
  );
  ins.run(99, 'c:camp-a', norm('阿明'), '阿明');
  ins.run(141, 'c:camp-b', norm('阿明'), '阿明');
  assert.equal((await resolvePerson(db, '阿明', 'c:camp-a')).entityId, 99);
  assert.equal((await resolvePerson(db, '阿明', 'c:camp-b')).entityId, 141);
});

test('缓存失效：写一行名字后，下一次 resolve 立刻看得见', async () => {
  const db = makeDb();
  const resolver = new PersonResolver(db);
  assert.equal((await resolver.resolve('新绰号', 'global')).path, 'none', '先确认库里没有');

  db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (141, 'global', ?, '新绰号', 'epithet', '', 0.6)`,
  ).run(norm('新绰号'));
  const after = await resolver.resolve('新绰号', 'global');
  assert.equal(after.entityId, 141, '版本探测要发现行数变化并重读');
  assert.equal(after.path, 'hit_name');
});

test('recordName 幂等：同 (entity, scope, norm) 只留一行', async () => {
  const db = makeDb();
  const resolver = new PersonResolver(db);
  assert.equal(await resolver.recordName({ entityId: 141, scope: 'c:sky-post', display: '小鱼干', kind: 'epithet', confidence: 0.4 }), 'inserted');
  assert.equal(await resolver.recordName({ entityId: 141, scope: 'c:sky-post', display: '小鱼干', kind: 'epithet', confidence: 0.4 }), 'exists');
  const n = Number(db.prepare("SELECT count(*) AS n FROM person_names WHERE norm=?").get(norm('小鱼干')).n);
  assert.equal(n, 1);
});

test('角色反查演员：凯瑟琳-库珀 → Jellyfish，且不写进 person_names', async () => {
  const db = makeDb();
  const r = await resolvePerson(db, '凯瑟琳-库珀', 'global');
  assert.equal(r.path, 'hit_role');
  assert.equal(r.entityId, 141);
  assert.match(r.reason, /hit role/);
  // 角色名不当别名：resolve 只查，不改名字表
  const n = Number(db.prepare('SELECT count(*) AS n FROM person_names WHERE norm=?').get(norm('凯瑟琳-库珀')).n);
  assert.equal(n, 0);
});

test('entityIdsForQuery + memoryIdsOf：别名/角色/末 8 位 openid 都能反查到挂载记忆', async () => {
  const db = makeDb();
  const resolver = new PersonResolver(db);
  assert.deepEqual(await resolver.entityIdsForQuery('肥黄'), [141]);
  assert.deepEqual(await resolver.entityIdsForQuery('凯瑟琳-库珀'), [141]);
  assert.deepEqual(await resolver.entityIdsForQuery('787F4EB67CFE2708BD1962BB6AB75BB1'), [141]);
  assert.deepEqual(await resolver.entityIdsForQuery('75BB1'.toUpperCase()), [], '不足 8 位不猜');
  assert.deepEqual((await resolver.memoryIdsOf([141])).sort(), ['m2', 'm3']);
  // 「鱼鱼」两个实体都带出来：召回宁可多带，工具层再按场合挑
  assert.deepEqual((await resolver.entityIdsForQuery('鱼鱼')).sort((a, b) => a - b), [99, 141]);
});

test('profile：本名、别名、openid、饰演、挂载数齐', async () => {
  const db = makeDb();
  const p = await personResolverOf(db).profile(141);
  assert.ok(p);
  assert.equal(p.display, 'Jellyfish也是鱼');
  const names = [...new Set(p.names.map((n) => n.display))].sort();
  assert.deepEqual(names, ['Jellyfish也是鱼', '肥黄', '鱼鱼'].sort());
  assert.deepEqual(p.identifiers.map((i) => `${i.namespace}/${i.key}`).sort(), [
    'qq:group/787F4EB67CFE2708BD1962BB6AB75BB1',
    'sbi:player/鱼鱼',
  ].sort());
  assert.deepEqual(p.plays.map((x) => `${x.campId}:${x.role}`).sort(), ['old-fashioned:凯瑟琳-库珀', 'sky-post:小笨蛋'].sort());
  assert.equal(p.memCount, 2);
});

test('P0-6 跨域唯一命中只算可查询候选：needsConfirm，不落本场合 alias', async () => {
  const db = makeDb();
  // 只在 c:camp-x 有名字行、global 没有：c:camp-y 查它走「跨域唯一命中」分支
  db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (141, 'c:camp-x', ?, '只在此团', 'speaker', '', 0.8)`,
  ).run(norm('只在此团'));
  const resolver = personResolverOf(db);
  const r = await resolver.resolveAndRecord('只在此团', 'c:camp-y');
  assert.equal(r.entityId, 141);
  assert.equal(r.path, 'hit_name');
  assert.equal(r.confidence, 0.5, '跨域猜测置信压 0.5');
  assert.equal(r.needsConfirm, true);
  const rows = db.prepare('SELECT entity_id, kind, confidence FROM person_names WHERE scope=?').all('c:camp-y')
    .map((x) => ({ ...x }));
  assert.equal(rows.length, 1, '只落一行待审，不补本场合的已确认 alias');
  assert.equal(rows[0].entity_id, null, 'needs_confirm 的名字保持待审');
  assert.equal(rows[0].confidence, 0.5);
  // 第二次查：待审行不能把它变成「本场合精确命中」
  const again = await resolver.resolve('只在此团', 'c:camp-y');
  assert.equal(again.confidence, 0.5, '再查仍是低置信待确认');
  assert.equal(again.needsConfirm, true);
});

test('三表不在：resolve 返回 none，不抛（老库没跑 S1 时行为不变）', async () => {
  const db = makeDb({ personTables: false });
  const r = await resolvePerson(db, '鱼鱼', 'global');
  assert.equal(r.path, 'none');
  assert.equal(r.entityId, null);
  assert.equal(r.reason, 'no_person_tables');
  assert.deepEqual(await personResolverOf(db).entityIdsForQuery('鱼鱼'), []);
});

test('合并墓碑不参与解析：status=merged 的名字行跳过', async () => {
  const db = makeDb();
  db.exec("INSERT INTO entities(id, norm, display, etype, status) VALUES (6630, '小鸟游鱼见', '小鸟游鱼见', 'person', 'merged')");
  db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (6630, 'global', ?, '小鸟游鱼见', 'penname', '', 0.6)`,
  ).run(norm('小鸟游鱼见'));
  assert.equal((await resolvePerson(db, '小鸟游鱼见', 'global')).path, 'none', '合并墓碑不算命中');
});

test('P0-8 悬空非 NULL 的名字行当待审，不返回悬空 id', async () => {
  const db = makeDb();
  db.exec('PRAGMA foreign_keys = OFF'); // 造「悬空非 NULL」：实体 999 不存在
  db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (999, 'global', ?, '鬼名', 'alias', '', 0.9)`,
  ).run(norm('鬼名'));
  const r = await resolvePerson(db, '鬼名', 'global');
  assert.equal(r.entityId, null, '实体 999 不存在，不能拿悬空 id 当人');
  assert.notEqual(r.path, 'hit_name');
});

test('P0-8 墓碑演员的饰演沿合并链回到活人', async () => {
  const db = makeDb();
  db.exec(`
    CREATE TABLE entity_merge (
      id INTEGER PRIMARY KEY, src_entity INTEGER, dst_entity INTEGER, reason TEXT,
      evidence TEXT DEFAULT '{}', run_id TEXT DEFAULT '', created_at TEXT, undone_at TEXT DEFAULT '');
    INSERT INTO entity_merge(src_entity, dst_entity, reason, created_at) VALUES (141, 99, 'manual', '2026-11-01');
    UPDATE entities SET status='merged' WHERE id=141;
  `);
  const r = await resolvePerson(db, '凯瑟琳-库珀', 'c:old-fashioned');
  assert.equal(r.path, 'hit_role');
  assert.equal(r.entityId, 99, '141 已合到 99，饰演反查要给活人');
});

test('P0-8 饰演指向不存在实体：跳过，不返回悬空 id', async () => {
  const db = makeDb();
  db.prepare(
    'INSERT INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES (999, ?, ?, ?, ?, 0.8)',
  ).run('camp-z', norm('幽灵角色'), '幽灵角色', 'speaker');
  const r = await resolvePerson(db, '幽灵角色', 'c:camp-z');
  assert.equal(r.entityId, null, JSON.stringify(r));
});
