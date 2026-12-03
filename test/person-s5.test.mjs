/**
 * S5：未命中近似 top3 / 夜间待审名字重算 / 待审清单 / 周指标。
 *
 * 全程离线：tmpdir 里手写最小库（entities + person_* + entity_surface + memory_entity + entity_issue），
 * 不碰真库、不调模型、不上向量。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { nearBasisOf, personResolverOf } from '../lib/person-resolve.js';
import { resolvePendingNames, scanPendingNameIssues } from '../lib/person-maintain.js';
import { computePersonMetrics, formatPersonMetrics, weekKeyOf } from '../lib/person-metrics.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';

const norm = (s) => normalizeEntity(String(s)).norm;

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
CREATE TABLE entity_surface (
  surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL,
  source TEXT NOT NULL, count INTEGER NOT NULL DEFAULT 0, first_seen TEXT NOT NULL DEFAULT '',
  last_seen TEXT NOT NULL DEFAULT '', flag TEXT NOT NULL DEFAULT '',
  scope TEXT NOT NULL DEFAULT 'global', UNIQUE(norm, surface)) WITHOUT ROWID;
CREATE TABLE memory_entity (
  memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  attrs TEXT NOT NULL DEFAULT '{}', PRIMARY KEY (memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE entity_issue (
  memory_id TEXT NOT NULL DEFAULT '', entity_norm TEXT NOT NULL, raw_name TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL,
  PRIMARY KEY (memory_id, entity_norm, reason)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
`;

function makeDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-person-s5-'));
  const db = new DatabaseSync(path.join(dir, 'memory.db'));
  db.exec(DDL);
  db.exec("INSERT INTO meta(key,value) VALUES('person_schema_version','1'),('entity_surface_epoch','1')");
  const ent = db.prepare('INSERT INTO entities(id, norm, display, etype, status) VALUES (?, ?, ?, ?, ?)');
  ent.run(1, norm('Julia'), 'Julia', 'person', 'active');
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person', 'active');
  ent.run(141, norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'person', 'active');
  ent.run(200, norm('旧人'), '旧人', 'person', 'merged');
  ent.run(300, norm('多名字'), '多名字', 'person', 'active');
  const name = db.prepare(
    `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
     VALUES (?, ?, ?, ?, ?, '', ?)`,
  );
  name.run(99, 'global', norm('鱼鱼'), '鱼鱼', 'nickname', 0.9);
  name.run(141, 'global', norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'nickname', 0.9);
  name.run(141, 'global', norm('肥黄'), '肥黄', 'epithet', 0.6);
  name.run(141, 'c:white-feather', norm('鱼鱼'), '鱼鱼', 'speaker', 0.8);
  name.run(300, 'global', norm('别名甲'), '别名甲', 'alias', 0.8);
  name.run(300, 'global', norm('别名乙'), '别名乙', 'alias', 0.8);
  name.run(200, 'global', norm('旧人'), '旧人', 'alias', 0.8);
  const surface = db.prepare(
    `INSERT INTO entity_surface(surface, norm, entity_id, source, count) VALUES (?, ?, ?, 'gate', 1)`,
  );
  surface.run('肥黄姐姐', norm('肥黄姐姐'), 141);
  surface.run('Jellyfish', norm('jellyfish'), 141);
  // 待审：一个能在 scope 内命中（重算能解），一个查无此人，一个只有近似写法（重算解不出）
  name.run(null, 'c:white-feather', norm('鱼鱼'), '鱼鱼', 'epithet', 0.4);
  name.run(null, 'global', norm('zzzzqqq'), 'zzzzqqq', 'epithet', 0.4);
  name.run(null, 'global', norm('肥黄姐姐姐'), '肥黄姐姐姐', 'epithet', 0.4);
  // 待审清单的四类各造 1 条
  name.run(null, 'global', norm('低置信待审'), '低置信待审', 'epithet', 0.3);
  name.run(1, 'g:g1', norm('撞名'), '撞名', 'nickname', 0.8);
  name.run(99, 'g:g1', norm('撞名'), '撞名', 'nickname', 0.8);
  return db;
}

test('nearBasisOf：前缀 / 包含 / 编辑距离各认一种，两字串不蹭长度差 3 倍以上的名字', async () => {
  assert.equal(nearBasisOf('肥黄姐姐姐', '肥黄姐姐')?.basis, 'prefix');
  assert.equal(nearBasisOf('jellyfish也是魚', 'jellyfish也是鱼')?.basis, 'edit');
  assert.equal(nearBasisOf('xx肥黄xx', '肥黄')?.basis, 'contains');
  assert.equal(nearBasisOf('zzzzqqq', '某个完全不相干的名字'), null);
  // 「sh」「qq」这类两字串：长串超过 3 倍就不算近似
  assert.equal(nearBasisOf('sh', 'jellyfish也是鱼'), null);
  assert.equal(nearBasisOf('qq', 'zzzzqqq'), null);
  assert.equal(nearBasisOf('同名', '同名'), null);
});

test('resolve 未命中给近似 top3，命中时不带近似候选', async () => {
  const db = makeDb();
  const r = personResolverOf(db);
  const miss = await r.resolve('肥黄姐姐姐', 'global');
  assert.equal(miss.path, 'none');
  assert.ok(miss.candidates.length >= 1 && miss.candidates.length <= 3);
  assert.equal(miss.candidates[0].entityId, 141);
  assert.equal(miss.candidates[0].near, 'prefix');
  const far = await r.resolve('zzzzqqq', 'global');
  assert.equal(far.path, 'none');
  assert.equal(far.candidates.length, 0);
  const hit = await r.resolve('肥黄', 'global');
  assert.equal(hit.path, 'hit_name');
  assert.equal(hit.entityId, 141);
  assert.equal(hit.candidates[0].near, undefined);
  // 待审行自身不能把解析卡成 ambiguous（夜间重算的前提）
  const again = await r.resolve('肥黄姐姐姐', 'global');
  assert.equal(again.path, 'none');
});

test('resolvePendingNames：命中改指、解析不出的留待审，连跑两次数字不变', async () => {
  const db = makeDb();
  const first = await resolvePendingNames(db, { now: Date.now() });
  assert.equal(first.scanned, 4); // 鱼鱼(c:) / zzzzqqq / 肥黄姐姐姐 / 低置信待审
  assert.equal(first.resolved, 1); // scope 内「鱼鱼」命中 Jellyfish
  assert.equal(first.unresolved, 3);
  const snapshot = () => db.prepare(
    'SELECT id, entity_id, confidence, evidence FROM person_names ORDER BY id',
  ).all();
  const afterFirst = snapshot();
  const second = await resolvePendingNames(db, { now: Date.now() });
  assert.equal(second.scanned, 3, '已解掉的不再算待审');
  assert.equal(second.resolved, 0);
  assert.deepEqual(snapshot(), afterFirst, '第二次跑表内容不变');
  assert.equal(afterFirst.filter((r) => r.entity_id === 141 && r.evidence.startsWith('pending_resolve')).length, 1);
});

test('resolvePendingNames dryRun 只算不写', async () => {
  const db = makeDb();
  const before = db.prepare('SELECT count(*) AS n FROM person_names WHERE entity_id IS NULL').get().n;
  const out = await resolvePendingNames(db, { dryRun: true });
  assert.equal(out.resolved, 1);
  assert.equal(db.prepare('SELECT count(*) AS n FROM person_names WHERE entity_id IS NULL').get().n, before);
});

test('P0-7 外层事务里重算待审名字：不重复 BEGIN，失败只回滚重算这一段', async () => {
  const db = makeDb();
  db.exec('BEGIN IMMEDIATE');
  db.exec("INSERT INTO meta(key,value) VALUES('outer_marker','1')");
  const out = await resolvePendingNames(db, { now: Date.now() });
  assert.equal(out.resolved, 1);
  db.exec('COMMIT');
  assert.equal(String(db.prepare("SELECT value FROM meta WHERE key='outer_marker'").get().value), '1',
    '外层事务的写入要跟重算一起提交');

  // 写失败时只回滚重算这一段，外层事务还能继续用
  const db2 = makeDb();
  db2.exec(`CREATE TRIGGER boom BEFORE UPDATE ON person_names WHEN NEW.entity_id IS NOT NULL
    BEGIN SELECT RAISE(ABORT,'boom'); END;`);
  db2.exec('BEGIN IMMEDIATE');
  db2.exec("INSERT INTO meta(key,value) VALUES('outer_marker2','1')");
  await assert.rejects(async () => { await resolvePendingNames(db2, { now: Date.now() }); }, /boom/);
  assert.equal(db2.isTransaction, true, '外层事务不许被这次失败一起回滚');
  db2.exec('COMMIT');
  assert.equal(String(db2.prepare("SELECT value FROM meta WHERE key='outer_marker2'").get().value), '1');
  db.close();
  db2.close();
});

test('scanPendingNameIssues：四类各报一条，只读不写', async () => {
  const db = makeDb();
  const before = db.prepare('SELECT count(*) AS n FROM person_names').get().n;
  const scan = await scanPendingNameIssues(db);
  assert.equal(scan.pending, 4);
  assert.equal(scan.counts.pending_low_confidence, 4); // 四条待审的 confidence 都 < 0.5
  assert.equal(scan.counts.scope_conflict, 1);          // g:g1/撞名 → 1 与 99
  assert.equal(scan.counts.multi_global, 2);            // 141 挂 Jellyfish也是鱼/肥黄；300 挂 别名甲/别名乙
  assert.equal(scan.counts.points_merged, 1);           // 「旧人」指向 merged 200
  assert.equal(db.prepare('SELECT count(*) AS n FROM person_names').get().n, before);
});

test('周指标：四个数按结构化字段算，行格式固定可 grep', async () => {
  const db = makeDb();
  db.exec(`INSERT INTO memory_entity(memory_id, entity_id, attrs) VALUES
    ('m1', 141, '{"resolve":"ambiguous","resolve_confidence":"0.5"}'),
    ('m2', 141, '{"resolve":"hit_name","resolve_confidence":"0.5"}'),
    ('m3', 141, '{"resolve":"hit_name","resolve_confidence":"0.9"}')`);
  db.exec(`INSERT INTO entity_issue(memory_id, entity_norm, raw_name, reason, created_at) VALUES
    ('m4','x','x','person_unresolved','2026-11-28'),
    ('m5','y','y','person_ambiguous','2026-11-28'),
    ('m6','z','z','not_in_source','2026-11-28')`);
  const m = computePersonMetrics(db, new Date('2026-11-28T10:00:00+08:00'));
  assert.equal(m.week, '2026-W48');
  assert.equal(m.ambiguous, 1);
  assert.equal(m.needs_confirm, 1);
  assert.equal(m.person_issue, 2);
  assert.equal(m.resolved, 3);
  assert.equal(m.unresolved_rate, 0.4); // 2 / (3 + 2)
  assert.equal(m.pending_names, 4);
  const line = formatPersonMetrics(m);
  for (const key of ['week=2026-W48', 'ambiguous=1', 'needs_confirm=1', 'person_issue=2', 'unresolved_rate=0.4']) {
    assert.ok(line.includes(key), `缺 ${key}：${line}`);
  }
  assert.equal(weekKeyOf(new Date('2026-01-01T12:00:00+08:00')), '2026-W01');
});
