/**
 * gm-of 13 条落库（明细 §六/§9.4）：src=Anri、dst=团实体（没有就 dst_label 记团名）、
 * 幂等重跑不变；芙露 #1547 同时提成 person 并补名字行。
 *
 * 库是 tmpdir 里的文件（seedPersonRelations 收路径），表结构最小化：
 * entities / person_plays / person_names / memories / person_relations / relation_kinds。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { RELATION_DDL, RELATION_KINDS } from '../scripts/apply-person-schema.mjs';
import { seedPersonRelations, GM_OF_EDGES, FULU } from '../scripts/seed-person-relations.mjs';
import { liveRelationsOf, whoisRelationsOf, formatRelationForViewer } from '../lib/person-relation.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';

const norm = (s) => normalizeEntity(String(s)).norm;

const DDL = `
CREATE TABLE entities (id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', aliases_note TEXT NOT NULL DEFAULT '',
  attrs TEXT NOT NULL DEFAULT '{}', first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  mem_count INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE memories (id TEXT PRIMARY KEY, text TEXT NOT NULL, ts TEXT, status TEXT DEFAULT 'active',
  validFrom TEXT, entities TEXT);
CREATE TABLE person_identifiers (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, namespace TEXT NOT NULL,
  scope TEXT NOT NULL DEFAULT '', key TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 1.0,
  valid_from TEXT NOT NULL DEFAULT '', valid_to TEXT NOT NULL DEFAULT '', UNIQUE(namespace, scope, key));
CREATE TABLE person_names (id INTEGER PRIMARY KEY, entity_id INTEGER REFERENCES entities(id), scope TEXT NOT NULL,
  norm TEXT NOT NULL, display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 0.5, first_seen TEXT, last_seen TEXT);
CREATE TABLE person_plays (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL,
  role_norm TEXT NOT NULL, role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);`;

function makeDbFile() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-gmof-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(DDL);
  for (const sql of RELATION_DDL) db.exec(sql);
  const ins = db.prepare('INSERT INTO relation_kinds(kind,label,direction,source,note,version) VALUES(?,?,?,?,?,1)');
  for (const k of RELATION_KINDS) ins.run(k.kind, k.label, k.direction, k.source, k.note);
  const ent = db.prepare('INSERT INTO entities(id,norm,display,etype,mem_count) VALUES(?,?,?,?,?)');
  ent.run(1, norm('Julia'), 'Julia', 'person', 30);
  ent.run(99, norm('鱼鱼'), '鱼鱼', 'person', 50);
  ent.run(102, norm('Anri'), 'Anri', 'person', 20);
  ent.run(141, norm('Jellyfish也是鱼'), 'Jellyfish也是鱼', 'person', 15);
  ent.run(638, norm('凯瑟琳'), '凯瑟琳', 'person', 1);
  ent.run(6519, norm('安奇'), '安奇', 'person', 1);
  ent.run(1547, norm('芙露'), '芙露', 'unknown', 2);
  // 7 个已实体化的团（etype 本来就三种）
  ent.run(4821, norm('sky-post'), 'sky-post', 'repo', 1);
  ent.run(5676, norm('white-feather'), 'white-feather', 'org', 1);
  ent.run(6512, norm('butt-bloom'), 'butt-bloom', 'config', 1);
  ent.run(4744, norm('squirrel'), 'squirrel', 'project', 1);
  ent.run(5793, norm('future-land'), 'future-land', 'project', 1);
  ent.run(5675, norm('little-witch'), 'little-witch', 'org', 1);
  ent.run(4909, norm('gold-rush'), 'gold-rush', 'org', 1);
  const mem = db.prepare('INSERT INTO memories(id,text,ts,status) VALUES(?,?,?,?)');
  mem.run('m_mwr33gkt_baoi', 'Anri 在 SBI 语料中主持多个团，至少包括《天空邮局》《长颈鹿窃案》等', '2026-11-22T00:13:51.917Z', 'active');
  mem.run('m_mw8t71cj_j8sp', '主群 BD816D36C5D621AB29FFB148BC33A175 的群主是 Anri，Anri 同时担任《天空邮局》的 GM 与主持人', '2026-11-09T05:16:51.475Z', 'active');
  mem.run('m_mwre7fo0_8guf', '《天空邮局》第19章：芙露发现养父（机械师老爷爷）正是屠龙凶手', '2026-11-22T05:24:53.136Z', 'active');
  db.close();
  return { dbPath, dir };
}

test('gm-of 13 条：7 条填团实体、6 条只记团名；幂等重跑 changes=0', async () => {
  const { dbPath } = makeDbFile();
  const first = seedPersonRelations(dbPath, { apply: true, logger: () => {} });
  assert.equal(first.stats.gmOf.inserted, 13, 'B2–B14 全部落库');
  assert.equal(first.stats.gmOf.skipped ? Object.keys(first.stats.gmOf.skipped).length : 0, 0, '没有 skip');

  const db = new DatabaseSync(dbPath);
  const rows = db.prepare(
    "SELECT src_entity_id, dst_entity_id, dst_label, scope, status FROM person_relations WHERE kind='gm-of' AND valid_to=''",
  ).all();
  assert.equal(rows.length, 13);
  const withEntity = rows.filter((r) => r.dst_entity_id !== null);
  const withLabel = rows.filter((r) => r.dst_entity_id === null);
  assert.equal(withEntity.length, 7, '7 个团已有实体');
  assert.equal(withLabel.length, 6, '6 个团没建实体，只记团名');
  assert.ok(rows.every((r) => Number(r.src_entity_id) === 102 && r.status === 'active'));
  assert.deepEqual(
    new Set(withLabel.map((r) => String(r.dst_label))),
    new Set(['长颈鹿窃案', 'CAUTION！血与聚光灯', '末置天穹', '被解救的姜巴', '镜花奇谭', '鼠']),
  );
  const sky = rows.find((r) => String(r.scope) === 'c:sky-post');
  assert.equal(Number(sky.dst_entity_id), 4821, '有实体的团填 entity id');
  assert.equal(String(sky.dst_label), '天空邮局', '实体端点也带团名，whois 优先显示人话');
  db.close();

  const second = seedPersonRelations(dbPath, { apply: true, logger: () => {} });
  assert.equal(second.stats.changes, 0, '重跑不变');
  assert.equal(second.stats.gmOf.inserted, 0);
});

test('whois：gm-of 显示成「团《…》」，不把团名当人；芙露提成 person 后解析得到', async () => {
  const { dbPath } = makeDbFile();
  seedPersonRelations(dbPath, { apply: true, logger: () => {} });
  const db = new DatabaseSync(dbPath);
  const lines = whoisRelationsOf(db, 102).map((e) => formatRelationForViewer(e, 102));
  const gm = lines.filter((l) => l.includes('GM 带的团'));
  assert.equal(gm.length, 13);
  assert.ok(gm.some((l) => l.startsWith('与 团《天空邮局》：GM 带的团→ @ c:sky-post')), '团端点带团名与「团」标记');
  assert.ok(gm.every((l) => !l.startsWith('与 天空邮局：')), '不再把团名读成人');

  // 芙露：etype 提到 person、person_names 有行，kin 边能被 whois 读到
  const fulu = db.prepare('SELECT etype FROM entities WHERE id=?').get(FULU.id);
  assert.equal(String(fulu.etype), 'person');
  const nameRow = db.prepare('SELECT display, scope FROM person_names WHERE entity_id=? AND norm=?').get(FULU.id, norm('芙露'));
  assert.equal(String(nameRow.display), '芙露');
  assert.equal(String(nameRow.scope), 'c:sky-post');
  const kin = liveRelationsOf(db, FULU.id).filter((e) => e.kind === 'kin');
  assert.equal(kin.length, 1);
  assert.match(formatRelationForViewer(kin[0], FULU.id), /^与 养父：亲属\/拟亲缘→ @ c:sky-post/);

  const again = seedPersonRelations(dbPath, { apply: true, logger: () => {} });
  assert.equal(again.stats.promote, 0, '芙露提升幂等');
  db.close();
});

test('GM_OF_EDGES 清单与候选稿一致：13 条、B2–B14、camp 不重复', async () => {
  assert.equal(GM_OF_EDGES.length, 13);
  assert.deepEqual(GM_OF_EDGES.map((e) => e.key), ['B2', 'B3', 'B4', 'B5', 'B6', 'B7', 'B8', 'B9', 'B10', 'B11', 'B12', 'B13', 'B14']);
  assert.equal(new Set(GM_OF_EDGES.map((e) => e.camp)).size, 13);
  assert.equal(GM_OF_EDGES.filter((e) => e.dst !== null).length, 7);
});
