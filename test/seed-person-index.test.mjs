/**
 * 种子脚本（审计 P0-3 / P0-8 / P1 硬键、WAL）。
 *
 * 全部临时库：不读生产库、不连 kb 真库。库结构照 apply-person-schema 的 DDL，
 * entity_merge 照 apply-entity-surface.mjs 的 DDL（墓碑沿链找活终点要用）。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applyPersonSchema } from '../scripts/apply-person-schema.mjs';
import { seedPersonIndex } from '../scripts/seed-person-index.mjs';

const G1 = 'A'.repeat(32);
const G2 = 'B'.repeat(32);
const KEY_JULIA = '1'.repeat(32);
const KEY_JF = '2'.repeat(32);

const DDL = `
CREATE TABLE entities (
  id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'unknown', aliases_note TEXT NOT NULL DEFAULT '',
  attrs TEXT NOT NULL DEFAULT '{}', first_seen TEXT NOT NULL DEFAULT '',
  last_seen TEXT NOT NULL DEFAULT '', mem_count INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL DEFAULT 'active', UNIQUE(norm));
CREATE TABLE entity_surface (
  surface TEXT PRIMARY KEY, norm TEXT NOT NULL, entity_id INTEGER NOT NULL,
  source TEXT NOT NULL, count INTEGER NOT NULL DEFAULT 0,
  first_seen TEXT NOT NULL DEFAULT '', last_seen TEXT NOT NULL DEFAULT '',
  flag TEXT NOT NULL DEFAULT '', UNIQUE(norm, surface)) WITHOUT ROWID;
CREATE TABLE memory_entity (
  memory_id TEXT NOT NULL, entity_id INTEGER NOT NULL, role TEXT NOT NULL DEFAULT 'about',
  ts TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'active',
  attrs TEXT NOT NULL DEFAULT '{}', PRIMARY KEY(memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE entity_merge (
  id INTEGER PRIMARY KEY AUTOINCREMENT, src_entity INTEGER NOT NULL, dst_entity INTEGER NOT NULL,
  reason TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '{}', run_id TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL, undone_at TEXT NOT NULL DEFAULT '');
CREATE UNIQUE INDEX uq_entity_merge_src ON entity_merge(src_entity) WHERE undone_at='';
`;

function makeDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-seed-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(DDL);
  db.close();
  applyPersonSchema(dbPath, { logger: () => {} });
  return { dir, dbPath };
}

function tmpJson(dir, name, doc) {
  const p = path.join(dir, name);
  fs.writeFileSync(p, JSON.stringify(doc));
  return p;
}

function tmpKb(dir, rows) {
  const kbPath = path.join(dir, 'kb.db');
  const kb = new DatabaseSync(kbPath);
  kb.exec('CREATE TABLE chunks (id INTEGER PRIMARY KEY, camp_id TEXT NOT NULL, text TEXT NOT NULL);');
  const ins = kb.prepare('INSERT INTO chunks(camp_id, text) VALUES(?, ?)');
  for (const [camp, text] of rows) ins.run(camp, text);
  kb.close();
  return kbPath;
}

function q(dbPath, sql, ...args) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return db.prepare(sql).get(...args); } finally { db.close(); }
}

function all(dbPath, sql, ...args) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return db.prepare(sql).all(...args); } finally { db.close(); }
}

const MEMBERS = {
  groups: { [G1]: { name: '主群' }, [G2]: { name: '副群' } },
  people: {
    Julia: { name: 'Julia', aliases: [{ scope: 'group', openid: KEY_JULIA, groupOpenid: G1, nickname: '深雪' }] },
    Jellyfish也是鱼: { name: 'Jellyfish也是鱼', aliases: [{ scope: 'group', openid: KEY_JF, groupOpenid: G2, nickname: 'Jellyfish也是鱼' }] },
  },
};
const PC_PLAYER = { 角色A: '鱼鱼' };
const KB_ROWS = [['camp1', '旁白。\n角色A|鱼鱼: 走。']];

/** 常用夹具：99 女仆 + 141 Jellyfish，各自 active。 */
function seedBasic(dbPath) {
  const db = new DatabaseSync(dbPath);
  db.exec(`INSERT INTO entities(id, norm, display, etype) VALUES
    (99, '鱼鱼', '鱼鱼', 'person'),
    (141, 'jellyfish也是鱼', 'Jellyfish也是鱼', 'person');`);
  db.close();
}

test('P0-3 缺 pc_player.json：已有硬键/饰演不掉，只 warn', async () => {
  const { dir, dbPath } = makeDb();
  seedBasic(dbPath);
  const members = tmpJson(dir, 'members.json', MEMBERS);
  const pcPlayer = tmpJson(dir, 'pc_player.json', PC_PLAYER);
  const kb = tmpKb(dir, KB_ROWS);

  const first = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  assert.equal(first.warnings.length, 0, '首次源齐全不应有缺源告警');
  const before = {
    idents: Number(q(dbPath, "SELECT count(*) AS n FROM person_identifiers WHERE source='pc_player.json'").n),
    plays: Number(q(dbPath, "SELECT count(*) AS n FROM person_plays WHERE source='pc_player.json'").n),
  };
  assert.equal(before.idents, 1);
  assert.equal(before.plays, 1);

  fs.renameSync(pcPlayer, `${pcPlayer}.gone`);
  const second = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  assert.ok(Array.isArray(second.warnings) && second.warnings.length >= 1, '缺源要报 warnings');
  assert.ok(second.warnings.some((w) => String(w).includes('pc_player')), JSON.stringify(second.warnings));
  assert.equal(Number(q(dbPath, "SELECT count(*) AS n FROM person_identifiers WHERE source='pc_player.json'").n), before.idents);
  assert.equal(Number(q(dbPath, "SELECT count(*) AS n FROM person_plays WHERE source='pc_player.json'").n), before.plays);
});

test('P0-3 缺 kb：speaker 名与饰演不掉，只 warn', async () => {
  const { dir, dbPath } = makeDb();
  seedBasic(dbPath);
  const members = tmpJson(dir, 'members.json', MEMBERS);
  const pcPlayer = tmpJson(dir, 'pc_player.json', PC_PLAYER);
  const kb = tmpKb(dir, KB_ROWS);
  seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  const before = {
    names: Number(q(dbPath, "SELECT count(*) AS n FROM person_names WHERE evidence LIKE 'speaker:%'").n),
    plays: Number(q(dbPath, "SELECT count(*) AS n FROM person_plays WHERE source='speaker'").n),
  };
  assert.equal(before.names, 1);
  assert.equal(before.plays, 1);

  const missingKb = path.join(dir, 'no-kb.db');
  const second = seedPersonIndex(dbPath, { members, pcPlayer, kb: missingKb, apply: true, logger: () => {} });
  assert.ok(second.warnings.some((w) => String(w).includes('kb')), JSON.stringify(second.warnings));
  assert.equal(Number(q(dbPath, "SELECT count(*) AS n FROM person_names WHERE evidence LIKE 'speaker:%'").n), before.names);
  assert.equal(Number(q(dbPath, "SELECT count(*) AS n FROM person_plays WHERE source='speaker'").n), before.plays);
});

test('幂等：同源连跑两次，三表数字与首跑一致', async () => {
  const { dir, dbPath } = makeDb();
  seedBasic(dbPath);
  const members = tmpJson(dir, 'members.json', MEMBERS);
  const pcPlayer = tmpJson(dir, 'pc_player.json', PC_PLAYER);
  const kb = tmpKb(dir, KB_ROWS);
  const first = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  const counts1 = Object.fromEntries(['person_identifiers', 'person_names', 'person_plays']
    .map((t) => [t, Number(q(dbPath, `SELECT count(*) AS n FROM ${t}`).n)]));
  const second = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  const counts2 = Object.fromEntries(['person_identifiers', 'person_names', 'person_plays']
    .map((t) => [t, Number(q(dbPath, `SELECT count(*) AS n FROM ${t}`).n)]));
  assert.deepEqual(counts2, counts1, `${JSON.stringify(first.bySource)} vs ${JSON.stringify(second.bySource)}`);
});

test('P0-8 墓碑沿合并链挂到活终点', async () => {
  const { dir, dbPath } = makeDb();
  const db = new DatabaseSync(dbPath);
  db.exec(`INSERT INTO entities(id, norm, display, etype, status) VALUES
    (99, '鱼鱼', '鱼鱼', 'person', 'active'),
    (141, 'jellyfish也是鱼', 'Jellyfish也是鱼', 'person', 'merged');
    INSERT INTO entity_merge(src_entity, dst_entity, reason, created_at) VALUES (141, 99, 'manual', '2026-11-01T00:00:00Z');`);
  db.close();
  const members = tmpJson(dir, 'members.json', MEMBERS);
  const pcPlayer = tmpJson(dir, 'pc_player.json', PC_PLAYER);
  const kb = tmpKb(dir, KB_ROWS);
  seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  const row = q(dbPath, "SELECT entity_id FROM person_identifiers WHERE namespace='sbi:player' AND key='鱼鱼'");
  assert.equal(Number(row?.entity_id), 99, '鱼鱼 override 到 Jellyfish，墓碑 141 要沿链回到 99');
});

test('P0-8 墓碑无合并链：不挂名字，记 skipReason', async () => {
  const { dir, dbPath } = makeDb();
  const db = new DatabaseSync(dbPath);
  db.exec(`INSERT INTO entities(id, norm, display, etype, status) VALUES
    (99, '鱼鱼', '鱼鱼', 'person', 'active'),
    (141, 'jellyfish也是鱼', 'Jellyfish也是鱼', 'person', 'archived');`);
  db.close();
  const members = tmpJson(dir, 'members.json', MEMBERS);
  const pcPlayer = tmpJson(dir, 'pc_player.json', PC_PLAYER);
  const kb = tmpKb(dir, KB_ROWS);
  const out = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  assert.equal(q(dbPath, "SELECT 1 FROM person_identifiers WHERE namespace='sbi:player' AND key='鱼鱼'"), undefined);
  assert.ok(Object.keys(out.bySource.pcPlayer.skipReasons).some((k) => k.startsWith('player_no_entity')), JSON.stringify(out.bySource.pcPlayer.skipReasons));
});

test('P0-8 异类 actor（unknown）不挂硬键', async () => {
  const { dir, dbPath } = makeDb();
  const db = new DatabaseSync(dbPath);
  db.exec(`INSERT INTO entities(id, norm, display, etype, status) VALUES
    (99, '鱼鱼', '鱼鱼', 'person', 'active'),
    (200, '红白', '红白', 'unknown', 'active');`);
  db.close();
  const members = tmpJson(dir, 'members.json', MEMBERS);
  const pcPlayer = tmpJson(dir, 'pc_player.json', { 角色B: '红白', 角色A: '鱼鱼' });
  const kb = tmpKb(dir, KB_ROWS);
  const out = seedPersonIndex(dbPath, { members, pcPlayer, kb, apply: true, logger: () => {} });
  assert.equal(q(dbPath, "SELECT 1 FROM person_identifiers WHERE key='红白'"), undefined);
  assert.ok(Object.keys(out.bySource.pcPlayer.skipReasons).some((k) => k === 'player_no_entity:etype_unknown'), JSON.stringify(out.bySource.pcPlayer.skipReasons));
});

test('P1 硬键：qq openid 统一大写并校验 32 位 hex', async () => {
  const { dir, dbPath } = makeDb();
  seedBasic(dbPath);
  const members = tmpJson(dir, 'members.json', {
    groups: { [G1]: { name: '主群' } },
    people: {
      Julia: { name: 'Julia', aliases: [{ scope: 'group', openid: KEY_JULIA.toLowerCase(), groupOpenid: G1, nickname: '深雪' }] },
      坏人: { name: '坏人', aliases: [{ scope: 'group', openid: 'not-a-key', groupOpenid: G1, nickname: '坏人' }] },
    },
  });
  const out = seedPersonIndex(dbPath, { members, apply: true, logger: () => {} });
  assert.ok(q(dbPath, "SELECT 1 FROM person_identifiers WHERE namespace='qq:group' AND key=?", KEY_JULIA));
  assert.equal(q(dbPath, "SELECT 1 FROM person_identifiers WHERE key='not-a-key'"), undefined);
  assert.equal(q(dbPath, "SELECT 1 FROM person_identifiers WHERE key='NOT-A-KEY'"), undefined);
  assert.ok(Number(out.bySource.members.skipReasons.bad_qq_key || 0) >= 1, JSON.stringify(out.bySource.members.skipReasons));
});
