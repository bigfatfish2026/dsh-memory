/**
 * S3 回填脚本（审计 P0-4 / P0-9 / P1 备份、dry-run 输出）。
 *
 * 临时库按 CANDIDATES 合成：16 个合组 dst + 33 个待并 src，每个 src 一 surface 一挂载。
 * 不碰生产库、不连真 kb。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applyPersonSchema } from '../scripts/apply-person-schema.mjs';
import {
  CANDIDATES, S3_EXPECT_NORM, backfillPersonS3,
} from '../scripts/backfill-person-s3.mjs';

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
  attrs TEXT NOT NULL DEFAULT '{}', version INTEGER NOT NULL DEFAULT 1,
  prev_memory_id TEXT NOT NULL DEFAULT '',
  PRIMARY KEY(memory_id, entity_id, role)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE entity_merge (
  id INTEGER PRIMARY KEY AUTOINCREMENT, src_entity INTEGER NOT NULL, dst_entity INTEGER NOT NULL,
  reason TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '{}', run_id TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL, undone_at TEXT NOT NULL DEFAULT '');
CREATE UNIQUE INDEX uq_entity_merge_src ON entity_merge(src_entity) WHERE undone_at='';
`;

const GROUPS = CANDIDATES.filter((c) => c.conclusion === '合');

function makeDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-s3-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(DDL);
  db.close();
  applyPersonSchema(dbPath, { logger: () => {} });
  const d = new DatabaseSync(dbPath);
  const ent = d.prepare('INSERT INTO entities(id, norm, display, etype, status, mem_count) VALUES(?, ?, ?, ?, ?, ?)');
  const surf = d.prepare('INSERT INTO entity_surface(surface, norm, entity_id, source) VALUES(?, ?, ?, ?)');
  const mem = d.prepare('INSERT INTO memory_entity(memory_id, entity_id) VALUES(?, ?)');
  for (const c of GROUPS) {
    ent.run(c.dst, S3_EXPECT_NORM[c.dst], S3_EXPECT_NORM[c.dst], 'person', 'active', 0);
    for (const id of c.members) {
      if (id === c.dst) continue;
      ent.run(id, `m${id}`, `m${id}`, 'person', 'active', 1);
      surf.run(`s${id}`, `m${id}`, id, 'test');
      mem.run(`mem${id}`, id);
    }
  }
  // 141 的玩家硬键：kb 里 speaker「鱼鱼」要能映射到它
  d.prepare(`INSERT INTO person_identifiers(entity_id, namespace, scope, key, source, confidence)
             VALUES (141, 'sbi:player', '', '鱼鱼', 'test', 0.9)`).run();
  d.close();
  return { dir, dbPath };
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

function run(dbPath, opts = {}) {
  return backfillPersonS3(dbPath, { kb: opts.kb || '', dryRun: !!opts.dryRun, mapFile: opts.mapFile || '', statsFile: opts.statsFile || '', logger: (l) => process.stderr.write(`${l}\n`) });
}

test('P0-4 错库：dst 的 norm 与清单期望不符就拒绝，库不动', async () => {
  const { dbPath } = makeDb();
  const d = new DatabaseSync(dbPath);
  d.prepare("UPDATE entities SET norm='别人', display='别人' WHERE id=99").run();
  d.close();
  const before = Number(q(dbPath, 'SELECT count(*) AS n FROM entities WHERE status=?', 'active').n);
  await assert.rejects(async () => run(dbPath), /库不匹配|期望 norm/);
  assert.equal(Number(q(dbPath, 'SELECT count(*) AS n FROM entities WHERE status=?', 'active').n), before);
  assert.equal(Number(q(dbPath, 'SELECT count(*) AS n FROM entity_merge').n), 0);
});

test('P0-4 单步失败：整批回滚，不留半截', async () => {
  const { dbPath } = makeDb();
  const d = new DatabaseSync(dbPath);
  d.exec(`CREATE TRIGGER boom BEFORE UPDATE OF status ON entities WHEN OLD.id=138
          BEGIN SELECT RAISE(ABORT, 'injected'); END;`);
  d.close();
  await assert.rejects(async () => run(dbPath), /合并步|injected|失败/);
  assert.equal(Number(q(dbPath, 'SELECT count(*) AS n FROM entity_merge').n), 0);
  assert.equal(Number(q(dbPath, 'SELECT count(*) AS n FROM entities WHERE status=?', 'merged').n), 0);
});

test('P0-9 同团合法短名不被后缀规则硬删', async () => {
  const { dir, dbPath } = makeDb();
  const d = new DatabaseSync(dbPath);
  d.exec(`INSERT INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES
    (141, 'camp-x', '小明', '小明', 'speaker', 0.8),
    (141, 'camp-x', '明', '明', 'speaker', 0.8);`);
  d.close();
  const kb = tmpKb(dir, [['camp-x', '小明|鱼鱼: 走。'], ['camp-x', '明|鱼鱼: 来。']]);
  await run(dbPath, { kb });
  const roles = all(dbPath, "SELECT role_norm FROM person_plays WHERE entity_id=141 AND camp_id='camp-x' ORDER BY role_norm")
    .map((r) => String(r.role_norm));
  assert.deepEqual(roles, ['小明', '明']);
});

test('P0-9 只在 kb 里作为后缀出现的碎片仍删', async () => {
  const { dir, dbPath } = makeDb();
  const d = new DatabaseSync(dbPath);
  d.exec(`INSERT INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES
    (141, 'camp-y', '西尔薇娅', '西尔薇娅', 'speaker', 0.8),
    (141, 'camp-y', '尔薇娅', '尔薇娅', 'speaker', 0.8);`);
  d.close();
  const kb = tmpKb(dir, [['camp-y', '西尔薇娅|鱼鱼: 走。']]);
  const out = await run(dbPath, { kb });
  assert.equal(Number(q(dbPath, "SELECT count(*) AS n FROM person_plays WHERE entity_id=141 AND camp_id='camp-y'").n), 1);
  assert.equal(out.extra.collapsed.removed, 1);
});

test('P1 dry-run 不写默认 stats/map', async () => {
  const { dir, dbPath } = makeDb();
  const mapFile = path.join(dir, 'map.md');
  const statsFile = path.join(dir, 'stats.json');
  await run(dbPath, { dryRun: true, mapFile, statsFile });
  assert.equal(fs.existsSync(mapFile), false);
  assert.equal(fs.existsSync(statsFile), false);
});

test('P1 输出路径与库重合就拒绝', async () => {
  const { dbPath } = makeDb();
  const copy = `${dbPath}.copy`;
  fs.copyFileSync(dbPath, copy);
  await assert.rejects(async () => run(copy, { mapFile: copy }), /输出路径|库/);
  const d = new DatabaseSync(copy, { readOnly: true });
  assert.ok(d.prepare('PRAGMA integrity_check').get()?.integrity_check === 'ok');
  d.close();
});

test('幂等：第二跑识别已执行，不报错也不重复合', async () => {
  const { dbPath } = makeDb();
  const first = await run(dbPath);
  assert.equal(first.applied.merged, 33);
  const counts1 = Number(q(dbPath, 'SELECT count(*) AS n FROM person_plays').n);
  const second = await run(dbPath);
  assert.equal(second.applied.merged, 0);
  assert.equal(second.applied.stale, 0, JSON.stringify(second.applied));
  assert.equal(Number(q(dbPath, 'SELECT count(*) AS n FROM person_plays').n), counts1);
});

test('P1 备份可打开且行数与备份时刻一致', async () => {
  const { dbPath } = makeDb();
  const out = await run(dbPath);
  assert.ok(fs.existsSync(out.backup.path));
  const b = new DatabaseSync(out.backup.path, { readOnly: true });
  try {
    assert.equal(String(b.prepare('PRAGMA integrity_check').get()?.integrity_check), 'ok');
    assert.equal(Number(b.prepare('SELECT count(*) AS n FROM entities').get()?.n), Number(out.before.counts.entities));
  } finally {
    b.close();
  }
});
