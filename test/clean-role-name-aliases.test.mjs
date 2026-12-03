/**
 * 人物清理脚本（审计 P0-10：预览与删除不在同一事务）。
 * 临时库，不碰生产库。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { cleanRoleNameAliases, previewRoleNameAliases } from '../scripts/clean-role-name-aliases.mjs';

const DDL = `
CREATE TABLE entities (
  id INTEGER PRIMARY KEY, norm TEXT NOT NULL, display TEXT NOT NULL,
  etype TEXT NOT NULL DEFAULT 'person', status TEXT NOT NULL DEFAULT 'active');
CREATE TABLE person_names (
  id INTEGER PRIMARY KEY, entity_id INTEGER REFERENCES entities(id), scope TEXT NOT NULL,
  norm TEXT NOT NULL, display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 1.0, first_seen TEXT, last_seen TEXT);
CREATE TABLE person_plays (
  id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL,
  role_norm TEXT NOT NULL, role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
CREATE TABLE person_identifiers (
  id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, namespace TEXT NOT NULL,
  scope TEXT NOT NULL DEFAULT '', key TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 1.0);
`;

function makeDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-cleanrole-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(DDL);
  db.exec(`
    INSERT INTO entities(id, norm, display, etype) VALUES
      (1, '鱼鱼', '鱼鱼', 'person'),
      (2, '詹妮', '詹妮', 'person'),
      (3, '瑞秋', '瑞秋', 'person');
    INSERT INTO person_names(id, entity_id, scope, norm, display, kind, evidence) VALUES
      (10, 2, 'global', '詹妮', '詹妮', 'alias', 'entities:2'),
      (11, 3, 'global', '瑞秋', '瑞秋', 'alias', 'entities:3'),
      (12, 2, 'global', '詹妮二', '詹妮二', 'alias', 'manual:主人确认');
    INSERT INTO person_plays(entity_id, camp_id, role_norm, role_disp, source) VALUES
      (1, 'camp1', '詹妮', '詹妮', 'speaker'),
      (1, 'camp1', '瑞秋', '瑞秋', 'speaker'),
      (1, 'camp1', '詹妮二', '詹妮二', 'speaker');
  `);
  db.close();
  return { dir, dbPath };
}

function q(dbPath, sql, ...args) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try { return db.prepare(sql).get(...args); } finally { db.close(); }
}

test('预览与删除同事务：预览后补硬键的那行不再删', async () => {
  const { dbPath } = makeDb();
  const preview = previewRoleNameAliases(dbPath);
  assert.equal(preview.rows.length, 2, JSON.stringify(preview.rows));
  const db = new DatabaseSync(dbPath);
  db.prepare("INSERT INTO person_identifiers(entity_id, namespace, scope, key, source) VALUES (3, 'sbi:player', '', '瑞秋', 'test')").run();
  db.close();
  const out = cleanRoleNameAliases(dbPath, { apply: true, logger: () => {} });
  assert.equal(out.deleted, 1, JSON.stringify(out));
  assert.equal(Number(q(dbPath, 'SELECT id FROM person_names WHERE id=11')?.id), 11, '补了硬键的瑞秋要保留');
  assert.equal(q(dbPath, 'SELECT id FROM person_names WHERE id=10')?.id, undefined, '没硬键的詹妮要删');
});

test('人工源不自动清', async () => {
  const { dbPath } = makeDb();
  const out = cleanRoleNameAliases(dbPath, { apply: true, logger: () => {} });
  assert.equal(out.deleted, 2);
  assert.equal(Number(q(dbPath, 'SELECT id FROM person_names WHERE id=12')?.id), 12, 'evidence=manual 的行保留');
});

test('删除证据与备份落盘，备份可打开', async () => {
  const { dbPath } = makeDb();
  const out = cleanRoleNameAliases(dbPath, { apply: true, logger: () => {} });
  assert.ok(fs.existsSync(out.deletedFile), out.deletedFile);
  const rows = JSON.parse(fs.readFileSync(out.deletedFile, 'utf8'));
  assert.deepEqual(rows.map((r) => Number(r.id)).sort((a, b) => a - b), [10, 11]);
  const b = new DatabaseSync(out.backupDb, { readOnly: true });
  try {
    assert.equal(String(b.prepare('PRAGMA integrity_check').get()?.integrity_check), 'ok');
    assert.equal(Number(b.prepare('SELECT count(*) AS n FROM person_names').get()?.n), 3);
  } finally {
    b.close();
  }
});

test('干跑不写文件、不删行', async () => {
  const { dir, dbPath } = makeDb();
  const out = cleanRoleNameAliases(dbPath, { logger: () => {} });
  assert.equal(out.deleted, 0);
  assert.equal(Number(q(dbPath, 'SELECT count(*) AS n FROM person_names').n), 3);
  assert.equal(fs.existsSync(path.join(dir, 'backup')), false);
});
