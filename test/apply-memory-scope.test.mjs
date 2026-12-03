/**
 * memories.scope 回填的 speaker 判定（审计 P1：与 seed/backfill 的文本规则分叉）。
 * 临时库；只调 campOfText，不跑整脚本。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';
import { campOfText } from '../scripts/apply-memory-scope.mjs';

const norm = (s) => normalizeEntity(String(s)).norm;

function makeDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-scope-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath);
  db.exec(`
    CREATE TABLE person_plays (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL, camp_id TEXT NOT NULL,
      role_norm TEXT NOT NULL, role_disp TEXT NOT NULL, source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 0.8);
    CREATE TABLE person_names (id INTEGER PRIMARY KEY, entity_id INTEGER, scope TEXT NOT NULL,
      norm TEXT NOT NULL, display TEXT NOT NULL, kind TEXT NOT NULL, evidence TEXT NOT NULL DEFAULT '',
      confidence REAL NOT NULL DEFAULT 1.0);
    CREATE TABLE person_identifiers (id INTEGER PRIMARY KEY, entity_id INTEGER NOT NULL,
      namespace TEXT NOT NULL, scope TEXT NOT NULL DEFAULT '', key TEXT NOT NULL,
      source TEXT NOT NULL, confidence REAL NOT NULL DEFAULT 1.0);
  `);
  db.exec(`
    INSERT INTO person_plays(entity_id, camp_id, role_norm, role_disp, source)
      VALUES (141, 'camp1', '${norm('角色A')}', '角色A', 'speaker'),
             (141, 'camp1', '${norm('一二三四五六七八九十壹贰叁肆伍')}', '一二三四五六七八九十壹贰叁肆伍', 'speaker');
    INSERT INTO person_names(entity_id, scope, norm, display, kind)
      VALUES (141, 'c:camp1', '${norm('鱼鱼')}', '鱼鱼', 'speaker');
    INSERT INTO person_identifiers(entity_id, namespace, scope, key, source)
      VALUES (141, 'sbi:player', '', '鱼鱼', 'pc_player.json');
  `);
  return { dir, dbPath, db };
}

test('半角 speaker 能定 camp', async () => {
  const { db } = makeDb();
  const hit = campOfText(db, '旁白。\n角色A|鱼鱼: 走。');
  db.close();
  assert.equal(hit?.scope, 'c:camp1');
});

test('全角竖线+冒号也能定 camp（旧正则漏掉）', async () => {
  const { db } = makeDb();
  const hit = campOfText(db, '角色A｜鱼鱼：走。');
  db.close();
  assert.equal(hit?.scope, 'c:camp1');
});

test('超过 12 字的角色名不被截断', async () => {
  const { db } = makeDb();
  const hit = campOfText(db, '一二三四五六七八九十壹贰叁肆伍|鱼鱼: 走。');
  db.close();
  assert.equal(hit?.scope, 'c:camp1');
});

test('没有 speaker 就 null', async () => {
  const { db } = makeDb();
  assert.equal(campOfText(db, '今天没有台词。'), null);
  db.close();
});
