#!/usr/bin/env node
/**
 * 人物索引一期（S1）：三张附属表 + entity_surface.scope 列。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §4.2（DDL）/ §4.3（scope 列）/ §8 S1：
 *   person_identifiers  硬键：一个标识符只归一个人，UNIQUE(namespace, scope, key)
 *   person_names        软名：允许指不到人（entity_id NULL），故意不加唯一约束
 *   person_plays        饰演：谁在哪个团演了谁，uq_plays(entity_id, camp_id, role_norm)
 *   entity_surface.scope  存量全落 'global'，等于零迁移；主键仍只认 surface，重建表留到后面
 *
 * 幂等：全部 CREATE ... IF NOT EXISTS；scope 列先查 PRAGMA table_info 再 ALTER。
 * 一期不接运行时：本脚本只碰结构，不改任何存量行（entity_surface 的 scope 走默认值）。
 *
 * 用法：
 *   node scripts/apply-person-schema.mjs --dry-run   只打印 DDL 与现状，不写库
 *   node scripts/apply-person-schema.mjs --apply     真建（单事务）
 *   node scripts/apply-person-schema.mjs --verify    自检 + 四条 surface 不变式，不过退出码 1
 *   可选 --db /path/memory.db
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { verifySurface } from './lib/surface-invariants.mjs';

export const PERSON_TABLES = ['person_identifiers', 'person_names', 'person_plays'];

/** 与设计稿 §4.2 逐字对齐；注释说明取舍，列顺序别乱动。 */
export const PERSON_DDL = [
  `CREATE TABLE IF NOT EXISTS person_identifiers (
  id         INTEGER PRIMARY KEY,
  entity_id  INTEGER NOT NULL REFERENCES entities(id),
  namespace  TEXT NOT NULL,
  scope      TEXT NOT NULL DEFAULT '',
  key        TEXT NOT NULL,
  source     TEXT NOT NULL,
  confidence REAL NOT NULL DEFAULT 1.0,
  valid_from TEXT NOT NULL DEFAULT '',
  valid_to   TEXT NOT NULL DEFAULT '',
  UNIQUE(namespace, scope, key)
)`,
  `CREATE TABLE IF NOT EXISTS person_names (
  id         INTEGER PRIMARY KEY,
  entity_id  INTEGER REFERENCES entities(id),
  scope      TEXT NOT NULL,
  norm       TEXT NOT NULL,
  display    TEXT NOT NULL,
  kind       TEXT NOT NULL,
  evidence   TEXT NOT NULL DEFAULT '',
  confidence REAL NOT NULL DEFAULT 0.5,
  first_seen TEXT,
  last_seen  TEXT
)`,
  `CREATE INDEX IF NOT EXISTS idx_pname_scope_norm ON person_names(scope, norm)`,
  `CREATE INDEX IF NOT EXISTS idx_pname_entity ON person_names(entity_id)`,
  `CREATE TABLE IF NOT EXISTS person_plays (
  id        INTEGER PRIMARY KEY,
  entity_id INTEGER NOT NULL REFERENCES entities(id),
  camp_id   TEXT NOT NULL,
  role_norm TEXT NOT NULL,
  role_disp TEXT NOT NULL,
  source    TEXT NOT NULL,
  confidence REAL NOT NULL DEFAULT 0.8
)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS uq_plays ON person_plays(entity_id, camp_id, role_norm)`,
];

/** entity_surface 的 scope 列：§4.3。存量靠默认值落 'global'，不写行。 */
export const SCOPE_COLUMN_DDL =
  `ALTER TABLE entity_surface ADD COLUMN scope TEXT NOT NULL DEFAULT 'global'`;

export const PERSON_SCHEMA_VERSION = '1';

function open(dbPath, readOnly = false) {
  const db = openDb(dbPath, { readOnly });
  db.exec('PRAGMA busy_timeout = 10000;');
  return db;
}

function tableExists(db, name) {
  return Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(name));
}

function columnsOf(db, table) {
  return db.prepare(`PRAGMA table_info(${table})`).all().map((r) => String(r.name));
}

/** 幂等补 scope 列；返回是否真的 ALTER 了。 */
export function ensureScopeColumn(db) {
  if (!tableExists(db, 'entity_surface')) throw new Error('entity_surface 不存在：先跑 apply-entity-surface.mjs --apply');
  const cols = columnsOf(db, 'entity_surface');
  if (cols.includes('scope')) return { added: false };
  db.exec(SCOPE_COLUMN_DDL);
  return { added: true };
}

function setMeta(db, key, value) {
  if (!tableExists(db, 'meta')) return false;
  db.prepare(`INSERT INTO meta(key, value) VALUES (?, ?)
              ON CONFLICT(key) DO UPDATE SET value = excluded.value`).run(key, String(value));
  return true;
}

/** 单事务建表 + 补列 + 记版本。 */
export function applyPersonSchema(dbPath, { dryRun = false, logger = console.log } = {}) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  if (dryRun) {
    const db = open(dbPath, true);
    try {
      const cols = tableExists(db, 'entity_surface') ? columnsOf(db, 'entity_surface') : [];
      logger(`[dry-run] ${dbPath}`);
      for (const sql of PERSON_DDL) logger(`${sql.replace(/\s+/g, ' ').trim()};`);
      logger(`scope 列：${cols.includes('scope') ? '已存在' : '缺，将 ALTER'}`);
      for (const t of PERSON_TABLES) logger(`${t}: ${tableExists(db, t) ? '已存在' : '缺'}`);
      return { applied: false, statements: PERSON_DDL.length + (cols.includes('scope') ? 0 : 1) };
    } finally {
      db.close();
    }
  }
  const db = open(dbPath);
  try {
    let scopeAdded = false;
    db.exec('BEGIN IMMEDIATE');
    try {
      for (const sql of PERSON_DDL) db.exec(sql);
      scopeAdded = ensureScopeColumn(db).added;
      setMeta(db, 'person_schema_version', PERSON_SCHEMA_VERSION);
      db.exec('COMMIT');
    } catch (error) {
      try { db.exec('ROLLBACK'); } catch { /* 交给 sqlite */ }
      throw error;
    }
    logger(`已应用人物索引结构：${dbPath}（三表 + scope 列${scopeAdded ? '，本次新增' : '，原本就有'}）`);
    return { applied: true, statements: PERSON_DDL.length + (scopeAdded ? 1 : 0), scopeAdded };
  } finally {
    db.close();
  }
}

/** 唯一索引的列组合是否等于期望集合（顺序无关）。 */
function hasUniqueIndex(db, table, name, wantCols) {
  const idx = db.prepare(`PRAGMA index_list(${table})`).all()
    .filter((r) => Number(r.unique) === 1)
    .filter((r) => (name ? String(r.name) === name : true));
  const want = [...wantCols].sort().join(',');
  return idx.some((r) => {
    const cols = db.prepare(`PRAGMA index_info('${r.name}')`).all().map((c) => String(c.name)).sort().join(',');
    return cols === want;
  });
}

function push(out, id, name, bad, sample) {
  out.push({ id, name, ok: bad === 0, rows: bad, detail: bad ? JSON.stringify(sample).slice(0, 400) : 'ok' });
}

/** 自检：表/列/索引/指向/scope 非空 + 四条 surface 不变式。 */
export function verifyPersonSchema(dbPath) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  const db = open(dbPath, true);
  try {
    const report = { dbPath, ok: true, integrity: null, journalMode: null, tables: {}, counts: {}, invariants: [], surface: [] };
    try { report.journalMode = db.prepare('PRAGMA journal_mode').get()?.journal_mode ?? null; } catch { /* 忽略 */ }
    try { report.integrity = db.prepare('PRAGMA integrity_check').get()?.integrity_check ?? null; } catch { /* 忽略 */ }

    const inv = [];
    const missing = PERSON_TABLES.filter((t) => !tableExists(db, t));
    push(inv, 'P1', '三张人物表都在', missing.length, missing);

    for (const t of PERSON_TABLES) {
      if (!tableExists(db, t)) {
        report.tables[t] = { exists: false, columns: [], indexes: [], rows: null };
        continue;
      }
      report.tables[t] = {
        exists: true,
        columns: columnsOf(db, t),
        indexes: db.prepare(`PRAGMA index_list(${t})`).all().map((i) => String(i.name)),
        rows: Number(db.prepare(`SELECT count(*) AS n FROM ${t}`).get()?.n ?? 0),
      };
      report.counts[t] = report.tables[t].rows;
    }

    const scopeCols = tableExists(db, 'entity_surface') ? columnsOf(db, 'entity_surface') : [];
    push(inv, 'P2', "entity_surface.scope 列存在（NOT NULL DEFAULT 'global'）", scopeCols.includes('scope') ? 0 : 1,
      scopeCols.includes('scope') ? null : 'scope 列缺失');

    if (tableExists(db, 'person_identifiers')) {
      push(inv, 'P3', 'person_identifiers 有 UNIQUE(namespace, scope, key)',
        hasUniqueIndex(db, 'person_identifiers', null, ['namespace', 'scope', 'key']) ? 0 : 1, '缺唯一索引');
      const bad = db.prepare(`SELECT pi.id FROM person_identifiers pi LEFT JOIN entities e ON e.id = pi.entity_id
                              WHERE e.id IS NULL OR e.status = 'merged'`).all();
      push(inv, 'P6', 'person_identifiers 只指有效实体（存在且非 merged）', bad.length, bad.slice(0, 10));
    }
    if (tableExists(db, 'person_names')) {
      const idxNames = db.prepare(`PRAGMA index_list('person_names')`).all().map((i) => String(i.name));
      push(inv, 'P4', 'person_names 有 idx_pname_scope_norm / idx_pname_entity',
        idxNames.includes('idx_pname_scope_norm') && idxNames.includes('idx_pname_entity') ? 0 : 1, idxNames);
      const bad = db.prepare(`SELECT pn.id FROM person_names pn LEFT JOIN entities e ON e.id = pn.entity_id
                              WHERE pn.entity_id IS NOT NULL AND e.id IS NULL`).all();
      push(inv, 'P8', 'person_names 的非空 entity_id 指向存在的实体', bad.length, bad.slice(0, 10));
    }
    if (tableExists(db, 'person_plays')) {
      push(inv, 'P5', 'person_plays 有 uq_plays(entity_id, camp_id, role_norm)',
        hasUniqueIndex(db, 'person_plays', 'uq_plays', ['entity_id', 'camp_id', 'role_norm']) ? 0 : 1, '缺唯一索引');
      const bad = db.prepare(`SELECT pp.id FROM person_plays pp LEFT JOIN entities e ON e.id = pp.entity_id
                              WHERE e.id IS NULL OR e.status = 'merged'`).all();
      push(inv, 'P7', 'person_plays 只指有效实体（存在且非 merged）', bad.length, bad.slice(0, 10));
    }
    if (scopeCols.includes('scope')) {
      const bad = db.prepare(`SELECT count(*) AS n FROM entity_surface WHERE scope IS NULL OR scope = ''`).get();
      push(inv, 'P9', "entity_surface.scope 无空值（存量应为 'global'）", Number(bad?.n || 0), { empty: Number(bad?.n || 0) });
    }

    report.invariants = inv;
    report.surface = verifySurface(db);
    report.ok = report.integrity === 'ok'
      && inv.every((r) => r.ok)
      && report.surface.find((r) => r.id === 'A1')?.ok !== false;
    return report;
  } finally {
    db.close();
  }
}

export function printVerify(report, logger = console.log) {
  logger(`库：${report.dbPath}  journal_mode=${report.journalMode}  integrity_check=${report.integrity}`);
  for (const id of ['P1', 'P2', 'P3', 'P4', 'P5', 'P6', 'P7', 'P8', 'P9']) {
    const r = report.invariants.find((x) => x.id === id);
    if (r) logger(`${r.id} ${r.ok ? 'ok' : 'FAIL'} rows=${r.rows}  ${r.name}`);
  }
  for (const r of report.surface) logger(`${r.id} ${r.ok ? 'ok' : 'FAIL'} rows=${r.rows}  ${r.name}`);
  for (const t of PERSON_TABLES) {
    const row = report.tables[t];
    logger(`${t}: ${row?.exists ? `rows=${row.rows} indexes=${row.indexes.join(',')}` : '缺失'}`);
  }
  logger(`person_schema_version=${report.personSchemaVersion ?? '(无 meta)'}`);
  return report.ok;
}

async function main() {
  const argv = process.argv.slice(2);
  const argOf = (k) => (argv.includes(k) ? argv[argv.indexOf(k) + 1] : null);
  const dbPath = argOf('--db') || resolveDbPath();
  const dryRun = argv.includes('--dry-run');
  const verifyOnly = argv.includes('--verify');
  if (dryRun) {
    const out = applyPersonSchema(dbPath, { dryRun: true });
    process.exitCode = 0;
    return out;
  }
  if (!verifyOnly) applyPersonSchema(dbPath);
  const report = verifyPersonSchema(dbPath);
  const db = open(dbPath, true);
  try {
    if (tableExists(db, 'meta')) {
      const row = db.prepare("SELECT value FROM meta WHERE key='person_schema_version'").get();
      report.personSchemaVersion = row ? String(row.value) : null;
    }
  } finally {
    db.close();
  }
  const ok = printVerify(report);
  if (!ok) process.exitCode = 1;
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
