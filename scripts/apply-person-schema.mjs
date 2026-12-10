#!/usr/bin/env node
/**
 * 人物索引一期（S1）：三张附属表 + entity_surface.scope 列。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §4.2（DDL）/ §4.3（scope 列）/ §7.1-7.2
 * （关系两表）/ §8 S1、S6：
 *   person_identifiers  硬键：一个标识符只归一个人，UNIQUE(namespace, scope, key)
 *   person_names        软名：允许指不到人（entity_id NULL），故意不加唯一约束
 *   person_plays        饰演：谁在哪个团演了谁，uq_plays(entity_id, camp_id, role_norm)
 *   entity_surface.scope  存量全落 'global'，等于零迁移；主键仍只认 surface，重建表留到后面
 *   relation_kinds      kind 字典（10 档，写入前校验存在，加档只插一行）
 *   person_relations    边表：src 只许人，dst 可以是任何实体；dst 没建人时用 dst_label 记写法
 *
 * 幂等：全部 CREATE ... IF NOT EXISTS；scope 列先查 PRAGMA table_info 再 ALTER。
 * 一期不接运行时：本脚本只碰结构，不改任何存量行（entity_surface 的 scope 走默认值）。
 *
 * 用法：
 *   node scripts/apply-person-schema.mjs --dry-run   只打印 DDL 与现状，不写库
 *   node scripts/apply-person-schema.mjs --apply     真建（单事务）
 *   node scripts/apply-person-schema.mjs --verify    自检 + 四条 surface 不变式，不过退出码 1
 *   可选 --db /path/to/sqlite-copy.db
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { verifySurface } from './lib/surface-invariants.mjs';

export const PERSON_TABLES = ['person_identifiers', 'person_names', 'person_plays'];
export const RELATION_TABLES = ['relation_kinds', 'person_relations'];
export const AFFECT_TABLES = ['person_affect'];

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

/**
 * 关系两表（S6，§7.1 / §7.2）。
 *
 * dst_label 是 S6 加的列：现实里大量关系指向「索菲娅的妹妹」「芙露的养父」这种没建人的端点，
 * 硬造 person 实体只会造出一堆 norm 叫「妹妹」「养父」的假人（跨人还会撞 norm）。
 * 所以 dst_entity_id 可空、dst_label 记写法，表级 CHECK 保证两者至少一个非空。
 * src 仍强制实体（src 都是人，没人的边不该进这张表）。
 *
 * uq_rel_live 是「当前这条」的部分唯一索引：dst 可能为空，NULL 在 UNIQUE 里互不相等，
 * 所以键用 coalesce(dst_entity_id,-1) + coalesce(dst_label,'')，别让同一对的两条 active 边并存。
 */
export const RELATION_DDL = [
  `CREATE TABLE IF NOT EXISTS relation_kinds (
  kind      TEXT PRIMARY KEY,
  label     TEXT NOT NULL,
  direction TEXT NOT NULL,
  source    TEXT NOT NULL,
  note      TEXT NOT NULL,
  version   INTEGER NOT NULL DEFAULT 1
)`,
  `CREATE TABLE IF NOT EXISTS person_relations (
  id            INTEGER PRIMARY KEY,
  src_entity_id INTEGER NOT NULL REFERENCES entities(id),
  dst_entity_id INTEGER REFERENCES entities(id),
  dst_label     TEXT,
  kind          TEXT NOT NULL REFERENCES relation_kinds(kind),
  direction     TEXT NOT NULL DEFAULT 'directed'
                CHECK (direction IN ('directed','undirected')),
  scope         TEXT NOT NULL DEFAULT 'global',
  source        TEXT NOT NULL
                CHECK (source IN ('asserted','derived','manual')),
  confidence    REAL NOT NULL DEFAULT 0.5,
  evidence      TEXT NOT NULL DEFAULT '[]',
  valid_from    TEXT NOT NULL DEFAULT '',
  valid_to      TEXT NOT NULL DEFAULT '',
  status        TEXT NOT NULL DEFAULT 'active'
                CHECK (status IN ('active','superseded','pending','retracted')),
  created_at    TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  CHECK (dst_entity_id IS NOT NULL OR (dst_label IS NOT NULL AND dst_label <> ''))
)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS uq_rel_live ON person_relations(
     src_entity_id, coalesce(dst_entity_id,-1), coalesce(dst_label,''), kind, scope)
   WHERE valid_to = '' AND status IN ('active','pending')`,
  `CREATE INDEX IF NOT EXISTS idx_rel_dst ON person_relations(dst_entity_id, kind, valid_to)`,
  `CREATE INDEX IF NOT EXISTS idx_rel_src ON person_relations(src_entity_id, kind, valid_to)`,
  `CREATE INDEX IF NOT EXISTS idx_rel_kind ON person_relations(kind, status)`,
  `CREATE INDEX IF NOT EXISTS idx_rel_source ON person_relations(source, updated_at)`,
];

/** kind 字典初表 10 条（§7.2 表逐条对齐；version=1，加档只插行不动边表）。 */
export const RELATION_KINDS = [
  { kind: 'gm-of', label: 'GM 带的团', direction: 'directed', source: 'asserted', note: 'src=GM→dst=团：团实体化了就填 dst_entity_id，没建就 dst_label 记团名；scope=c:<camp>；不从 co-player 反推' },
  { kind: 'co-player', label: '同团玩家', direction: 'undirected', source: 'derived', note: 'person_plays 同 camp 自连接，scope=c:<camp>，两两按 id 归一' },
  { kind: 'group-owner', label: '群主-群友', direction: 'directed', source: 'asserted', note: 'src=群主→dst=群友，scope=g:<群 openid>；QQ 消息头无群主字段，只认原句' },
  { kind: 'master-servant', label: '主人-从属', direction: 'directed', source: 'asserted', note: 'src=主人→dst=从属；「主人」是关系不是名字' },
  { kind: 'kin', label: '亲属/拟亲缘', direction: 'directed', source: 'asserted', note: 'src=称谓持有者→dst=被称呼者；具体称谓写原句，不细分' },
  { kind: 'cp', label: '伴侣/CP', direction: 'undirected', source: 'asserted', note: '一行，按 id 归一；转述来的 confidence ≤0.6' },
  { kind: 'rival', label: '互损/敌对', direction: 'directed', source: 'asserted', note: 'src=发起方→dst=被损方；单向挑衅一条，不拿玩笑账自动升格' },
  { kind: 'author-of', label: '作者-作品', direction: 'directed', source: 'asserted', note: 'dst 允许 project/concept；作品没实体就不建边' },
  { kind: 'plays', label: '演员-角色', direction: 'directed', source: 'asserted', note: '物理落点仍是 person_plays；角色实体化且要跨域查时才在边表投影' },
  { kind: 'attitude', label: '对鱼鱼的态度', direction: 'directed', source: 'derived', note: 'src=人→dst=鱼鱼，数值仍存 person_affect' },
];

/**
 * 态度数值表（S8，§7.2 attitude 档 / §7.6 末条 / §8 S8）。
 *
 * 键照稿 §7.6 改成三元组 (src_entity_id, dst_entity_id, algo_version)：attitude 是
 * 「人对鱼鱼（dst）」的一条边，数值挂在这条边上，dst 不该省。票面给的 entity_id 单键
 * 表达不了 dst，稿子更细，按稿子落。
 * evidence 是 JSON 数组，每项 {memory_id, event, quote, at, weight}；confidence 是
 * high/medium/low/unknown 四档词（票面要求 TEXT）。algo_version 一换就整表重刷，旧版本行留档。
 */
export const AFFECT_DDL = [
  `CREATE TABLE IF NOT EXISTS person_affect (
  id            INTEGER PRIMARY KEY,
  src_entity_id INTEGER NOT NULL REFERENCES entities(id),
  dst_entity_id INTEGER NOT NULL REFERENCES entities(id),
  valence       REAL NOT NULL DEFAULT 0,
  intensity     REAL NOT NULL DEFAULT 0,
  confidence    TEXT NOT NULL DEFAULT 'unknown',
  basis         TEXT NOT NULL DEFAULT '',
  evidence      TEXT NOT NULL DEFAULT '[]',
  algo_version  TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  UNIQUE(src_entity_id, dst_entity_id, algo_version)
)`,
  `CREATE INDEX IF NOT EXISTS idx_affect_src ON person_affect(src_entity_id, algo_version)`,
  `CREATE INDEX IF NOT EXISTS idx_affect_dst ON person_affect(dst_entity_id, algo_version)`,
  `CREATE INDEX IF NOT EXISTS idx_affect_algo ON person_affect(algo_version, updated_at)`,
];

/** entity_surface 的 scope 列：§4.3。存量靠默认值落 'global'，不写行。 */
export const SCOPE_COLUMN_DDL =
  `ALTER TABLE entity_surface ADD COLUMN scope TEXT NOT NULL DEFAULT 'global'`;

export const PERSON_SCHEMA_VERSION = '3';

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
      for (const sql of [...PERSON_DDL, ...RELATION_DDL, ...AFFECT_DDL]) logger(`${sql.replace(/\s+/g, ' ').trim()};`);
      logger(`scope 列：${cols.includes('scope') ? '已存在' : '缺，将 ALTER'}`);
      for (const t of [...PERSON_TABLES, ...RELATION_TABLES, ...AFFECT_TABLES]) logger(`${t}: ${tableExists(db, t) ? '已存在' : '缺'}`);
      const kinds = tableExists(db, 'relation_kinds')
        ? Number(db.prepare('SELECT count(*) AS n FROM relation_kinds').get()?.n || 0)
        : 0;
      logger(`relation_kinds：现有 ${kinds} 条，种子 ${RELATION_KINDS.length} 条（INSERT OR IGNORE）`);
      return { applied: false, statements: PERSON_DDL.length + RELATION_DDL.length + AFFECT_DDL.length + (cols.includes('scope') ? 0 : 1) };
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
      for (const sql of RELATION_DDL) db.exec(sql);
      for (const sql of AFFECT_DDL) db.exec(sql);
      scopeAdded = ensureScopeColumn(db).added;
      // 10 档 kind 种子：字典只增不改，OR IGNORE 保证重跑 changes=0；人工改过的行不覆盖。
      const kindStmt = db.prepare(
        `INSERT OR IGNORE INTO relation_kinds(kind, label, direction, source, note, version) VALUES(?, ?, ?, ?, ?, 1)`,
      );
      for (const k of RELATION_KINDS) kindStmt.run(k.kind, k.label, k.direction, k.source, k.note);
      setMeta(db, 'person_schema_version', PERSON_SCHEMA_VERSION);
      db.exec('COMMIT');
    } catch (error) {
      try { db.exec('ROLLBACK'); } catch { /* 交给 sqlite */ }
      throw error;
    }
    logger(`已应用人物索引结构：${dbPath}（三表 + 关系两表 + 态度表 + scope 列${scopeAdded ? '，本次新增' : '，原本就有'}）`);
    return { applied: true, statements: PERSON_DDL.length + RELATION_DDL.length + AFFECT_DDL.length + (scopeAdded ? 1 : 0), scopeAdded };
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

    // 关系两表（S6）：表/字典/索引/dst_label 约束/端点有效性
    for (const t of [...RELATION_TABLES, ...AFFECT_TABLES]) {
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
    const relMissing = RELATION_TABLES.filter((t) => !tableExists(db, t));
    push(inv, 'P10', 'relation_kinds / person_relations 两表都在', relMissing.length, relMissing);
    if (tableExists(db, 'relation_kinds')) {
      const kinds = db.prepare('SELECT kind FROM relation_kinds ORDER BY kind').all().map((r) => String(r.kind));
      const want = RELATION_KINDS.map((k) => k.kind).sort();
      const missingKinds = want.filter((k) => !kinds.includes(k));
      const extraKinds = kinds.filter((k) => !want.includes(k));
      push(inv, 'P11', 'relation_kinds 含 10 档初表', missingKinds.length + extraKinds.length,
        { missing: missingKinds, extra: extraKinds });
    }
    if (tableExists(db, 'person_relations')) {
      const relCols = columnsOf(db, 'person_relations');
      push(inv, 'P12', 'person_relations 有 dst_label 列且 dst_entity_id 可空',
        relCols.includes('dst_label') ? 0 : 1, relCols);
      const relIdx = db.prepare(`PRAGMA index_list('person_relations')`).all().map((i) => String(i.name));
      const wantIdx = ['uq_rel_live', 'idx_rel_dst', 'idx_rel_src', 'idx_rel_kind', 'idx_rel_source'];
      const missIdx = wantIdx.filter((n) => !relIdx.includes(n));
      push(inv, 'P13', 'person_relations 五条索引齐全', missIdx.length, missIdx);
      const noDst = db.prepare(`SELECT id FROM person_relations
                                WHERE coalesce(dst_entity_id,0)=0 AND (dst_label IS NULL OR dst_label='')`).all();
      push(inv, 'P14', '端点在 dst_entity_id / dst_label 至少一个非空', noDst.length, noDst.slice(0, 10));
      const badKind = db.prepare(`SELECT r.id FROM person_relations r
                                  LEFT JOIN relation_kinds k ON k.kind = r.kind WHERE k.kind IS NULL`).all();
      push(inv, 'P15', 'person_relations.kind 都在字典里', badKind.length, badKind.slice(0, 10));
      const badSrc = db.prepare(`SELECT r.id FROM person_relations r
                                 LEFT JOIN entities e ON e.id = r.src_entity_id
                                 WHERE e.id IS NULL OR e.status = 'merged'`).all();
      push(inv, 'P16', 'person_relations.src 指向有效实体', badSrc.length, badSrc.slice(0, 10));
      const badDst = db.prepare(`SELECT r.id FROM person_relations r
                                 LEFT JOIN entities e ON e.id = r.dst_entity_id
                                 WHERE r.dst_entity_id IS NOT NULL AND (e.id IS NULL OR e.status = 'merged')`).all();
      push(inv, 'P17', 'person_relations.dst 非空时指向有效实体', badDst.length, badDst.slice(0, 10));
    }

    // 态度数值表（S8）：表/取值域/JSON/唯一键
    const affectMissing = AFFECT_TABLES.filter((t) => !tableExists(db, t));
    push(inv, 'P18', 'person_affect 表存在', affectMissing.length, affectMissing);
    if (tableExists(db, 'person_affect')) {
      const badValence = db.prepare('SELECT id, valence FROM person_affect WHERE valence < -1 OR valence > 1').all();
      push(inv, 'P19', 'person_affect.valence ∈ [-1,1]', badValence.length, badValence.slice(0, 10));
      const badIntensity = db.prepare('SELECT id, intensity FROM person_affect WHERE intensity < 0').all();
      push(inv, 'P20', 'person_affect.intensity >= 0', badIntensity.length, badIntensity.slice(0, 10));
      const badJson = db.prepare("SELECT id FROM person_affect WHERE json_valid(evidence) = 0").all();
      push(inv, 'P21', 'person_affect.evidence 是合法 JSON', badJson.length, badJson.slice(0, 10));
      push(inv, 'P22', 'person_affect 有 UNIQUE(src_entity_id, dst_entity_id, algo_version)',
        hasUniqueIndex(db, 'person_affect', null, ['src_entity_id', 'dst_entity_id', 'algo_version']) ? 0 : 1, '缺唯一索引');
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
  for (const id of ['P1', 'P2', 'P3', 'P4', 'P5', 'P6', 'P7', 'P8', 'P9', 'P10', 'P11', 'P12', 'P13', 'P14', 'P15', 'P16', 'P17', 'P18', 'P19', 'P20', 'P21', 'P22']) {
    const r = report.invariants.find((x) => x.id === id);
    if (r) logger(`${r.id} ${r.ok ? 'ok' : 'FAIL'} rows=${r.rows}  ${r.name}`);
  }
  for (const r of report.surface) logger(`${r.id} ${r.ok ? 'ok' : 'FAIL'} rows=${r.rows}  ${r.name}`);
  for (const t of [...PERSON_TABLES, ...RELATION_TABLES, ...AFFECT_TABLES]) {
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
