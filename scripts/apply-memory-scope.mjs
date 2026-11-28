#!/usr/bin/env node
/**
 * 记忆来源 scope（S4 第 1 条）：memories 加 scope 列 + 存量回填。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §8 S4-1 与补充段
 *（「memories 表没有 camp 列，按团滤记忆须补 scope」）。
 *
 * 列语义（与 person_names.scope 同一套词表，见 src/shared/scope.ts）：
 *   g:<群 openid> / c2c:<私聊 openid> / c:<camp_id> / s:<会话 id> / unknown
 *
 * 回填规则（只认手里的证据，不猜）：正文有 speaker 形态「角色|玩家: 」且
 * (角色, 玩家) 在 person_plays 里指向唯一 camp → c:<camp_id>；其余一律 unknown。
 *
 * 为什么只有这一条（2026-11-28 实测，数字见报告）：
 *   - memories 里没有会话 id、没有群 openid、extra 里也没有 sourceFile（0 行），
 *     历史写入根本没记场合；
 *   - source 列（agent / sleep / consolidator / split）表示写入通道，不是场合；
 *   - 「按挂载的角色实体反推团」也试过，不可靠：Julia 在 person_plays 里只登记了
 *     giraffe-case/阿丽莎 一个角色，挂 Julia 的 1813 条记忆会被整批错标成 c:giraffe-case；
 *     再加「挂了 sbi:player 人物就不推」的过滤后剩 0 条（1994 条带角色挂载的记忆全都同时
 *     挂着人物实体）。所以不推，宁可 unknown。
 *   - 正文里真实 speaker 形态也几乎没有（GLOB '*|*: *' 命中 5 条，都是命令行里的竖线），
 *     所以存量回填命中 0 行是数据事实，不是规则写漏。
 *
 * 幂等：列先查 PRAGMA table_info 再 ALTER；索引 CREATE ... IF NOT EXISTS；
 * 回填只改 scope IS NULL / 空 / 'unknown' 的行，重复跑结果不变。
 *
 * 用法：
 *   node scripts/apply-memory-scope.mjs --dry-run   只打计划与统计，不写库、不备份
 *   node scripts/apply-memory-scope.mjs --apply     备份 → 加列 → 回填（单事务）→ 自检
 *   node scripts/apply-memory-scope.mjs --verify    只自检（列/索引/取值分布/四条 surface 不变式）
 *   node scripts/apply-memory-scope.mjs --backfill-only  只回填，不加列
 *   可选 --db /path/memory.db
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { verifySurface } from './lib/surface-invariants.mjs';

export const SCOPE_COLUMN_DDL =
  `ALTER TABLE memories ADD COLUMN scope TEXT NOT NULL DEFAULT 'unknown'`;
export const SCOPE_INDEX_DDL = 'CREATE INDEX IF NOT EXISTS idx_memories_scope ON memories(scope)';

/** 正文 speaker 形态：角色|玩家: 台词（稿 §8 S2.3 原正则，和 seed/backfill 脚本同一份）。 */
const SPEAKER_RE = /([^\n:|]{1,12})\|([^\n:|]{1,12}): /g;

/** 与 entity-normalize 的 norm 口径一致：NFKC、小写、空白折叠、去首尾符号。够用即可，不改归一化链。 */
function normOf(s) {
  return String(s ?? '')
    .normalize('NFKC')
    .toLowerCase()
    .replace(/\s+/g, ' ')
    .trim()
    .replace(/^[\s'"“”‘’《》〈〉【】\[\]()（）<>·、,，.。!！?？:：;；-]+|[\s'"“”‘’《》〈〉【】\[\]()（）<>·、,，.。!！?？:：;；-]+$/g, '');
}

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

/** 把库整组拷一份带时间戳的副本（含 -wal/-shm），返回 { path, md5 }。 */
export function backupDb(dbPath) {
  const now = new Date();
  const pad = (n) => String(n).padStart(2, '0');
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}`;
  let dst = `${dbPath}.scope-${stamp}`;
  for (let n = 1; fs.existsSync(dst) || fs.existsSync(`${dst}-wal`); n += 1) dst = `${dbPath}.scope-${stamp}-${n}`;
  try {
    const db = openDb(dbPath, { readOnly: true });
    try { db.exec('PRAGMA wal_checkpoint(TRUNCATE);'); } catch { /* 有人在写就整组拷 */ }
    finally { db.close(); }
  } catch { /* 拷不了就照拷主文件 */ }
  fs.copyFileSync(dbPath, dst);
  for (const suffix of ['-wal', '-shm']) {
    if (fs.existsSync(`${dbPath}${suffix}`)) fs.copyFileSync(`${dbPath}${suffix}`, `${dst}${suffix}`);
  }
  const md5 = crypto.createHash('md5').update(fs.readFileSync(dst)).digest('hex');
  return { path: dst, md5 };
}

/**
 * 按 speaker 证据给一条正文定 camp：命中唯一 camp 返回 { scope, role, player, camp }，否则 null。
 */
export function campOfText(db, text) {
  const camps = new Set();
  let hit = null;
  const re = new RegExp(SPEAKER_RE.source, 'g');
  let m;
  while ((m = re.exec(String(text ?? '')))) {
    const role = normOf(m[1]);
    const player = normOf(m[2]);
    if (!role || !player) continue;
    // 角色在哪个团、同一行里的玩家是谁：只有 (role_norm, camp) 与玩家对得上才算一条证据
    const rows = db.prepare(
      `SELECT pp.camp_id AS camp, pp.entity_id AS entity_id, pp.role_norm AS role_norm
         FROM person_plays pp
        WHERE pp.role_norm = ? AND pp.camp_id <> ''`,
    ).all(role);
    for (const r of rows) {
      const camp = String(r.camp);
      // 玩家是否就是这个实体在这个团的叫法：person_names 的 c:<camp> 命中，或 sbi:player 命中
      const byName = db.prepare(
        `SELECT 1 AS ok FROM person_names pn, person_identifiers pi
          WHERE pn.entity_id = pi.entity_id AND pi.entity_id = ?
            AND pn.scope = ? AND pn.norm = ?
            AND pi.namespace = 'sbi:player' AND pi.key = ?
          LIMIT 1`,
      ).get(Number(r.entity_id), `c:${camp}`, player, String(m[2]).trim());
      const bySpeaker = byName || db.prepare(
        `SELECT 1 AS ok FROM person_names pn
          WHERE pn.entity_id = ? AND pn.scope = ? AND pn.norm = ? LIMIT 1`,
      ).get(Number(r.entity_id), `c:${camp}`, player);
      if (bySpeaker) camps.add(camp);
    }
    if (camps.size) hit = { role: m[1], player: m[2] };
  }
  if (camps.size !== 1) return null;
  return { scope: `c:${[...camps][0]}`, camp: [...camps][0], sample: hit };
}

/** 只在缺列时 ALTER；返回是否真的加了。 */
export function ensureScopeColumn(db) {
  if (!tableExists(db, 'memories')) throw new Error('memories 不存在：这个库不是记忆库？');
  const cols = columnsOf(db, 'memories');
  if (cols.includes('scope')) return { added: false };
  db.exec(SCOPE_COLUMN_DDL);
  return { added: true };
}

/** 回填：只改 scope 为空/unknown 的行；返回 { scanned, filled, byCamp }。 */
export function backfillScope(db, { logger = () => {}, sample = 20 } = {}) {
  const rows = db.prepare(
    `SELECT id, text FROM memories WHERE scope IS NULL OR scope = '' OR scope = 'unknown'`,
  ).all();
  const update = db.prepare('UPDATE memories SET scope = ? WHERE id = ?');
  let filled = 0;
  const byCamp = new Map();
  const samples = [];
  for (const row of rows) {
    const hit = campOfText(db, row.text);
    if (!hit) continue;
    update.run(hit.scope, String(row.id));
    filled += 1;
    byCamp.set(hit.scope, (byCamp.get(hit.scope) || 0) + 1);
    if (samples.length < sample) samples.push({ id: row.id, scope: hit.scope, role: hit.sample?.role, player: hit.sample?.player });
  }
  for (const s of samples) logger(`  例 ${s.id} → ${s.scope}（${s.role}|${s.player}）`);
  return { scanned: rows.length, filled, byCamp: Object.fromEntries([...byCamp.entries()].sort((a, b) => b[1] - a[1])) };
}

function setMeta(db, key, value) {
  if (!tableExists(db, 'meta')) return;
  db.prepare(`INSERT INTO meta(key, value) VALUES (?, ?)
              ON CONFLICT(key) DO UPDATE SET value = excluded.value`).run(key, String(value));
}

/** 单事务：加列 + 索引 + 回填 + 版本。 */
export function applyMemoryScope(dbPath, { logger = console.log, backfill = true } = {}) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  const db = open(dbPath);
  try {
    db.exec('BEGIN IMMEDIATE');
    let added = false;
    let back = { scanned: 0, filled: 0, byCamp: {} };
    try {
      added = ensureScopeColumn(db).added;
      db.exec(SCOPE_INDEX_DDL);
      if (backfill) back = backfillScope(db, { logger });
      setMeta(db, 'memory_scope_version', '1');
      db.exec('COMMIT');
    } catch (error) {
      try { db.exec('ROLLBACK'); } catch { /* sqlite 自己收 */ }
      throw error;
    }
    const integrity = String(db.prepare('PRAGMA integrity_check').get()?.integrity_check ?? '');
    let checkpoint = 'skipped';
    try { checkpoint = JSON.stringify(db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get() || {}); } catch { checkpoint = 'failed'; }
    logger(`已应用 memories.scope：${dbPath}（列${added ? '新增' : '原本就有'}）`);
    logger(`回填：扫 ${back.scanned} 行，按 speaker 定出 ${back.filled} 行；其余保持 unknown${Object.keys(back.byCamp).length ? `；${JSON.stringify(back.byCamp)}` : ''}`);
    logger(`integrity_check=${integrity} wal_checkpoint=${checkpoint}`);
    return { applied: true, added, ...back, integrity, checkpoint };
  } finally {
    db.close();
  }
}

/** 自检：列、索引、取值分布、非法值、四条 surface 不变式。 */
export function verifyMemoryScope(dbPath) {
  const db = open(dbPath, true);
  try {
    const report = { dbPath, ok: true, checks: [], scope: {}, surface: [] };
    const cols = tableExists(db, 'memories') ? columnsOf(db, 'memories') : [];
    const hasScope = cols.includes('scope');
    report.checks.push({ id: 'M1', name: 'memories.scope 列存在', ok: hasScope, rows: hasScope ? 0 : 1 });
    const idx = db.prepare("SELECT name FROM sqlite_master WHERE type='index' AND name='idx_memories_scope'").get();
    report.checks.push({ id: 'M2', name: 'idx_memories_scope 存在', ok: Boolean(idx), rows: idx ? 0 : 1 });
    if (hasScope) {
      const bad = db.prepare(
        `SELECT count(*) AS n FROM memories WHERE scope IS NULL OR scope = ''`,
      ).get();
      report.checks.push({ id: 'M3', name: 'scope 无空值', ok: Number(bad?.n || 0) === 0, rows: Number(bad?.n || 0) });
      const legal = db.prepare(
        `SELECT count(*) AS n FROM memories
          WHERE scope NOT IN ('unknown','global') AND scope NOT LIKE 'g:%' AND scope NOT LIKE 'c:%'
            AND scope NOT LIKE 'c2c:%' AND scope NOT LIKE 's:%'`,
      ).get();
      report.checks.push({ id: 'M4', name: 'scope 取值只认词表内的前缀', ok: Number(legal?.n || 0) === 0, rows: Number(legal?.n || 0) });
      report.scope = Object.fromEntries(
        db.prepare('SELECT scope, count(*) AS n FROM memories GROUP BY scope ORDER BY n DESC').all()
          .map((r) => [String(r.scope), Number(r.n)]),
      );
    }
    report.surface = verifySurface(db);
    report.ok = report.checks.every((c) => c.ok) && report.surface.find((r) => r.id === 'A1')?.ok !== false;
    return report;
  } finally {
    db.close();
  }
}

export function printVerify(report, logger = console.log) {
  logger(`库：${report.dbPath}`);
  for (const c of report.checks) logger(`${c.id} ${c.ok ? 'ok' : 'FAIL'} rows=${c.rows}  ${c.name}`);
  logger(`scope 分布：${JSON.stringify(report.scope)}`);
  for (const r of report.surface) logger(`${r.id} ${r.ok ? 'ok' : 'FAIL'} rows=${r.rows}  ${r.name}`);
  return report.ok;
}

async function main() {
  const argv = process.argv.slice(2);
  const argOf = (k) => (argv.includes(k) ? argv[argv.indexOf(k) + 1] : null);
  const dbPath = path.resolve(argOf('--db') || resolveDbPath());
  const dryRun = argv.includes('--dry-run');
  const verifyOnly = argv.includes('--verify');
  const backfillOnly = argv.includes('--backfill-only');
  if (verifyOnly) {
    const ok = printVerify(verifyMemoryScope(dbPath));
    if (!ok) process.exitCode = 1;
    return;
  }
  if (dryRun) {
    const db = open(dbPath, true);
    try {
      const cols = columnsOf(db, 'memories');
      const hasScope = cols.includes('scope');
      const total = Number(db.prepare('SELECT count(*) AS n FROM memories').get()?.n || 0);
      const unknown = hasScope
        ? Number(db.prepare(
          "SELECT count(*) AS n FROM memories WHERE scope IS NULL OR scope = '' OR scope = 'unknown'",
        ).get()?.n || 0)
        : total;
      console.log(`[dry-run] ${dbPath}`);
      console.log(`memories ${total} 行；scope 列${hasScope ? '已存在' : '缺，将 ALTER'}`);
      console.log(`待回填（空/unknown）${unknown} 行`);
      {
        const rows = hasScope
          ? db.prepare("SELECT id, text FROM memories WHERE scope IS NULL OR scope = '' OR scope = 'unknown'").all()
          : db.prepare('SELECT id, text FROM memories').all();
        const byCamp = new Map();
        let filled = 0;
        for (const row of rows) {
          const hit = campOfText(db, row.text);
          if (!hit) continue;
          filled += 1;
          byCamp.set(hit.scope, (byCamp.get(hit.scope) || 0) + 1);
        }
        console.log(`按 speaker 能定 ${filled} 行；${JSON.stringify(Object.fromEntries(byCamp))}`);
        console.log(`其余 ${rows.length - filled} 行保持 unknown`);
      }
      return;
    } finally {
      db.close();
    }
  }
  if (!backfillOnly) {
    const backup = backupDb(dbPath);
    console.log(`备份：${backup.path}`);
    console.log(`md5=${backup.md5}`);
  }
  const out = applyMemoryScope(dbPath, { logger: console.log, backfill: true });
  const ok = printVerify(verifyMemoryScope(dbPath));
  if (!ok) process.exitCode = 1;
  return out;
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
