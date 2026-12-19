#!/usr/bin/env node
/**
 * 记忆生命周期第三段的列迁移：memories 加 useCount（召回命中计数）与 lastUsedAt（最近命中时间）。
 *
 * 列语义：
 *   useCount     INTEGER NOT NULL DEFAULT 0  被 memory_recall 命中的累计次数
 *   lastUsedAt   TEXT                        最近一次命中的 ISO 时间（NULL = 从未命中）
 *
 * 幂等：先查 PRAGMA table_info(memories) / pg information_schema（openDb 同一套适配），
 * 缺哪列加哪列；每列单独判断，重复跑不报错、不重复加列。
 * 方言：SQLite 与 PG 两边都支持（openDb 按 DSH_MEMORY_BACKEND / auto 选后端；--db 指 sqlite 副本）。
 * PG 侧列名带双引号，避免 useCount / lastUsedAt 被折成小写。
 *
 * 用法：
 *   node scripts/apply-memory-use.mjs                 # 对当前事实源执行迁移（幂等）
 *   node scripts/apply-memory-use.mjs --db <path>     # 对指定 sqlite 库执行
 *   node scripts/apply-memory-use.mjs --dry-run       # 只打计划，不写库
 *   node scripts/apply-memory-use.mjs --verify        # 只核对两列在不在
 */
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb } from './lib/db.mjs';

export const USE_COLUMNS = ['useCount', 'lastUsedAt'];
export const USE_COLUMN_DDLS = {
  useCount: 'ALTER TABLE memories ADD COLUMN "useCount" INTEGER NOT NULL DEFAULT 0',
  lastUsedAt: 'ALTER TABLE memories ADD COLUMN "lastUsedAt" TEXT',
};

function columnsOf(db) {
  return db.prepare("PRAGMA table_info('memories')").all().map((r) => String(r.name));
}

function hasMemoriesTable(db) {
  return Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='memories'").get());
}

function withTx(db, fn) {
  if (typeof db.transaction === 'function') return db.transaction(fn);
  db.exec('BEGIN IMMEDIATE');
  try {
    const out = fn();
    db.exec('COMMIT');
    return out;
  } catch (error) {
    try { db.exec('ROLLBACK'); } catch { /* 事务自己坏了 */ }
    throw error;
  }
}

/**
 * 给 memories 补 useCount / lastUsedAt 两列。
 * @param {string|null|object} target sqlite 路径 / null（默认事实源）/ 已打开的 Db
 * @returns {{added:string[], skipped:string[], columns:string[], dryRun:boolean}}
 */
export function applyMemoryUse(target = null, { dryRun = false, logger = console.log } = {}) {
  const owned = !(target && typeof target === 'object' && typeof target.prepare === 'function');
  const db = owned ? openDb(target || null) : target;
  try {
    if (!hasMemoriesTable(db)) throw new Error('库里没有 memories 表：先跑 scripts/migrate-jsonl-to-sqlite.mjs 或确认真实事实源');
    const before = columnsOf(db);
    const missing = USE_COLUMNS.filter((name) => !before.includes(name));
    const skipped = USE_COLUMNS.filter((name) => before.includes(name));
    if (dryRun) {
      for (const name of missing) logger(`[dry-run] ${USE_COLUMN_DDLS[name]};`);
      if (!missing.length) logger(`[dry-run] ${USE_COLUMNS.join(' / ')} 都已在，无需迁移`);
      return { added: [], skipped, columns: before, dryRun: true };
    }
    if (missing.length) {
      withTx(db, () => {
        for (const name of missing) db.exec(USE_COLUMN_DDLS[name]);
      });
    }
    const after = columnsOf(db);
    if (!USE_COLUMNS.every((name) => after.includes(name))) {
      throw new Error(`迁移后列仍不全：${after.join(',')}`);
    }
    logger(`memories 列：${USE_COLUMNS.join(' / ')}；本次新增=${missing.join(',') || '无'}；已有=${skipped.join(',') || '无'}`);
    return { added: missing, skipped, columns: after, dryRun: false };
  } finally {
    if (owned) db.close();
  }
}

/** 自检：两列都在且 useCount 没有 NULL。 */
export function verifyMemoryUse(target = null) {
  const owned = !(target && typeof target === 'object' && typeof target.prepare === 'function');
  const db = owned ? openDb(target || null) : target;
  try {
    if (!hasMemoriesTable(db)) return { ok: false, columns: [], reason: '没有 memories 表' };
    const columns = columnsOf(db);
    const missing = USE_COLUMNS.filter((name) => !columns.includes(name));
    if (missing.length) return { ok: false, columns, missing, reason: `缺列：${missing.join(',')}` };
    const nullUse = Number(db.prepare('SELECT count(*) AS n FROM memories WHERE "useCount" IS NULL').get()?.n ?? 0);
    const total = Number(db.prepare('SELECT count(*) AS n FROM memories').get()?.n ?? 0);
    return { ok: nullUse === 0, columns, total, nullUse };
  } finally {
    if (owned) db.close();
  }
}

function parseArgs(argv) {
  const out = { db: '', dryRun: false, verify: false, help: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--db') {
      const value = argv[i + 1];
      if (!value) throw new Error('--db 需要路径');
      out.db = path.resolve(value);
      i += 1;
    } else if (arg.startsWith('--db=')) {
      out.db = path.resolve(arg.slice(5));
    } else if (arg === '--dry-run') {
      out.dryRun = true;
    } else if (arg === '--verify') {
      out.verify = true;
    } else if (arg === '--help' || arg === '-h') {
      out.help = true;
    } else {
      throw new Error(`未知参数：${arg}`);
    }
  }
  return out;
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) {
    console.log('用法：node scripts/apply-memory-use.mjs [--db <sqlite path>] [--dry-run] [--verify]');
    return;
  }
  if (args.verify) {
    const out = verifyMemoryUse(args.db || null);
    console.log(JSON.stringify(out));
    if (!out.ok) process.exitCode = 1;
    return;
  }
  const out = applyMemoryUse(args.db || null, { dryRun: args.dryRun, logger: (...a) => console.log(...a) });
  console.log(JSON.stringify({ target: args.db || '(default)', ...out }));
  if (!args.dryRun) {
    const ok = verifyMemoryUse(args.db || null);
    console.log(JSON.stringify({ verify: ok }));
    if (!ok.ok) process.exitCode = 1;
  }
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  try {
    main();
  } catch (error) {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  }
}
