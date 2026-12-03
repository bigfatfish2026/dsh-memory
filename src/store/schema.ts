/**
 * memories 表的建表/迁移与健康检查。
 *
 * 这三件事都要在 store 启动时按顺序跑（ensureSchema → 开向量 → load），
 * 所以单独成模块，逻辑与拆模块前逐字一致。
 */
import fs from 'node:fs';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { createKyselySqliteBackend } from './kysely-sqlite.js';
import { logStore } from './log.js';
import { META_ROWS_BASIS, META_ROWS_BASIS_KEY, META_ROWS_KEY, readMetaRows, syncMetaRowCount } from './rows.js';
import { backendOf } from './sqlite-backend.js';
import type { StoreState } from './types.js';

/**
 * 迁移前的整组副本：memory.db + -wal + -shm，名字带分钟戳。
 * 迁移失败时库不动（迁移脚本单事务回滚），这份副本是第二道保险。
 */
export async function premigrateBackup(state: StoreState): Promise<string> {
  const { dbPath, cfg } = state;
  const now = new Date();
  const pad = (n: number) => String(n).padStart(2, '0');
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(now.getHours())}${pad(now.getMinutes())}`;
  let dst = `${dbPath}.premigrate-${stamp}`;
  for (let n = 1; fs.existsSync(dst) || fs.existsSync(`${dst}-wal`); n += 1) {
    dst = `${dbPath}.premigrate-${stamp}-${n}`;
  }
  await state.backend.checkpoint();
  fs.copyFileSync(dbPath, dst);
  for (const suffix of ['-wal', '-shm']) {
    if (fs.existsSync(`${dbPath}${suffix}`)) fs.copyFileSync(`${dbPath}${suffix}`, `${dst}${suffix}`);
  }
  let integrity = 'skipped';
  const copy = createKyselySqliteBackend({ dbPath: dst, readOnly: true });
  try {
    integrity = await copy.integrityCheck();
  } catch (error) {
    integrity = `check failed: ${(error as { message?: unknown }).message}`;
  } finally {
    await copy.close();
  }
  logStore(cfg, 'INFO', '迁移前副本已建', `${dst}（integrity=${integrity}）`);
  return dst;
}

/**
 * memories 表缺了就做一次受控迁移：先整组备份，再调迁移脚本导 jsonl。
 * 任何一步失败都抛错，旧库和旧 jsonl 原样保留，绝不以半截状态启动。
 */
export async function ensureSchema(state: StoreState): Promise<boolean> {
  const { dbPath, jsonlSource, cfg } = state;
  if (await state.tableExists('memories')) return false;
  if (!fs.existsSync(jsonlSource)) {
    const message = `memory.db 里没有 memories 表，也找不到导入源 ${jsonlSource}`;
    logStore(cfg, 'ERROR', '无法启动 store：库未迁移且无 jsonl 源', message);
    throw new Error(message);
  }
  const backup = await premigrateBackup(state);
  // 本文件在 src/store/ 下，迁移脚本在插件根 scripts/，比原件多退一级
  const script = path.join(import.meta.dirname, '../../scripts/migrate-jsonl-to-sqlite.mjs');
  logStore(cfg, 'WARN', 'memories 表不存在，开始受控迁移', `${jsonlSource} → ${dbPath}`);
  const result = spawnSync(
    process.execPath,
    [script, '--in', jsonlSource, '--out', dbPath, '--force-live'],
    { encoding: 'utf8', timeout: 300000, maxBuffer: 32 * 1024 * 1024 },
  );
  if (result.error || result.status !== 0) {
    const tail = String(result.stderr || '').trim().split('\n').slice(-3).join(' / ');
    const message = `迁移失败 rc=${result.status}：${tail || result.error?.message || '未知错误'}`;
    logStore(cfg, 'ERROR', '迁移失败，旧库保持可用', `${message}；备份 ${backup}`);
    throw new Error(`${message}；旧库没动，迁移前副本在 ${backup}`);
  }
  if (!(await state.tableExists('memories'))) {
    logStore(cfg, 'ERROR', '迁移脚本返回 0 但表仍不存在', backup);
    throw new Error(`迁移脚本返回 0 但 memories 表仍不存在（副本 ${backup}）`);
  }
  const last = String(result.stdout || '').trim().split('\n').filter(Boolean).slice(-1)[0] || '';
  logStore(cfg, 'INFO', '受控迁移完成', last);
  return true;
}

/** 向量表与正文表对不上的地方：只报不删（迁移脚本留下的 3 条已知孤儿保持原样） */
export async function logVectorGaps(state: StoreState): Promise<{ orphans: number; missing: number } | null> {
  const { cfg } = state;
  try {
    const { orphans, missing } = await state.backend.vectors.gaps();
    if (orphans || missing) {
      logStore(cfg, 'WARN', '向量与正文条数对不上', `孤儿向量 ${orphans} 条 / 没有向量的记忆 ${missing} 条（只报不删）`);
    }
    return { orphans, missing };
  } catch (error) {
    logStore(cfg, 'WARN', '向量核对失败', String((error && (error as { message?: unknown }).message) || error));
    return null;
  }
}

/**
 * meta.rows 对账（2026-11-24，t-mwuaarcz-ere0，挂启动、只做一次）。
 *
 * 口径：meta.rows = memories 表真实行数（写路径在 rows.ts 的 upsertRow 里同步）。
 * 这里负责三件事：
 *   ① 报一行现值 / 真值 / 基准，排障不用再去翻脚本；
 *   ② 不一致就当场校准回真值（老库被两个重建脚本写成向量条数的那种）；
 *   ③ 没有 meta 表的老库/测试库不建表、不写，只报「跳过」。
 * 不抛错：诊断失败不许挡 store 启动。
 */
export async function syncMetaRowsOnBoot(state: StoreState): Promise<{ before: number | null; after: number | null; actual: number; fixed: boolean } | null> {
  const { cfg } = state;
  try {
    const actual = await state.backend.memories.count();
    const before = await readMetaRows(state);
    if (before === null && !(await state.backend.meta.hasTable())) {
      logStore(cfg, 'INFO', 'meta.rows 跳过（库没有 meta 表）', `memories 实际 ${actual} 条`);
      state.metaRows = null;
      return null;
    }
    const basisRow = await state.backend.meta.get(META_ROWS_BASIS);
    const beforeBasis = basisRow?.value === undefined || basisRow.value === null ? '(无)' : String(basisRow.value);
    const fixed = before !== actual;
    const after = await syncMetaRowCount(state);
    state.metaRowsBasis = META_ROWS_BASIS;
    if (fixed) {
      logStore(
        cfg,
        'WARN',
        'meta.rows 陈旧，已校准',
        `meta.rows ${before ?? '(缺失)'}→${actual}（memories 实际 ${actual} 条，校准前基准=${beforeBasis}）`,
      );
    } else {
      logStore(cfg, 'INFO', 'meta.rows 与 memories 一致', `rows=${after ?? actual} 基准=${META_ROWS_BASIS}（校准前基准=${beforeBasis}）`);
    }
    return { before, after, actual, fixed };
  } catch (error) {
    logStore(cfg, 'WARN', 'meta.rows 对账失败（不影响启动）', String((error && (error as { message?: unknown }).message) || error));
    return null;
  }
}


/**
 * syncMetaRowsOnBoot 的同步版：构造 MemoryStore 时就知道 meta.rows 是否陈旧，
 * 构造一返回（不用等异步初始化）库里的账就是准的。
 */
export function syncMetaRowsOnBootSync(state: StoreState): { before: number | null; after: number | null; actual: number; fixed: boolean } | null {
  const { cfg } = state;
  try {
    const backend = backendOf(state.connect());
    const actual = backend.memories.count();
    let before: number | null = null;
    if (backend.meta.hasTable()) {
      const row = backend.meta.get(META_ROWS_KEY);
      if (row !== undefined && row.value !== null && row.value !== undefined && Number.isFinite(Number(row.value))) before = Number(row.value);
    }
    if (before === null && !backend.meta.hasTable()) {
      logStore(cfg, 'INFO', 'meta.rows 跳过（库没有 meta 表）', `memories 实际 ${actual} 条`);
      state.metaRows = null;
      return null;
    }
    const basisRow = backend.meta.get(META_ROWS_BASIS_KEY);
    const beforeBasis = basisRow?.value === undefined || basisRow.value === null ? '(无)' : String(basisRow.value);
    const fixed = before !== actual;
    backend.meta.set(META_ROWS_KEY, String(actual));
    backend.meta.set(META_ROWS_BASIS_KEY, META_ROWS_BASIS);
    state.metaRows = actual;
    state.metaRowsBasis = META_ROWS_BASIS;
    if (fixed) {
      logStore(cfg, 'WARN', 'meta.rows 陈旧，已校准', `meta.rows ${before ?? '(缺失)'}→${actual}（memories 实际 ${actual} 条，校准前基准=${beforeBasis}）`);
    } else {
      logStore(cfg, 'INFO', 'meta.rows 与 memories 一致', `rows=${actual} 基准=${META_ROWS_BASIS}（校准前基准=${beforeBasis}）`);
    }
    return { before, after: actual, actual, fixed };
  } catch (error) {
    logStore(cfg, 'WARN', 'meta.rows 对账失败（不影响启动）', String((error && (error as { message?: unknown }).message) || error));
    return null;
  }
}
