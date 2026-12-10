/**
 * 后端选路（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 优先级：
 *   opts.backend → DSH_MEMORY_BACKEND → auto
 *
 * auto 的判定（2026-12-10 口径，事实源已切 pg）：
 *   1. 读得到 pg.env 的 POSTGRES_PASSWORD；
 *   2. 能连 127.0.0.1:5433/dsh 并跑通 SELECT 1；
 *   两条都满足走 pg，否则回退 sqlite。回退时 sqlite 文件不存在就照旧抛
 *   `记忆库不存在`——不静默建一个空库，免得脚本把空库当真库跑。
 *
 * 诊断信息只走 stderr，且只在 DSH_MEMORY_DEBUG 打开时打印：脚本的 stdout
 * 是 JSON 报告，要能直接 diff（验收靠它）。
 */
import path from 'node:path';
import { DEFAULT_PG_MIRROR, readPasswordFile } from '../store/pg-mirror.js';
import { openPgDb } from './pg-adapter.js';
import { openSqliteDb } from './sqlite-adapter.js';
import type { Db, DbKind, OpenDbOptions, PgConnectOptions } from './types.js';

const trimmed = (value: unknown): string => String(value ?? '').trim();

function debugLog(line: string): void {
  if (trimmed(process.env.DSH_MEMORY_DEBUG)) process.stderr.write(`${line}\n`);
}

/** 显式后端；返回 'auto' 表示要探测。 */
export function resolveBackendKind(options: OpenDbOptions = {}): DbKind | 'auto' {
  const explicit = trimmed(options.backend ?? process.env.DSH_MEMORY_BACKEND).toLowerCase();
  if (!explicit || explicit === 'auto') return 'auto';
  if (explicit === 'sqlite' || explicit === 'pg') return explicit;
  throw new Error(`未知存储后端：${explicit}（只认 sqlite / pg / auto）`);
}

/** 连接参数：显式 > DEFAULT_PG_MIRROR。 */
export function pgOptionsOf(options: OpenDbOptions = {}): Required<Omit<PgConnectOptions, 'timeoutMs'>> & { timeoutMs?: number } {
  return {
    host: trimmed(options.pg?.host) || DEFAULT_PG_MIRROR.host,
    port: Number(options.pg?.port) || DEFAULT_PG_MIRROR.port,
    database: trimmed(options.pg?.database) || DEFAULT_PG_MIRROR.database,
    user: trimmed(options.pg?.user) || DEFAULT_PG_MIRROR.user,
    schema: trimmed(options.pg?.schema) || trimmed(process.env.DSH_MEMORY_PG_SCHEMA) || DEFAULT_PG_MIRROR.schema,
    passwordFile: trimmed(options.pg?.passwordFile) || DEFAULT_PG_MIRROR.passwordFile,
    timeoutMs: options.pg?.timeoutMs,
  };
}

/** 尝试开 pg；连不上返回 null（连接已清理）。 */
function tryOpenPg(options: OpenDbOptions): Db | null {
  const pg = pgOptionsOf(options);
  if (readPasswordFile(pg.passwordFile) === null) {
    debugLog(`[db] 回退 sqlite：${pg.passwordFile} 里没有 POSTGRES_PASSWORD`);
    return null;
  }
  let db: Db | null = null;
  try {
    db = openPgDb({ pg, readOnly: Boolean(options.readOnly), log: debugLog });
    db.prepare('SELECT 1 AS ok').get();
    debugLog(`[db] 使用 pg ${pg.host}:${pg.port}/${pg.database}#${pg.schema}`);
    return db;
  } catch (error) {
    try { db?.close(); } catch { /* 已经坏了 */ }
    debugLog(`[db] 回退 sqlite：pg 连不上（${String((error as { message?: unknown }).message ?? error)}）`);
    return null;
  }
}

/** 日志里的位置描述。 */
export function locationOf(db: Db, sqlitePath: string): string {
  if (db.kind === 'sqlite') return sqlitePath;
  const pg = pgOptionsOf({});
  return `pg://${pg.host}:${pg.port}/${pg.database}#${pg.schema}`;
}

/**
 * 显式给了非默认库路径 = 调用方要读那份 sqlite（17 处「先拷副本再开」的脚本靠这条）。
 * 默认路径（resolveSqlitePath() 的产物）不算显式，跟着事实源走 pg。
 * public.ts 的只读句柄也用这条判据，别在两处各写一遍路径比较。
 */
export function isExplicitSqlitePath(p: string | null | undefined): boolean {
  const explicit = trimmed(p);
  if (!explicit) return false;
  return path.resolve(explicit) !== path.resolve(resolveSqlitePath(null));
}

/**
 * 打开脚本用的数据库句柄。签名与 2026-12-02 起的 openDb(p, opts) 一致，
 * 43 个调用点不改；后端由 opts.backend / DSH_MEMORY_BACKEND / auto 决定。
 */
export function openDb(p: string | null = null, options: OpenDbOptions = {}): Db {
  const kind = resolveBackendKind(options);
  if (kind === 'pg') {
    const db = tryOpenPg(options);
    if (!db) throw new Error('pg 连不上，且显式指定了 backend=pg');
    return db;
  }
  if (kind === 'auto') {
    if (!isExplicitSqlitePath(p)) {
      const db = tryOpenPg(options);
      if (db) return db;
    } else {
      debugLog(`[db] 显式库路径 ${trimmed(p)}，走 sqlite（副本语义）`);
    }
  }
  return openSqliteDb({
    dbPath: resolveSqlitePath(p),
    readOnly: Boolean(options.readOnly),
    allowExtension: Boolean(options.allowExtension),
    timeout: options.timeout,
  });
}

/** 事实源位置：显式参数 > DSH_MEMORY_DB > cwd/memory/memory.db（与 scripts/lib/db.mjs 同口径）。 */
export function resolveSqlitePath(p: string | null | undefined): string {
  const explicit = trimmed(p);
  if (explicit) return explicit;
  const fromEnv = trimmed(process.env.DSH_MEMORY_DB);
  if (fromEnv) return fromEnv;
  const root = trimmed(process.env.DSH_MEMORY_ROOT) || path.resolve(process.cwd(), 'memory');
  return path.join(root, 'memory.db');
}
