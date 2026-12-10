/**
 * pg 适配器（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 复用 2026-12-03 的 pg 同步壳（src/store/pg-backend.ts 的 connect()，
 * 内部是 worker + SharedArrayBuffer 的同步门面），外面补三样：
 *
 *   1. 方言改写：src/db/sql-translate.ts（INSERT OR IGNORE/REPLACE、AUTOINCREMENT、
 *      memories 的 5 个大写列名）；
 *   2. introspect 兼容：src/db/pragma.ts（PRAGMA table_info / index_list / …）；
 *   3. 缺件补建：src/db/compat.ts（sqlite_master 视图 + json_* 函数）。
 *
 * 已知差异（批 0 记录，批 1 处理）：
 *   - readOnly：批 1 起在 compat 建完后 SET default_transaction_read_only=on（写语句报
 *     cannot execute … in a read-only transaction）；
 *   - VACUUM INTO 没有 pg 等价物，exec 里跳过；
 *   - ? → $n 由 pg 同步壳做（src/store/pg-backend.ts:96-99），这里不重复；
 *   - pg 的 text 不收 NUL，写含 NUL 的正文会在驱动层报错。
 */
import type { DatabaseSync } from 'node:sqlite';
import { createPgBackend } from '../store/pg-backend.js';
import { BACKEND_KEY } from '../store/sqlite-backend.js';
import { ensurePgCompat, primaryKeysOf, readCamelColumns } from './compat.js';
import { pragmaToSql } from './pragma.js';
import { isVacuumInto, translateSql, type TranslateContext } from './sql-translate.js';
import type { Db, DbRow, DbStatement, DbRunResult, PgConnectOptions } from './types.js';

/** pg 同步壳暴露的形状（src/store/pg-backend.ts 的 PgSyncDb）。 */
interface PgShim {
  prepare(sql: string): {
    get(...params: unknown[]): DbRow | undefined;
    all(...params: unknown[]): DbRow[];
    run(...params: unknown[]): DbRunResult;
  };
  exec(sql: string): void;
  readonly isTransaction: boolean;
}

function adaptStatement(raw: PgShim, sql: string, context: TranslateContext): DbStatement {
  const mapped = pragmaToSql(sql);
  if (mapped?.skip) {
    return {
      get: () => undefined,
      all: () => [],
      run: () => ({ changes: 0, lastInsertRowid: 0 }),
      iterate: () => [][Symbol.iterator](),
    };
  }
  const stmt = raw.prepare(translateSql(mapped ? mapped.sql : sql, context));
  return {
    get: (...params) => stmt.get(...params),
    all: (...params) => stmt.all(...params),
    run: (...params) => stmt.run(...params),
    // pg 同步壳只给 all；iterate 用数组迭代兜底（43 个调用点里 iterate 都是小结果集）。
    iterate: (...params) => stmt.all(...params)[Symbol.iterator](),
  };
}

export interface PgAdapterOptions {
  pg?: PgConnectOptions;
  /**
   * 只读会话（2026-12-10，批 1）：compat 对象建完后再 SET default_transaction_read_only=on。
   * 顺序不能反：compat 的 CREATE OR REPLACE 也是写。SET 是会话级，pg worker 每连接独立，不串场。
   */
  readOnly?: boolean;
  /** 诊断输出；缺省不打印。 */
  log?: (line: string) => void;
}

export function openPgDb(options: PgAdapterOptions = {}): Db {
  const log = options.log ?? (() => {});
  const pg = options.pg ?? {};
  const backend = createPgBackend({
    host: pg.host,
    port: pg.port,
    database: pg.database,
    user: pg.user,
    schema: pg.schema,
    passwordFile: pg.passwordFile,
    timeoutMs: pg.timeoutMs,
  });
  const raw = backend.connect() as unknown as PgShim;
  const context: TranslateContext = {
    camelColumns: readCamelColumns(raw as unknown as DatabaseSync),
    primaryKeys: primaryKeysOf(),
  };
  for (const failure of ensurePgCompat(raw as unknown as DatabaseSync)) log(`[db:pg] 兼容对象建失败：${failure}`);
  if (options.readOnly) {
    // compat 建完再开只读；写语句会报 cannot execute … in a read-only transaction。
    raw.exec('SET default_transaction_read_only = on');
    log('[db:pg] 只读会话：default_transaction_read_only=on');
  }

  let open = true;
  const db: Db = {
    kind: 'pg',
    get isOpen() { return open; },
    get isTransaction() { return Boolean(raw.isTransaction); },
    prepare: (sql) => adaptStatement(raw, sql, context),
    exec(sql) {
      const mapped = pragmaToSql(sql);
      if (mapped) { if (!mapped.skip) raw.exec(translateSql(mapped.sql, context)); return; }
      if (isVacuumInto(sql)) { log(`[db:pg] VACUUM INTO 在 pg 无等价物，已跳过：${String(sql).trim()}`); return; }
      raw.exec(translateSql(sql, context));
    },
    close() {
      if (!open) return;
      open = false;
      backend.close();
    },
    transaction<T>(fn: (self: Db) => T): T {
      if (raw.isTransaction) {
        const sp = 'db_sp_1';
        raw.exec(`SAVEPOINT ${sp}`);
        try {
          const out = fn(db);
          raw.exec(`RELEASE ${sp}`);
          return out;
        } catch (error) {
          try { raw.exec(`ROLLBACK TO ${sp}`); } catch { /* 外层事务兜底 */ }
          try { raw.exec(`RELEASE ${sp}`); } catch { /* 同上 */ }
          throw error;
        }
      }
      raw.exec('BEGIN IMMEDIATE');
      try {
        const out = fn(db);
        raw.exec('COMMIT');
        return out;
      } catch (error) {
        try { raw.exec('ROLLBACK'); } catch { /* worker 没了交给重建 */ }
        throw error;
      }
    },
    // pg 侧向量在库里，没有 sqlite 扩展概念；脚本对副本调 loadExtension 时静默通过。
    loadExtension: () => {},
  };
  // backendOf() 要能拿回真正的后端（lib/ 里 63 处 backendOf(db)）。
  Object.defineProperty(db, BACKEND_KEY, { value: backend, enumerable: false });
  return db;
}
