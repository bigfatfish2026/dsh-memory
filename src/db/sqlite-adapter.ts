/**
 * sqlite 适配器（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 只做形状统一：把 node:sqlite 的 DatabaseSync 包成 src/db/types.ts 的 Db，
 * SQL 原样下发，不做任何改写。行为与 2026-12-02 之后的 openDb 完全一致：
 *   createSqliteBackend({ dbPath, readOnly, allowExtension, pragmas: false }).connect()
 */
import type { DatabaseSync, StatementSync } from 'node:sqlite';
import { BACKEND_KEY, createSqliteBackend } from '../store/sqlite-backend.js';
import type { Db, DbRow, DbStatement, DbRunResult } from './types.js';

/** 原生语句直接转发；node:sqlite 的 iterate 签名与 get/all/run 一致。 */
function adaptStatement(raw: StatementSync): DbStatement {
  return {
    get: (...params: unknown[]) => raw.get(...(params as never[])) as DbRow | undefined,
    all: (...params: unknown[]) => raw.all(...(params as never[])) as DbRow[],
    run: (...params: unknown[]) => raw.run(...(params as never[])) as DbRunResult,
    iterate: (...params: unknown[]) => raw.iterate(...(params as never[])) as IterableIterator<DbRow>,
  };
}

export interface SqliteAdapterOptions {
  dbPath: string;
  readOnly?: boolean;
  allowExtension?: boolean;
  timeout?: number;
}

export function openSqliteDb(options: SqliteAdapterOptions): Db {
  const backend = createSqliteBackend({
    dbPath: options.dbPath,
    readOnly: Boolean(options.readOnly),
    allowExtension: Boolean(options.allowExtension),
    pragmas: false,
  });
  const raw = backend.connect() as DatabaseSync;
  const timeout = Number(options.timeout);
  if (Number.isFinite(timeout) && timeout > 0) raw.exec(`PRAGMA busy_timeout = ${Math.trunc(timeout)}`);

  const db: Db = {
    kind: 'sqlite',
    get isOpen() { return raw.isOpen !== false; },
    // node:sqlite 原生就维护这个标志（exec('BEGIN'/'COMMIT' 后自动翻转），别自己记。
    get isTransaction() { return Boolean(raw.isTransaction); },
    prepare: (sql) => adaptStatement(raw.prepare(sql)),
    exec: (sql) => { raw.exec(sql); },
    close: () => { if (raw.isOpen !== false) raw.close(); },
    loadExtension: (file) => { raw.loadExtension(file); },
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
        try { raw.exec('ROLLBACK'); } catch { /* 连接坏了由 sqlite 自己回滚 */ }
        throw error;
      }
    },
  };
  // backendOf() 要能拿回真正的后端（lib/ 里 63 处 backendOf(db)）。
  Object.defineProperty(db, BACKEND_KEY, { value: backend, enumerable: false });
  return db;
}
