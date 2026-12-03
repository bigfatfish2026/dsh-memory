/**
 * 只编译、不执行的 Kysely 编译器（2026-12-03，t-mx71b0xm-4fsi）。
 *
 * DummyDriver + Sqlite/Postgres adapter 让 `query.compile()` 保持纯同步：
 * 同一份 sql/ 查询定义能分别产出 `?` / `$n` 两套文本，业务层不接触方言。
 * 真执行走 driver/ 下的 better-sqlite3 与 pg Pool（Kysely 真 dialect 或直接 driver）。
 */
import {
  DummyDriver, Kysely, PostgresAdapter, PostgresIntrospector, PostgresQueryCompiler,
  SqliteAdapter, SqliteIntrospector, SqliteQueryCompiler,
  type CompiledQuery, type Dialect, type QueryResult,
} from 'kysely';
import type { StoreDb } from '../sql/types.js';

export type SqlDialect = 'sqlite' | 'pg';

function compileDialect(kind: SqlDialect): Dialect {
  return {
    createAdapter: () => (kind === 'sqlite' ? new SqliteAdapter() : new PostgresAdapter()),
    createDriver: () => new DummyDriver(),
    createQueryCompiler: () => (kind === 'sqlite' ? new SqliteQueryCompiler() : new PostgresQueryCompiler()),
    createIntrospector: (db) => (kind === 'sqlite' ? new SqliteIntrospector(db) : new PostgresIntrospector(db)),
  };
}

export const sqliteCompile: Kysely<StoreDb> = new Kysely<StoreDb>({ dialect: compileDialect('sqlite') });
export const pgCompile: Kysely<StoreDb> = new Kysely<StoreDb>({ dialect: compileDialect('pg') });

/** 把一个查询 builder 编成目标方言的文本 + 参数（同步）。 */
export function compileFor(kind: SqlDialect, query: { compile(): CompiledQuery }): CompiledQuery {
  void (kind === 'sqlite' ? sqliteCompile : pgCompile);
  return query.compile();
}

/** 编译后直接执行的统一形状：driver 只认这个。 */
export interface SqlStatement {
  sql: string;
  parameters: readonly unknown[];
}

export function statementOf(query: { compile(): CompiledQuery }): SqlStatement {
  const out = query.compile();
  return { sql: out.sql, parameters: out.parameters };
}

export type { QueryResult };
