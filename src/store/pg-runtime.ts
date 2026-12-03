/**
 * pg 仓储共用的小工具（2026-12-03，t-mx71b0xm-4fsi）。
 *
 * 仓储 SQL 按 sqlite 版原样写 `?` 占位符，这里统一换成 pg 的 `$n`；
 * 已经写成 `$n` 的旧语句也原样通过。表名、列名一律走白名单拼引号。
 */
import type { Row } from './types.js';

export interface PgRuntime {
  all(sql: string, params?: unknown[]): Row[];
  one(sql: string, params?: unknown[]): Row | undefined;
  run(sql: string, params?: unknown[]): number;
  tableExists(name: string): boolean;
  columnNames(table: string): string[];
  /** schema 限定表名（已加引号）。 */
  tbl(name: string): string;
  /** 该表下一个 bigint 主键：COALESCE(MAX(id),0)+1（pg 侧没有 sequence）。 */
  nextId(table: string): number;
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function pgIdent(name: string): string {
  if (!IDENT_RE.test(name)) throw new Error(`非法标识符：${name}`);
  return `"${name}"`;
}

/** sqlite 的 ? 换成 pg 的 $n；已经是 $n 的语句不变。 */
export function dollarSql(sql: string): string {
  let n = 0;
  return String(sql).replace(/\?/g, () => `$${++n}`);
}
