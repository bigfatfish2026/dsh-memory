/**
 * memory 域的方言面（2026-12-12，repository 层重构第二步）。
 *
 * 仓库 SQL 用 sqlite 写法；pg 的差异只有两处：表名限定（schema 前缀）与
 * 标识符引号（memories 的 rowSeq / updatedAt / validTo 等 camelCase 列）。
 * 以后其它域照这个形状各给一份 dialect，后端装配时二选一，
 * 仓储实现里不出现 db 判断。
 */
import type { MemorySqlDialect } from './sql.js';

/** sqlite：裸表名 + 原样列名。 */
export const sqliteMemoryDialect: MemorySqlDialect = {
  tbl: (name) => name,
  ident: (name) => name,
};

/**
 * pg：表名由调用方给（schema 限定或 search_path 短名）；
 * 列名统一加双引号，pg 侧才不会把 rowSeq 折成 rowseq。
 */
export function pgMemoryDialect(tbl: (name: string) => string): MemorySqlDialect {
  return {
    tbl,
    ident: (name) => `"${name}"`,
  };
}
