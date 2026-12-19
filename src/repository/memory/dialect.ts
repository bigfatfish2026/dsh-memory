/**
 * memory 域的方言面（2026-12-12，repository 层重构第二步）。
 *
 * 仓库 SQL 用 sqlite 写法；pg 的差异只有两处：表名限定（schema 前缀）与
 * 标识符引号（memories 的 rowSeq / updatedAt / validTo 等 camelCase 列）。
 * 以后其它域照这个形状各给一份 dialect，后端装配时二选一，
 * 仓储实现里不出现 db 判断。
 */
import type { MemorySqlDialect } from './sql.js';

/**
 * memories 的 camelCase 列：pg 建表时带引号，裸写会被折成小写而找不到。
 * sqlite 与 pg 的同步壳都走这一份，所以表里只列这几列，别把普通列也引起来。
 */
const CAMEL_COLUMNS: ReadonlySet<string> = new Set(['rowSeq', 'validFrom', 'validTo', 'updatedAt', 'supersededBy', 'useCount', 'lastUsedAt']);

/**
 * sqlite：裸表名 + 原样列名（camelCase 那 5 列除外）。
 *
 * camelCase 列在 sqlite 侧也加双引号：store 的同步壳在 pg 模式下把同一份 SQL
 * 直接发给 pg，裸 validTo/updatedAt 会被 pg 折成 validto 报「列不存在」
 * （observe 复核结论写库就这样静默失败过，2026-12-16 票 t-mxq1gmnv-924r）。
 * sqlite 的双引号标识符大小写不敏感，行为不变。
 */
export const sqliteMemoryDialect: MemorySqlDialect = {
  tbl: (name) => name,
  ident: (name) => (CAMEL_COLUMNS.has(name) ? `"${name}"` : name),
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
