/**
 * vector 域的方言面（2026-12-12，repository 层重构第三步）。
 *
 * 共享 SQL 用 sqlite 写法；这里的差异只有五处：
 *   1. 表名（pg 带 schema）与标识符引号；
 *   2. 写入 embedding 的占位（sqlite 绑字节；pg 绑文本再 `::vector`）；
 *   3. 读 embedding 的列（pg 要 `::text` 才能在驱动侧拿到字符串）；
 *   4. 首页候选：vec0 的 `embedding MATCH ? AND k = ?` vs pgvector 的 `<=>` + `LIMIT`；
 *   5. 距离翻页：只有 vec0 需要（pg 一次 ORDER BY + LIMIT 就够），pg 返回 null。
 *
 * 两边 SQL 里的 `?` 占位与参数顺序都由端口/方言自己定，执行端口负责
 * sqlite 直译、pg 的 `$n` 改写（pg-backend 的 dollarSql / kysely 的 rawQuery）。
 */
import type { Stmt, VectorSqlDialect } from './sql.js';

/** sqlite-vec：裸表名 + vec0 的 MATCH/k 检索。 */
export const sqliteVectorDialect: VectorSqlDialect = {
  tbl: (name) => name,
  ident: (name) => name,
  vecParam: () => '?',
  embRead: (column) => column,
  candidatesFirst({ query, k }) {
    const base = 'SELECT v.distance AS distance, m.id AS id FROM vec_items v JOIN vec_map m ON m.rowid = v.rowid '
      + 'WHERE v.embedding MATCH ? AND k = ?';
    return { sql: `${base} ORDER BY v.distance`, params: [query, k] };
  },
  candidatesAfter({ query, k, threshold }) {
    const base = 'SELECT v.distance AS distance, m.id AS id FROM vec_items v JOIN vec_map m ON m.rowid = v.rowid '
      + 'WHERE v.embedding MATCH ? AND k = ?';
    return { sql: `${base} AND v.distance >= ? ORDER BY v.distance`, params: [query, k, threshold] };
  },
};

/**
 * pgvector：表名由调用方给（schema 限定或 search_path 短名）；
 * 检索按 `<=>`（cosine 距离）排序，similarity 由实现层算 1 - distance。
 */
export function pgVectorDialect(
  tbl: (name: string) => string,
  ident: (name: string) => string,
): VectorSqlDialect {
  return {
    tbl,
    ident,
    vecParam: () => '?::vector',
    embRead: (column) => `${column}::text`,
    candidatesFirst({ query, k, allow }) {
      const where = allow ? `WHERE m.${ident('id')} = ANY(?::text[])` : '';
      const params: unknown[] = allow ? [query, allow, query, k] : [query, query, k];
      return {
        sql: `SELECT m.${ident('id')} AS ${ident('id')}, (v.${ident('embedding')} <=> ?::vector) AS ${ident('distance')}
                FROM ${tbl('vec_items')} v JOIN ${tbl('vec_map')} m ON m.${ident('rowid')} = v.${ident('rowid')}
                ${where}
               ORDER BY v.${ident('embedding')} <=> ?::vector
               LIMIT ?`,
        params,
      };
    },
    candidatesAfter: () => null,
  };
}

/** 供执行端口取用：一条语句的分派结果。 */
export type { Stmt };
