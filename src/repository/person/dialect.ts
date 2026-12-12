/**
 * person 域的方言面（2026-12-12）。
 *
 * 仓库 SQL 用 sqlite 写法；pg 的差异只在这三处：表名限定、JSON 取键、JSON 合法性。
 * 以后其它域照这个形状各给一份 dialect，后端装配时二选一，仓储实现里不出现 db 判断。
 */
import type { PersonSqlDialect } from './sql.js';

/** sqlite：裸表名 + 原生 json_* 函数。 */
export const sqlitePersonDialect: PersonSqlDialect = {
  tbl: (name) => name,
  ident: (name) => name,
  jsonText: (column, key) => `json_extract(${column}, '$.${key}')`,
  jsonValid: (column) => `json_valid(${column})`,
};

/**
 * pg：表名由调用方给（schema 限定或 search_path 短名）；
 * 列是 text，需要先判首字符再走 jsonb，非法 JSON 一律 NULL/false，不抛。
 */
export function pgPersonDialect(tbl: (name: string) => string): PersonSqlDialect {
  return {
    tbl,
    ident: (name) => `"${name}"`,
    jsonText: (column, key) => `CASE WHEN ${column} ~ '^\\s*[\\{\\[]' THEN (${column}::jsonb ->> '${key}') ELSE NULL END`,
    jsonValid: (column) => `CASE WHEN ${column} ~ '^\\s*[\\{\\[]' THEN true ELSE false END`,
  };
}
