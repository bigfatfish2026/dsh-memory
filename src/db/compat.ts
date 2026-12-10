/**
 * pg 侧的一次性兼容层（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 脚本手写的 sqlite SQL 有三类东西 pg 天生没有，在这里用「同名对象」补上，
 * 免得去改 43 个调用点：
 *
 *   sqlite_master        视图：表/索引/视图清单，列 name/tbl_name/type/sql/rootpage
 *   json_valid(text)     函数：非法 JSON 返回 false，不抛
 *   json_array_length(text)  函数：非数组/非法 JSON 返回 0
 *   json_extract(text,path)  函数：'$.a.b' 取值，与 sqlite 一样返回文本
 *   json_set(text,path,val)  函数：'$.a' 置值，返回 JSON 文本
 *
 * 另外两件元数据：
 *   camelColumns  PG 建表时给 memories 的 5 个列名加了引号（validFrom/updatedAt/
 *                 supersededBy/validTo/rowSeq），裸写会被折成小写；翻译时按这份清单加引号。
 *   primaryKeys   表 → 主键列，INSERT OR REPLACE 改写 ON CONFLICT 用（来源 MIRROR_TABLES）。
 */
import type { DatabaseSync } from 'node:sqlite';
import { MIRROR_TABLES } from '../store/pg-mirror.js';

/** 统一定义在 src/store/pg-mirror.ts；这里只取主键，避免第二份表清单。 */
export function primaryKeysOf(): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const spec of MIRROR_TABLES) out[spec.name] = [...spec.pk];
  return out;
}

/** 从 pg 读保留大小写的列名；读不到就返回空（翻译退化成不加引号）。 */
export function readCamelColumns(db: DatabaseSync): string[] {
  try {
    const rows = db.prepare(
      `SELECT DISTINCT column_name AS name
         FROM information_schema.columns
        WHERE table_schema = current_schema() AND column_name <> lower(column_name)`,
    ).all() as Array<{ name?: unknown }>;
    return rows.map((r) => String(r.name)).filter(Boolean);
  } catch {
    return [];
  }
}

const COMPAT_DDL: readonly string[] = [
  `CREATE OR REPLACE VIEW sqlite_master AS
     SELECT c.relname AS name,
            c.relname AS tbl_name,
            'table'::text AS type,
            NULL::text AS sql,
            NULL::bigint AS rootpage
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'v', 'p')
     UNION ALL
     SELECT i.relname AS name,
            t.relname AS tbl_name,
            'index'::text AS type,
            pg_get_indexdef(i.oid) AS sql,
            NULL::bigint AS rootpage
       FROM pg_index x
       JOIN pg_class i ON i.oid = x.indexrelid
       JOIN pg_class t ON t.oid = x.indrelid
       JOIN pg_namespace n ON n.oid = t.relnamespace
      WHERE n.nspname = current_schema()`,
  `CREATE OR REPLACE FUNCTION json_valid(t text) RETURNS boolean LANGUAGE sql IMMUTABLE
     AS 'SELECT CASE WHEN t IS NULL THEN NULL ELSE (t IS JSON) END'`,
  `CREATE OR REPLACE FUNCTION json_array_length(t text) RETURNS integer LANGUAGE sql IMMUTABLE
     AS 'SELECT CASE WHEN t IS JSON AND jsonb_typeof(t::jsonb) = ''array'' THEN jsonb_array_length(t::jsonb) ELSE 0 END'`,
  `CREATE OR REPLACE FUNCTION json_extract(t text, p text) RETURNS text LANGUAGE sql IMMUTABLE
     AS 'SELECT CASE WHEN t IS JSON AND p LIKE ''$%'' THEN (t::jsonb #>> string_to_array(substr(p, 3), ''.'')) ELSE NULL END'`,
  `CREATE OR REPLACE FUNCTION json_set(t text, p text, v text) RETURNS text LANGUAGE sql IMMUTABLE
     AS 'SELECT CASE WHEN p LIKE ''$%'' THEN (jsonb_set(CASE WHEN t IS JSON AND jsonb_typeof(t::jsonb) = ''object'' THEN t::jsonb ELSE ''{}''::jsonb END, string_to_array(substr(p, 3), ''.''), to_jsonb(v)))::text ELSE t END'`,
];

/**
 * 在当前 schema 建兼容对象。返回失败清单（不抛：缺权限时让调用方打日志继续，
 * 具体 SQL 撞墙会再报更准确的错）。
 */
export function ensurePgCompat(db: DatabaseSync): string[] {
  const failed: string[] = [];
  for (const ddl of COMPAT_DDL) {
    try {
      db.exec(ddl);
    } catch (error) {
      failed.push(`${ddl.slice(0, 48)}… → ${String((error as { message?: unknown }).message ?? error)}`);
    }
  }
  return failed;
}
