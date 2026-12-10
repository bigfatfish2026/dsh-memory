/**
 * PRAGMA → pg 查询映射（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * scripts/ 里 PRAGMA 共 102 个命中行，实际分五类用法：
 *   exec('PRAGMA busy_timeout = N')        连接调优，pg 无 → 跳过
 *   exec('PRAGMA journal_mode = WAL')      同上
 *   exec('PRAGMA wal_checkpoint(…)')       同上（prepare/get 形式返回空结果）
 *   prepare('PRAGMA table_info(t)')        列 introspection → information_schema
 *   prepare('PRAGMA index_list(t)')        索引 introspection → pg_index + pg_class
 *   prepare('PRAGMA index_info(name)')     索引列 → pg_attribute
 *   prepare('PRAGMA integrity_check')      pg 无页级校验 → 常量 'ok'
 *
 * 返回 null 表示「不是 PRAGMA，交给通用翻译」；skip 表示吞掉（exec 不报错）。
 */
export interface PragmaMapping {
  /** 改写后的 SQL；skip=true 时为空。 */
  sql: string;
  /** exec 里直接跳过。 */
  skip: boolean;
}

function ident(text: string): string {
  return `'${String(text).replace(/'/g, "''")}'`;
}

/** 解析 `PRAGMA [schema.]name` / `PRAGMA name(args)` / `PRAGMA name = value`。 */
export function pragmaToSql(raw: string): PragmaMapping | null {
  const sql = String(raw).trim();
  const m = /^PRAGMA\s+(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)?([A-Za-z_][A-Za-z0-9_]*)\s*(?:\(([^)]*)\)|=\s*(.+))?$/i.exec(sql);
  if (!m) return null;
  const name = m[1].toLowerCase();
  const arg = (m[2] ?? '').trim().replace(/^["'`]|["'`]$/g, '');
  const value = (m[3] ?? '').trim();

  switch (name) {
    case 'table_info':
    case 'table_xinfo':
      if (!arg) return { sql: 'SELECT NULL AS name LIMIT 0', skip: false };
      return {
        sql: `SELECT c.column_name AS name, c.data_type AS type,
                     CASE WHEN c.is_nullable = 'NO' THEN 1 ELSE 0 END AS "notnull",
                     NULL::text AS dflt_value,
                     CASE WHEN EXISTS (
                       SELECT 1 FROM pg_index i
                       JOIN pg_class t ON t.oid = i.indrelid
                       JOIN pg_namespace n ON n.oid = t.relnamespace
                       JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey::int2[])
                       WHERE n.nspname = current_schema() AND t.relname = c.table_name
                         AND i.indisprimary AND a.attname = c.column_name
                     ) THEN 1 ELSE 0 END AS pk
              FROM information_schema.columns c
              WHERE c.table_schema = current_schema() AND c.table_name = ${ident(arg)}
              ORDER BY c.ordinal_position`,
        skip: false,
      };
    case 'index_list':
      if (!arg) return { sql: 'SELECT NULL AS name LIMIT 0', skip: false };
      return {
        sql: `SELECT i.relname AS name,
                     CASE WHEN x.indisunique THEN 1 ELSE 0 END AS "unique",
                     CASE WHEN x.indisprimary THEN 'pk' ELSE 'c' END AS origin,
                     0 AS partial
                FROM pg_index x
                JOIN pg_class i ON i.oid = x.indexrelid
                JOIN pg_class t ON t.oid = x.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
               WHERE n.nspname = current_schema() AND t.relname = ${ident(arg)}
               ORDER BY i.relname`,
        skip: false,
      };
    case 'index_info':
    case 'index_xinfo':
      if (!arg) return { sql: 'SELECT NULL AS name LIMIT 0', skip: false };
      return {
        sql: `SELECT a.attname AS name
                FROM pg_index x
                JOIN pg_class i ON i.oid = x.indexrelid
                JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = ANY (x.indkey::int2[])
               WHERE i.relname = ${ident(arg)}
               ORDER BY array_position(x.indkey::int2[], a.attnum)`,
        skip: false,
      };
    case 'integrity_check':
    case 'quick_check':
      return { sql: "SELECT 'ok' AS integrity_check", skip: false };
    case 'journal_mode':
      if (value) return { sql: '', skip: true };
      return { sql: "SELECT 'wal' AS journal_mode", skip: false };
    case 'wal_checkpoint':
      return { sql: 'SELECT 0 AS busy, 0 AS log, 0 AS checkpointed', skip: false };
    case 'foreign_keys':
      return { sql: 'SELECT 0 AS foreign_keys', skip: false };
    case 'busy_timeout':
    case 'query_only':
    case 'synchronous':
    case 'cache_size':
    case 'temp_store':
    case 'mmap_size':
    case 'page_size':
    case 'user_version':
    case 'locking_mode':
    case 'read_uncommitted':
    case 'recursive_triggers':
    case 'auto_vacuum':
    case 'optimize':
    case 'analysis_limit':
      return { sql: '', skip: true };
    default:
      // 不认识的 PRAGMA：pg 会报错，显式跳过更安全（批 1 再按需补）。
      return { sql: '', skip: true };
  }
}
