/**
 * scripts/ 的统一数据库层出口（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 调用点只认两个入口：
 *   openDb(p?, opts?)   —— 与旧签名一致，后端自动选
 *   Db / DbStatement    —— 类型
 * 方言翻译与兼容对象都是内部件，脚本不直接引用。
 */
export type * from './types.js';
export { openDb, pgOptionsOf, resolveBackendKind, resolveSqlitePath, locationOf } from './factory.js';
export { openSqliteDb } from './sqlite-adapter.js';
export { openPgDb } from './pg-adapter.js';
export { translateSql } from './sql-translate.js';
export { pragmaToSql } from './pragma.js';
