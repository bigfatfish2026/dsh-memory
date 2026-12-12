/**
 * memory 域仓储出口（2026-12-12，repository 层重构第二步）。
 *
 * 调用方只认这里：契约在 src/store/backend(-async).ts，SQL 在 sql.ts，
 * 同步/异步实现各两个工厂，后端装配时各取一份。
 */
export * from './sql.js';
export * from './sync.js';
export * from './async.js';
export * from './dialect.js';
export * from './kysely-port.js';
