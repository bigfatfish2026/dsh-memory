/**
 * scripts/ 用的统一数据库句柄（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 形状与 node:sqlite 的 DatabaseSync 对齐：prepare/exec/close 一个不少，
 * 另加 transaction() 供新代码用。43 个脚本按这个形状写调用点，后端是 sqlite
 * 还是 pg 由 factory 选，调用点一行不改。
 *
 * 与 DatabaseSync 的两处差异：
 *   - isTransaction 一定存在（sqlite 恒 false；pg 同步壳按 BEGIN/COMMIT 计数）；
 *   - statement 一定带 iterate()（pg 侧用 all() 兜底，不流式）。
 */
export type DbKind = 'sqlite' | 'pg';

export type DbRow = Record<string, unknown>;

export interface DbRunResult {
  changes: number;
  lastInsertRowid: number | bigint;
}

export interface DbStatement {
  get(...params: unknown[]): DbRow | undefined;
  all(...params: unknown[]): DbRow[];
  run(...params: unknown[]): DbRunResult;
  iterate(...params: unknown[]): IterableIterator<DbRow>;
}

export interface Db {
  readonly kind: DbKind;
  /** sqlite 有原生 isOpen；pg 同步壳没有，按 close() 记。 */
  readonly isOpen: boolean;
  readonly isTransaction: boolean;
  prepare(sql: string): DbStatement;
  exec(sql: string): void;
  close(): void;
  /**
   * sqlite 专用：加载扩展（vec0）。pg 侧是空实现（向量在库里，不需要扩展）。
   * 只有副本类脚本（replay-candidate-k / memory-recall-coverage）会调；用前判空。
   */
  loadExtension?(file: string): void;
  /** 自己开一笔写事务；fn 抛错整笔回滚。已在事务里时走 SAVEPOINT。 */
  transaction<T>(fn: (db: Db) => T): T;
}

export interface PgConnectOptions {
  host?: string;
  port?: number;
  database?: string;
  user?: string;
  schema?: string;
  passwordFile?: string;
  timeoutMs?: number;
}

/** openDb(p, opts) 的选项；与 2026-12-02 之前兼容（readOnly / allowExtension / timeout）。 */
export interface OpenDbOptions {
  readOnly?: boolean;
  allowExtension?: boolean;
  /** sqlite 专用：busy_timeout。pg 侧忽略。 */
  timeout?: number;
  /** 显式后端；缺省读 DSH_MEMORY_BACKEND，再缺省 auto（探测 pg，失败回退 sqlite）。 */
  backend?: DbKind | string;
  /** pg 连接参数；缺省复用 DEFAULT_PG_MIRROR。 */
  pg?: PgConnectOptions;
  /** auto 探测失败时是否静默回退 sqlite；缺省 true。 */
  fallback?: boolean;
}
