/**
 * 数据库后端契约（2026-12-02，t-mx5l0t0n-o5si）。
 *
 * 目标：把 node:sqlite 的同步访问收成「底层原语 + 按表/聚合的仓储方法」两层，
 * 业务模块只认仓储，不自己写 SQL。将来换库时按这份契约再实现一个后端即可。
 *
 * 同步语义是硬约束：所有读写方法同步返回，不许把 Promise 带进现有调用链。
 * 唯一保留的异步面是 `backupTo`——它本来就由 sleep 备份链路 await，属于既有边界，
 * 不是这次引入的异步。
 *
 * 粒度口径：
 *   - 原语：连接、表探测、事务、PRAGMA、checkpoint、备份；
 *   - 仓储：一张表或一组强相关表（memories / entities / vectors / queue / ledger …），
 *     方法按业务动作命名（load/upsert/claim/finish），不是给每条 SQL 包一层转发。
 */
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import type { Row, VectorHit } from './types.js';

/** 写库参数只认 node:sqlite 的标量/二进制。 */
export type SqlValue = SQLInputValue;

/** 底层原语：所有业务模块共享同一条连接与同一套事务边界。 */
export interface DatabaseBackend {
  readonly kind: 'sqlite';
  /** 人看懂的位置：库文件路径。 */
  readonly location: string;
  readonly dbPath: string;

  /** 打开（或复用）连接；PRAGMA 由实现负责，调用方不再自己 exec。 */
  connect(): DatabaseSync;
  close(): void;

  /** sqlite_master 探测；表不存在返回 false，不抛。 */
  tableExists(name: string): boolean;
  /** 建表 SQL；没有返回 undefined。 */
  tableSql(name: string): string | undefined;
  /** 表的列名；表不存在返回空数组。 */
  columnNames(table: string): string[];

  /** 写事务：BEGIN IMMEDIATE / COMMIT / ROLLBACK。fn 拿到的连接就是本后端连接。 */
  transaction<T>(fn: (db: DatabaseSync) => T): T;
  /** 只读事务（BEGIN / COMMIT，不拿写锁），与 db-fingerprint 的老口径一致。 */
  readTransaction<T>(fn: () => T): T;

  /** PRAGMA wal_checkpoint(TRUNCATE)，忙就静默跳过。 */
  checkpoint(): void;
  /** PRAGMA integrity_check 的首个结果。 */
  integrityCheck(): string;
  /** SQLite 在线备份：写出一份一致快照。既有异步边界，不进入写路径。 */
  backupTo(dstPath: string): Promise<void>;

  readonly meta: MetaRepository;
  readonly memories: MemoryRepository;
  readonly links: LinkRepository;
  readonly entities: EntityRepository;
  readonly discards: DiscardRepository;
  readonly vectors: VectorRepository;

  /** 向量检索的统一入口；调用方不直接碰 vec0。 */
  vectorSearch(query: Float32Array | number[], k: number, opts?: { allow?: Iterable<string> | Set<string> | null }): VectorHit[];
}

/** meta 表与通用诊断查询（表存在性、列、计数、epoch）。 */
export interface MetaRepository {
  hasTable(): boolean;
  get(key: string): Row | undefined;
  value(key: string): unknown;
  set(key: string, value: SqlValue): void;
  /** 任意表的行数（诊断用，表名来自代码常量）。 */
  rowCount(table: string): number;
  memoryCount(): number;
  maxRowSeq(): number;
}

/** memories 表：行级读写与 rowSeq 记账。业务判断仍留在 records/rows。 */
export interface MemoryRepository {
  columns(): string[];
  hasColumn(name: string): boolean;
  loadAll(columns: string[]): Row[];
  upsert(row: Record<string, SqlValue>, columns: string[]): void;
  allocRowSeq(): number;
  rowSeqOf(id: string): number | null;
  count(): number;
  countActive(): number;
  findById(id: string, columns: string[]): Row | undefined;
  findByIds(ids: string[], columns: string[]): Row[];
  /** SELECT * 的整行（复核路径要 rowToRecord 摊平 extra）。 */
  rowsByIds(ids: string[]): Row[];
  /** 按 memories.source 取一组（拆分组视图）。 */
  rowsBySource(source: string, columns: string[]): Row[];
  /** 写入闸召回：只取判重需要的列。 */
  gateRows(): Array<{ id: string; text: string; entities: string | null; ts: string | null; status: string | null }>;
  textById(id: string): string | null;
  statusById(id: string): string | null;
  setStatus(id: string, status: string, reason: string, updatedAt: string): number;
  /** CAS：只有当前 status 等于 expected 才改。 */
  setStatusIf(id: string, expected: string, status: string, reason: string | null, updatedAt: string): number;
  /** 复核只动四列：status / reason / updatedAt / extra。 */
  writeReview(record: { id: string; status?: unknown; reason?: unknown; updatedAt?: unknown; extra?: Record<string, unknown> | null }): void;
  /** 按 id 读单列（正文/状态/来源），供诊断与门面用。 */
  valueOf(id: string, column: string): unknown;
}

/** 观察证据边（memory_link 里 origin='observe' 的那部分）。 */
export interface LinkRepository {
  hasTable(): boolean;
  targetActive(id: string): boolean;
  evidenceOf(observationId: string): string[];
  /** 写一条边；唯一键冲突时忽略，返回真正插入的行数。 */
  insertEdge(input: {
    src: string; dst: string; rel: string; origin: string;
    attrKey?: string; ts?: string; createdTs?: number;
  }): number;
  delete(observationId: string, evidenceId: string, rel: string): number;
  move(observationId: string, from: string, to: string, rel: string): number;
  deleteOf(observationId: string): number;
  /** 引用某批证据的观察 id（derived_from 反向）。 */
  observationsOf(evidenceIds: string[], rel: string): string[];
  /** 和这批 id 有关的全部边（来源根要把血缘一起看到）。 */
  touching(ids: string[]): Array<{ src: string; dst: string; rel: string }>;
  /** 某个 src 的某一类边（取代边优先级判定用）。 */
  edgesOf(src: string, rel: string): Array<{ dst: string; origin: string }>;
  /** 删边：origin 为空表示不限来源。 */
  deleteMatching(src: string, dst: string, rel: string, origin?: string): number;
  /** 某个观察引用了哪些证据（逐条查，给批量复核用）。 */
  evidenceRows(observationIds: string[]): Row[];
}

/** entities / memory_entity / entity_surface：挂载与实体行。 */
export interface EntityRepository {
  findByNorm(norm: string): Row | undefined;
  findByNorms(norms: string[]): Row[];
  findById(id: number): Row | undefined;
  idByNorm(norm: string): number | null;
  etypeByNorm(norm: string): string;
  normById(id: number): string;
  upsert(input: { norm: string; display: string; etype: string; now: number; attrs?: Record<string, unknown> }): number;
  touch(id: number, at: number): void;
  setStatus(id: number, status: string, at: number): number;
  bumpMemCount(id: number, delta?: number): number;
  /** memory_entity ⋈ entities：这条记忆挂着的实体键。 */
  mountKeysOfMemory(memoryId: string): string[];
  /** memory_entity：某实体的挂载记忆 id。 */
  memoryIdsOfEntity(entityId: number): string[];
  mountCount(entityId: number): number;
  /** memory_entity 有没有 origin 列（老库可能还没跑 apply-curate-schema）。 */
  hasOriginColumn(): boolean;
  /** 落一条 memory_entity（幂等，去重口径 memory_id+entity_id）；返回是否真插了一行。 */
  insertMount(input: { memoryId: string; entityId: number; role: string; ts: string; attrs: Record<string, unknown>; origin: string }): boolean;
  /** 这条记忆挂着的 entity_id（可按 origin 过滤）。 */
  mountEntityIds(memoryId: string, origin?: string | null): number[];
  /** 删挂载；origin 为空表示按 memory_id 全删。返回删掉的行数。 */
  deleteMounts(memoryId: string, origin?: string | null): number;

  activeMemoryCount(): number;
  df(entityId: number): number;
  normDisplayOf(entityId: number): { norm: string; display: string } | undefined;

  /** entity_surface 缓存版本：schema 版本 + surface epoch。 */
  surfaceVersion(): string;
  surfaceRows(): Row[];
  touchSurface(surface: string, stamp: string): void;
  insertSurface(input: { surface: string; norm: string; entityId: number; stamp: string; seedCount?: number }): number;
  bumpSurfaceCount(entityId: number, delta?: number): number;

  entityIssue(input: { memoryId: string; norm?: string; raw?: string; reason?: string; detail?: string; now?: number }): void;
  /** 粗实体词典：active 实体 + memory_entity df，按 df/id 排序。 */
  coarseWords(): Row[];
}

/** discards 表：被写入闸/复核丢掉的那条留证。 */
export interface DiscardRepository {
  insert(input: { text: string; sourceFile: string; verdict: string; reason: string }): void;
  count(): number;
}

/** vec_items / vec_map（sqlite-vec）：只在这里出现 vec0 的 SQL。 */
export interface VectorRepository {
  readonly dim: number;
  readonly rows: number;
  insert(id: string, vec: Float32Array): number;
  replace(id: string, vec: Float32Array): number;
  remove(ids: string[] | null | undefined): number;
  search(query: Float32Array | number[], k: number, opts?: { allow?: Iterable<string> | Set<string> | null }): VectorHit[];
  viewAll(): Map<string, Float32Array>;
  /** 正文与向量对不上的地方：孤儿向量 / 缺向量的记忆（只报不删）。 */
  gaps(): { orphans: number; missing: number };
  checkpoint(): void;
  backupTo(dstPath: string): Promise<void>;
  close(): void;
}
