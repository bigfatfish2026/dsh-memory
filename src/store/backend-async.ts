/**
 * 数据库后端的异步契约（2026-12-03，t-mx75dbfs-rrbh）。
 *
 * 与 `backend.ts` 的 `DatabaseBackend` 一一对应：方法名、参数、返回形状都不变，
 * 只把同步返回值全部换成 Promise。后端换成 Kysely 之后 `connect()` / 事务回调
 * 拿到的是 Kysely 实例（方言由实现自己决定），所以这里按 `DB` 泛型开一个口子，
 * 默认仍是 `sql/types.ts` 的 `StoreDb`。
 *
 * 这一步只放接口/类型，不改现有同步契约；新实现见 `kysely-sqlite.ts`。
 *
 * 2026-12-03（t-mx75skk3-2ijg）：队列适配器补 `AsyncLedgerOps`。`ledger.ts` 的
 * `LedgerOps` 是同步契约（select 直接返回行），Kysely 查询只能 await，
 * 异步后端不能冒充实同步，所以把 select/markRunning/reap/counts 全部 Promise 化。
 */
import type { Kysely, Transaction } from 'kysely';
import type { SqlValue } from './backend.js';
import type { Row, VectorHit } from './types.js';
import type { LedgerCounts, LedgerId, LedgerItem, LedgerRow } from '../ledger.js';
import type { TidyStmts } from '../entity-tidy.js';
import type { StoreDb } from './sql/types.js';

/** 异步事务句柄：与 `DatabaseBackend.transaction` 的回调参数同义。 */
export type AsyncTransaction<DB = StoreDb> = Kysely<DB> | Transaction<DB>;

/**
 * 异步版 `LedgerOps`：状态机语义不变，只把同步返回值换成 Promise。
 * `mapClaimed` 纯内存映射，保持同步。
 */
export interface AsyncLedgerOps {
  ready: () => Promise<boolean>;
  select: (q: { limit: number; exclude: unknown[]; now: number; kinds: string[]; channel: string }) => Promise<LedgerRow[]>;
  markRunning: (row: LedgerRow, opts: { now: number; owner: string; leaseMs: number }) => Promise<number | bigint>;
  mapClaimed: (row: LedgerRow, attempts: number) => LedgerItem;
  setDone: (id: LedgerId, opts: { now: number; message: string | null }) => Promise<unknown>;
  setBack: (id: LedgerId, opts: { message: string | null; attempts: number | null; nextTryAt: number; now: number }) => Promise<unknown>;
  setDead: (id: LedgerId, opts: { message: string | null; attempts: number | null; now: number }) => Promise<unknown>;
  setSkipped?: (id: LedgerId, opts: { message: string | null; now: number }) => Promise<unknown>;
  reap: (q: { now: number; channel: string; kinds: string[]; maxAttempts: number }) => Promise<number | bigint>;
  counts: (q: { channel: string; kinds: string[] }) => Promise<LedgerCounts>;
  backState?: string;
}

/** 底层原语：方法名与同步契约一致，返回值全部 Promise 化。 */
export interface BackendAsync<DB = StoreDb> {
  /** 后端种类：sqlite（默认）或 pg。 */
  readonly kind: 'sqlite' | 'pg';
  /** 人看懂的位置：库文件路径。 */
  readonly location: string;
  readonly dbPath: string;
  /** 给还没迁完的同步模块留的物理连接出口；新代码别用。 */
  readonly syncDb?: () => import('node:sqlite').DatabaseSync;

  /** 打开（或复用）Kysely 连接；PRAGMA 由实现负责。 */
  connect(): Promise<Kysely<DB>>;
  close(): Promise<void>;

  /** sqlite_master 探测；表不存在返回 false，不抛。 */
  tableExists(name: string): Promise<boolean>;
  /** 建表 SQL；没有返回 undefined。 */
  tableSql(name: string): Promise<string | undefined>;
  /** 表的列名；表不存在返回空数组。 */
  columnNames(table: string): Promise<string[]>;
  /** 低层 DDL / 动态 SQL 原语：只在迁移与自愈路径用。 */
  exec(sql: string): Promise<void>;

  /** 写事务：BEGIN IMMEDIATE / COMMIT / ROLLBACK。 */
  transaction<T>(fn: (trx: AsyncTransaction<DB>) => Promise<T>): Promise<T>;
  /** 只读事务（BEGIN / COMMIT，不拿写锁），与 db-fingerprint 的老口径一致。 */
  readTransaction<T>(fn: (db: Kysely<DB>) => Promise<T>): Promise<T>;

  /** PRAGMA wal_checkpoint(TRUNCATE)，忙就静默跳过。 */
  checkpoint(): Promise<void>;
  /** PRAGMA integrity_check 的首个结果。 */
  integrityCheck(): Promise<string>;
  /** 在线备份：写出一份一致快照。 */
  backupTo(dstPath: string): Promise<void>;

  readonly meta: MetaRepositoryAsync;
  readonly memories: MemoryRepositoryAsync;
  readonly links: LinkRepositoryAsync;
  readonly entities: EntityRepositoryAsync;
  readonly people: PersonRepositoryAsync;
  readonly queues: QueueRepositoryAsync;
  readonly tidy: TidyRepositoryAsync;
  readonly discards: DiscardRepositoryAsync;
  readonly vectors: VectorRepositoryAsync;

  /** 向量检索的统一入口；调用方不直接碰 vec0。 */
  vectorSearch(query: Float32Array | number[], k: number, opts?: { allow?: Iterable<string> | Set<string> | null }): Promise<VectorHit[]>;
}

/** meta 表与通用诊断查询。 */
export interface MetaRepositoryAsync {
  hasTable(): Promise<boolean>;
  get(key: string): Promise<Row | undefined>;
  value(key: string): Promise<unknown>;
  set(key: string, value: SqlValue): Promise<void>;
  rowCount(table: string): Promise<number>;
  memoryCount(): Promise<number>;
  maxRowSeq(): Promise<number>;
}

/** memories 表：行级读写与 rowSeq 记账。 */
export interface MemoryRepositoryAsync {
  columns(): Promise<string[]>;
  hasColumn(name: string): Promise<boolean>;
  loadAll(columns: string[]): Promise<Row[]>;
  upsert(row: Record<string, SqlValue>, columns: string[]): Promise<void>;
  allocRowSeq(): Promise<number>;
  rowSeqOf(id: string): Promise<number | null>;
  count(): Promise<number>;
  countActive(): Promise<number>;
  findById(id: string, columns: string[]): Promise<Row | undefined>;
  findByIds(ids: string[], columns: string[]): Promise<Row[]>;
  rowsByIds(ids: string[]): Promise<Row[]>;
  rowsBySource(source: string, columns: string[]): Promise<Row[]>;
  gateRows(): Promise<Array<{ id: string; text: string; entities: string | null; ts: string | null; status: string | null }>>;
  allIdText(): Promise<Array<{ id: string; text: string }>>;
  allIdTextStatus(): Promise<Array<{ id: string; text: string; status: string | null }>>;
  textById(id: string): Promise<string | null>;
  statusById(id: string): Promise<string | null>;
  setStatus(id: string, status: string, reason: string, updatedAt: string): Promise<number>;
  setStatusIf(id: string, expected: string, status: string, reason: string | null, updatedAt: string): Promise<number>;
  writeReview(record: { id: string; status?: unknown; reason?: unknown; updatedAt?: unknown; extra?: Record<string, unknown> | null }): Promise<void>;
  /** 召回命中批量记效用：useCount+1、lastUsedAt=now；返回改到的行数。 */
  bumpUse(ids: string[], lastUsedAt: string): Promise<number>;
  reviewObservation(id: string, input: {
    status: string; reason: string; validTo: string | null; updatedAt: string; extra: Record<string, unknown> | null;
  }): Promise<number>;
  rowsByTypeStatus(type: string, statuses: string[]): Promise<Row[]>;
  activeIdsOf(ids: string[]): Promise<string[]>;
  listFiltered(input: { status?: string | null; type?: string | null; limit?: number | null; columns: string[] }): Promise<Row[]>;
  countFiltered(input: { status?: string | null; type?: string | null }): Promise<number>;
  valueOf(id: string, column: string): Promise<unknown>;
}

/** 观察证据边（memory_link 里 origin='observe' 的那部分）。 */
export interface LinkRepositoryAsync {
  hasTable(): Promise<boolean>;
  targetActive(id: string): Promise<boolean>;
  evidenceOf(observationId: string): Promise<string[]>;
  insertEdge(input: {
    src: string; dst: string; rel: string; origin: string;
    attrKey?: string; ts?: string; createdTs?: number;
  }): Promise<number>;
  delete(observationId: string, evidenceId: string, rel: string): Promise<number>;
  move(observationId: string, from: string, to: string, rel: string): Promise<number>;
  deleteOf(observationId: string): Promise<number>;
  observationsOf(evidenceIds: string[], rel: string): Promise<string[]>;
  touching(ids: string[]): Promise<Array<{ src: string; dst: string; rel: string }>>;
  edgesOf(src: string, rel: string): Promise<Array<{ dst: string; origin: string }>>;
  deleteMatching(src: string, dst: string, rel: string, origin?: string): Promise<number>;
  evidenceRows(observationIds: string[]): Promise<Row[]>;
}

/** entities / memory_entity / entity_surface：挂载与实体行。 */
export interface EntityRepositoryAsync {
  findByNorm(norm: string): Promise<Row | undefined>;
  findByNorms(norms: string[]): Promise<Row[]>;
  findById(id: number): Promise<Row | undefined>;
  idByNorm(norm: string): Promise<number | null>;
  etypeByNorm(norm: string): Promise<string>;
  normById(id: number): Promise<string>;
  upsert(input: { norm: string; display: string; etype: string; now: number; attrs?: Record<string, unknown> }): Promise<number>;
  touch(id: number, at: number): Promise<void>;
  setStatus(id: number, status: string, at: number): Promise<number>;
  bumpMemCount(id: number, delta?: number): Promise<number>;
  mountKeysOfMemory(memoryId: string): Promise<string[]>;
  memoryIdsOfEntity(entityId: number): Promise<string[]>;
  mountCount(entityId: number): Promise<number>;
  hasOriginColumn(): Promise<boolean>;
  insertMount(input: { memoryId: string; entityId: number; role: string; ts: string; attrs: Record<string, unknown>; origin: string }): Promise<boolean>;
  mountEntityIds(memoryId: string, origin?: string | null): Promise<number[]>;
  deleteMounts(memoryId: string, origin?: string | null): Promise<number>;

  activeMemoryCount(): Promise<number>;
  df(entityId: number): Promise<number>;
  normDisplayOf(entityId: number): Promise<{ norm: string; display: string } | undefined>;

  surfaceVersion(): Promise<string>;
  surfaceRows(): Promise<Row[]>;
  touchSurface(surface: string, stamp: string): Promise<void>;
  insertSurface(input: { surface: string; norm: string; entityId: number; stamp: string; seedCount?: number }): Promise<number>;
  bumpSurfaceCount(entityId: number, delta?: number): Promise<number>;

  entityIssue(input: { memoryId: string; norm?: string; raw?: string; reason?: string; detail?: string; now?: number }): Promise<void>;
  coarseWords(): Promise<Row[]>;
  linkCandidates(memoryId: string, limit: number): Promise<Row[]>;
}

/** person_names / person_identifiers / person_plays / person_relations / person_affect。 */
export interface PersonRepositoryAsync {
  indexVersion(): Promise<string | null>;
  mergePairs(): Promise<Array<{ src: number; dst: number }>>;
  entityStatus(id: number): Promise<string | null>;
  entityBrief(id: number): Promise<Row | undefined>;
  nameRows(): Promise<Row[]>;
  identifierRows(): Promise<Row[]>;
  playRows(): Promise<Row[]>;
  surfaceRowsWithStatus(): Promise<Row[]>;
  memoryIdsOfEntities(ids: number[]): Promise<string[]>;
  memCounts(ids: number[]): Promise<Map<number, number>>;
  recordName(input: {
    entityId: number | null; scope: string; norm: string; display: string; kind: string; evidence?: string; confidence?: number;
  }): Promise<'inserted' | 'exists' | 'skipped'>;
  pendingNameRows(): Promise<Row[]>;
  resolveName(id: number, entityId: number, confidence: number, evidence: string, lastSeen: string, display: string, scope: string): Promise<number>;
  nameStats(): Promise<{ pending: number; low: number; conflict: number; multi: number; merged: number }>;
  pendingLowRows(limit: number): Promise<Row[]>;
  scopeConflictRows(): Promise<Row[]>;
  multiGlobalRows(): Promise<Row[]>;
  mergedNameRows(): Promise<Row[]>;
  metrics(): Promise<{ ambiguous: number; needsConfirm: number; personIssue: number; resolved: number; pendingNames: number; persons: number }>;
  liveRelations(entityId: number, limit: number): Promise<Row[]>;
  playRoleVersion(): Promise<string>;
  playRoleNorms(): Promise<string[]>;
  relationPlayNorms(): Promise<string[]>;
  identifierExists(entityId: number): Promise<boolean>;
  findLiveRelation(input: { src: number; dst: number | null; dstLabel: string; kind: string; scope: string }): Promise<Row | undefined>;
  relationKind(kind: string): Promise<Row | undefined>;
  insertRelation(input: {
    src: number; dst: number | null; dstLabel: string; kind: string; direction: string; scope: string;
    evidence: string[]; confidence: number; validFrom: string; source: string; status: string; now: string;
  }): Promise<number>;
  supersedeRelation(id: number, validTo: string, now: string): Promise<number>;
  relationEdges(entityId?: number | null): Promise<Row[]>;
  activePersons(): Promise<Array<{ id: number; norm: string }>>;
  nameRowsOf(entityIds: number[]): Promise<Row[]>;
  playRoleNormsOf(entityIds: number[]): Promise<Row[]>;
  identifierRowsOf(entityIds: number[]): Promise<Row[]>;
  relationCountByKind(): Promise<Map<string, number>>;
  identifierCountByKind(): Promise<Map<string, number>>;
  entityRowsLike(etype: string, status: string, limit?: number): Promise<Row[]>;
  nameDisplaysOf(entityId: number): Promise<string[]>;
  surfacesOfEntity(entityId: number, limit?: number): Promise<string[]>;
  relationRowsTouching(entityIds: number[]): Promise<Row[]>;
  playCamps(): Promise<Row[]>;
  playActorsOfRole(roleNorm: string): Promise<Row[]>;
  entityTypeStatus(id: number): Promise<{ etype: string; status: string } | undefined>;
  deleteDerivedRelations(kind: string, source: string): Promise<number>;
  countDerivedRelations(kind: string, source: string, liveOnly: boolean): Promise<number>;
  entityIdsByNameNorm(norm: string): Promise<number[]>;
  identifierByNamespaceKey(namespace: string, key: string): Promise<Row | undefined>;
  hasActiveRelation(src: number, kind: string): Promise<boolean>;
  candidateCount(personId: number, fishId: number, surfaces: string[]): Promise<number>;
  candidateMemories(personId: number, fishId: number, surfaces: string[], cap: number): Promise<Row[]>;
  upsertAffect(input: {
    srcEntityId: number; dstEntityId: number; valence: number; intensity: number; confidence: string;
    basis: string; evidence: unknown[]; algoVersion: string; updatedAt: string;
  }): Promise<void>;
  readAffect(personId: number, fishId: number, algoVersion: string): Promise<Row | undefined>;
  staleAttitudeEdges(fishId: number): Promise<Row[]>;
  affectTableExists(): Promise<boolean>;
  affectRows(dstEntityId: number, algoVersion: string): Promise<Row[]>;
  deleteAffect(srcEntityId: number, dstEntityId: number, algoVersion: string): Promise<number>;
  affectCount(dstEntityId: number, algoVersion: string): Promise<number>;
}

/** observe_task / curate_queue / curate_run / pending_ops / ingest_files。 */
export interface QueueRepositoryAsync {
  hasObserveTaskTable(): Promise<boolean>;
  observeTaskPending(now: number, limit: number): Promise<Row[]>;
  observeTaskVersion(entityKey: string): Promise<number>;
  enqueueObserveTask(input: { entityKey: string; entityId: string; reason: string; now: number }): Promise<{ version: number; created: boolean }>;
  markObserveSkipped(entityKey: string, version: number, now: number, message: string): Promise<number>;
  leaseObserveTask(input: { entityKey: string; version: number; owner: string; leaseUntil: number; now: number }): Promise<number>;
  completeObserveTask(entityKey: string, version: number, now: number, owner?: string | null): Promise<number>;
  failObserveTask(entityKey: string, version: number, now: number, message: string, owner?: string | null): Promise<number>;

  ingestFile(path: string): Promise<Row | null>;
  ingestFileLastAcked(path: string): Promise<number>;
  ingestFileCount(): Promise<number>;

  pendingOp(id: string | number): Promise<Row | undefined>;
  pendingOpStatusAttempts(id: string | number): Promise<{ status: string; attempts: number } | undefined>;
  pendingOpLastError(id: string | number): Promise<string>;
  pendingOpByKindKey(kind: string, dedupeKey: string): Promise<Row | undefined>;
  updatePendingOp(id: string | number, input: {
    status?: string; attempts?: number; lastError?: string | null; nextTryAt?: number; updatedTs: number;
  }): Promise<number>;
  updatePendingOpByKindKey(kind: string, dedupeKey: string, input: {
    attempts: number; nextTryAt: number; lastError: string | null; updatedTs: number;
  }): Promise<number>;
  enqueueMergeOp(input: { dedupeKey: string; payload: string; nextTryAt: number; createdTs: number; updatedTs: number }): Promise<void>;

  startCurateRun(input: { runId: string; channel: string; stage: string; owner: string; leaseExpires: number; now: number }): Promise<void>;
  finishCurateRun(input: { runId: string; state: string; cursor: string; budget: string; now: number; stopReason: string }): Promise<void>;
  reapCurateRuns(now: number, state: string): Promise<number>;
  insertCompactRun(input: { runId: string; budget: string; owner: string; now: number }): Promise<void>;
  latestCompactBudget(): Promise<Row | undefined>;
  upsertIngestFile(input: {
    path: string; mtime: number; size: number; lastAcked: number; status: string; attempts: number;
    lastError: string | null; updatedTs: number; mode: 'insert' | 'ack' | 'fail';
  }): Promise<void>;
  insertIngestFileIfMissing(input: { path: string; mtime: number; size: number; lastAcked: number; updatedTs: number }): Promise<void>;
  updateIngestPending(path: string, lastAcked: number, updatedTs: number): Promise<number>;
  insertPendingOp(input: { kind: string; dedupeKey: string; payload: string; nextTryAt: number; now: number; channel?: string | null }): Promise<void>;
  revivePendingOp(kind: string, dedupeKey: string, nextTryAt: number, now: number): Promise<void>;
  duePendingOps(input: { now: number; kind?: string | null; exclude?: unknown[]; limit: number | null }): Promise<Row[]>;
  markRunningOp(id: string | number, now: number): Promise<number>;

  hasCurateTables(): Promise<boolean>;
  curateOps(input: { channel: string; kind: string; leaseMs: number }): Promise<AsyncLedgerOps>;
  curateQueueRow(channel: string, kind: string, dedupeKey: string): Promise<{ id: number; state: string } | undefined>;
  enqueueCurate(input: {
    channel: string; kind: string; dedupeKey: string; payload: string; priority: number; now: number;
  }): Promise<number>;

  hasIngestTables(): Promise<boolean>;
  ensureChannelColumn(): Promise<boolean>;
  updateChannel(kind: string, channel: string): Promise<number>;
  ensurePendingKinds(wanted: string[]): Promise<boolean>;
  pendingOpsOps(input: {
    channel?: string; kinds?: string[]; leaseMs?: number; ensure?: (() => boolean) | null;
  }): Promise<AsyncLedgerOps>;
}

/** entity_tidy 的批量语句与读数（维护路径专用）。 */
export interface TidyRepositoryAsync {
  hasPersonTables(): Promise<boolean>;
  bumpSurfaceEpoch(): Promise<void>;
  surfaceRowsFull(): Promise<Row[]>;
  personDomainRows(): Promise<{ names: Row[]; plays: Row[]; identifiers: Row[] }>;
  personDomainOfEntity(id: number): Promise<{ scopes: string[]; camps: string[]; keys: string[] } | null>;
  activeEntityRows(): Promise<Row[]>;
  applyStatements(hasOrigin: boolean): Promise<{ stmts: TidyStmts | null; error: string }>;
  mergePairsAll(): Promise<Array<{ src: number; dst: number }>>;
  entityMergeRows(): Promise<Array<{ src_entity: number; dst_entity: number }>>;
  recalcMemCount(id: number): Promise<void>;
  mergeRowById(id?: number | null): Promise<Row | undefined>;
  newerMerge(id: number, src: number, dst: number): Promise<{ id: number } | undefined>;
  mergeRowsByRun(runId: string): Promise<Array<{ id: number }>>;
  setEntityStatus(id: number, status: string, lastSeen: string): Promise<void>;
  markMergeUndone(id: number, at: string): Promise<number>;
}

/** discards 表：被写入闸/复核丢掉的那条留证。 */
export interface DiscardRepositoryAsync {
  insert(input: { text: string; sourceFile: string; verdict: string; reason: string }): Promise<void>;
  record(input: { hash: string; text: string; matchedId: string | null; verdict: string | null; reason: string | null; sourceFile: string | null }): Promise<number>;
  count(): Promise<number>;
}

/** vec_items / vec_map（sqlite-vec）：只在这里出现 vec0 的 SQL。 */
export interface VectorRepositoryAsync {
  readonly dim: number;
  readonly rows: number;
  insert(id: string, vec: Float32Array): Promise<number>;
  replace(id: string, vec: Float32Array): Promise<number>;
  remove(ids: string[] | null | undefined): Promise<number>;
  search(query: Float32Array | number[], k: number, opts?: { allow?: Iterable<string> | Set<string> | null }): Promise<VectorHit[]>;
  viewAll(): Promise<Map<string, Float32Array>>;
  gaps(): Promise<{ orphans: number; missing: number }>;
  memoryRowsWithVectors(columns: string[]): Promise<Row[]>;
  memoryRowsWithoutVectors(columns: string[]): Promise<Row[]>;
  orphanVectors(): Promise<Row[]>;
  checkpoint(): Promise<void>;
  backupTo(dstPath: string): Promise<void>;
  close(): Promise<void>;
}
