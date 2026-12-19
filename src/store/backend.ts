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
import type { LedgerOps } from '../ledger.js';
import type { TidyStmts } from '../entity-tidy.js';

/** 写库参数只认 node:sqlite 的标量/二进制。 */
export type SqlValue = SQLInputValue;

/** 底层原语：所有业务模块共享同一条连接与同一套事务边界。 */
export interface DatabaseBackend {
  /** 后端种类：sqlite（默认）或 pg（worker 同步桥）。 */
  readonly kind: 'sqlite' | 'pg';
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
  /** 低层 DDL / 动态 SQL 原语：只在迁移与自愈路径用。 */
  exec(sql: string): void;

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
  readonly people: PersonRepository;
  readonly queues: QueueRepository;
  readonly tidy: TidyRepository;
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
  /** 字面 hash 召回：全部 id + 正文。 */
  allIdText(): Array<{ id: string; text: string }>;
  /** 判重扫描：id/text/status 全表。 */
  allIdTextStatus(): Array<{ id: string; text: string; status: string | null }>;
  textById(id: string): string | null;
  statusById(id: string): string | null;
  setStatus(id: string, status: string, reason: string, updatedAt: string): number;
  /** CAS：只有当前 status 等于 expected 才改。 */
  setStatusIf(id: string, expected: string, status: string, reason: string | null, updatedAt: string): number;
  /** 复核只动四列：status / reason / updatedAt / extra。 */
  writeReview(record: { id: string; status?: unknown; reason?: unknown; updatedAt?: unknown; extra?: Record<string, unknown> | null }): void;
  /** 召回命中批量记效用：useCount+1、lastUsedAt=now；返回改到的行数。 */
  bumpUse(ids: string[], lastUsedAt: string): number;
  /** 观察复核收尾：CAS pending_review，写 status/reason/validTo/updatedAt/extra。 */
  reviewObservation(id: string, input: {
    status: string; reason: string; validTo: string | null; updatedAt: string; extra: Record<string, unknown> | null;
  }): number;
  /** 按类型 + 状态取整行（观察复核扫描）。 */
  rowsByTypeStatus(type: string, statuses: string[]): Row[];
  /** 一批 id 里仍然 active 的（来源根活性判定）。 */
  activeIdsOf(ids: string[]): string[];
  /** 只读阅读器的过滤列表 / 计数（status/type 可空）。 */
  listFiltered(input: { status?: string | null; type?: string | null; limit?: number | null; columns: string[] }): Row[];
  countFiltered(input: { status?: string | null; type?: string | null }): number;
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
  /** 与某条记忆共挂实体的候选记忆（按共享实体数排序）。 */
  linkCandidates(memoryId: string, limit: number): Row[];
}

/** person_names / person_identifiers / person_plays / person_relations / person_affect。 */
export interface PersonRepository {
  /** 人物索引版本串；三表没建返回 null。 */
  indexVersion(): string | null;
  mergePairs(): Array<{ src: number; dst: number }>;
  entityStatus(id: number): string | null;
  entityBrief(id: number): Row | undefined;
  nameRows(): Row[];
  identifierRows(): Row[];
  playRows(): Row[];
  surfaceRowsWithStatus(): Row[];
  memoryIdsOfEntities(ids: number[]): string[];
  memCounts(ids: number[]): Map<number, number>;
  recordName(input: {
    entityId: number | null; scope: string; norm: string; display: string; kind: string; evidence?: string; confidence?: number;
  }): 'inserted' | 'exists' | 'skipped';
  /** person-maintain：待审名字行。 */
  pendingNameRows(): Row[];
  /** 把一条待审名字改指实体（含证据/置信度/最后出现时间）。 */
  resolveName(id: number, entityId: number, confidence: number, evidence: string, lastSeen: string, display: string, scope: string): number;
  /** 待审 / 低置信 / 冲突 / 一人多名 / 已合并 五类计数。 */
  nameStats(): { pending: number; low: number; conflict: number; multi: number; merged: number };
  /** 扫待审清单的四类明细。 */
  pendingLowRows(limit: number): Row[];
  scopeConflictRows(): Row[];
  multiGlobalRows(): Row[];
  mergedNameRows(): Row[];
  /** 人物周指标（只读，缺表项按 0）。 */
  metrics(): { ambiguous: number; needsConfirm: number; personIssue: number; resolved: number; pendingNames: number; persons: number };
  /** person-relation：某实体的活关系边（按 created_at 排序）。 */
  liveRelations(entityId: number, limit: number): Row[];
  /** 角色名集合的两处来源版本：person_plays 与 kind='plays' 边。 */
  playRoleVersion(): string;
  playRoleNorms(): string[];
  relationPlayNorms(): string[];
  identifierExists(entityId: number): boolean;
  /** 同键同内容的活动关系行（写入幂等判定用）。 */
  findLiveRelation(input: { src: number; dst: number | null; dstLabel: string; kind: string; scope: string }): Row | undefined;
  /** person-relation：关系种类定义。 */
  relationKind(kind: string): Row | undefined;
  /** person-relation：写一条关系；返回新行 id。 */
  insertRelation(input: {
    src: number; dst: number | null; dstLabel: string; kind: string; direction: string; scope: string;
    evidence: string[]; confidence: number; validFrom: string; source: string; status: string; now: string;
  }): number;
  /** person-relation：把一条关系标 superseded。 */
  supersedeRelation(id: number, validTo: string, now: string): number;
  /** person-relation：活关系图（全部/某实体附近）。 */
  relationEdges(entityId?: number | null): Row[];
  /** person-relation：active person 实体（角色反查/图谱用）。 */
  activePersons(): Array<{ id: number; norm: string }>;
  /** person-relation：N 个实体之间的人名行 / 饰演行 / 硬键行。 */
  nameRowsOf(entityIds: number[]): Row[];
  playRoleNormsOf(entityIds: number[]): Row[];
  identifierRowsOf(entityIds: number[]): Row[];
  relationCountByKind(): Map<string, number>;
  identifierCountByKind(): Map<string, number>;
  /** person-affect / relation 共用的实体类型探测。 */
  entityRowsLike(etype: string, status: string, limit?: number): Row[];
  nameDisplaysOf(entityId: number): string[];
  surfacesOfEntity(entityId: number, limit?: number): string[];
  relationRowsTouching(entityIds: number[]): Row[];
  /** person_plays ⋈ entities：可当 co-player 端点的 (entity_id, camp_id)。 */
  playCamps(): Row[];
  /** person_plays 里演某角色的实体。 */
  playActorsOfRole(roleNorm: string): Row[];
  entityTypeStatus(id: number): { etype: string; status: string } | undefined;
  deleteDerivedRelations(kind: string, source: string): number;
  countDerivedRelations(kind: string, source: string, liveOnly: boolean): number;
  entityIdsByNameNorm(norm: string): number[];
  identifierByNamespaceKey(namespace: string, key: string): Row | undefined;
  hasActiveRelation(src: number, kind: string): boolean;
  /** 某人候选记忆的过筛总数与明细（person-affect 的口径）。 */
  candidateCount(personId: number, fishId: number, surfaces: string[]): number;
  candidateMemories(personId: number, fishId: number, surfaces: string[], cap: number): Row[];
  upsertAffect(input: {
    srcEntityId: number; dstEntityId: number; valence: number; intensity: number; confidence: string;
    basis: string; evidence: unknown[]; algoVersion: string; updatedAt: string;
  }): void;
  readAffect(personId: number, fishId: number, algoVersion: string): Row | undefined;
  staleAttitudeEdges(fishId: number): Row[];
  affectTableExists(): boolean;
  affectRows(dstEntityId: number, algoVersion: string): Row[];
  deleteAffect(srcEntityId: number, dstEntityId: number, algoVersion: string): number;
  affectCount(dstEntityId: number, algoVersion: string): number;
}

/** observe_task / curate_queue / curate_run / pending_ops / ingest_files。 */
export interface QueueRepository {
  hasObserveTaskTable(): boolean;
  observeTaskPending(now: number, limit: number): Row[];
  observeTaskVersion(entityKey: string): number;
  enqueueObserveTask(input: { entityKey: string; entityId: string; reason: string; now: number }): { version: number; created: boolean };
  markObserveSkipped(entityKey: string, version: number, now: number, message: string): number;
  leaseObserveTask(input: { entityKey: string; version: number; owner: string; leaseUntil: number; now: number }): number;
  completeObserveTask(entityKey: string, version: number, now: number, owner?: string | null): number;
  failObserveTask(entityKey: string, version: number, now: number, message: string, owner?: string | null): number;

  /** ingest_files：一行 / 已确认位点 / 总数。 */
  ingestFile(path: string): Row | null;
  ingestFileLastAcked(path: string): number;
  ingestFileCount(): number;

  /** pending_ops：按 id / kind+dedupe_key 读写。 */
  pendingOp(id: string | number): Row | undefined;
  pendingOpStatusAttempts(id: string | number): { status: string; attempts: number } | undefined;
  pendingOpLastError(id: string | number): string;
  pendingOpByKindKey(kind: string, dedupeKey: string): Row | undefined;
  updatePendingOp(id: string | number, input: {
    status?: string; attempts?: number; lastError?: string | null; nextTryAt?: number; updatedTs: number;
  }): number;
  updatePendingOpByKindKey(kind: string, dedupeKey: string, input: {
    attempts: number; nextTryAt: number; lastError: string | null; updatedTs: number;
  }): number;
  /** merge_op 入队：同键不同 payload 时把 dead 拉回 pending。 */
  enqueueMergeOp(input: { dedupeKey: string; payload: string; nextTryAt: number; createdTs: number; updatedTs: number }): void;

  /** curate_run：消费 run 记录。 */
  startCurateRun(input: { runId: string; channel: string; stage: string; owner: string; leaseExpires: number; now: number }): void;
  finishCurateRun(input: { runId: string; state: string; cursor: string; budget: string; now: number; stopReason: string }): void;
  reapCurateRuns(now: number, state: string): number;
  insertCompactRun(input: { runId: string; budget: string; owner: string; now: number }): void;
  latestCompactBudget(): Row | undefined;
  upsertIngestFile(input: {
    path: string; mtime: number; size: number; lastAcked: number; status: string; attempts: number;
    lastError: string | null; updatedTs: number; mode: 'insert' | 'ack' | 'fail';
  }): void;
  insertIngestFileIfMissing(input: { path: string; mtime: number; size: number; lastAcked: number; updatedTs: number }): void;
  updateIngestPending(path: string, lastAcked: number, updatedTs: number): number;
  insertPendingOp(input: { kind: string; dedupeKey: string; payload: string; nextTryAt: number; now: number; channel?: string | null }): void;
  revivePendingOp(kind: string, dedupeKey: string, nextTryAt: number, now: number): void;
  duePendingOps(input: { now: number; kind?: string | null; exclude?: unknown[]; limit: number | null }): Row[];
  markRunningOp(id: string | number, now: number): number;

  /** curate_queue：表存在性与 ledger 适配器。 */
  hasCurateTables(): boolean;
  curateOps(input: { channel: string; kind: string; leaseMs: number }): LedgerOps;
  curateQueueRow(channel: string, kind: string, dedupeKey: string): { id: number; state: string } | undefined;
  enqueueCurate(input: {
    channel: string; kind: string; dedupeKey: string; payload: string; priority: number; now: number;
  }): number;

  /** pending_ops：表存在性、kind CHECK 自愈、ledger 适配器。 */
  hasIngestTables(): boolean;
  ensureChannelColumn(): boolean;
  updateChannel(kind: string, channel: string): number;
  ensurePendingKinds(wanted: string[]): boolean;
  pendingOpsOps(input: {
    channel?: string; kinds?: string[]; leaseMs?: number; ensure?: (() => boolean) | null;
  }): LedgerOps;
}

/** entity_tidy 的批量语句与读数（维护路径专用，不进入日常写链路）。 */
export interface TidyRepository {
  hasPersonTables(): boolean;
  bumpSurfaceEpoch(): void;
  surfaceRowsFull(): Row[];
  personDomainRows(): { names: Row[]; plays: Row[]; identifiers: Row[] };
  personDomainOfEntity(id: number): { scopes: string[]; camps: string[]; keys: string[] } | null;
  activeEntityRows(): Row[];
  /** 一把准备好 apply/undo 需要的全部语句；缺表返回 error。 */
  applyStatements(hasOrigin: boolean): { stmts: TidyStmts | null; error: string };
  mergePairsAll(): Array<{ src: number; dst: number }>;
  entityMergeRows(): Array<{ src_entity: number; dst_entity: number }>;
  recalcMemCount(id: number): void;
  mergeRowById(id?: number | null): Row | undefined;
  newerMerge(id: number, src: number, dst: number): { id: number } | undefined;
  mergeRowsByRun(runId: string): Array<{ id: number }>;
  setEntityStatus(id: number, status: string, lastSeen: string): void;
  markMergeUndone(id: number, at: string): number;
}

/** discards 表：被写入闸/复核丢掉的那条留证。 */
export interface DiscardRepository {
  insert(input: { text: string; sourceFile: string; verdict: string; reason: string }): void;
  /** write-gate 的落账口径：candidate_hash / matched_id / created_ts。 */
  record(input: { hash: string; text: string; matchedId: string | null; verdict: string | null; reason: string | null; sourceFile: string | null }): number;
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
  /** 只读阅读器：正文 + 向量 / 缺向量 / 孤儿向量三类行。 */
  memoryRowsWithVectors(columns: string[]): Row[];
  memoryRowsWithoutVectors(columns: string[]): Row[];
  orphanVectors(): Row[];
  checkpoint(): void;
  backupTo(dstPath: string): Promise<void>;
  close(): void;
}
