/**
 * MemoryStore：记忆存储层的唯一状态持有者（2026-11-15，重构第四步）。
 *
 * 拆分前是 createStore 里的一大段闭包：db、metas、snapshotVersion、rowSeq 映射、向量句柄、
 * 粗实体匹配器、llm 句柄、分词缓存全关在里面。拆模块后这些挂在一个 state 对象上按引用共享；
 * 本类只做一件事：把那份 state 收成私有字段，谁也不再从外面拿 state。
 *
 * 边界（故意不包成方法的）：
 *   - src/store/types.ts / rows.ts / search.ts 里的纯函数（类型归一、行映射、分词、日期解析）
 *     不搬进来：它们不持有状态，传参就够；
 *   - 日志（src/store/log.ts）保持函数：写文件是副作用，不是对象状态。
 *
 * 对外 API 与拆分前逐字一致：方法名、参数、返回结构都不变（src/store.ts 只是转发）。
 */
import {
  archiveMemory, listAllItems, mergeMemories, reflect, saveMemory, updateMemory,
} from './records.js';
import type { ArchiveOptions } from './records.js';
import { observationEpoch, saveObservation } from './observation-records.js';
import type { ObservationInput, ObservationOptions, ObservationResult } from './observation-records.js';
import { activateSplitGroup, archiveSplitGroup, splitGroupOf } from './split-group.js';
import type { SplitGroupView } from './split-group.js';
import { recall } from './search.js';
import { entityView, entityViewOf } from './entities.js';
import { personResolverOf } from '../person-resolve.js';
import type { PersonResolver } from '../person-resolve.js';
import { createSnapshot, vecIndexOf } from './snapshot.js';
import { createStoreState } from './state.js';
import { ensureSchema, logVectorGaps, syncMetaRowsOnBootSync } from './schema.js';
import { loadMemories, loadMemoriesSync, isActive } from './rows.js';
import { logStore } from './log.js';
import { normalizeType } from './types.js';
import { openMemVectors } from '../memvec.js';
import { createCoarseMatcher } from '../entity-coarse.js';
import { hasCurateTables } from '../entity-queue.js';
import type { DatabaseSync } from 'node:sqlite';
import type {
  CoarseMatcherLike, EntityView, MemVectorsLike, MemoryPatch, MemoryRecord, MemoryView, RecordMeta,
  SavedRecord, SnapshotSource, SnapshotView, StoreConfig, StoreLlm, StoreState,
} from './types.js';
import type { DiscardedRecord } from './types.js';
import type { HitView, RecallOptions } from './search.js';

/** 粗实体统计（entity-coarse 的 stats 产物）。 */
type CoarseStats = ReturnType<CoarseMatcherLike['stats']>;

export class MemoryStore {
  /** 共享 state 只在这里存一份；子模块拿到的是显式参数，不另存引用。 */
  #state: StoreState;

  #snapshot: SnapshotSource;

  /** 建表 → 向量 → 匹配器 → load 的一次性初始化；构造即开始，对外方法先 await 它。 */
  #ready: Promise<void>;

  constructor(cfg: StoreConfig) {
    const state = createStoreState(cfg);
    this.#state = state;
    // 向量句柄同步开（同一连接）：snapshot() 这类同步视图在初始化落地前也要能读。
    // 表还没建时它是懒的（dim/rows 读到 0），真正的建表/迁移在下面的异步初始化里。
    state.vecDb = openMemVectors({
      dbPath: state.dbPath, dim: 0, logger: cfg.logger ?? console, connection: state.connect(),
    } as Parameters<typeof openMemVectors>[0]) as MemVectorsLike;
    state.dim = state.vecDb.dim || 0;
    // 同步把内存视图填上：外部（测试、装配处的同步读）在 init 落地前读到的不是空库；
    // 真正的建表/迁移/向量核对仍由 #initStorage 异步补齐并重载一次。
    state.metas = loadMemoriesSync(state);
    this.#snapshot = createSnapshot(state);
    // 启动诊断（meta.rows 对账）同步做一次：构造返回时库里的账就已经校准，
    // 后面的异步初始化只负责建表/迁移、向量核对与重载。
    syncMetaRowsOnBootSync(state);
    const pending = this.#initStorage();
    // 异步初始化失败时错误已写日志；这里挂一个兜底 catch，避免测试/装配处没 await 时
    // 变成 unhandledRejection（真等它的人仍能从 ready() 拿到拒绝）。
    void pending.catch(() => {});
    this.#ready = pending;
  }

  /** 初始化完成的信号：外部（装配处/测试）要等它落地再读内存视图。 */
  ready(): Promise<void> {
    return this.#ready;
  }

  /** 打开库、向量、粗实体匹配器并加载内存记录；顺序固定：建表 → 向量 → 匹配器 → load。 */
  async #initStorage(): Promise<void> {
    const state = this.#state;
    const { cfg } = state;
    await ensureSchema(state);
    // 向量句柄在构造时已开（同一连接），这里只补一次 dim（库里的 meta 可能在建表后才可见）
    if (!state.vecDb) {
      state.vecDb = openMemVectors({
        dbPath: state.dbPath, dim: 0, logger: cfg.logger ?? console, connection: state.connect(),
      } as Parameters<typeof openMemVectors>[0]) as MemVectorsLike;
    }
    state.dim = state.vecDb!.dim || state.dim;

    /**
     * 写入时的粗实体匹配器（2026-11-13，src/entity-coarse.ts）。
     * 词典懒建、常驻内存：单条正文只做内存字符串扫描，不查全表。
     * 任何异常都退回「没有实体」，绝不因为实体匹配挡住写记忆。
     */
    state.coarseMatcher = createCoarseMatcher({
      db: () => state.connect(),
      genericDf: Number(cfg.entityQueue?.genericDf ?? 0.05),
      genericDfMin: Number(cfg.entityQueue?.genericDfMin ?? 20),
      maxWords: Number(cfg.entityQueue?.coarseMaxWords ?? 4000),
      budgetMs: Number(cfg.entityQueue?.coarseBudgetMs ?? 3),
      log: (line: string) => logStore(cfg, 'INFO', '粗实体', line),
    });

    try {
      state.metas = await loadMemories(state);
      const gaps = await logVectorGaps(state);
      const gapText = gaps && (gaps.orphans || gaps.missing)
        ? `，向量缺口：孤儿 ${gaps.orphans} / 缺向量 ${gaps.missing}`
        : '';
      logStore(cfg, 'INFO', 'store 已从 memories 表加载', `${state.metas.length} 条，最大 rowSeq ${state.maxRowSeq}${gapText}`);
      // meta.rows 跟着真实行数走：启动时对一次账（老库被重建脚本写成向量条数的那种当场校准回）。
      // 写路径的同步在 rows.ts upsertRow，这里只负责启动诊断 + 一次性补账（2026-11-24，t-mwuaarcz-ere0）。

    } catch (error) {
      logStore(cfg, 'ERROR', 'load 失败', String((error && (error as { message?: unknown }).message) || error));
      throw error;
    }
  }

  get dir(): string {
    return this.#state.dir;
  }

  /** 给 WriteGate 用：正文连接与向量连接是同一条，别另开库。 */
  db(): DatabaseSync {
    return this.#state.connect();
  }

  /** pg 镜像（默认关闭时为 null）；start/stop 由插件装配处管。 */
  get pgMirror() {
    return this.#state.pgMirror;
  }

  get vectors(): MemVectorsLike | null {
    return this.#state.vecDb;
  }

  /**
   * 注入模型客户端。传对象 = 测试/CLI 的固定假 llm；传函数 = 插件运行时每次现取
   * （` => llmOf(ctx)`，见 AGENTS「长任务：不持 setup ctx」）——setup 期绝不存 ctx.llm 的值。
   */
  attachLlm(llm: StoreLlm | (() => StoreLlm | null) | null | undefined): boolean {
    return this.#state.attachLlm(llm);
  }

  /** 测试/外部 CLI 查开关当前状态用，只读。 */
  writeGateEnabled(): boolean {
    return Boolean(this.#state.cfg.pipeline?.writeGate);
  }

  metas(): MemoryRecord[] {
    return this.#state.metas;
  }

  all(): MemoryRecord[] {
    return this.#state.metas;
  }

  isActive(m: MemoryRecord): boolean {
    return isActive(m);
  }

  count(): number {
    return this.#state.metas.filter(isActive).length;
  }

  listTexts(): string[] {
    return this.#state.metas.filter(isActive).map((m) => m.text);
  }

  typeOf(m: MemoryRecord): string {
    return normalizeType(m.type, m.tags, m.text);
  }

  /**
   * 聚类用：活跃条目 id -> 向量视图（subarray，只读；别在外面改它）。
   * 2026-10-29 睡觉改成「先聚类再分批喂模型」时加的。
   */
  checkpoint(): void {
    this.#state.vecDb!.checkpoint();
    logVectorGaps(this.#state);
  }

  /** sleep.js 转档用：透传 memvec 的在线备份，别在外面裸拷 WAL 活库 */
  async backupTo(dstPath: string): Promise<void> {
    await this.#ready;
    const { cfg } = this.#state;
    try {
      await this.#state.vecDb!.backupTo(dstPath);
      logStore(cfg, 'INFO', 'memory.db 备份完成', dstPath);
    } catch (error) {
      logStore(cfg, 'ERROR', 'memory.db 备份失败', `${dstPath}：${String((error && (error as { message?: unknown }).message) || error)}`);
      throw error;
    }
  }

  vectorIndex(): Map<string, Float32Array> {
    return vecIndexOf(this.#state);
  }

  listAll(): MemoryView[] {
    return listAllItems(this.#state);
  }

  /**
   * 一轮一次的活跃快照：{ list, byId, vecOf, version }。
   * 写库（writeTx 提交）后版本变，下一次取自动重读，不会拿旧视图判「成员还在不在」。
   */
  snapshot(): SnapshotView {
    return this.#snapshot.get();
  }

  snapshotVersion(): number {
    return this.#state.snapshotVersion;
  }

  /** compact 通道量闸成本用：{calls,llm}，调用方取前后差值。 */
  gateStats(): { calls: number; llm: number } {
    return { calls: this.#state.gateCalls, llm: this.#state.gateLlm };
  }

  /** 检索缓存计数（测试/排障用）：tokenBuilds 分词次数，dfBuilds 全表 df 重建次数。 */
  recallCacheStats(): { tokenBuilds: number; dfBuilds: number } {
    return { tokenBuilds: this.#state.tokenBuilds, dfBuilds: this.#state.dfBuilds };
  }

  /** 等异步入队落地（测试、关机收尾用；写路径不 await）。 */
  flushEntityQueue(): Promise<void[]> {
    return this.#state.flushEntityQueue();
  }

  /** 粗实体匹配器只读统计：词表大小、平均耗时、超预算次数。 */
  coarseStats(): CoarseStats {
    return this.#state.coarseMatcher!.stats();
  }

  /** curate_queue / curate_run 建了没。 */
  hasCurateTables(): boolean {
    return hasCurateTables(this.#state.connect());
  }

  async save(text: unknown, tags: unknown, source: string | undefined, meta?: RecordMeta): Promise<SavedRecord | DiscardedRecord> {
    await this.#ready;
    return saveMemory(this.#state, text, tags, source, meta);
  }

  async update(id: string, patch?: MemoryPatch): Promise<SavedRecord | DiscardedRecord> {
    await this.#ready;
    return updateMemory(this.#state, id, patch || {});
  }

  async archive(id: string, reason?: string, opts?: ArchiveOptions): Promise<SavedRecord | DiscardedRecord> {
    await this.#ready;
    return archiveMemory(this.#state, id, reason, opts);
  }

  /**
   * 拆分组：按 source 键读整组现状（以库为准）。收尾判定不许只看本次调用的返回值，
   * 否则重启 / 回队 / 重试之后已经落库的段就认不出来了。
   */
  splitGroupOf(source: string): SplitGroupView {
    return splitGroupOf(this.#state, source);
  }

  /** 整组转 active（一笔事务）。只动 pending_split 行，父条与别的组不受影响。 */
  async activateSplitGroup(ids: string[]): Promise<number> {
    await this.#ready;
    return activateSplitGroup(this.#state, ids);
  }

  /** 半成品整组归档（一笔事务），reason 固定 partial-split；组键与 splitGroup 标记保留。 */
  async archiveSplitGroup(ids: string[], reason?: string): Promise<number> {
    await this.#ready;
    return archiveSplitGroup(this.#state, ids, reason);
  }

  async merge(ids: unknown, text: unknown, tags: unknown, meta?: RecordMeta): Promise<SavedRecord | DiscardedRecord> {
    await this.#ready;
    return mergeMemories(this.#state, ids, text, tags, meta || {});
  }

  async reflect(id: string, signal: unknown): Promise<SavedRecord | DiscardedRecord> {
    await this.#ready;
    return reflect(this.#state, id, signal);
  }

  /**
   * observation 专用写入（绕开写入闸，正文 + 证据边一笔事务）。
   * 实现与理由见 src/store/observation-records.ts。
   */
  async saveObservation(input: ObservationInput, opts?: ObservationOptions): Promise<ObservationResult> {
    await this.#ready;
    return saveObservation(this.#state, input, opts || {});
  }

  /**
   * 观察版本号（meta.observation_epoch）：prefill 的注入缓存按它失效。
   * 观察写入事务里 +1；老库没这个键、缺 meta 表都按 0 返回，不影响注入。
   */
  observationVersion(): number {
    try {
      return observationEpoch(this.#state.connect());
    } catch {
      return 0;
    }
  }

  entityView(name: unknown, limit?: number): EntityView {
    return entityView(this.#state, name, limit);
  }

  /** 按实体 id 精确聚合（memory_entity 工具在 resolve 之后用）。 */
  entityViewOf(entityIds: number[], name: unknown, limit?: number): EntityView {
    return entityViewOf(this.#state, entityIds, name, limit);
  }

  /** 人物解析器（每库一个，缓存跟库连接同一生命周期）。 */
  personResolver(): PersonResolver {
    return personResolverOf(this.#state.connect());
  }

  async recall(query: unknown, k: unknown, opts?: RecallOptions): Promise<HitView[]> {
    await this.#ready;
    return recall(this.#state, query, k, opts);
  }
}
