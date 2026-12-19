/**
 * 队列 + 池的规划与 compact 通道：只入队不消费，池按通道小批领活。
 */
import path from 'node:path';
import { scanSessions, planFiles, bootstrapLegacy, enqueue, markOp, LEASE_MS, claimChannelOps, reapChannelOps, channelStats } from '../ingest-index.js';
import { runEntityTidyPass, writeEntityTidyReport } from '../entity-tidy.js';
import { resolvePendingNames, scanPendingNameIssues } from '../person-maintain.js';
import { scanRelationSuspects } from '../person-relation.js';
import type { PendingResolveResult } from '../person-maintain.js';
import { computePersonMetrics, formatPersonMetrics, writePersonMetrics, weekKeyOf } from '../person-metrics.js';
import { recalcCoPlayer } from '../person-co-player.js';
import type { CoPlayerRecalcResult } from '../person-co-player.js';
import { recalcAffect } from '../person-affect.js';
import type { RecalcAffectResult } from '../person-affect.js';
import { createChannelPool, runListPool } from '../pool.js';
import { kindsOfPool } from '../kind-handlers.js';
import { merge as askMergeOps, validateOps, invalidReasonsBrief, feedbackFromAllOpsInvalid } from '../agents/merge.js';
import { llmOf } from '../llm-service.js';
import { isAutoObservation } from '../memory-link.js';
import { dayKey } from './slots.js';
import { CLUSTER_PROMPT_SHELL_TOKENS } from './batching.js';
import { cheapSimilarity, cosine } from '../batch-planner.js';
import {
  readItemReviewCache, pairReviewed, shrinkClusterForReview, reviewAdditionsFromOps,
} from '../item-review-cache.js';
import { clusterMaxSizeOf } from './constants.js';
import { commitPackedGroups, enqueueReplans, replanOversized } from './merge-groups.js';
import type { ReplanBatch } from './merge-groups.js';
import type { ReviewItem, ItemReviewCache } from '../item-review-cache.js';
import type { DatabaseSync } from 'node:sqlite';
import { backendTarget } from '../store/backend-target.js';
import type { BackendTarget } from '../store/backend-target.js';
import type { DueOp } from '../ingest-index.js';
import type { MemoryRecord, MemoryView, SnapshotView, Row } from '../store/types.js';
import type { BatchPlanner } from '../batch-planner.js';
import type { PromptBudget } from '../token-window.js';
import type { SleepCfg, SleepCtx, SleepStore } from './env.js';
import { itemReviewNeighborsOf } from './env.js';
import type { SleepStateStore } from '../sleep-state.js';
import type { AgentOp, AgentClusterItem } from './agent-ops.js';
import type { ChannelPoolOptions, WriteLock, RunListPoolOptions, PoolResult } from '../pool.js';

/** 通道池的一行活（LedgerItem 的结构，够本文件用）。 */
export type PoolRowLike = { id: string | number; kind: string; payload: Row | null; dedupeKey: string; attempts?: number; [key: string]: unknown };

/** 本文件用到的 env 面。 */
interface PoolEnv {
  ctx: SleepCtx;
  store: SleepStore;
  cfg: SleepCfg;
  stateStore: SleepStateStore;
  log: (line: string) => void;
  ledger: {
    pendingDb: () => DatabaseSync | null;
    candidateListFor: (cluster: AgentClusterItem[], active: MemoryView[]) => Array<{ id: string; text: string; score: number }>;
  };
  agentOps: { applyAgentOps: (ops: AgentOp[], opts: { cluster: AgentClusterItem[]; dryRun: boolean; fp: string }) => Promise<{ merged: unknown[]; updated: unknown[]; archived: unknown[]; added: unknown[]; rejected: unknown[]; split: unknown[] }> };
  replay: { replayPendingOps: (opts: { dryRun?: boolean; onlyOps?: DueOp[] | null }) => Promise<Record<string, unknown>> };
  actions: { revocationPass: (opts?: { dryRun?: boolean }) => Promise<{ scanned: number; archived: unknown[]; skipped: unknown[]; orphan: unknown[] }> };
  scheduler: {
    putMergeResult: (label: string, value: { v: string; t: number }) => unknown;
    /** 本轮条目级复审结论（收尾并进 state 的 itemReviewCache）；老装配没这个方法就跳过。 */
    putItemReview?: (additions: ItemReviewCache) => unknown;
  };
  activeSnap: () => SnapshotView;
  budgetOf: () => PromptBudget;
  batchPlannerOf: (budgetTokens?: number) => BatchPlanner;
  ingest: { shortErr: (error: unknown) => string };
}

/** merge_batch 的 prepare 产物。 */
export interface MergeBox {
  batchLabel: string;
  cluster?: MemoryView[];
  groups?: MemoryView[][] | null;
  /** 超限隔离重排：commit 阶段把这些子批入队，原账收口 done。 */
  replan?: ReplanBatch[] | null;
  answer?: { ops?: unknown[]; retries?: { empty?: number; parse?: number; reasoning?: number; lint?: number } } | null;
  kind?: string;
  summary?: string;
  skip?: string;
  kindMismatch?: boolean;
  error?: unknown;
}

/** 实体整理的汇报面。 */
export interface TidyStats {
  runId: string;
  groups: number;
  merges: number;
  surface: number;
  mount: number;
  report: number;
  applied: number;
  pairs: unknown[];
  skipped: number;
  reportFile: string;
}

/** merge_batch 落地的结果面（commitPackedMerge / commitMergeBatchOp 共用）。 */
export interface MergeCommitResult {
  applied?: { merged: unknown[]; updated: unknown[]; archived: unknown[]; added: unknown[]; split: unknown[]; rejected: unknown[] };
  failed?: unknown;
  acted?: number;
  skip?: string;
  noop?: boolean;
  kindMismatch?: unknown;
  degraded?: number;
  /** 这批是「原地重问 1 次后拿到提案」的（首次调用失败过）。 */
  retried?: boolean;
}

/** compact 通道的计数。 */
export interface CompactStats {
  llm: number;
  local: number;
  ops: number;
  revoked: number;
  failed: number;
  archived: unknown[];
  replay: Record<string, unknown>;
  tidy?: TidyStats;
  /** S5：待审名字重算的账。 */
  pendingNames?: PendingResolveResult;
  /** S5：本周指标落盘路径（空串 = 没写）。 */
  metricsFile?: string;
  /** S8：co-player 全量重算的账。 */
  coPlayer?: CoPlayerRecalcResult;
  /** S8：person_affect 整表刷的账。 */
  affect?: RecalcAffectResult;
}

/** planPoolQueues 的计数。 */
export interface PlanCounts {
  files: number;
  ingest: number;
  merge: number;
  split: number;
  cached: number;
  batches: number;
  legacy: number;
  sweep: number;
  tidy?: number;
  /** S5：本轮入队的待审名字重算 / 周指标（1 条各算 1）。 */
  pendingNames?: number;
  metrics?: number;
  /** S8：本轮入队的 co-player 周级重算（1 条）。 */
  coPlayer?: number;
  /** S8：本轮入队的 person_affect 周级整表刷（1 条）。 */
  affect?: number;
  funnel?: unknown;
}

/** 老调用方（测试、脚本）的转发名：文件级并发池实现已搬到 src/pool.ts。 */
export async function runIngestPool<T>(opts: RunListPoolOptions<T> = {}): Promise<Array<PoolResult>> {
  return runListPool(opts);
}

export function createPool(env: PoolEnv) {
  const { ctx, store, cfg, stateStore } = env;
  const log = (_c: SleepCfg, line: string) => env.log(line);
  const pendingDb = (...a: Parameters<PoolEnv['ledger']['pendingDb']>) => env.ledger.pendingDb(...a);
  const candidateListFor = (...a: Parameters<PoolEnv['ledger']['candidateListFor']>) => env.ledger.candidateListFor(...a);
  const applyAgentOps = (...a: Parameters<PoolEnv['agentOps']['applyAgentOps']>) => env.agentOps.applyAgentOps(...a);
  const replayPendingOps = (...a: Parameters<PoolEnv['replay']['replayPendingOps']>) => env.replay.replayPendingOps(...a);
  const revocationPass = (...a: Parameters<PoolEnv['actions']['revocationPass']>) => env.actions.revocationPass(...a);
  const activeSnap = (...a: Parameters<PoolEnv['activeSnap']>) => env.activeSnap(...a);
  const budgetOf = (...a: Parameters<PoolEnv['budgetOf']>) => env.budgetOf(...a);
  const batchPlannerOf = (...a: Parameters<PoolEnv['batchPlannerOf']>) => env.batchPlannerOf(...a);
  const shortErr = (...a: Parameters<PoolEnv['ingest']['shortErr']>) => env.ingest.shortErr(...a);

function pipelineModeOf(): string {
  return cfg.organizePipelineMode === 'pool' ? 'pool' : 'legacy';
}

/**
 * compact 通道：0 次 LLM，纯规则清扫。跟两个模型池同时跑，谁也不等谁。
 * 内容是「作废清扫 + merge_op/dedupe_check 两种本地重放 + organizeCache 轮转」。
 */
/**
 * compact 通道（2026-11-14 阶段 5）：本地重放 + 作废清扫 + cache 轮转。
 * 口径写实：这些活本身不问模型，但写库会过写入闸（writeGate=true 时闸里会问），
 * 所以计数分 llm_calls（闸里的调用）与 local_ops（本地动作），不再写「0 次 LLM，纯规则清扫」。
 */
function startCompactPool({ dryRun, db, target = null, writeLock = null }: { dryRun: boolean; db: DatabaseSync; target?: BackendTarget | null; writeLock?: WriteLock | null }): { pool: ReturnType<typeof createChannelPool>; stats: CompactStats } {
  const stats: CompactStats = { llm: 0, local: 0, ops: 0, revoked: 0, failed: 0, archived: [], replay: {} };
  // 领活/回收/剩余一律走业务后端（与 ingest/curate 同一口径），db 只留给下面需要同步连接的整理函数。
  // 0c07002 把 claimChannelOps 的入参统一成 BackendTarget 后，这里还在传同步壳：pg 下
  // backendTarget(壳) 会临时套一个 sqlite 适配器，探表靠 sqlite_master/PRAGMA 模拟，任何一次
  // 探表异常都被 tableExists 吞成 false → pendingOpsOps.ready()=false → Ledger.claim 静默返回 []
  // （既没有「领活失败」也没有「领 N 条」）。2026-12-04 起 compact 每轮 op 0 就是这条路径。
  // 没给 target 的老调用方（单文件测试）退回 db，行为跟以前一致。
  const queueTarget = target ?? db;
  const pool = createChannelPool({
    channel: 'compact',
    concurrency: 1,
    writeLock,
    log: (line: string) => log(cfg, line),
    claim: (n: number, exclude: number[]) => claimChannelOps(queueTarget, 'compact', n, { leaseMs: LEASE_MS, kinds: kindsOfPool('compact'), exclude }) as unknown as PoolRowLike[],
    reap: () => reapChannelOps(queueTarget, { leaseMs: LEASE_MS, channel: 'compact' }),
    remaining: async () => (await channelStats(queueTarget, 'compact')).pending,
    prepare: (op: PoolRowLike) => ({ op }),
    commit: async (op: PoolRowLike) => {
      const t0 = Date.now();
      const before = store.gateStats ? store.gateStats() : { llm: 0 };
      let local = 1;
      if (op.kind === 'revocation_sweep') {
        const rev = await revocationPass({ dryRun });
        local = Math.max(1, rev.archived.length);
        stats.revoked += rev.archived.length;
        stats.archived.push(...(rev.archived || []));
        if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'done', null, { log: (line: string) => log(cfg, line) });
      } else if (op.kind === 'entity_tidy') {
        // 三期实体整理：每晚扫一遍实体候选。apply=false 只报不合；true 才自动合
        // fold_same / surface_cross 这两类名字层面确定同义的。
        // 合库/手工兜底仍可走 scripts/entity-tidy.mjs（先 dry-run，再 --apply，带备份与撤销凭据）。
        const tidyRunId = `sleep_${dayKey(new Date())}`;
        const tidy = await runEntityTidyPass(store.backend ?? db, {
          apply: !dryRun && cfg.entityTidy?.apply === true,
          dryRun,
          runId: tidyRunId,
          log: (line: string) => log(cfg, line),
        });
        local = Math.max(1, tidy.stats.autoGroups + tidy.stats.reportPairs);
        // 扫待审名字（只报不写）：identity 段末尾，清单进报告，不出队列、不自动合。
        const personPending = await scanPendingNameIssues(db, { log: (line: string) => log(cfg, line) });
        // §9.7 关系维护（只报不写）：挂在 entity_tidy 之后扫 person_relations 与角色名集合。
        const relationSuspects = scanRelationSuspects(db);
        if (relationSuspects.total) {
          log(cfg, `[person-relation] 待审 ${relationSuspects.total} 条（边端点是角色 ${relationSuspects.counts.role_endpoint} / person 实体只在角色名集合 ${relationSuspects.counts.role_person_entity}），只报不写`);
        } else {
          log(cfg, `[person-relation] 待审 0 条（扫描活边 ${relationSuspects.scanned} 条）`);
        }
        // 汇报要求（2026-11-15）：合并了哪些对、跳过哪些候选、撤回命令，都落一份 md。
        // dry-run 轮不写，免得把没发生的合并写进报告。
        let tidyReportFile = '';
        if (!dryRun) {
          try {
            tidyReportFile = writeEntityTidyReport(path.join(cfg.storePath, 'entity-tidy-report.md'), {
              runId: tidyRunId,
              scan: tidy,
              applied: tidy.applied,
              personPending,
              relationSuspects,
              log: (line: string) => log(cfg, line),
            });
          } catch (error) {
            // 报告写不出来不许挡账：错在账上，下一轮会重写。
            log(cfg, `[entity-tidy] 报告写入失败 run_id=${tidyRunId}：${String((error as Error | null)?.message || error)}`);
          }
        }
        stats.tidy = {
          runId: tidyRunId,
          groups: tidy.stats.autoGroups,
          merges: tidy.stats.autoMerges,
          surface: tidy.stats.surfaceMoves,
          mount: tidy.stats.mountMoves,
          report: tidy.stats.reportPairs,
          applied: tidy.applied ? tidy.applied.merged : 0,
          pairs: tidy.applied?.pairs || [],
          skipped: tidy.applied?.skipped || 0,
          reportFile: tidyReportFile,
        };
        if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'done', null, { log: (line: string) => log(cfg, line) });
      } else if (op.kind === 'resolve_pending_names') {
        // S5：待审名字每晚重算。命中就改指，仍解析不出的留在待审，下一晚再来。
        const pending = await resolvePendingNames(db, { dryRun, log: (line: string) => log(cfg, line) });
        stats.pendingNames = pending;
        local = Math.max(1, pending.scanned);
        if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'done', null, { log: (line: string) => log(cfg, line) });
      } else if (op.kind === 'person_metrics') {
        // S5 观测：一周一行，落 memory_person_metrics.log；纯读，写不出去也不挡账。
        const metrics = computePersonMetrics(db);
        if (dryRun) {
          log(cfg, `[person-metrics] dryRun 不落文件：${formatPersonMetrics(metrics)}`);
        } else {
          const file = writePersonMetrics(metrics);
          stats.metricsFile = file;
          if (!file) log(cfg, `[person-metrics] 指标文件写入失败：${formatPersonMetrics(metrics)}`);
          await markOp((store.backend ?? store.db()), op.id, 'done', null, { log: (line: string) => log(cfg, line) });
        }
        local = 1;
      } else if (op.kind === 'co_player_recalc') {
        // S8：co-player 周级全量重算。先删 derived 旧边再插，单事务幂等。
        // 失败只记日志 + 把这一条放回 pending（attempts+1），池继续领下一件活，不拖整轮。
        try {
          const co = await recalcCoPlayer(db, {
            sbiDbPath: cfg.sbiDbPath || '',
            storePath: cfg.storePath,
            dryRun,
            log: (line: string) => log(cfg, line),
          });
          stats.coPlayer = co;
          local = Math.max(1, co.inserted);
          if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'done', null, { log: (line: string) => log(cfg, line) });
        } catch (error) {
          const reason = shortErr(error);
          log(cfg, `[co-player] 重算失败 op=${op.id}：${reason}`);
          local = 1;
          if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'pending', reason, { log: (line: string) => log(cfg, line) });
        }
      } else if (op.kind === 'recalc_affect') {
        // S8：person_affect 周级整表刷（设计稿 §9.5：别增量，规则一改增量就全错）。
        // 会问模型（每人一批、同批双判），但照样串行落地；失败口径跟 co-player 一样放回 pending。
        try {
          const affect = await recalcAffect({
            db,
            dryRun,
            llm: llmOf(ctx, { site: 'affect:pool', log: (line: string) => log(cfg, line), cfg }),
            provider: cfg.provider,
            model: cfg.model,
            log: (line: string) => log(cfg, line),
          });
          stats.affect = affect;
          local = Math.max(1, affect.persons);
          if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'done', null, { log: (line: string) => log(cfg, line) });
        } catch (error) {
          const reason = shortErr(error);
          log(cfg, `[affect] 重算失败 op=${op.id}：${reason}`);
          local = 1;
          if (!dryRun) await markOp((store.backend ?? store.db()), op.id, 'pending', reason, { log: (line: string) => log(cfg, line) });
        }
      } else {
        const out = await replayPendingOps({ dryRun, onlyOps: [op] as unknown as DueOp[] });
        stats.replay[op.kind] = out[op.kind] || null;
      }
      const after = store.gateStats ? store.gateStats() : before;
      const llm = Math.max(0, (Number(after.llm) || 0) - (Number(before.llm) || 0));
      stats.llm += llm;
      stats.local += local;
      stats.ops += 1;
      log(cfg, `[compact] op=${op.kind} id=${op.id} llm=${llm} local=${local} ms=${Date.now() - t0}`);
    },
    release: async (op: PoolRowLike, error: unknown) => {
      stats.failed += 1;
      await markOp((store.backend ?? store.db()), op.id, 'pending', shortErr(error), { dryRun, log: (line: string) => log(cfg, line) });
    },
  } as unknown as ChannelPoolOptions);
  return { pool, stats };
}



/**
 * 规划：把这一轮该干的活写进 pending_ops（只入队，不消费）。
 * ingest 通道 = 文件对不上账的会话文件；curate 通道 = 聚类出来的合并批 + 超长待拆条目。
 */
async function planPoolQueues(input: BackendTarget, { dryRun, lastSleepAt }: { dryRun: boolean; lastSleepAt: number }): Promise<PlanCounts> {
  const out: PlanCounts = { files: 0, ingest: 0, merge: 0, split: 0, cached: 0, batches: 0, legacy: 0, sweep: 0 };
  // ① ingest：扫文件 + bootstrap + planFiles（与 legacy 同一份判定，不另写一套）
  const files = scanSessions(cfg.sessionsRoot);
  out.files = files.length;
  const target = backendTarget(input);
  const rows = await target.queues.ingestFileCount();
  if (!rows && files.length) {
    const boot = await bootstrapLegacy(target, files, lastSleepAt, { dryRun, log: (line: string) => log(cfg, line) });
    out.legacy = boot.legacy;
  }
  const plan = await planFiles(target, files, { lastSleepAt });
  if (plan.legacy.length) {
    const boot = await bootstrapLegacy(target, plan.legacy, lastSleepAt, { dryRun, log: (line: string) => log(cfg, line) });
    out.legacy += boot.legacy;
  }
  for (const item of plan.todo) {
    await enqueue(target, 'ingest_file', item.path, { path: item.path }, { dryRun, log: (line: string) => log(cfg, line) });
    out.ingest += 1;
  }

  // ② curate：聚类 → 合并批。聚类是纯本地 CPU（4020 条约 25s），只在这里跑一次。
  // 一轮一次快照：写库后 store 版本 +1，下一次取自动重读（别在批间拿旧视图）
  const snap = activeSnap();
  const all = snap.list;
  const vecOf = snap.vecOf;
  const { window: promptWindow, budget: promptTokens } = budgetOf();
  const batchBudget = promptWindow ? Math.max(0, promptTokens - CLUSTER_PROMPT_SHELL_TOKENS) : 0;
  // 与两处 organizePass 共用同一份「聚类→切批→漏斗→增量复审→查缓存」；缓存命中的批不进队。
  const batchPlan = batchPlannerOf(batchBudget).plan({
    all,
    vecOf,
    cache: stateStore.load().organizeCache || {},
    itemCache: readItemReviewCache(stateStore),
  });
  out.batches = batchPlan.batches.length;
  out.funnel = batchPlan.funnel;
  out.cached += batchPlan.cached;
  for (const item of batchPlan.picked) {
    const fp = item.fp;
    const payload = {
      batch: fp,
      // 合批包才带 groups（id 对）；单对批不带，prompt 与解析走原路径
      ...(Array.isArray(item.groups)
        ? { groups: item.groups.map((g) => g.map((m) => String(m.id))) }
        : {}),
      ids: item.cluster.map((m) => String(m.id)).sort(),
      items: item.cluster
        .map((m) => ({ id: String(m.id), text: String(m.text || '') }))
        .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)),
      reason: 'pool_plan',
    };
    await enqueue(target, 'merge_batch', fp as string, payload, {
      dryRun, reviveDead: true, reviveKeys: ['batch', 'ids', 'items'], log: (line: string) => log(cfg, line),
    });
    out.merge += 1;
  }

  // ③ curate 通道的拆分活：超长条目入 split_item（先判状态，别每轮把已完的又塞一遍）。
  // 自动观察不进普通拆分（2026-11-22）：它有自己的复核链路（按来源根算独立来源、够 2 条
  // 才升级），普通拆分产出的子段没有 derived_from 证据边。消费端（pipeline-split）再兜一层。
  const threshold = Number(cfg.splitMaxChars) || 200;
  // MemoryView 是瘦视图、不带 extra 里的 autoObservation 标记，从 store.metas() 取原始记录建 id 集合。
  // 测试桩没 metas 时退化成空集合（不排除），行为跟以前一致。
  const autoObservationIds = new Set<string>(
    (typeof store.metas === 'function' ? (store.metas() as MemoryRecord[]) : [])
      .filter((m) => isAutoObservation(m))
      .map((m) => String(m.id)),
  );
  let autoObservationSkipped = 0;
  let unsplitSkipped = 0;
  for (const m of all) {
    const text = String(m.text || '');
    if (text.length <= threshold) continue;
    if (autoObservationIds.has(String(m.id))) {
      autoObservationSkipped += 1;
      continue;
    }
    // 已经判过「不可拆」并原样落库的条目（tag=unsplit）：别再每轮重新入队问一次。
    if ((m.tags || []).map(String).includes('unsplit')) {
      unsplitSkipped += 1;
      continue;
    }
    await enqueue(target, 'split_item', String(m.id), {
      source_id: String(m.id),
      text,
      type: store.typeOf(m),
      tags: (m.tags || []).map(String),
      entities: (m.entities || []).map(String),
      op: 'split',
      batch: 'pool',
    }, { dryRun, log: (line: string) => log(cfg, line) });
    out.split += 1;
  }
  if (autoObservationSkipped) {
    log(cfg, `[pool] split 入队跳过自动观察 ${autoObservationSkipped} 条（走观察复核链路，不进普通拆分）`);
  }
  if (unsplitSkipped) {
    log(cfg, `[pool] split 入队跳过已判不可拆 ${unsplitSkipped} 条（tag=unsplit，已原样落库）`);
  }

  // ④ compact：作废清扫每天一条（dedupe_key 带日期，幂等）；organizeCache 轮转在池收尾做。
  const today = dayKey(new Date());
  await enqueue(target, 'revocation_sweep', `revocation:${today}`, { day: today }, {
    dryRun, reviveDead: true, reviveKeys: ['day'], log: (line: string) => log(cfg, line),
  });
  out.sweep = 1;
  // S5：待审名字每晚无条件重算（不挂「本轮合并数>0」这个条件——待审行天天有新的）。
  // 顺序在 curate 池（merge/split 入队）之后、entity_tidy 之前：先把能解的解掉，
  // 同一轮的 tidy 报告扫到的就是重算后的真实残留。
  await enqueue(target, 'resolve_pending_names', `resolve_pending_names:${today}`, { day: today }, {
    dryRun, reviveDead: true, reviveKeys: ['day'], log: (line: string) => log(cfg, line),
  });
  out.pendingNames = 1;
  // 三期：实体整理也是「每轮现算的规则活」，跟作废清扫同一档，一天一条。
  await enqueue(target, 'entity_tidy', `entity_tidy:${today}`, { day: today }, {
    dryRun, reviveDead: true, reviveKeys: ['day'], log: (line: string) => log(cfg, line),
  });
  out.tidy = 1;
  // S5 观测：每周一行指标。ISO 周做 dedupe key，同一周重复规划只入队一次。
  const week = weekKeyOf(new Date());
  await enqueue(target, 'person_metrics', `person_metrics:${week}`, { week }, {
    dryRun, log: (line: string) => log(cfg, line),
  });
  out.metrics = 1;
  // S8：co-player 也是周级整表重算，ISO 周做 dedupe key；跟 person_metrics 同一档节奏。
  await enqueue(target, 'co_player_recalc', `co_player_recalc:${week}`, { week }, {
    dryRun, reviveDead: true, reviveKeys: ['week'], log: (line: string) => log(cfg, line),
  });
  out.coPlayer = 1;
  // S8：affect 跟 co-player 同一档（设计稿 §9.5「recalc_affect 周级整表刷，别增量」）。
  // 放在 co-player 之后、同一轮规划里，ISO 周 dedupe key 保证一周只入队一次。
  await enqueue(target, 'recalc_affect', `recalc_affect:${week}`, { week }, {
    dryRun, reviveDead: true, reviveKeys: ['week'], log: (line: string) => log(cfg, line),
  });
  out.affect = 1;
  return out;
}

/** merge_batch 的 prepare：只读 + 问模型（缓存命中/成员已失效的当场判掉，不问）。 */
async function prepareMergeBatchOp(op: DueOp): Promise<MergeBox> {
  // 防御：合并池只认 merge_batch。领活 SQL 已经按 kind 收了，这里再挡一次——
  // 别的 kind 被误领时绝不能按「成员不足 2 条」收口成 done（2026-11-15 的 stale_members 事故）。
  if (op?.kind !== 'merge_batch') return { kindMismatch: true, batchLabel: String(op?.dedupeKey || '') };
  const payload = op.payload || {};
  const ids = Array.isArray(payload.ids) ? payload.ids.map(String) : [];
  const batchLabel = String(payload.batch || op.dedupeKey || '');
  const cache: Record<string, { v?: string }> = stateStore.load().organizeCache as Record<string, { v?: string }> || {};
  const settled = cache[batchLabel];
  if (settled && (settled.v === 'noop' || settled.v === 'acted')) return { skip: `cache_${settled.v}`, batchLabel };
  const snap = activeSnap();
  const active = snap.list;
  const byId = snap.byId;
  let cluster = ids.map((id) => byId.get(id)).filter(Boolean) as unknown as MemoryView[];
  if (cluster.length < 2) return { skip: 'stale_members', batchLabel };
  const itemOf = (m: MemoryView) => ({
    id: String(m.id),
    type: store.typeOf(m),
    text: String(m.text || ''),
    ts: String(m.ts || m.validFrom || ''),
    entities: (m.entities || []).map(String),
    useCount: Number(m.useCount ?? 0) || 0,
  });
  // 合批包（payload.groups 是 id 对）：组内成员必须都还在，掉一条只淘汰这一组，
  // 其余完整组照常送审（2026-12-03，t-mx7ijtl9-e9qx）；不再因为一组残了就把整包摊平成一个大簇。
  const maxItems = clusterMaxSizeOf(cfg);
  const groupIds = Array.isArray(payload.groups) && payload.groups.length > 1
    ? payload.groups.map((g) => (Array.isArray(g) ? g.map(String) : []))
    : null;
  // 增量复审（2026-11-23）：老 pending 行里记的是当时那批成员，重放/消费前按条目缓存再收一次——
  // 逐字未变、已审过的条目不再送审，只送变化项 + 它们最相关的旧邻居。全批都已审过就当场收口。
  const itemCache = readItemReviewCache(stateStore);
  const relate = (a: ReviewItem, b: ReviewItem): number => {
    const va = a?.vector || (snap.vecOf && snap.vecOf.get(String(a?.id)));
    const vb = b?.vector || (snap.vecOf && snap.vecOf.get(String(b?.id)));
    if (va && vb) {
      const c = cosine(va, vb);
      if (c !== null) return c;
    }
    return cheapSimilarity(a as never, b as never);
  };
  let groups: MemoryView[][] | null = null;
  if (groupIds) {
    const resolved = groupIds.map((g) => ({
      ids: g,
      members: g.map((id) => byId.get(id)).filter(Boolean) as unknown as MemoryView[],
    }));
    // 组内成员失活 → 只淘汰该组；完整组留，组边界原样保留。
    const complete = resolved
      .filter((g) => g.members.length === g.ids.length && g.members.length >= 2)
      .map((g) => g.members);
    const dropped = resolved.length - complete.length;
    if (dropped) {
      log(cfg, `[curate] batch=${batchLabel.slice(0, 12)} 缺组淘汰 ${dropped} 组（成员失活），其余完整组照常送审`);
    }
    // 组内这一对的关系审过才整组不送：两条各自在别的批里判过 ≠ 它们之间的对判过
    // （t6 复核 bug 1，2026-11-23）。没审过的组留下，两条一起送。
    const kept = complete.filter((g) => g.length !== 2 || !pairReviewed(itemCache, g[0] as unknown as ReviewItem, g[1] as unknown as ReviewItem));
    if (!kept.length) return { skip: 'item_settled', batchLabel };
    groups = kept;
    cluster = [...new Map(kept.flat().map((m) => [String(m.id), m])).values()];
  }
  if (!groups) {
    const shrunk = shrinkClusterForReview(cluster as unknown as ReviewItem[], itemCache, {
      relate,
      neighborLimit: itemReviewNeighborsOf(cfg),
      maxItems,
    });
    if (shrunk.cluster.length < 2) return { skip: 'item_settled', batchLabel };
    cluster = shrunk.cluster as unknown as MemoryView[];
  }
  // 超限隔离重排（2026-12-03）：老账里 3286 条的批不猜原边界，按完整组（无组按原顺序）
  // 切成 <=maxItems 的子批重新入队，原账收口 done；这批不再整簇问模型。
  const replan = replanOversized(cluster, groups, maxItems, batchLabel);
  if (replan.length) {
    log(cfg, `[curate] batch=${batchLabel.slice(0, 12)} 超限隔离重排 n=${cluster.length} → ${replan.length} 批（上限 ${maxItems}）`);
    return { skip: 'oversized_replan', replan, batchLabel, cluster, groups };
  }
  const candidates = candidateListFor(cluster, active);
  const box: MergeBox = { batchLabel, cluster, groups, answer: null, kind: '', summary: '' };
  try {
    box.answer = await askMergeOps({
      items: cluster.map(itemOf),
      groups: groups ? groups.map((g) => g.map(itemOf)) : null,
      candidates,
      clusterId: batchLabel,
      llm: llmOf(ctx, { site: 'merge:pool', log: (line: string) => log(cfg, line), cfg }),
      provider: cfg.provider,
      model: cfg.model,
      log: (line: string) => log(cfg, line),
      db: pendingDb(),
      textLint: cfg.pipeline?.textLint !== false,
      lintReview: cfg.pipeline?.lintReview !== false,
      lintReviewTimeoutMs: cfg.pipeline?.lintReviewTimeoutMs,
      // F3：上一轮 all_ops_invalid 的具体原因当 feedback 带进 prompt，别原样重问。
      feedback: feedbackFromAllOpsInvalid(op.lastError),
      // F2：空闲 300s / 总长 1800s 兜底（配置可覆盖，0 = 不判）。
      llmIdleTimeoutMs: cfg.pipeline?.llmIdleTimeoutMs,
      llmCallTimeoutMs: cfg.pipeline?.llmCallTimeoutMs,
      onFail: (summary: string, kind: string) => { box.summary = summary; box.kind = kind; },
    });
  } catch (error) {
    box.error = error;
  }
  return box;
}

/**
 * 合批包的 commit（2026-11-14，packSize 打开后才会走到）：
 * 按完整组校验/落地/降级，具体实现在 sleep/merge-groups.ts（replay 也用同一份）。
 */
async function commitPackedMerge(op: DueOp, box: MergeBox, ops: unknown[]): Promise<MergeCommitResult> {
  const batchLabel = String(box.batchLabel || op.dedupeKey || '');
  const groups = box.groups as MemoryView[][];
  const out = await commitPackedGroups({
    cfg,
    log: (line: string) => log(cfg, line),
    pendingDb,
    applyAgentOps,
    putItemReview: env.scheduler.putItemReview,
    target: store.backend ?? store.db(),
  }, { batchLabel, groups, ops });
  env.scheduler.putMergeResult(batchLabel, { v: out.acted ? 'acted' : 'noop', t: Date.now() });
  await markOp((store.backend ?? store.db()), op.id, 'done', out.degraded ? `pack_degraded=${out.degraded}` : (out.acted ? null : 'noop'), { log: (line: string) => log(cfg, line) });
  return out;
}

/** merge_batch 的 commit：校验 + 落地 + 写 organizeCache（串行，写库只有这一条线）。 */
async function commitMergeBatchOp(op: DueOp, box: MergeBox | null | undefined): Promise<MergeCommitResult> {
  const batchLabel = String(box?.batchLabel || op.dedupeKey || '');
  if (box?.kindMismatch) {
    // 不是本池的活：原样放回 pending，不记 attempts、不写 done。下一轮由该 kind 的消费者领。
    await markOp((store.backend ?? store.db()), op.id, 'pending', 'wrong_pool_kind', { increment: false, log: (line: string) => log(cfg, line) });
    log(cfg, `[curate] WARN op id=${op.id} kind=${op.kind} 被合并池领到，已原样放回 pending`);
    return { kindMismatch: op.kind };
  }
  // 超限隔离重排：老账切成 <=clusterMaxSize 的子批重新入队，原账 done（明确写原因，不当 noop）。
  if (box?.replan && box.replan.length) {
    const n = await enqueueReplans(store.backend ?? store.db(), box.replan, (line: string) => log(cfg, line));
    await markOp((store.backend ?? store.db()), op.id, 'done', `oversized_replan:n=${n}`, { log: (line: string) => log(cfg, line) });
    return { skip: 'oversized_replan', replan: n } as MergeCommitResult;
  }
  if (box?.skip) {
    await markOp((store.backend ?? store.db()), op.id, 'done', box.skip, { log: (line: string) => log(cfg, line) });
    return { skip: box.skip };
  }
  if (box?.error) throw box.error;
  const answer = box?.answer;
  if (!answer) {
    const reasonKind = box?.kind === 'empty'
      ? 'empty_response'
      : box?.kind === 'reasoning_exhausted' ? 'reasoning_exhausted'
        : box?.kind === 'timeout' ? 'llm_timeout' : 'parse_fail';
    const bumped = await markOp((store.backend ?? store.db()), op.id, 'pending', `${reasonKind} ${String(box?.summary || '').slice(0, 300)}`, { log: (line: string) => log(cfg, line) });
    // 失败批照旧回 pending（attempts+1），下一轮重排段按 next_try_at<=now 领到；到 MAX_ATTEMPTS 就 dead。
    // 日志把「多少条、下轮还捞不捞」写清，别只留一句 parse_fail（2026-11-24 t-mwuaarcz-ere0）
    const members = Array.isArray(box?.cluster) ? box.cluster.length : 0;
    log(
      cfg,
      `[curate] FAIL batch=${batchLabel.slice(0, 12)} kind=${reasonKind} n=${members} attempts=${bumped?.attempts ?? '-'} `
        + `status=${bumped?.status || 'pending'} 下轮${bumped?.status === 'dead' ? '不再自动领（判死，等人工）' : '会被重排段领到'}`,
    );
    return { failed: reasonKind };
  }
  const ops = Array.isArray(answer.ops) ? answer.ops : [];
  if (!ops.length) {
    // 模型明确空 ops = 有效 noop：记缓存、终态 done，不耗 attempts。
    // 条目级也记成「整批显式无关」（noop + 同批组键），这是唯一允许整批记 noop 的情形。
    env.scheduler.putMergeResult(batchLabel, { v: 'noop', t: Date.now() });
    env.scheduler.putItemReview?.(reviewAdditionsFromOps(box.cluster as unknown as ReviewItem[], []));
    await markOp((store.backend ?? store.db()), op.id, 'done', 'noop', { log: (line: string) => log(cfg, line) });
    return { noop: true };
  }
  if (Array.isArray(box?.groups) && box.groups.length > 1) {
    return commitPackedMerge(op, box, ops);
  }
  const items = [...box.cluster as MemoryView[], ...candidateListFor(box.cluster as MemoryView[], activeSnap().list)]
    .map((m) => ({ id: String(m.id), text: String(m.text || '') }));
  const checked = validateOps(ops, items, {
    maxChars: Number(cfg.splitMaxChars) || 200,
    db: pendingDb(),
    batchId: batchLabel,
    log: (line: string) => log(cfg, line),
  });
  if (!checked.valid.length) {
    // F3：失败原因写进 last_error（计数），下一轮 prepare 拿它当 feedback 重问。
    // attempts 仍按原账走：每次 all_ops_invalid +1，第 5 次 dead（不自动清零）。
    const brief = invalidReasonsBrief(checked.invalid);
    await markOp((store.backend ?? store.db()), op.id, 'pending', `all_ops_invalid: ${brief}`, { log: (line: string) => log(cfg, line) });
    log(cfg, `[curate] all_ops_invalid batch=${batchLabel.slice(0, 12)} n=${checked.invalid.length} reasons=${brief}`);
    return { failed: 'all_ops_invalid' };
  }
  const applied = await applyAgentOps(checked.valid, { cluster: box.cluster as MemoryView[], dryRun: false, fp: batchLabel });
  const acted = applied.merged.length + applied.updated.length + applied.archived.length
    + applied.added.length + applied.split.length;
  env.scheduler.putMergeResult(batchLabel, { v: acted ? 'acted' : 'noop', t: Date.now() });
  // 条目级结论：只有模型明确点到的 id 才记；校验被拒/被写入闸挡下/没提到的一条不记
  env.scheduler.putItemReview?.(reviewAdditionsFromOps(box.cluster as unknown as ReviewItem[], checked.valid, {
    rejected: [
      ...checked.invalid.map((x) => ({ ids: x.ids })),
      ...applied.rejected as { ids?: unknown; id?: unknown }[],
    ],
  }));
  await markOp((store.backend ?? store.db()), op.id, acted ? 'done' : 'pending', acted ? null : 'noop', { log: (line: string) => log(cfg, line) });
  // 2026-11-24（t-mwuaarcz-ere0）：这批是原地重问过才拿到的提案就单列（retried / retry_kind），
  // 上层收尾把「成功 / 重试后成功 / 失败」分开数，别把重试混进首次成功里
  const retryCount = Number(answer.retries?.empty || 0) + Number(answer.retries?.parse || 0)
    + Number(answer.retries?.reasoning || 0);
  return {
    acted,
    applied,
    ...(retryCount > 0 ? { retried: true } : {}),
  };
}

  return {
    pipelineModeOf, startCompactPool, planPoolQueues,
    prepareMergeBatchOp, commitPackedMerge, commitMergeBatchOp,
  };
}
