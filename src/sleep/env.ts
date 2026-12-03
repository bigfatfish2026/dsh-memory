/**
 * 睡觉链的运行上下文：ctx/store/cfg/stateStore 与「怎么算预算/怎么取快照」这些函数句柄。
 *
 * 状态归属：轮级可变状态 inFlight / roundSnapshot /
 * mergeBatchCache / stageLogged 归 SlotScheduler，env 上不留副本；子模块不许各持一份。
 */
import { createBatchPlanner, cosine } from '../batch-planner.js';
import { DEFAULT_ITEM_REVIEW_NEIGHBORS } from '../item-review-cache.js';
import { runNotify } from '../shared/notify.js';
import { batchMaxCos } from '../cluster.js';
import { foldForMatch } from '../shared/entity-normalize.js';
import { tokensOf } from '../prefill.js';
import {
  estimateTokens, promptBudgetOf, logWindowOnce, packByTokens,
} from '../token-window.js';
import { stateOf } from './state-access.js';
import { snapshot } from './backup.js';
import { sleepOwnerOf } from './slots.js';
import { log } from './log.js';
import {
  batchFingerprint, splitAgentBatches, MEMORY_ITEM_OVERHEAD_TOKENS, SLEEP_PROMPT_SHELL_TOKENS,
} from './batching.js';
import { clusterMaxSizeOf } from './constants.js';
import { buildSleepClusters } from './organize.js';
import type { DatabaseSync } from 'node:sqlite';
import type { BatchPlanner, MemoryClusterItem } from '../batch-planner.js';
import type { PromptBudget } from '../token-window.js';
import type { MemoryRecord, MemoryView, SnapshotView } from '../store/types.js';
import type { VecView } from '../cluster.js';
import type { SleepStateStore } from '../sleep-state.js';
import type { createScheduler } from './scheduler.js';
import type { createLint } from './lint.js';
import type { createModelCalls } from './model-calls.js';
import type { createActions } from './actions.js';
import type { createLedgerGlue } from './ledger-glue.js';
import type { createAgentOps } from './agent-ops.js';
import type { createReplay } from './replay.js';
import type { createOrganize } from './organize.js';
import type { createOrganizeAgent } from './organize-agent.js';
import type { createIngest } from './ingest.js';
import type { createPool } from './pool.js';
import type { createPoolPass } from './pool-pass.js';
import type { createPasses } from './passes.js';

/** 一个整理时段（cfg.schedule 的成员）。 */
export interface SleepScheduleSlot {
  hour?: unknown;
  minute?: unknown;
  [key: string]: unknown;
}

/**
 * 睡觉链认的配置面：已知字段给类型，其余原样透传（上层还会加配置项）。
 * 必填项都是 schemastery 里有默认值的（index.ts 的 schema），这里不重复造默认值。
 */
export interface SleepCfg {
  storePath: string;
  notifyScript: string;
  sessionsRoot: string;
  archiveDir: string;
  backupDir: string;
  provider?: string;
  model?: string;
  reasoningEffort?: unknown;
  sleepLogFile?: string | null;
  sleepEnabled?: unknown;
  sleepPriceProbe?: unknown;
  priceClockFile?: string;
  sleepTools?: unknown;
  /**
   * 工具循环的累计上下文预算（2026-11-23）：同一次 askModel 里历史工具结果累计超过
   * tokens 后，旧结果只留带出处的相关片段。schema 与默认值在 src/index.ts；这里只列键。
   */
  sleepToolBudget?: {
    enabled?: unknown;
    tokens?: unknown;
    keepRecentRounds?: unknown;
    excerptChars?: unknown;
    maxExcerptLines?: unknown;
    [key: string]: unknown;
  };
  /** 定向查证的轮数提示（2026-11-23）：关掉 = 不注入提示，消息体与改前逐字节一致。 */
  sleepToolCheck?: {
    enabled?: unknown;
    rounds?: unknown;
    maxCallsPerRound?: unknown;
    [key: string]: unknown;
  };
  sleepSplitEnabled?: unknown;
  sleepDeferInPeak?: unknown;
  sleepSummaryNotify?: unknown;
  schedule?: unknown;
  hour?: unknown;
  minute?: unknown;
  checkIntervalMs?: number;
  selfTestMarker?: string;
  archiveNotify?: unknown;
  splitMaxChars?: unknown;
  organizeFunnelMode?: unknown;
  organizePipelineMode?: unknown;
  organizeBatchPackSize?: unknown;
  organizeBatchPackMinSpanDays?: unknown;
  organizeBatchPackMaxSpanDays?: unknown;
  /**
   * 增量复审的旧邻居上限（2026-11-23，t-mwszo19h-pqlj）：schema 与默认值在 src/index.ts，
   * 默认 DEFAULT_ITEM_REVIEW_NEIGHBORS = 8。全链只认这一处配置，别在调用点写死。
   */
  sleepItemReviewNeighbors?: unknown;
  /**
   * 本批「现有记忆」候选条数上限（2026-11-24，t-mwufb7x4-wj11）：schema 与默认值在 src/index.ts，
   * 默认 DEFAULT_MEMORY_CANDIDATE_CAP = 120，读坏退 MEMORY_CANDIDATE_CAP = 300。
   */
  sleepCandidateCap?: unknown;
  /**
   * 向量路进池资格上限（2026-11-24，backlog-bl-mwuf10gc-a948 推荐档）：schema 与默认值在 src/index.ts，
   * 默认 DEFAULT_VECTOR_TOP_N = 200；没配/读坏退 0 = 不限（cos>0 全收）。
   */
  sleepVectorTopN?: unknown;
  clusterQuestionMin?: unknown;
  /**
   * 合并簇成员数硬上限（2026-12-03，t-mx7ijtl9-e9qx）：schema 与默认值在 src/index.ts，
   * 默认 DEFAULT_CLUSTER_MAX_SIZE = 30。聚类 / 切批 / 复审扫描 / replay 隔离重排都读这一处。
   */
  clusterMaxSize?: unknown;
  funnelCheapMin?: unknown;
  funnelVectorCeil?: unknown;
  funnelMinPairCos?: unknown;
  funnelMinAvgCos?: unknown;
  funnelTimeWindowDays?: unknown;
  funnelMaxBatches?: unknown;
  conflictCheckEnabled?: unknown;
  /** 冲突预判（decision 桥）：默认关，关着时 runConflictCheck 与加这层之前一致。 */
  conflictDecide?: {
    enabled?: unknown;
    batchSize?: unknown;
    minConfidence?: unknown;
    timeoutMs?: unknown;
    baseUrl?: unknown;
    model?: unknown;
    [key: string]: unknown;
  };
  entityTidy?: { apply?: unknown; [key: string]: unknown };
  /**
   * co-player 重算的跑团库（S8）：空 = 按 storePath 同级推 sbi/kb/kb.db，DSH_SBI_DB 优先。
   * 只读打开，不在 sbi 库里写一个字节。
   */
  sbiDbPath?: string;
  pipeline?: {
    lintReview?: boolean;
    lintReviewTimeoutMs?: number;
    textLint?: boolean;
    ingestAck?: boolean;
    agentPipeline?: boolean;
    writeGate?: boolean;
    /** 段级信号是否硬拒（默认 false = 只记）；阶段二才开。 */
    splitSignalsStrict?: boolean;
    /** 不可拆出口（F1）：off / dry / on。 */
    unsplittableExit?: 'off' | 'dry' | 'on';
    /** LLM 流空闲超时与总时长兜底（F2），毫秒。 */
    llmIdleTimeoutMs?: number;
    llmCallTimeoutMs?: number;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

/** 宿主会话列表面：只认 id，其余原样透传。 */
export interface SleepSessionInfo {
  id?: string;
  [key: string]: unknown;
}

/** 宿主工具表里 chat_recall 的最小面。 */
export interface SleepToolHit {
  when?: string;
  text?: string;
  [key: string]: unknown;
}

/** 宿主 sessions 服务的最小面：只认 list()。 */
export interface SleepSessions {
  list?: () => SleepSessionInfo[];
  [key: string]: unknown;
}

/** 宿主 ctx 的最小面：取服务、打日志；桩 ctx 没有字段也不该炸。 */
export interface SleepCtx {
  get: (name: string) => SleepSessions;
  provide: (name: string, service: unknown) => unknown;
  logger?: { warn?: (line: string) => void; info?: (line: string) => void };
  tools?: {
    get?: (name: string) => {
      execute: (input: Record<string, unknown>) => Promise<{ hits?: SleepToolHit[] }> | { hits?: SleepToolHit[] };
    } | undefined;
  };
  [key: string]: unknown;
}

/** store 的最小面：睡觉链用到的读写与向量入口。 */
export interface SleepStore {
  backend?: import('../store/backend-async.js').BackendAsync<import('../store/sql/types.js').StoreDb>;
  db: () => DatabaseSync;
  listAll: () => MemoryView[];
  snapshot?: () => SnapshotView;
  vectorIndex?: () => Map<string, Float32Array>;
  backupTo?: (dst: string) => Promise<unknown>;
  typeOf: (m: MemoryView) => string;
  save: (text: unknown, tags: unknown, source: string | undefined, meta?: Record<string, unknown>) => Promise<unknown>;
  update: (id: string, patch?: Record<string, unknown>) => Promise<unknown>;
  archive: (id: string, reason?: string) => Promise<unknown>;
  merge: (ids: unknown, text: unknown, tags: unknown, meta?: Record<string, unknown>) => Promise<unknown>;
  recall?: (query: unknown, k: unknown, opts?: { caller?: string; session?: unknown; origin?: unknown; [key: string]: unknown }) => Promise<Array<Record<string, unknown>>>;
  gateStats?: () => { llm?: unknown; [key: string]: unknown };
  [key: string]: unknown;
}

/** 核心句柄：createSleepEnv 自己造的那部分。 */
export interface SleepEnvCore {
  ctx: SleepCtx;
  store: SleepStore;
  cfg: SleepCfg;
  stateStore: SleepStateStore;
  state: { lastRunAt: number; runs: number };
  sleepOwner: string;
  log: (line: string) => void;
  snapshot: (cfg: SleepCfg, s?: SleepStore) => Promise<string>;
  activeSnap: () => SnapshotView;
  funnelModeOf: () => string;
  batchPlannerOf: (budgetTokens?: number) => BatchPlanner;
  windowSessionOf: () => SleepSessionInfo | null;
  budgetOf: () => PromptBudget;
  push: (msg: string) => void;
  heartbeat: () => number;
  memoryBudgetTokens: (transcript?: string) => number;
  memoryTexts: (transcript?: string) => MemoryView[];
}

/** 装配完的 env：各段由 setupSleep 挂上，本文件只造核心句柄。 */
export interface SleepEnv extends SleepEnvCore {
  scheduler: ReturnType<typeof createScheduler>;
  lint: ReturnType<typeof createLint>;
  model: ReturnType<typeof createModelCalls>;
  actions: ReturnType<typeof createActions>;
  ledger: ReturnType<typeof createLedgerGlue>;
  agentOps: ReturnType<typeof createAgentOps>;
  replay: ReturnType<typeof createReplay>;
  organize: ReturnType<typeof createOrganize>;
  organizeAgent: ReturnType<typeof createOrganizeAgent>;
  ingest: ReturnType<typeof createIngest>;
  pool: ReturnType<typeof createPool>;
  poolPass: ReturnType<typeof createPoolPass>;
  passes: ReturnType<typeof createPasses>;
}

/**
 * 本批候选上限的兜底默认值：只决定「这一份 prompt 最多带多少条记忆」，不是 token 预算。
 * token 上限仍由 memoryBudgetTokens()（真实窗口）算，两者取先撞上的那个。
 *
 * 2026-11-24（t-mwufb7x4-wj11）：生产值改走配置 sleepCandidateCap（src/index.ts，默认 120）；
 * 配置缺失/读坏才退这个 300。理由：11-22 那一轮 188 次候选构造全是「实体命中=300」占满，
 * 向量与兜底一次没进，单条正文实测 122.6 字，300 条约 3.7 万 token，占 askModel 首轮输入 85%+。
 */
export const MEMORY_CANDIDATE_CAP = 300;

/** 配置没给/给坏时的默认候选上限（src/index.ts 的 sleepCandidateCap 同值）。 */
export const DEFAULT_MEMORY_CANDIDATE_CAP = 120;

/**
 * 候选上限 K 的唯一来源（2026-11-25，t-mwufux05-kykx 复核）：
 * K 只认配置 sleepCandidateCap —— 没配 = DEFAULT_MEMORY_CANDIDATE_CAP（120），读坏退 MEMORY_CANDIDATE_CAP（300），
 * 全链没有第二处硬编码的 K。方案文档 backlog-bl-mwuf10gc-a948 写的「K=120 / 所有档均装填 120 条」，
 * 说的就是这个默认值，不是一条独立的门槛，别在 pickCandidates / 回放脚本里另抄一个数。
 * 装填不足 K 是正常的：token 预算（memoryBudgetTokens）先撞上就少带，不硬凑 120。
 */
/** 保底名额占上限的比例（硬数 30%）：保底三路先锁这么多条，剩下的名额才给综合分。 */
export const MEMORY_BACKSTOP_RATIO = 0.3;

/**
 * 兜底窗口：候选没占满上限时只补最近这几天的条目，不再退回「把整库铺满」。
 * 2026-11-24（t-mwufb7x4-wj11 后续，backlog-bl-mwuf10gc-a948 推荐档）：7 → 1 天。
 * 回放 31 批：只缩这一项覆盖不打折（池仍 10,090）；跟向量 top N 一起收才把池压到 4,530。
 * 回滚（方案文档「回滚」节）：丢掉基线命中时先把这里恢复 7 天，退到「top 200 单项」。
 */
const MEMORY_RECENT_FALLBACK_DAYS = 1;
/** 保底窗口：最近这几天内的条目无条件锁进候选（比兜底窗口短，只保最新的那撮）。 */
const MEMORY_BACKSTOP_RECENT_DAYS = 3;
/** 综合分权重：hits / 向量余弦 / 新鲜度衰减 / 类型权重 / 置信度。 */
const MEMORY_SCORE_WEIGHTS = { hits: 0.4, cos: 0.3, fresh: 0.2, type: 0.07, conf: 0.03 } as const;
/**
 * 前两维的内部算法（2026-11-24，t-mwufb7x4-wj11 第 5 轮）：
 *   - 实体命中按「区分度」加权：一个实体在库里挂的条目越多，它的命中贡献越小。
 *     挂载条数 ≤ MEMORY_ENTITY_DECAY_MIN_MOUNT 的按 1 分（正常实体不该被压），超过才取 1/log2(2+挂载条数)。
 *     理由：`重启` / `main` / `origin` 这类泛实体一命中就是上千条，旧写法每条都记 1 分，等于不排序。
 *     选 log 而不是倒数：倒数是 1/n，挂 96 条的老实体直接归零，连正常条目也压没了
 *     （回放：倒数口径逐条查询召回 24.9%，阈值+log 口径 40.4%）。
 *   - 关键词命中：与 memory_recall 同一份分词（src/prefill.ts 的 tokensOf，store/search.ts 也用它），
 *     不另造一套。命中数封顶 3，免得长正文靠词多刷分。
 */
const MEMORY_ENTITY_DECAY_FULL = 4;
/** 挂载条数不超过这个数的实体算「正常实体」，不衰减（本机 active 的实体最多挂 96~100 条，20 是「明显泛」的分界）。 */
const MEMORY_ENTITY_DECAY_MIN_MOUNT = 20;
const MEMORY_KEYWORD_FULL = 3;
/** 前两维合并成「相关度」时各自的份额：实体 0.7、关键词 0.3。 */
const MEMORY_RELEVANCE_SHARE = { entity: 0.7, keyword: 0.3 } as const;
/** 类型权重：意见与观察最容易在去重/归因里被漏，给高一点。 */
const MEMORY_TYPE_WEIGHT: Record<string, number> = { opinion: 1, observation: 0.9, experience: 0.6, world: 0.5 };
/** hits 拿到满分需要命中的实体个数（不封顶，超过也按 1 计）。 */
const MEMORY_HITS_FULL = 4;
/** 新鲜度衰减的半衰期（天）：exp(-Δdays/该值)。 */
const MEMORY_FRESH_HALFLIFE_DAYS = 30;

/**
 * 本批候选上限：只认配置 sleepCandidateCap。
 *   - 没配（undefined / null）→ 新默认 DEFAULT_MEMORY_CANDIDATE_CAP（120）；
 *   - 配了但读坏（非有限数、<1、非数字）→ 退占位的旧默认 MEMORY_CANDIDATE_CAP（300），
 *     宁可多带也别在配置写错时把候选压成 0 条。
 * 与 itemReviewNeighborsOf 「读坏退默认」同一口径，只是这里多一档「没配 = 新默认」。
 */
export function candidateCapOf(cfg: { sleepCandidateCap?: unknown } | null | undefined): number {
  const raw = cfg?.sleepCandidateCap;
  if (raw === undefined || raw === null) return DEFAULT_MEMORY_CANDIDATE_CAP;
  const n = Math.floor(Number(raw));
  // 给坏（NaN / ±Infinity / <1 / 不是数）时退占位的旧默认 300，与「没配 = 新默认 120」区分开
  return Number.isFinite(n) && n >= 1 ? n : MEMORY_CANDIDATE_CAP;
}

/**
 * 向量路进池资格的上限条数（src/index.ts 的 sleepVectorTopN 同值，默认 200）。
 * 只决定「哪些条目凭余弦进候选池」，不改已有条目的余弦分：实体直接命中者一律进池并照算余弦。
 * 2026-11-24（t-mwufb7x4-wj11 后续）：以前 cos>0 就全收，active 的 9,780/9,786 条全进池，
 * 31 批平均打完分的池 10,090，其中绝大多数永远轮不到 K 个名额。
 */
export const DEFAULT_VECTOR_TOP_N = 200;

/**
 * 向量路 top N：只认配置 sleepVectorTopN。
 *   - 没配/配坏（NaN、负数、非数字、Infinity）→ 0 = 不限（恢复 cos>0 全收），
 *     与 candidateCapOf「读坏往宽松退」同一口径：配置写错时宁可多带，不把向量路关死。
 *   - 配了 ≥1 → 只放余弦降序前 N 条（实体直接命中者不算在 N 里，它们本来就进池）。
 */
export function vectorTopNOf(cfg: { sleepVectorTopN?: unknown } | null | undefined): number {
  const raw = cfg?.sleepVectorTopN;
  if (raw === undefined || raw === null) return DEFAULT_VECTOR_TOP_N;
  const n = Math.floor(Number(raw));
  return Number.isFinite(n) && n >= 1 ? n : 0;
}

/** 保底名额：上限的 30%，四舍五入向下取，至少 1 条。 */
function backstopQuotaOf(cap: number): number {
  return Math.max(1, Math.floor(cap * MEMORY_BACKSTOP_RATIO));
}

/** 一组向量的质心：缺向量、维度不一致的丢掉；一条都不可用返回 null。 */
function centroidOf(vecs: Array<Float32Array | undefined>): Float32Array | null {
  let dim = 0;
  const usable: Float32Array[] = [];
  for (const v of vecs) {
    if (!v?.length) continue;
    if (!dim) dim = v.length;
    if (v.length === dim) usable.push(v);
  }
  if (!usable.length) return null;
  const out = new Float32Array(dim);
  for (const v of usable) for (let i = 0; i < dim; i += 1) out[i] += v[i];
  return out;
}

/**
 * 增量复审的旧邻居上限：全链唯一口径（2026-11-23，t-mwszo19h-pqlj）。
 * 只认配置 sleepItemReviewNeighbors；没配/配坏就退 DEFAULT_ITEM_REVIEW_NEIGHBORS（8）。
 * batch-planner / pool / replay / organize 都从这里取，别在调用点写死数字。
 */
export function itemReviewNeighborsOf(cfg: { sleepItemReviewNeighbors?: unknown } | null | undefined): number {
  const n = Math.floor(Number(cfg?.sleepItemReviewNeighbors));
  return Number.isFinite(n) && n >= 0 ? n : DEFAULT_ITEM_REVIEW_NEIGHBORS;
}

/**
 * 候选判定与排序的唯一实现：memoryTexts（生产）与 scripts/replay-candidate-k.mjs（回放）共用一份，
 * 别在脚本里抄第二遍，否则回放出来的召回不对应生产。
 *
 * 入参都是已归一化好的东西：folded 是 foldForMatch(transcript)，vecOf 是 id→向量。
 * 返回：三路候选池（实体命中 ∪ 向量邻域 ∪ 最近兜底）+ 综合分降序 + 保底三路的顺序。
 */
export interface CandidateSelectOpts {
  /** 候选条数上限。 */
  cap: number;
  /** 当前时间（ms），回放要能钉死。 */
  now: number;
  /**
   * 向量路进池资格上限（cos>0 的非实体命中者只放余弦降序前 N 条）；0 / 不传 = 不限。
   * 生产由 vectorTopNOf(cfg) 给，回放脚本显式传，别在 selectCandidates 里自己读配置。
   */
  vectorTopN?: number;
}

export interface CandidateSelect {
  /** 实体命中条目（hits = 命中的实体个数，names = 命中的实体名）。 */
  entityHits: Array<{ m: MemoryView; hits: number; names: string[] }>;
  /** 向量邻域：id → 与命中质心的余弦（>0 才收）。 */
  vecOf: Map<string, number>;
  /** 兜底池：最近 MEMORY_RECENT_FALLBACK_DAYS 天内。 */
  recentIds: Set<string>;
  /** 候选池，按综合分降序。 */
  scored: Array<{ m: MemoryView; hits: number; keywords: number; score: number }>;
  /** 保底一：本批每个命中实体的最新一条，按 ts 倒序。 */
  newestPicks: MemoryView[];
  /** 保底二：最近 MEMORY_BACKSTOP_RECENT_DAYS 天的条目，按 ts 倒序。 */
  freshPicks: MemoryView[];
  /** 保底三（池内）：候选池里的 opinion/observation，按分降序。 */
  judgedPicks: MemoryView[];
  /** 补漏：候选池外的 opinion/observation（不命中实体、无向量邻域），按 ts 倒序，最多 quota 条。 */
  judgedOutside: MemoryView[];
}

export function selectCandidates(
  listed: MemoryView[], vecOfAll: Map<string, Float32Array>, folded: string, opts: CandidateSelectOpts,
): CandidateSelect {
  const { now } = opts;
  const hitCache = new Map<string, boolean>();
  const hitOf = (e: unknown): boolean => {
    const raw = String(e);
    let got = hitCache.get(raw);
    if (got === undefined) {
      const f = foldForMatch(raw);
      got = f.length >= 2 && folded.includes(f);
      hitCache.set(raw, got);
    }
    return got;
  };
  const tsOf = (m: MemoryView): number => {
    const t = Date.parse(String(m.ts || ''));
    return Number.isFinite(t) ? t : 0;
  };
  // 实体区分度：同一个实体在库里挂多少条（折叠名 → 条数）。全表扫一次，后面 O(1) 查。
  const entityMount = new Map<string, number>();
  for (const m of listed) {
    for (const e of m.entities || []) {
      const k = foldForMatch(e);
      if (k.length >= 2) entityMount.set(k, (entityMount.get(k) || 0) + 1);
    }
  }
  // 关键词：与 memory_recall 同一份分词（tokensOf）。query 一次，条目按 id 缓存。
  // 只在「实体命中 + 最近兜底」这个小池子上算——全表逐条分词在万条库上单次要好几秒，
  // memoryTexts 每个文件调一次，扛不住。
  const queryTokens = tokensOf(folded);
  const tokenOfItem = new Map<string, Set<string>>();
  const keywordHitsOf = (id: string): number => {
    if (!queryTokens.size) return 0;
    let toks = tokenOfItem.get(id);
    if (!toks) {
      const m = byId.get(id);
      if (!m) return 0;
      toks = tokensOf(`${m.text} ${(m.entities || []).join(' ')}`);
      tokenOfItem.set(id, toks);
    }
    let hit = 0;
    for (const t of queryTokens) if (toks.has(t)) hit += 1;
    return hit;
  };
  const byId = new Map(listed.map((m): [string, MemoryView] => [String(m.id), m]));

  // 1) 实体字面命中：记命中实体数与命中的具体实体（保底按实体分组要用）
  const entityHits: Array<{ m: MemoryView; hits: number; names: string[] }> = [];
  for (const m of listed) {
    const names = (m.entities || []).filter((e) => hitOf(e));
    if (names.length) entityHits.push({ m, hits: names.length, names: names.map((e) => String(e)) });
  }
  const hitIds = new Set(entityHits.map((x) => x.m.id));

  // 2) 向量邻域：命中条目的向量质心，余弦 > 0 的条目算邻域。
  //    2026-11-24（t-mwuiomo3-ujmd）：以前这里跳过实体直接命中者，它们拿不到余弦分，
  //    w.cos（0.3）那一维在命中集里恒为 0，只有邻域里的边缘条目吃得到，打分变成「命中集只看实体/新鲜度」。
  //    改成命中的也照算：命中集内按余弦区分「跟本批更近的命中」，不再一律当 0 分。
  //    2026-11-24（backlog-bl-mwuf10gc-a948 推荐档）：非命中者只放余弦降序前 vectorTopN 条，
  //    命中者不受 N 约束（它们本来就进池，余弦分照算）。两者合并在同一个 vecOf 里，
  //    vecOf 的语义仍是「凭余弦进池 + 供 scoreOf 打分」，别拆成两份平行实现。
  const centroid = centroidOf(entityHits.map((x) => vecOfAll.get(x.m.id)));
  const vecOf = new Map<string, number>();
  if (centroid) {
    const neighbors: Array<[string, number]> = [];
    for (const m of listed) {
      const v = vecOfAll.get(m.id);
      const cos = v ? cosine(v, centroid) : null;
      if (cos === null || cos <= 0) continue;
      if (hitIds.has(m.id)) vecOf.set(m.id, cos);
      else neighbors.push([m.id, cos]);
    }
    const topN = Math.floor(Number(opts.vectorTopN)) || 0;
    if (topN >= 1 && neighbors.length > topN) {
      // 只截邻域，不动 hitIds；同分按 id 排，回放可复现
      neighbors.sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
      neighbors.length = topN;
    }
    for (const [id, cos] of neighbors) vecOf.set(id, cos);
  }

  // 3) 兜底池：最近几天的条目（时间信息不可解析的不算）
  const recentCut = now - MEMORY_RECENT_FALLBACK_DAYS * 86400000;
  const recentIds = new Set(listed.filter((m) => tsOf(m) >= recentCut).map((m) => m.id));

  // 4) 综合分：相关度（实体区分度 0.7 + 关键词 0.3）+ 余弦 + 新鲜度 + 类型权重 + 置信度
  const w = MEMORY_SCORE_WEIGHTS;
  const share = MEMORY_RELEVANCE_SHARE;
  /** 实体分：每条命中实体的贡献按挂载条数衰减（超过阈值才 1/log2(2+n)），整段封顶 MEMORY_ENTITY_DECAY_FULL。 */
  const entityWeightOf = (m: MemoryView): number => {
    const names = hitNamesById.get(m.id);
    if (!names || !names.length) return 0;
    let sum = 0;
    for (const name of names) {
      const n = entityMount.get(foldForMatch(name)) || 1;
      sum += n <= MEMORY_ENTITY_DECAY_MIN_MOUNT ? 1 : 1 / Math.log2(2 + n);
    }
    return sum;
  };
  const scoreOf = (m: MemoryView, keywordHits: number): number => {
    const t = tsOf(m);
    const days = t ? (now - t) / 86400000 : MEMORY_FRESH_HALFLIFE_DAYS * 4;
    const fresh = Math.exp(-Math.max(0, days) / MEMORY_FRESH_HALFLIFE_DAYS);
    const typeW = MEMORY_TYPE_WEIGHT[String(m.type || '')] ?? MEMORY_TYPE_WEIGHT.world;
    const conf = Math.max(0, Math.min(1, Number(m.confidence) || 0));
    const entityScore = Math.min(entityWeightOf(m), MEMORY_ENTITY_DECAY_FULL) / MEMORY_ENTITY_DECAY_FULL;
    const keywordScore = Math.min(keywordHits, MEMORY_KEYWORD_FULL) / MEMORY_KEYWORD_FULL;
    const relevance = share.entity * entityScore + share.keyword * keywordScore;
    return w.hits * relevance
      + w.cos * (vecOf.get(m.id) || 0)
      + w.fresh * fresh
      + w.type * typeW
      + w.conf * conf;
  };
  const hitNamesById = new Map(entityHits.map((x): [string, string[]] => [x.m.id, x.names]));
  const hitsById = new Map(entityHits.map((x): [string, number] => [x.m.id, x.hits]));
  // 候选池：实体命中 ∪ 向量邻域 ∪ 最近兜底；关键词分只在这三路进池的条目上补算
  const keywordById = new Map<string, number>();
  for (const m of listed) {
    if (!hitIds.has(m.id) && !vecOf.has(m.id) && !recentIds.has(m.id)) continue;
    const hit = keywordHitsOf(m.id);
    if (hit > 0) keywordById.set(m.id, hit);
  }
  const scored = listed
    .filter((m) => hitIds.has(m.id) || keywordById.has(m.id) || vecOf.has(m.id) || recentIds.has(m.id))
    .map((m) => ({
      m,
      hits: hitsById.get(m.id) || 0,
      keywords: keywordById.get(m.id) || 0,
      score: scoreOf(m, keywordById.get(m.id) || 0),
    }))
    .sort((a, b) => b.score - a.score || tsOf(b.m) - tsOf(a.m) || String(a.m.id).localeCompare(String(b.m.id)));

  // 5) 保底一：本批命中的每个实体，保它名下最新的一条（按 ts）
  const newestByEntity = new Map<string, MemoryView>();
  for (const x of entityHits) {
    for (const name of x.names) {
      const cur = newestByEntity.get(name);
      if (!cur || tsOf(x.m) > tsOf(cur)) newestByEntity.set(name, x.m);
    }
  }
  // 注意别在这里写 `const newestPicks = [...newestByEntity.entries()]…`：打包器会把后面同作用域里的
  // `outsideAll` / `judgedOutside` 往前挪进同一个折叠表达式，值多算一遍就对不上了（2026-11-24 踩过）。
  const newestPairs = [...newestByEntity.entries()].sort((a, b) => tsOf(b[1]) - tsOf(a[1]));
  const newestPicks = newestPairs.map((pair) => pair[1]);

  // 6) 保底二：最近 MEMORY_BACKSTOP_RECENT_DAYS 天的条目，按 ts 倒序
  const backstopCut = now - MEMORY_BACKSTOP_RECENT_DAYS * 86400000;
  const freshPicks = listed.filter((m) => tsOf(m) >= backstopCut).sort((a, b) => tsOf(b) - tsOf(a));

  // 7) 保底三：意见/观察类，按分降序。它们若不在候选池里（不命中实体、也没有向量邻域），
  //    也要锁几条进来——旧口径下这类条目只靠 hits 排序，永远排在原理型事实后面被挤掉
  const isJudged = (m: MemoryView): boolean => m.type === 'opinion' || m.type === 'observation';
  const judgedPicks = scored.filter((x) => isJudged(x.m)).map((x) => x.m);
  // 池外：用普通 for 循环收，不用 filter(...).sort(...) —— 打包器会把后面同作用域的表达式折进来，
  // 那边外侧变量还处于 TDZ，结果和多算一遍对不上（2026-11-24 踩过）。
  const judgedOutside: MemoryView[] = [];
  for (const m of listed) {
    if (isJudged(m) && !hitIds.has(m.id) && !vecOf.has(m.id)) judgedOutside.push(m);
  }
  judgedOutside.sort((a, b) => tsOf(b) - tsOf(a));
  // 2026-11-24：补漏也要受「保底三路合计 ≤ K 的 30%」约束。以前这里不设上限，
  // 库里 597 条 opinion/observation 又不是同批实体命中时会一路 take 到把 120 个名额吃满，
  // 打分那条路一个名额都轮不到（回放实测：所有打分档位召回都卡在 3.4% 不动）。
  // 2026-11-25（t-mwufux05-kykx）：这里的 120 只是当时那次回放的上限，真正生效的 cap 由
  // pickCandidates 的 opts.cap 传进来（= candidateCapOf(cfg)，唯一来源 sleepCandidateCap）。

  return { entityHits, vecOf, recentIds, scored, newestPicks, freshPicks, judgedPicks, judgedOutside };
}

/** pickCandidates 的入参：上限 + 当前时间；保底名额一律由 backstopQuotaOf(cap) 算（30%）。 */
export interface PickCandidatesOpts {
  cap: number;
  now: number;
}

/**
 * 在候选池上按「保底先占 → 打分填满 → 兜底补空」挑出这一批送模型的条目。
 * 与 selectCandidates 同一份口径，回放脚本也调它。
 *
 * 2026-11-25（t-mwufux05-kykx）：cap 是唯一门槛，由调用方传 candidateCapOf(cfg) 的结果，
 * 本函数与内存里都不留第二个 K；保底 quota 由 backstopQuotaOf(cap) 随 cap 变（30%）。
 * 装了不到 cap 条是正常的（兜底池不够 / 后面 token 装填再截），不补凑。
 */
export function pickCandidates(
  sel: CandidateSelect, listed: MemoryView[], opts: PickCandidatesOpts,
): { picked: MemoryView[]; locked: number; afterEntity: number; afterRecent: number; afterType: number; afterScore: number } {
  const { cap } = opts;
  const quota = backstopQuotaOf(cap);
  const picked: MemoryView[] = [];
  const seen = new Set<string>();
  const take = (m: MemoryView | undefined): boolean => {
    if (!m || seen.has(m.id)) return true;
    if (picked.length >= cap) return false;
    seen.add(m.id);
    picked.push(m);
    return true;
  };
  /**
   * 保底锁位：不看分数，先占名额；名额用完就不再锁（返回 true 表示这路放开了）。
   * primary=false 的（池外的类型保底）只受上限约束、不占 30% 锁位。
   */
  let locked = 0;
  const lock = (m: MemoryView, primary: boolean): boolean => {
    if (seen.has(m.id)) return false;
    if (primary && locked >= quota) return true;
    if (picked.length >= cap) return false;
    seen.add(m.id);
    picked.push(m);
    // 只给「本批确实相关」的条目（primary）占锁位：池外的类型保底是补漏，不挤占 30%
    if (primary) locked += 1;
    return false;
  };

  for (const m of sel.newestPicks) if (lock(m, true)) break;
  const afterEntity = picked.length;
  // 池外的类型保底跟在实体保底后面、最近 3 天前面：它只受上限约束、不占锁位，
  // 但也不能排到最后——"最近 3 天"路足够多时会把上限塞满，排后面就等于永远进不来。
  // 补漏受同一 30% 预算约束（不占 locked，但最多用掉剩余名额）
  let outsideTaken = 0;
  for (const m of sel.judgedOutside) {
    if (picked.length >= cap) break;
    if (outsideTaken >= Math.max(0, quota - locked)) break;
    if (seen.has(m.id)) continue;
    if (!take(m)) break;
    outsideTaken += 1;
  }
  for (const m of sel.freshPicks) if (lock(m, true)) break;
  const afterRecent = picked.length;
  // 保底三（池内）：本批相关的意见/观察占锁位
  for (const m of sel.judgedPicks) if (lock(m, true)) break;
  const afterType = picked.length;
  for (const x of sel.scored) {
    if (picked.length >= cap) break;
    take(x.m);
  }
  const afterScore = picked.length;
  // 保底全空时：最近兜底池按 ts 倒序补（候选空时至少不让 prompt 空转）
  if (picked.length < cap) {
    const recent = listed.filter((m) => sel.recentIds.has(m.id)).sort((a, b) => {
      const x = Date.parse(String(a.ts || '')); const y = Date.parse(String(b.ts || ''));
      return (Number.isFinite(y) ? y : 0) - (Number.isFinite(x) ? x : 0);
    });
    for (const m of recent) if (!take(m)) break;
  }
  return { picked, locked, afterEntity, afterRecent, afterType, afterScore };
}

export function createSleepEnv(ctx: SleepCtx, store: SleepStore, cfg: SleepCfg): SleepEnvCore {
  const stateStore = stateOf(cfg);
  // 轮级可变状态（inFlight / roundSnapshot / mergeBatchCache / stageLogged）不在这里：
  // 2026-11-15 起归 SlotScheduler，env 只放不可变句柄与函数。
  const env = {
    ctx,
    store,
    cfg,
    stateStore,
    state: { lastRunAt: 0, runs: 0 },
    sleepOwner: sleepOwnerOf(),
    log: (line: string) => log(cfg, line),
    snapshot: (_cfg: SleepCfg, s?: SleepStore) => snapshot(cfg, s || store),
  };

  /** 活跃视图：优先 store.snapshot()；假 store / 老接口退回 listAll + vectorIndex。 */
  function activeSnap(): SnapshotView {
    if (typeof store.snapshot === 'function') return store.snapshot();
    const list = store.listAll().filter((m) => (m.status || 'active') === 'active');
    return {
      list,
      byId: new Map(list.map((m) => [String(m.id), m])),
      vecOf: typeof store.vectorIndex === 'function' ? store.vectorIndex() : new Map(),
    } as unknown as SnapshotView;
  }

  /** 候选漏斗开关：只认 off/l0/l1/l2/on，写错按 off（不偷偷改行为）。 */
  function funnelModeOf(): string {
    const m = String(cfg.organizeFunnelMode || 'off').toLowerCase();
    return ['off', 'l0', 'l1', 'l2', 'on'].includes(m) ? m : 'off';
  }

  /** 三处「聚类→切批→查缓存→挑批」共用这一个 planner。 */
  function batchPlannerOf(budgetTokens?: number): BatchPlanner {
    // 成员数硬上限：聚类、token 切批、增量复审扫描、packBatches 全部同一个值。
    const maxItems = clusterMaxSizeOf(cfg);
    return createBatchPlanner({
      mode: funnelModeOf(),
      clusterOf: (items: MemoryClusterItem[], vecOf) => buildSleepClusters(cfg, items, vecOf),
      splitBatches: (opts) => splitAgentBatches({ ...opts, maxItems }),
      fingerprint: (cluster) => batchFingerprint(cluster),
      batchMaxCos: (cluster, vecOf) => batchMaxCos(cluster as unknown as MemoryRecord[], vecOf as unknown as VecView),
      budgetTokens,
      minScore: Number(cfg.clusterQuestionMin) || 0.78,
      cheapMin: Number(cfg.funnelCheapMin ?? 0.3),
      vectorCeil: Number(cfg.funnelVectorCeil ?? 0.85),
      minPairCos: Number(cfg.funnelMinPairCos ?? 0.78),
      minAvgCos: Number(cfg.funnelMinAvgCos ?? 0.8),
      timeWindowDays: Number(cfg.funnelTimeWindowDays ?? 180),
      maxBatches: Number(cfg.funnelMaxBatches ?? 0),
      maxItems,
      packSize: Number(cfg.organizeBatchPackSize ?? 0),
      packMinSpanDays: Number(cfg.organizeBatchPackMinSpanDays ?? 1),
      packMaxSpanDays: Number(cfg.organizeBatchPackMaxSpanDays ?? 30),
      itemNeighborLimit: itemReviewNeighborsOf(cfg),
      log: (line) => log(cfg, line),
    });
  }

  function windowSessionOf(): SleepSessionInfo | null {
    try {
      const live = ctx.get('sessions')?.list?.();
      if (!Array.isArray(live) || live.length === 0) return null;
      return live.find((s) => String(s?.id || '').startsWith('session-')) || live[live.length - 1] || null;
    } catch {
      return null;
    }
  }

  /** 所有按窗口算预算的地方都走这里：顺手把窗口日志（warn，进程内一次）打出来。 */
  function budgetOf(): PromptBudget {
    const session = windowSessionOf();
    logWindowOnce(ctx, cfg, session, { logUnknown: true });
    return promptBudgetOf(ctx, cfg, { session });
  }

  function push(msg: string): void {
    // 2026-11-16：睡觉链这处同一个洞（同步 try 抓不到异步 ENOENT），一起收给 runNotify。
    runNotify({ script: cfg.notifyScript, args: [msg], label: 'sleep', log: (line) => log(cfg, line) });
  }

  /**
   * 心跳续租：只有本进程写下的 runningAt 才续，不覆盖别的实例的锁。
   * 顺手把缺的 owner 补上（老 state 跑起来后也有主了）。
   */
  function heartbeat(): number {
    try {
      const fresh = stateStore.load();
      if (!Number(fresh.runningAt)) return Date.now();
      stateStore.patch({ heartbeatAt: Date.now(), owner: fresh.owner || env.sleepOwner });
    } catch {
      /* 状态文件写不进不影响干活 */
    }
    return Date.now();
  }

  /** 按 token 算现有记忆能塞多少：窗口 − 输出预留 − 本次会话记录。 */
  function memoryBudgetTokens(transcript = ''): number {
    const { window, budget } = budgetOf();
    if (!window) return Infinity;
    const shell = estimateTokens(transcript) + SLEEP_PROMPT_SHELL_TOKENS;
    return Math.max(0, budget - shell);
  }

  /**
   * 本批现有记忆候选：先筛后装，装的是「打分取 top K + 保底」。
   *
   * 2026-11-20：以前按 token 预算把整库等距铺满（一轮 47 个文件各拼一份，sleep:askModel
   * 单次输入 81.5 万 token，其中 listing 74 万）。改成先筛后装。
   * 2026-11-24（t-mwufb7x4-wj11）：旧写法三路「先到先得」——实体命中按 hits 排序硬塞到 300 满，
   * 向量与兜底整段跳过（11-22 那一轮 188 次候选构造全是实体命中占满）。现在三路进同一个池：
   *   - 候选池：实体字面命中（foldForMatch 折叠后比较）+ 这些条目的向量邻域（命中向量取质心算余弦）
   *     + 最近 MEMORY_RECENT_FALLBACK_DAYS 天的兜底，各自记录来源；
   *   - 打分：hits / 余弦 / 新鲜度衰减 / 类型权重 / 置信度 加权（MEMORY_SCORE_WEIGHTS），按分降序；
   *   - 保底（先占名额，锁死不被分数挤掉）：每个命中实体的最新一条 + 最近 MEMORY_BACKSTOP_RECENT_DAYS
   *     天的条目 + opinion/observation 类型条目，三路合计不超过上限的 MEMORY_BACKSTOP_RATIO（30%）；
   *   - 上限：配置 sleepCandidateCap（src/index.ts，默认 120），没配走 120、配坏退 MEMORY_CANDIDATE_CAP（300）；
   *     token 上限仍走 memoryBudgetTokens()（token-window 的真实窗口），两者取先撞上的那个。
   *
   * 跨主题的重复在这一层看不见：不在这里补，阶段二 organizePass（src/sleep/passes.ts:192）
   * 会把全库聚成小批逐批问模型，去重是那一层的活。
   */
  function memoryTexts(transcript = ''): MemoryView[] {
    const budget = memoryBudgetTokens(transcript);
    const snap = activeSnap();
    const listed = snap.list;
    const cap = candidateCapOf(cfg);
    const quota = backstopQuotaOf(cap);
    const folded = foldForMatch(transcript);
    const now = Date.now();
    const sel = selectCandidates(listed, snap.vecOf, folded, { cap, now, vectorTopN: vectorTopNOf(cfg) });
    const { scored } = sel;
    const { picked, locked, afterEntity, afterRecent, afterType, afterScore } = pickCandidates(sel, listed, { cap, now });

    // 10) 按窗口预算装：窗口未知（Infinity）时整份候选都带，条数已被上限压住；
    //     窗口已知但一条都装不下时交空表（旧行为：预算 0 什么都取不到）
    let packed: MemoryView[];
    if (!Number.isFinite(budget)) packed = picked;
    else if (budget <= 0) packed = [];
    else packed = packByTokens(picked, {
      budget,
      textOf: (m) => String(m.text || ''),
      overhead: MEMORY_ITEM_OVERHEAD_TOKENS,
    }).picked;

    const decile = (p: number): string => {
      if (!scored.length) return '0';
      const idx = Math.min(scored.length - 1, Math.floor(scored.length * p));
      return scored[idx].score.toFixed(3);
    };
    log(
      cfg,
      `[sleep] 现有记忆候选 实体命中=${afterEntity} 保底最近=${afterRecent - afterEntity}`
        + ` 保底类型=${afterType - afterRecent} 打分=${afterScore - afterType}`
        + ` 兜底=${picked.length - afterScore} 保底锁=${locked}/${quota} 池=${scored.length}`
        + ` 词命中=${scored.filter((x) => x.keywords > 0).length}`
        + ` 传入=${packed.length} 上限=${cap}`
        + ` 分数P50=${decile(0.5)} P90=${decile(0.9)} 最低=${decile(1)}`
        + ` hits≥${MEMORY_HITS_FULL}=${scored.filter((x) => x.hits >= MEMORY_HITS_FULL).length}`
        + ` 预算=${Number.isFinite(budget) ? Math.round(budget) : '未知'}`,
    );
    return packed;
  }

  // 段位（scheduler / lint / …）由 setupSleep 按依赖顺序挂上；这里先按最终形状交出去。
  return Object.assign(env, {
    activeSnap,
    funnelModeOf,
    batchPlannerOf,
    windowSessionOf,
    budgetOf,
    push,
    heartbeat,
    memoryBudgetTokens,
    memoryTexts,
  });
}
