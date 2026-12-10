/**
 * 队列 + 池的调度器：起 ingest / curate / split / compact 四路池 → 等空 → 汇总。
 */
import path from 'node:path';
import { consumeSplitOpsWithRecheck } from '../pipeline-split.js';
import { createSplitVerdictCache } from '../split-verdict-cache.js';
import {
  claimChannelOps, reapChannelOps, channelStats, markOp, failFile, hasIngestTables, LEASE_MS,
} from '../ingest-index.js';
import { createChannelPool, createWriteLock } from '../pool.js';
import { kindsOfPool } from '../kind-handlers.js';
import { discardCountOf } from '../write-gate.js';
import { llmOf } from '../llm-service.js';
import {
  ingestLoadSnapshot, selectIngestConcurrency, selectCurateConcurrency,
  formatIngestAdaptiveLog, formatStageAdaptiveLog, formatPoolSummary,
} from '../concurrency.js';
import { dayKey } from './slots.js';
import {
  readItemReviewCache, mergeItemReviewCache, persistItemReviewCache,
} from '../item-review-cache.js';
import { runObservationPass } from './observation-pass.js';
import type { ObservationPassOutcome, ObservationPassStore } from './observation-pass.js';
import type { AskObservationResult } from './model-calls.js';
import type { DatabaseSync } from 'node:sqlite';
import { backendTarget } from '../store/backend-target.js';
import type { ChannelPoolOptions } from '../pool.js';
import type { ConcurrencyPick } from '../concurrency.js';
import type { SleepCfg, SleepCtx, SleepStore } from './env.js';
import type { SleepStateStore } from '../sleep-state.js';
import type { createPool } from './pool.js';
import type { createOrganize } from './organize.js';
import type { createIngest } from './ingest.js';
import type { createPasses } from './passes.js';
import type { createScheduler } from './scheduler.js';
import type { PoolRowLike, MergeCommitResult } from './pool.js';
import type { DueOp } from '../ingest-index.js';
import type { PreparedFile } from './ingest.js';
import type { MergeBox } from './pool.js';
import type { CacheValue } from '../organize-cache.js';

/** 本轮落库计数。 */
interface TotalResult {
  added: unknown[];
  merged: unknown[];
  updated: unknown[];
  archived: unknown[];
  rejected: unknown[];
  conflictCheck: unknown[];
  [key: string]: unknown;
}

/** ingest 通道的计数。 */

/** curate 通道的计数。 */
interface CurateStats {
  batches: number;
  planned: number;
  cached: number;
  merge: number;
  updated: number;
  archived: number;
  added: number;
  splitQueued: number;
  failed: number;
  /** 原地重问 1 次后才拿到提案的批数（不含在首次成功里，2026-11-24 t-mwuaarcz-ere0）。 */
  retried: number;
  /** 回队等下一轮重排的批数（parse_fail / 提案全被挡，attempts+1）。 */
  requeued: number;
  split?: Record<string, unknown>;
}

/** 池结果（channelStats 的形状）。 */
interface PoolLanded {
  ok?: boolean;
  phase?: string;
  error?: unknown;
  value?: { one?: { events?: unknown; cand?: unknown; chars?: unknown } };
}

/** 本文件用到的 env 面。 */
interface PoolPassEnv {
  ctx: SleepCtx;
  store: SleepStore;
  cfg: SleepCfg;
  stateStore: SleepStateStore;
  /** 本轮是谁在跑（bootId:pid:starttime），curate_run 记账要写它。 */
  sleepOwner: string;
  log: (line: string) => void;
  push: (msg: string) => void;
  snapshot: (cfg: SleepCfg, store: SleepStore) => Promise<string>;
  scheduler: ReturnType<typeof createScheduler>;
  ledger: { pendingDb: () => DatabaseSync | null };
  organize: ReturnType<typeof createOrganize>;
  ingest: ReturnType<typeof createIngest>;
  pool: ReturnType<typeof createPool>;
  passes: ReturnType<typeof createPasses>;
  /** observation 提炼的模型入口（worker 只用到 askObservation）。 */
  model?: { askObservation: (system: string, user: string) => Promise<AskObservationResult> };
}

export function createPoolPass(env: PoolPassEnv) {
  const { ctx, store, cfg, stateStore, sleepOwner } = env;
  const log = (_c: SleepCfg, line: string) => env.log(line);
  const snapshot = (...a: Parameters<PoolPassEnv['snapshot']>) => env.snapshot(...a);
  const pendingDb = (...a: Parameters<PoolPassEnv['ledger']['pendingDb']>) => env.ledger.pendingDb(...a);
  const persistOrganizeCache = (...a: Parameters<ReturnType<typeof createOrganize>['persistOrganizeCache']>) => env.organize.persistOrganizeCache(...a);
  const shortErr = (...a: Parameters<ReturnType<typeof createIngest>['shortErr']>) => env.ingest.shortErr(...a);
  const emptyActionResult = (...a: Parameters<ReturnType<typeof createIngest>['emptyActionResult']>) => env.ingest.emptyActionResult(...a);
  const mergeInto = (...a: Parameters<ReturnType<typeof createIngest>['mergeInto']>) => env.ingest.mergeInto(...a);
  const prepareOneFile = (...a: Parameters<ReturnType<typeof createIngest>['prepareOneFile']>) => env.ingest.prepareOneFile(...a);
  const commitOneFile = (...a: Parameters<ReturnType<typeof createIngest>['commitOneFile']>) => env.ingest.commitOneFile(...a);
  const startCompactPool = (...a: Parameters<ReturnType<typeof createPool>['startCompactPool']>) => env.pool.startCompactPool(...a);
  const planPoolQueues = (...a: Parameters<ReturnType<typeof createPool>['planPoolQueues']>) => env.pool.planPoolQueues(...a);
  const prepareMergeBatchOp = (...a: Parameters<ReturnType<typeof createPool>['prepareMergeBatchOp']>) => env.pool.prepareMergeBatchOp(...a);
  const commitMergeBatchOp = (...a: Parameters<ReturnType<typeof createPool>['commitMergeBatchOp']>) => env.pool.commitMergeBatchOp(...a);
  const legacySleepPass = (...a: Parameters<ReturnType<typeof createPasses>['legacySleepPass']>) => env.passes.legacySleepPass(...a);

  let pooledSleepPass: (opts?: { dryRun?: boolean; sinceHours?: number }) => Promise<Record<string, unknown>>;

/**
 * 队列 + 池的调度器（2026-11-14 维护者拍板）：
 * 起几个池 → 等它们都空 → 汇总。三个通道各领各的活，一个池卡住不拖死别的。
 */
pooledSleepPass = async function pooledSleepPass({ dryRun = false, sinceHours = 0 }: { dryRun?: boolean; sinceHours?: number } = {}): Promise<Record<string, unknown>> {
  if (!env.scheduler.beginPass()) return { skipped: 'busy' };
  const started = Date.now();
  const target = store.backend ?? backendTarget(store.db());
  const db = store.db();
  // 「拒绝」以 discards 真实落账为准：开头/收尾各数一次，差值就是本轮新增。
  // 提案打回（applied.rejected）另列，别再把两个口径写成同一个数。
  const discardsBefore = await discardCountOf(target);
  try {
    const st = stateStore.load();
    const since = sinceHours > 0
      ? Date.now() - sinceHours * 3600000
      : Number(st.lastSleepAt) || Date.now() - 24 * 3600000;
    if (!(await hasIngestTables(target))) {
      log(cfg, '[pool] 库里缺 ingest_files/pending_ops，pool 模式回退 legacy 路径');
      return await legacySleepPass({ dryRun, sinceHours });
    }

    if (cfg.pipeline?.agentPipeline !== true) {
      log(cfg, '[pool] pipeline.agentPipeline!=true：pool 模式的 curate 通道固定走 MergeAgent（回滚请切 organizePipelineMode=legacy）');
    }
    if (cfg.pipeline?.ingestAck === false) {
      log(cfg, '[pool] pipeline.ingestAck=false：pool 模式统一按文件 ack 入库（队列只认 ingest_files 的账）');
    }
    // 一轮只取一次负载快照：三个通道共用，批与批之间不重算，路数不抖。
    const roundSnapshot = env.scheduler.setRoundSnapshot(ingestLoadSnapshot());
    const ingestPick = selectIngestConcurrency(cfg, roundSnapshot);
    const curatePickV = selectCurateConcurrency(cfg, roundSnapshot);
    const concOf = (pick: ConcurrencyPick) => pick.conc;
    log(
      cfg,
      `[pool] 轮开始 mode=pool ingest=${concOf(ingestPick)}/${ingestPick.cap} curate=${concOf(curatePickV)}/${curatePickV.cap}` +
        ` 自适应=${ingestPick.adaptive ? 'on' : 'off'}`,
    );
    if (ingestPick.adaptive) log(cfg, formatIngestAdaptiveLog(ingestPick));
    if (curatePickV.adaptive) log(cfg, formatStageAdaptiveLog('curate', curatePickV));

    // ① 规划：只入队，不消费
    const planned = await planPoolQueues(target, { dryRun, lastSleepAt: since });
    log(
      cfg,
      `[pool] 规划 文件 ${planned.files}（入队 ${planned.ingest}） 合并批 ${planned.batches}（入队 ${planned.merge}，缓存跳过 ${planned.cached}）` +
        ` 待拆 ${planned.split} 实体整理 ${planned.tidy || 0} legacy_acked=${planned.legacy}`,
    );

    const total: TotalResult = { ...emptyActionResult(), conflictCheck: [] };
    const ingestStats = {
      scanned: planned.files, processed: 0, done: 0, failed: 0, queued: 0, dead: 0, events: 0, cand: 0, chars: 0,
    };
    const curateStats: CurateStats = {
      batches: 0, planned: planned.merge, cached: planned.cached, merge: 0, updated: 0, archived: 0, added: 0,
      splitQueued: 0, failed: 0, retried: 0, requeued: 0,
    };
    const mergeCache = env.scheduler.mergeCache();

    // ② 有活才备份
    let backup = '';
    // 计数口径跟各池领活一致（2026-12-01 F5）：curate 通道里 merge_batch 与 split_item 是两条
    // 独立的线，remaining 只数自己的 kind，别把对方算成「还有活」导致池空转。
    const [ingestLeft, curateLeft, splitLeft, compactLeft] = await Promise.all([
      channelStats(target, 'ingest'),
      channelStats(target, 'curate', { kinds: kindsOfPool('merge') }),
      channelStats(target, 'curate', { kinds: ['split_item'] }),
      channelStats(target, 'compact'),
    ]);
    const left = { ingest: ingestLeft, curate: curateLeft, split: splitLeft, compact: compactLeft };
    const hasWork = (left.ingest.pending || 0) + (left.curate.pending || 0)
      + (left.split.pending || 0) + (left.compact.pending || 0) > 0;
    if (!dryRun && hasWork) backup = await snapshot(cfg, store);

    // ③ 起池：ingest / curate(merge) / split / compact 四路并发，写库共用一把闸
    const writeLock = createWriteLock();
    const poolLog = (line: string) => log(cfg, line);

    const ingestPool = createChannelPool({
      channel: 'ingest',
      concurrency: concOf(ingestPick),
      writeLock,
      log: poolLog,
      claim: async (n: number, exclude: number[]) => await claimChannelOps(target, 'ingest', n, { leaseMs: LEASE_MS, exclude }) as unknown as PoolRowLike[],
      reap: () => reapChannelOps(target, { leaseMs: LEASE_MS, channel: 'ingest' }),
      remaining: async () => (await channelStats(target, 'ingest')).pending,
      prepare: (op: PoolRowLike) => prepareOneFile(String(op.payload?.path || op.dedupeKey || '')),
      commit: async (op: PoolRowLike, prepared: unknown) => {
        const one = await commitOneFile(prepared as PreparedFile, { dryRun });
        await markOp(target, op.id, 'done', null, { dryRun, log: poolLog });
        ingestStats.processed += 1;
        ingestStats.done += 1;
        ingestStats.events += Number(one.events) || 0;
        ingestStats.cand += Number(one.cand) || 0;
        ingestStats.chars += Number(one.chars) || 0;
        mergeInto(total, one);
        return { one };
      },
      release: async (op: PoolRowLike, error: unknown) => {
        const path0 = String(op.payload?.path || op.dedupeKey || '');
        if (!path0) {
          await markOp(target, op.id, 'dead', 'payload 缺 path', { dryRun, log: poolLog });
          ingestStats.dead += 1;
          return { dead: true };
        }
        // failFile 自己会把这个 ingest_file 账 attempts+1、dead 或回 pending，别再补一刀
        const f = await failFile(target, path0, error, { dryRun, log: poolLog });
        ingestStats.failed += 1;
        if (f.status === 'dead') { ingestStats.dead += 1; return { dead: true }; }
        ingestStats.queued += 1;
        return { queued: true };
      },
      // 逐文件行在落地那一刻打（和 legacy 同一形状），item/box/result 是池按位置传的
      onLanded: (item: PoolRowLike, _box: unknown, result: PoolLanded | undefined, _index: number, ms: number) => {
        const base = path.basename(String(item?.payload?.path || item?.dedupeKey || '')) || '(unknown)';
        if (result?.ok) log(cfg, `[ingest] file=${base} ok=${Number(result.value?.one?.events) || 0} ms=${ms}`);
        else log(cfg, `[ingest] file=${base} FAIL ${result?.phase || 'error'}: ${shortErr(result?.error)}`);
      },
    } as unknown as ChannelPoolOptions);

    const mergePool = createChannelPool({
      channel: 'curate',
      concurrency: concOf(curatePickV),
      writeLock,
      log: poolLog,
      claim: async (n: number, exclude: number[]) => await claimChannelOps(target, 'curate', n, { leaseMs: LEASE_MS, kinds: kindsOfPool('merge'), exclude }) as unknown as PoolRowLike[],
      reap: () => reapChannelOps(target, { leaseMs: LEASE_MS, channel: 'curate' }),
      remaining: async () => (await channelStats(target, 'curate', { kinds: kindsOfPool('merge') })).pending,
      prepare: prepareMergeBatchOp,
      commit: async (op: PoolRowLike, box: unknown) => {
        const out: MergeCommitResult = await commitMergeBatchOp(op as unknown as DueOp, box as MergeBox);
        if (out?.applied) {
          curateStats.merge += out.applied.merged.length;
          curateStats.updated += out.applied.updated.length;
          curateStats.archived += out.applied.archived.length;
          curateStats.added += out.applied.added.length;
          curateStats.splitQueued += out.applied.split.length;
          total.merged.push(...out.applied.merged);
          total.updated.push(...out.applied.updated);
          total.archived.push(...out.applied.archived);
          total.added.push(...out.applied.added);
          total.rejected.push(...out.applied.rejected);
        }
        curateStats.batches += 1;
        // 2026-11-24（t-mwuaarcz-ere0）：失败批（parse_fail 等，已回队等下一轮）不再偷偷算进成功；
        // 原地重问后才拿到的提案单列 retried。
        if (out?.failed) { curateStats.failed += 1; curateStats.requeued += 1; }
        else if (out?.retried) curateStats.retried += 1;
        return out;
      },
      release: async (op: PoolRowLike, error: unknown) => {
        await markOp(target, op.id, 'pending', shortErr(error), { log: poolLog });
        curateStats.failed += 1;
        return { failed: true };
      },
      onLanded: (item: PoolRowLike, _box: unknown, result: PoolLanded | undefined, _index: number, ms: number) => {
        const fp = String(item?.payload?.batch || item?.dedupeKey || '').slice(0, 12);
        if (result?.ok) log(cfg, `[curate] batch=${fp} op=${item?.id} ms=${ms}`);
        else log(cfg, `[curate] batch=${fp} FAIL ${result?.phase || 'error'}: ${shortErr(result?.error)}`);
      },
    } as unknown as ChannelPoolOptions);

    // split 活是 curate 通道的另一种 kind：单独一个消费者，跟合并池并行，互不阻塞。
    // 2026-11-20：合并/入库两路池在本轮收尾之前还在往队列里排 split_item，而拆分以前一领空就收工
    // （11:08:02 那轮收尾后又排了 450 行入队事件，任务去重后 397 条 pending 一条没领）。
    // 这个 promise 在 ingest/merge 两路池 drain 完之后 resolve，split 等到它再补扫一轮。
    // 「不可拆」判定缓存（2026-11-22，t-mwriwazy-de37）：跨轮存在 sleep.state.json 的
    // splitVerdictCache 字段，跟 organizeCache 同一套 stateStore 机制；命中就不再问模型。
    const splitVerdictCache = createSplitVerdictCache(stateStore, {
      log: (line: string) => log(cfg, line),
    });
    let producersFinished!: () => void;
    const producersDone = new Promise<void>((resolve) => { producersFinished = resolve; });
    const splitTask = (async () => {
      if (dryRun) return null;
      try {
        const sv = await consumeSplitOpsWithRecheck({
          textLint: cfg.pipeline?.textLint !== false,
          lintReview: cfg.pipeline?.lintReview !== false,
          lintReviewTimeoutMs: cfg.pipeline?.lintReviewTimeoutMs,
          // 段级信号是否硬拒：默认 false（只记），阶段二才开
          signalsStrict: cfg.pipeline?.splitSignalsStrict === true,
          db: pendingDb() as DatabaseSync,
          store,
          llm: llmOf(ctx, { site: 'split', log: (line) => log(cfg, line), cfg }),
          provider: cfg.provider,
          model: cfg.model,
          concurrency: concOf(curatePickV),
          writeLock,
          maxChars: Number(cfg.splitMaxChars) || 200,
          log: poolLog,
          // 领空后等生产者收工再补扫；没活就停，最多 3 轮
          awaitProducers: () => producersDone,
          verdictCache: splitVerdictCache,
          unsplittableExit: cfg.pipeline?.unsplittableExit === 'on'
            ? 'on'
            : (cfg.pipeline?.unsplittableExit === 'dry' ? 'dry' : 'off'),
          llmIdleTimeoutMs: cfg.pipeline?.llmIdleTimeoutMs,
          llmCallTimeoutMs: cfg.pipeline?.llmCallTimeoutMs,
        } as unknown as Parameters<typeof consumeSplitOpsWithRecheck>[0]);
        curateStats.split = {
          scanned: sv.scanned, inserted: sv.inserted, deduped: sv.deduped, archived: sv.archived,
          failed: sv.failed, succeeded: sv.succeeded, pendingAfter: sv.pendingAfter, concurrency: sv.concurrency,
          cacheHits: sv.cacheHits, precheckSkipped: sv.precheckSkipped,
          autoObservationSkipped: sv.autoObservationSkipped,
        };
        return sv;
      } catch (error) {
        log(cfg, `[split] WARN pool 拆分段整段失败：${shortErr(error)}`);
        return null;
      }
    })();

    // compact 的队列入口跟 ingest/curate 一样走 target（异步后端）；db（同步壳）只给整理函数用。
    const compact = startCompactPool({ dryRun, db, target, writeLock });

    ingestPool.start();
    mergePool.start();
    const ingestDone = ingestPool.drain();
    const mergeDone = mergePool.drain();
    // 两路生产者收工（成功/失败都算）→ 放 split 补扫；drain 只调这一次，别重复 drain
    const producersSettled = Promise.all([ingestDone, mergeDone]).then(() => producersFinished(), () => producersFinished());
    const [ingestPoolStats, mergePoolStats, splitSv] = await Promise.all([
      ingestDone, mergeDone, producersSettled.then(() => splitTask), compact.pool.drain(),
    ]);
    const compactStats = compact.stats;
    // ④' observation 提炼：四路池（ingest / merge / split / compact）全部排空之后单独跑一段。
    // 它自己有 observe_task 队列与 cfg.observe.enabled 开关；失败只在日志里留一行，
    // 不影响本轮 sleep 的计数、备份与返回。
    let observe: ObservationPassOutcome | null = null;
    try {
      observe = await runObservationPass(
        {
          store: env.store as unknown as ObservationPassStore,
          cfg,
          log: (line) => log(cfg, line),
          model: env.model,
          owner: sleepOwner,
        },
        { dryRun },
      );
    } catch (error) {
      log(cfg, `[observe] WARN 整段失败（不影响本轮睡觉）：${shortErr(error)}`);
    }
    // 写库串行闸的实测峰值：三个池共用一把闸，串行=1。日志里必须有这个数，
    // 不然「写库串行」只能靠读代码相信。
    const lockStats = typeof writeLock.stats === 'function' ? writeLock.stats() : null;
    if (lockStats) log(cfg, `[pool] 写库闸 并发峰值 ${lockStats.peak}（串行=${lockStats.peak <= 1 ? '1' : '否'}）`);
    // 收尾：cache 轮转归 compact（纯本地，0 次 LLM），并写一条 curate_run 让 channelStats 能报 llm/local
    try {
      const nowTs = Date.now();
      await target.queues.insertCompactRun({
        runId: `c_${nowTs.toString(36)}_${Math.random().toString(36).slice(2, 6)}`,
        budget: JSON.stringify({ llm_calls: compactStats.llm, local_ops: compactStats.local, ops: compactStats.ops }),
        owner: sleepOwner, now: nowTs,
      });
    } catch {
      /* curate_run 不在就只靠内存日志 */
    }
    const tidyInfo = compactStats.tidy
      ? ` 实体整理 run_id=${compactStats.tidy.runId} 自动合候选 ${compactStats.tidy.groups} 组/${compactStats.tidy.merges} 次` +
        `（surface ${compactStats.tidy.surface} 行 mount ${compactStats.tidy.mount} 行）只报 ${compactStats.tidy.report} 对` +
        ` 已合 ${compactStats.tidy.applied}` +
        (compactStats.tidy.applied > 0
          ? ` 撤回=node scripts/entity-tidy.mjs --undo-run ${compactStats.tidy.runId} 报告=${compactStats.tidy.reportFile || '-'}`
          : '')
      : '';
    log(cfg, `[compact] 轮 LLM ${compactStats.llm} 次 / 本地 ${compactStats.local} 项（op ${compactStats.ops} 作废 ${compactStats.revoked} 失败 ${compactStats.failed}）${tidyInfo}`);

    // ④ 收尾：organizeCache 合并本轮新结论（persist 里带轮转，纯本地，只做一次）。
    // 必须「老条目 + 本轮新结论」一起写，别拿本轮那几条把主文件整个覆盖掉。
    if (!dryRun && Object.keys(mergeCache).length) {
      persistOrganizeCache({ ...(stateStore.load().organizeCache || {}), ...mergeCache } as Record<string, CacheValue>);
    }
    // ④' 条目级复审结论（2026-11-23）：本轮 merge 池记下的条目关系并进 itemReviewCache。
    // 老条目 + 本轮增量一起写，别拿本轮几条覆盖整张表；轮转复用 organizeCache 那套（按 t 留最近 N 条）。
    if (!dryRun) {
      const itemAdditions = env.scheduler.itemReviewCache();
      const addedCount = Object.keys(itemAdditions).length;
      if (addedCount) {
        const mergedItemCache = mergeItemReviewCache(readItemReviewCache(stateStore), itemAdditions);
        const kept = persistItemReviewCache(stateStore, mergedItemCache, { cfg: cfg as never, log: (line) => log(cfg, line) });
        log(cfg, `[item-review] 条目缓存 本轮新增 ${addedCount} 条，主文件留 ${kept} 条`);
      }
    }

    // ⑤ 汇总（各通道各一行，最后一行总账）
    log(cfg, formatPoolSummary('ingest', ingestPoolStats as unknown as Record<string, unknown>));
    log(cfg, formatPoolSummary('curate', mergePoolStats as unknown as Record<string, unknown>));
    // curate 业务口径单列一行：成功（首次）/ 重试后成功 / 失败（已回队，下一轮会被重排段领到）
    log(
      cfg,
      `[curate] 计数 成功 ${curateStats.batches - curateStats.failed - curateStats.retried} `
        + `重试后成功 ${curateStats.retried} 失败 ${curateStats.failed} `
        + `失败批已回队待下一轮重排 ${curateStats.requeued}（本文件合计 ${curateStats.batches} 批）`,
    );
    if (splitSv && splitSv.scanned) {
      // 口径跟 pipeline-split 的汇总行一致（2026-11-22）：不可拆已经算在回队里，不再单列，
      // 否则 493 会被算成 740，差值方向也跟着反。
      log(
        cfg,
        `[pool:curate-split] 并发 ${Math.min(splitSv.concurrency || 1, splitSv.scanned)} 路 条 ${splitSv.scanned} ` +
          `落库 ${splitSv.succeeded || 0} 全判重 ${splitSv.dedupedOnly || 0} 跳过 ${splitSv.skipped || 0} ` +
          `回队 ${splitSv.pendingAfter || 0}（含不可拆 ${splitSv.unavoidable || 0}） 版本不符 ${splitSv.versionMismatch || 0} ` +
          `覆盖未过 ${splitSv.coverageBlocked || 0} 判死 ${splitSv.inflateDead || 0} ` +
          `失败 ${splitSv.failed || 0} 缓存命中 ${splitSv.cacheHits || 0} ` +
          `预检跳过 ${splitSv.precheckSkipped || 0} 自动观察跳过 ${splitSv.autoObservationSkipped || 0}`,
      );
    }
    // split 的剩余量单独报一行（2026-12-01 F5）：[pool:curate] 剩 只数 merge_batch，
    // split_item 有多少、本轮不可拆出口怎么落的，看这一行。
    log(
      cfg,
      `[pool:curate-split] 剩 pending ${left.split.pending || 0} ` +
        `其中不可拆出口本轮 landed ${splitSv?.unsplitLanded || 0} ` +
        `keep ${splitSv?.unsplitKept || 0} dup ${splitSv?.unsplitDup || 0}`,
    );
    const revokeArchived = compactStats.revoked || 0;
    total.archived.push(...(compactStats.archived || []));

    const changed = total.added.length + total.merged.length + total.updated.length + total.archived.length;
    const ms = Date.now() - started;
    if (!dryRun && changed > 0) {
      const at = Date.now();
      const written = stateStore.patch({
        lastSleepAt: at,
        lastSleepDay: dayKey(new Date()),
        lastRunAt: at,
        lastSummary: { changed, ms, at: new Date().toISOString() },
      });
      // 落地就打：slot 标记在 scheduler.markSlot，这里是 lastSleepAt/lastSummary，
      // 核对「这轮到底写没写 state」时按这两行 grep，别去猜文件。
      log(
        cfg,
        `[sleep] state 落地 lastSleepAt=${written.lastSleepAt} lastSummary=changed${changed}/${ms}ms ` +
          `state=${stateStore.file || '(内存态)'}`,
      );
    } else if (!dryRun) {
      // 没变就不动 lastSleepAt（它是入库水位）：说清楚是「故意不写」，不是没写。
      log(cfg, '[sleep] state 未动（本轮 0 条变更，lastSleepAt 水位不推进）');
    }
    const discardsAdded = Math.max(0, await discardCountOf(target) - discardsBefore);
    const org = {
      calls: curateStats.batches,
      clusters: planned.batches,
      total: store.listAll().filter((m) => (m.status || 'active') === 'active').length,
      batches: planned.batches,
      cached: planned.cached,
      failed: curateStats.failed,
      merged: total.merged,
      updated: total.updated,
      archived: total.archived,
      rejected: total.rejected,
      discards: discardsAdded,
    };
    const splitInfo = {
      scanned: splitSv?.scanned || 0,
      tried: splitSv?.tried || 0,
      split: splitSv?.archived || 0,
      failed: splitSv?.failed || 0,
      inserted: splitSv?.inserted || 0,
      deduped: splitSv?.deduped || 0,
      archived: splitSv?.archived || 0,
      succeeded: splitSv?.succeeded || 0,
      pendingAfter: splitSv?.pendingAfter || 0,
    };
    log(
      cfg,
      `[pool] 轮完成 新增${total.added.length} 合并${total.merged.length} 修订${total.updated.length}` +
        ` 归档${total.archived.length} 拒绝${discardsAdded}(discards) 打回${total.rejected.length}(提案)` +
        ` 作废清扫${revokeArchived}` +
        ` 整理${curateStats.batches}批/共${planned.batches}批 拆分${splitInfo.split}条` +
        ` 备份${backup ? '有' : '无'} 耗时${ms}ms`,
    );
    return {
      ran: true,
      mode: 'pool',
      dryRun,
      ms,
      backup,
      messages: 0,
      sessions: planned.files,
      chars: ingestStats.chars,
      ...total,
      discards: discardsAdded,
      organize: org,
      split: splitInfo,
      splitInserted: splitInfo.inserted,
      splitDeduped: splitInfo.deduped,
      splitArchived: splitInfo.archived,
      ingest: ingestStats,
      tidy: compactStats.tidy || null,
      observe,
      pools: {
        ingest: ingestPoolStats,
        curate: mergePoolStats,
        split: splitSv ? { ...splitSv } : null,
        compact: { archive: revokeArchived, llm_calls: compactStats.llm, local_ops: compactStats.local, replay: compactStats.replay },
      },
    };
  } finally {
    env.scheduler.endPass();
  }
}

  return { pooledSleepPass };
}
