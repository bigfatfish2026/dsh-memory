/**
 * 会话入库账本（docs/sleep-pipeline-redesign.md §3、§4）：
 *   ingest_files —— 每个会话文件一行，处理到哪、失败几次都记着；
 *   pending_ops  —— 要重试的活，UNIQUE(kind, dedupe_key) 保证幂等入队。
 *
 * 2026-11-05 第二步：把「一个全局 lastSleepAt 游标 + 末 20 个文件」换成按文件 ack。
 * 本模块只碰库和文件，不调模型、不落记忆；模型调用仍在 sleep.js 里。
 *
 * 约定：入参是 StoreState / BackendAsync（也兼容旧测试的裸 DatabaseSync），SQL 全走异步后端；表由
 * scripts/apply-pipeline-schema.mjs 建好；这里不建表，缺表由调用方决定回退。
 *
 * 2026-11-15：闭包收成 IngestQueue 类。这个类持有两样可变状态：
 *   1) 每个通道的 Ledger 实例（阈值/租约/退避参数不同，按 channel/kinds/leaseMs 缓存）；
 *   2) 「channel 列自愈做过没」的每库标记（原来是模块级 WeakSet）。
 * 扫描文件、判 dry-run、拼行之类的纯函数留在模块里，不硬包成方法。
 */
import path from 'node:path';
import type { AsyncLedgerOps } from './store/backend-async.js';
import { backendTarget } from './store/backend-target.js';
import type { BackendTarget } from './store/backend-target.js';
import { lastEventTsOf } from './transcript.js';
import * as paths from './shared/paths.js';
import type { SessionEvent } from './transcript.js';
import { Ledger, recordAttempt } from './ledger.js';
import type { LedgerId, LedgerItem } from './ledger.js';
import { kindsOfChannel, channelOfKindDef, defaultKindRegistry } from './kind-handlers.js';
import {
  dryRunRow, dryRunSkip, loadEvents, parseSinceDay, rowOf, scanSessions, statFile,
} from './ingest-fs.js';
import type { SessionFileInfo } from './ingest-fs.js';
import type { Row } from './store/types.js';
import type {
  AckResult, BackfillResult, BootstrapResult, ChannelStats, DueOp, FailResult, PlanFilesResult,
} from './ingest-index.js';

/** pending_ops 的一行（SELECT * 的产物）。 */
export type PendingOpRow = Row & {
  id?: LedgerId;
  kind?: string;
  channel?: string;
  dedupe_key?: string;
  payload_json?: string;
  attempts?: number;
  next_try_at?: number;
  last_error?: string | null;
  status?: string;
  created_ts?: number;
  updated_ts?: number;
};


/**
 * 判死阈值：同一处理单元 attempts 到 5 就不再自动领，标 dead 留给人看。
 * 这是防卡死，不是预算——不是「最多试 5 次就放弃整个任务」，只死这一个单元。
 * 重试不再排时间：next_try_at 就写现在，下一轮有资格再领（本轮靠 exclude 只试一次）。
 */
export const MAX_ATTEMPTS = 5;
/** running 租约，超过 10 分钟没更新视为进程崩了，捞回 pending（§4.1）。 */
export const LEASE_MS = 10 * 60000;

/** 三张表在不在；开关打开了但库没建表时调用方要能发现。 */
export async function hasIngestTables(target: BackendTarget | null | undefined): Promise<boolean> {
  if (!target) return false;
  try {
    return await backendTarget(target).queues.hasIngestTables();
  } catch {
    return false;
  }
}

/**
 * 通道划分（2026-11-14 维护者拍板：物理一张 pending_ops 表，按 channel 分三段）。
 * channel 列是后加的（老库靠 ensureChannelColumn 自愈），所以领活时一律
 * 「channel = ? OR (channel = '' AND kind 落在本通道)」，老行不用回填也能被领走。
 */
export const CHANNELS = ['ingest', 'curate', 'compact'];
/** kind → channel 的唯一出处是 src/kind-handlers.ts 的注册表，这里只是按通道取一份。 */
export const KINDS_OF_CHANNEL = Object.freeze({
  ingest: kindsOfChannel('ingest'),
  curate: kindsOfChannel('curate'),
  // compact = 本地重放通道（阶段 5）：revocation_sweep / merge_op / dedupe_check 真入队
  compact: kindsOfChannel('compact'),
});

export function channelOfKind(kind: unknown): string {
  const k = String(kind || '');
  for (const [channel, kinds] of Object.entries(KINDS_OF_CHANNEL)) {
    if (kinds.includes(k)) return channel;
  }
  // entity_extract 这类不落 pending_ops 的 kind，也从同一张表答，别再各写一份映射
  return channelOfKindDef(k);
}

/**
 * 老库的 pending_ops.kind CHECK 还不认识 revocation_sweep（2026-11-14 阶段 5 新加的
 * compact 通道 kind）。SQLite 改不了 CHECK，只能 12-step 重建；只做一次，失败就返回 false
 * （调用方按「没有这个 kind」降级，不要因此把整轮整理拖死）。
 */
export async function ensurePendingKinds(target: BackendTarget | null | undefined): Promise<boolean> {
  if (!target) return false;
  const wanted = defaultKindRegistry.list().map((d) => String(d.kind));
  try {
    return await backendTarget(target).queues.ensurePendingKinds(wanted);
  } catch {
    return false;
  }
}

/**
 * 租约回收（2026-11-15 存储中-1）：running 超过 leaseMs 没更新，视为这条活的进程没走完。
 * 回收要记账——attempts+1，到阈值直接 dead 并留原因 `lease_expired`，不许白回收：
 * 不然一条永远收不了尾的毒账每轮被捞回、又永远不会死。
 * 返回捞回（含判死）条数。
 */
/**
 * pending_ops 的表适配器（2026-11-14 阶段 2）：SQL 留在这里，状态机在 src/ledger.ts。
 * 状态名映射：pending↔待领、running↔在跑、done、dead；没有 skipped。
 * 租约语义跟这张表走：running 的 updated_ts 就是租约起点（没有单独的 lease_expires 列）。
 */
export function pendingOpsOps(target: BackendTarget, { channel, kinds = [], leaseMs = LEASE_MS, ensure = null }: { channel?: string; kinds?: string[]; leaseMs?: number; ensure?: (() => boolean) | null } = {}): Promise<AsyncLedgerOps> {
  return backendTarget(target).queues.pendingOpsOps({ channel, kinds, leaseMs, ensure });
}

/**
 * 每库一个队列实例：Ledger 缓存与 channel 自愈标记都挂在实例上，同一 db 的调用方看到同一份。
 * 不再用模块级 WeakSet 存可变状态。
 */
const QUEUES = new WeakMap<object, IngestQueue>();

/** 取（或建）某个后端对应的 IngestQueue。 */
export function ingestQueueOf(target: BackendTarget): IngestQueue {
  const key = target as object;
  let queue = QUEUES.get(key);
  if (!queue) {
    queue = new IngestQueue(target);
    QUEUES.set(key, queue);
  }
  return queue;
}

/** 按 db 取队列并做一次 channel 列自愈（旧导出 ensureChannelColumn 的实现）。 */
export function ensureChannelColumn(target: BackendTarget | null | undefined, { force = false }: { force?: boolean } = {}): Promise<boolean> {
  if (!target) return Promise.resolve(false);
  return ingestQueueOf(target).ensureChannelColumn({ force });
}

export class IngestQueue {
  #target: BackendTarget;

  #ledgers = new Map<string, Ledger>();

  /** 每个连接只自愈一次：老库 ADD COLUMN + 回填 channel，之后是一条空 UPDATE。 */
  #channelReady = false;

  constructor(target: BackendTarget) {
    this.#target = target;
  }

  get backend() {
    return backendTarget(this.#target);
  }

  /** 幂等加列 + 回填。没表/加不上就返回 false，调用方按「没有通道列」退化处理。 */
  async ensureChannelColumn({ force = false }: { force?: boolean } = {}): Promise<boolean> {
    if (!force && this.#channelReady) return true;
    // 老库的 pending_ops 没有 revocation_sweep 这个 kind（CHECK 约束挡着）：就地重建一次。
    await ensurePendingKinds(this.#target);
    try {
      const backend = this.backend;
      const cols = await backend.columnNames('pending_ops');
      if (!cols.includes('channel')) {
        await backend.exec("ALTER TABLE pending_ops ADD COLUMN channel TEXT NOT NULL DEFAULT ''");
      }
      await backend.exec('CREATE INDEX IF NOT EXISTS idx_pending_channel ON pending_ops(channel, status, next_try_at, attempts)');
      // 2026-11-14：回填 channel 一律问 kind 注册表，不许在这里另写一张表。
      // 原来写死「merge_batch/merge_op/dedupe_check/split_item → curate」，而阶段 5 起
      // merge_op / dedupe_check 归 compact：老账被改成 curate 后两个池都领不到它们，
      // 只能永远躺在 pending（20:00 那轮 4 条 merge_op 一条没被 compact 领走就是这个原因）。
      // 口径：kind 的归属只有 kind-handlers.js 一处；这里顺带纠正历史上被改错的行（幂等）。
      for (const kind of ['ingest_file', 'merge_batch', 'split_item', 'merge_op', 'dedupe_check', 'revocation_sweep']) {
        const ch = channelOfKindDef(kind);
        if (!ch) continue;
        await backend.queues.updateChannel(kind, ch);
      }
      this.#channelReady = true;
      return true;
    } catch {
      return false;
    }
  }

  /** 通道账本：阈值 5、attempts 失败时加（两表历史差异由参数化解决，不写死在 ledger 里）。 */
  async ledgerFor(channel: string = '', kinds: string[] = [], leaseMs: number = LEASE_MS): Promise<Ledger> {
    await this.ensureChannelColumn();
    const key = `${channel}|${(kinds || []).join(',')}|${Math.max(1000, Number(leaseMs) || LEASE_MS)}`;
    let ledger = this.#ledgers.get(key);
    if (!ledger) {
      ledger = new Ledger({
        channel: `ops/${channel || '*'}`,
        kinds,
        maxAttempts: MAX_ATTEMPTS,
        leaseMs,
        attemptsAt: 'fail',
        backoffMs: () => 0,
        ops: await pendingOpsOps(this.#target, { channel, kinds, leaseMs, ensure: () => true }),
      });
      this.#ledgers.set(key, ledger);
    }
    return ledger;
  }

  /**
   * 按通道领一批（池的唯一取活入口）：领到 limit 条当场标 running（带租约语义：
   * updated_ts 就是租约起点，超 LEASE_MS 由 reap 捞回）。
   * **不许一次把整队标 running**——limit 由调用方给的成本通道并发数决定。
   */
  async claim(channel: string, limit: number, { now = Date.now(), leaseMs = LEASE_MS, kinds: only = null, exclude = [] }: { now?: number; leaseMs?: number; kinds?: string[] | null; exclude?: unknown[] } = {}): Promise<LedgerItem[]> {
    const n = Math.max(0, Math.floor(Number(limit) || 0));
    if (!n) return [];
    // kinds：同一条通道里只领某几种活（比如 curate 通道的合并池只领 merge_batch，拆分另有人领）
    const kinds = Array.isArray(only) && only.length ? only : ((KINDS_OF_CHANNEL as Record<string, string[]>)[channel] || []);
    if (!kinds.length) return [];
    await this.ensureChannelColumn();
    // 领活粒度/并发上限/这是唯一取活入口的语义都在 ledger.claim 里
    return (await this.ledgerFor(channel, kinds, leaseMs)).claim(n, { exclude, now });
  }

  /** 租约回收：running 超过 leaseMs 没更新，视为进程崩了，捞回 pending。 */
  async reap(channel: string | null = null, { now = Date.now(), leaseMs = LEASE_MS }: { now?: number; leaseMs?: number } = {}): Promise<number> {
    try {
      return await (await this.ledgerFor(channel || '', (KINDS_OF_CHANNEL as Record<string, string[]>)[channel as string] || [], leaseMs)).reap({ now });
    } catch (error) {
      // 回收失败不能静默：否则超租约的行会一直挂在 running，外面还看不出为什么。
      console.warn(`[ingest-queue] 租约回收失败 channel=${channel || '*'}：${String((error as { message?: unknown } | null)?.message || error)}`);
      return 0;
    }
  }

  /** 某通道各状态条数（池汇总、队列可观测用）。kinds 覆盖时只数这几种活。 */
  async stats(channel: string, { kinds: only = null }: { kinds?: string[] | null } = {}): Promise<ChannelStats> {
    const kinds = Array.isArray(only) && only.length
      ? only
      : ((KINDS_OF_CHANNEL as Record<string, string[]>)[channel] || []);
    if (!kinds.length) return { total: 0 } as ChannelStats;
    await this.ensureChannelColumn();
    let out: ChannelStats;
    try {
      out = await (await this.ledgerFor(channel, kinds)).stats();
    } catch {
      out = { total: 0 } as ChannelStats;
    }
    // compact 的「闸成本」单独报：llm_calls = 写入闸里的模型调用，local_ops = 本地动作数。
    // 这两项来自最近一条 channel='compact' 的 curate_run（由 sleep 的 compact 池收尾写入）。
    if (channel === 'compact') {
      try {
        const row = await this.backend.queues.latestCompactBudget();
        const b = row ? JSON.parse(row.budget_json as string || '{}') : {};
        out.llm_calls = Number(b.llm_calls) || 0;
        out.local_ops = Number(b.local_ops) || 0;
      } catch {
        out.llm_calls = 0;
        out.local_ops = 0;
      }
    }
    return out;
  }

  /**
   * 待处理判定（§3.2）：没行 / mtime|size 变了 / last_acked_ts < 文件最后事件时间 /
   * status in (pending, failed)；dead 不自动捞，legacy_acked 只在文件变了之后重新进队。
   *
   * budget 只截本轮处理量，截掉的放 overBudget（DB 里仍是 pending，下轮按同样规则继续）。
   * 2026-11-14：不传 budget = 不截断，本轮该处理的全部返回（ingestBudget 删了）。
   * 排序 attempts ASC, last_acked_ts ASC, mtime ASC：先救失败过的、先补旧账。
   *
   * 返回 {todo, legacy, done, overBudget}。todo/overBudget 元素带 path/mtime/size/
   * lastAckedTs/lastEventTs/attempts/status/reason；legacy 是等 bootstrap 标的旧文件。
   */
  async planFiles(files: SessionFileInfo[], { lastSleepAt = 0, budget = 0, cache = null }: { lastSleepAt?: number; budget?: number; cache?: Map<string, SessionEvent[]> | null } = {}): Promise<PlanFilesResult> {
    const todo = [];
    const legacy = [];
    const done = [];
    const watermark = Number(lastSleepAt) || 0;
    // budget<=0 = 不截断（默认），只有显式给了正数才当上限用（测试/排障）。
    const limit = Number(budget) > 0 ? Math.max(0, Math.floor(Number(budget))) : Infinity;

    for (const file of files || []) {
      const row = await rowOf(this.#target, file.path);
      const base = { path: file.path, mtime: file.mtime, size: file.size };

      if (!row) {
        const events = loadEvents(file.path, cache);
        if (!events) {
          todo.push({ ...base, lastAckedTs: watermark, lastEventTs: 0, attempts: 0, status: 'missing', reason: 'unreadable' });
          continue;
        }
        const lastTs = lastEventTsOf(events);
        if (lastTs <= watermark) {
          legacy.push({ ...base, lastEventTs: lastTs });
        } else {
          todo.push({ ...base, lastAckedTs: watermark, lastEventTs: lastTs, attempts: 0, status: 'new', reason: 'new' });
        }
        continue;
      }

      const changed = Number(row.mtime) !== Number(file.mtime) || Number(row.size) !== Number(file.size);
      const status = String(row.status || 'pending');

      if (status === 'dead') continue;
      if (status === 'legacy_acked' && !changed) {
        done.push(file.path);
        continue;
      }

      // 没变的 done 行不用解压：ack 时 last_acked_ts 就等于当时的最后事件时间，
      // 内容没动过就不会有「acked < 最后事件」；省掉一整轮 764 个文件的解压。
      if (status === 'done' && !changed) {
        done.push(file.path);
        continue;
      }

      const events = loadEvents(file.path, cache);
      if (!events) {
        todo.push({
          ...base,
          lastAckedTs: Number(row.last_acked_ts) || 0,
          lastEventTs: 0,
          attempts: Number(row.attempts) || 0,
          status,
          reason: 'unreadable',
        });
        continue;
      }
      const lastTs = lastEventTsOf(events);
      const acked = Number(row.last_acked_ts) || 0;
      if (lastTs <= acked && status === 'done') {
        done.push(file.path);
        continue;
      }
      todo.push({
        ...base,
        lastAckedTs: acked,
        lastEventTs: lastTs,
        attempts: Number(row.attempts) || 0,
        status,
        reason: changed ? 'changed' : status,
      });
    }

    todo.sort(
      (a, b) =>
        (Number(a.attempts) || 0) - (Number(b.attempts) || 0) ||
        (Number(a.lastAckedTs) || 0) - (Number(b.lastAckedTs) || 0) ||
        (Number(a.mtime) || 0) - (Number(b.mtime) || 0) ||
        (a.path < b.path ? -1 : a.path > b.path ? 1 : 0),
    );

    return {
      todo: limit === Infinity ? todo : todo.slice(0, limit),
      overBudget: limit === Infinity ? [] : todo.slice(limit),
      legacy,
      done,
    };
  }

  /**
   * bootstrap（§6.3，首次运行）：不重挖历史。
   *  最后事件时间 <= lastSleepAt → status='legacy_acked'、last_acked_ts=最后事件时间；
   *  最后事件时间 >  lastSleepAt → status='pending'、last_acked_ts=lastSleepAt。
   * 已有行的文件不动（幂等，可重复调）。返回 {scanned, legacy, pending, skipped, errors}。
   */
  async bootstrapLegacy(files: SessionFileInfo[], lastSleepAt: number, { cache = null, now = Date.now(), dryRun = false, log = null }: { cache?: Map<string, SessionEvent[]> | null; now?: number; dryRun?: boolean; log?: ((line: string) => void) | null } = {}): Promise<BootstrapResult> {
    const out = { scanned: 0, legacy: 0, pending: 0, skipped: 0, errors: 0, dryRun, lastSleepAt: Number(lastSleepAt) || 0 };
    for (const file of files || []) {
      out.scanned += 1;
      if (await rowOf(this.#target, file.path)) {
        out.skipped += 1;
        continue;
      }
      const st = file.mtime !== undefined ? { mtime: file.mtime, size: file.size } : statFile(file.path);
      if (!st) {
        out.errors += 1;
        continue;
      }
      const events = file.lastEventTs !== undefined ? null : loadEvents(file.path, cache);
      if (file.lastEventTs === undefined && !events) {
        out.errors += 1;
        continue;
      }
      const lastTs = file.lastEventTs !== undefined ? Number(file.lastEventTs) || 0 : lastEventTsOf(events);
      if (lastTs <= out.lastSleepAt) {
        if (!dryRun) await this.backend.queues.upsertIngestFile({
          path: file.path, mtime: Number(st.mtime), size: Number(st.size), lastAcked: lastTs,
          status: 'legacy_acked', attempts: 0, lastError: null, updatedTs: now, mode: 'insert',
        });
        out.legacy += 1;
      } else {
        if (!dryRun) await this.backend.queues.upsertIngestFile({
          path: file.path, mtime: Number(st.mtime), size: Number(st.size), lastAcked: out.lastSleepAt,
          status: 'pending', attempts: 0, lastError: null, updatedTs: now, mode: 'insert',
        });
        out.pending += 1;
      }
    }
    if (dryRun) {
      try {
        log?.(`[dry-run] bootstrap 扫描${out.scanned} 将标 legacy_acked=${out.legacy} pending=${out.pending}（不写 ingest_files）`);
      } catch {
        /* 同上 */
      }
    }
    return out;
  }

  /**
   * 整文件 ack：一个事务写 last_acked_ts/mtime/size/status='done'/attempts=0（§3.3 第 4 步）。
   * 只在所有候选都落定（入库/判重丢弃/终态 rejected）之后调；mtime/size 默认现取。
   */
  async ackFile(filePath: string, lastEventTs: number, { status = 'done', mtime, size, now = Date.now(), dryRun = false, log = null }: { status?: string; mtime?: number; size?: number; now?: number; dryRun?: boolean; log?: ((line: string) => void) | null } = {}): Promise<AckResult> {
    const st = statFile(filePath);
    const m = Number(mtime ?? st?.mtime ?? 0);
    const s = Number(size ?? st?.size ?? 0);
    const ts = Number(lastEventTs) || 0;
    if (dryRunSkip(dryRun, log, `ackFile ${filePath} ts=${ts}`)) {
      return { path: filePath, lastEventTs: ts, status, mtime: m, size: s, dryRun: true };
    }
    await this.backend.queues.upsertIngestFile({
      path: filePath, mtime: m, size: s, lastAcked: ts, status,
      attempts: 0, lastError: null, updatedTs: now, mode: 'ack',
    });
    return { path: filePath, lastEventTs: ts, status, mtime: m, size: s };
  }

  /**
   * 单文件失败（§3.4）：attempts+1、last_error 落库、不推进 last_acked_ts；
   * 同时把 pending_ops(kind='ingest_file', dedupe_key=path) 置 pending 并带退避时间，
   * attempts>3 双方都转 dead，等人工捞。
   *
   * mtime/size 故意不更新：下一轮文件对不上表，自然重新进 pending。
   */
  async failFile(filePath: string, err: unknown, { now = Date.now(), dryRun = false, log = null }: { now?: number; dryRun?: boolean; log?: ((line: string) => void) | null } = {}): Promise<FailResult> {
    const row = await rowOf(this.#target, filePath);
    // attempts 到 5 标 dead，不再自动捞；next_try_at 就写现在（不排退避时间）。口径在 ledger.recordAttempt。
    const rec = recordAttempt({ attempts: row?.attempts as number | undefined, maxAttempts: MAX_ATTEMPTS, error: err, now });
    const attempts = rec.attempts;
    const status = rec.dead ? 'dead' : 'failed';
    const nextTryAt = now;
    const message = rec.message;
    const st = row ? { mtime: row.mtime, size: row.size } : { mtime: 0, size: 0 };
    if (dryRunSkip(dryRun, log, `failFile ${filePath} attempts=${attempts} error=${message!.slice(0, 80)}`)) {
      return { path: filePath, attempts: 0, status: 'dry_run', nextTryAt: 0, lastError: message, dryRun: true };
    }
    // 存储中-9：ingest_files 的 attempts、pending_ops 的入队与状态三步是一笔账，必须同一事务。
    // channel 列自愈先在事务外做：ensurePendingKinds 自己会 BEGIN/ROLLBACK，套进来会把外层滚掉。
    const hasChannel = await this.ensureChannelColumn();
    await this.backend.transaction(async () => {
      await this.backend.queues.upsertIngestFile({
        path: filePath, mtime: Number(st.mtime), size: Number(st.size), lastAcked: Number(row?.last_acked_ts) || 0,
        status, attempts, lastError: message, updatedTs: now, mode: 'fail',
      });

      const op = await this.enqueue('ingest_file', filePath, { path: filePath }, { now, channelColumn: hasChannel });
      await this.backend.queues.updatePendingOp(op.id as LedgerId, {
        attempts, nextTryAt, lastError: message, status: status === 'dead' ? 'dead' : 'pending', updatedTs: now,
      });
    });

    return { path: filePath, attempts, status, nextTryAt, lastError: message };
  }

  /**
   * 幂等入队（§4.1）：UNIQUE(kind, dedupe_key)，重复入队只刷新 payload/updated_ts，
   * 不动 attempts、不重置退避、不把 dead 拉回 pending（要捞得走 --retry-dead 或 backfill）。
   *
   * reviveDead（2026-11-05 t-fix-truncate）：merge_batch / merge_op / dedupe_check 三个 agent
   * 账本按 dedupe_key 撞上**老账**时，老 attempts 会把新重放直接顶成 dead。所以给一个显式口子：
   * 仅当老行是 dead 且新 payload_json 与老的不同（内容/证据变了，属新证据）才复活——
   * attempts 清零、status 回 pending、next_try_at 从现在起算；payload 一模一样的老账继续躺着，
   * 该人工捞还是人工捞。默认 false，ingest_file 的老语义一个字没变。
   */
  async enqueue(kind: string, dedupeKey: string, payload: unknown, {
    now = Date.now(), nextTryAt = now, dryRun = false, log = null, reviveDead = false, reviveKeys = null,
    channelColumn = null,
  }: {
    now?: number;
    nextTryAt?: number;
    dryRun?: boolean;
    log?: ((line: string) => void) | null;
    reviveDead?: boolean;
    reviveKeys?: string[] | null;
    channelColumn?: boolean | null;
  } = {}): Promise<Row> {
    const payloadJson = typeof payload === 'string' ? payload : JSON.stringify(payload ?? {});
    if (dryRunSkip(dryRun, log, `enqueue ${kind}/${String(dedupeKey).slice(0, 80)}`)) {
      return dryRunRow(kind, dedupeKey, payloadJson, now, nextTryAt);
    }
    // 2026-11-14：入队就写 channel（池按通道领活）；老库没列时 ensureChannelColumn 先补上，
    // 补不上（视图/只读库）就退回不带列的写法，功能不受影响。
    // channelColumn（2026-11-15）：调用方已经在一个事务里时，把自愈结果传进来，
    // 别在事务里再做一次 ensurePendingKinds 的 BEGIN/ROLLBACK（那会把外层那笔一起滚掉）。
    const hasChannel = channelColumn === null ? await this.ensureChannelColumn() : Boolean(channelColumn);
    const channel = channelOfKind(kind);
    const queues = this.backend.queues;
    const prior = await queues.pendingOpByKindKey(kind, String(dedupeKey));
    // reviveKeys：判「新证据」时只比这几项内容，其余字段（比如
    // 每轮都变的失败摘要 reason）不参与。不传就和以前一样整串逐字节比。
    const contentOf = (json: string): string => {
      if (!Array.isArray(reviveKeys) || !reviveKeys.length) return json;
      try {
        const parsed = JSON.parse(json);
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return json;
        const picked: Record<string, unknown> = {};
        for (const key of reviveKeys) if (key in parsed) picked[key] = parsed[key];
        return JSON.stringify(picked);
      } catch {
        return json;
      }
    };
    const revive = Boolean(
      reviveDead && prior && prior.status === 'dead' && contentOf(prior.payload_json as string) !== contentOf(payloadJson),
    );
    await queues.insertPendingOp({
      kind, dedupeKey: String(dedupeKey), payload: payloadJson,
      nextTryAt: Number(nextTryAt) || now, now, channel: hasChannel ? channel : null,
    });
    if (revive) {
      await queues.revivePendingOp(kind, String(dedupeKey), Number(nextTryAt) || now, now);
      try { log?.(`[retry] revive kind=${kind} key=${String(dedupeKey).slice(0, 16)} reason=payload_changed`); } catch { /* 日志不许反过来影响入队 */ }
    }
    return await queues.pendingOpByKindKey(kind, String(dedupeKey)) as Row;
  }

  /**
   * 领取到期任务（§4.2）：先回收超租约的 running，再按 attempts/next_try_at 取 limit 条并置 running。
   * kind 可选，没接线的 kind 不会被误领。返回 [{id, kind, dedupeKey, payload, attempts, nextTryAt}]。
   */
  async dueOps(limit: number, { now = Date.now(), kind = null, leaseMs = LEASE_MS, exclude = [] }: { now?: number; kind?: string | null; leaseMs?: number; exclude?: unknown[] } = {}): Promise<DueOp[]> {
    // Infinity = 不限条数（把当期到期的账全领）；0/负数 = 不领
    const unlimited = limit === Infinity;
    const n = unlimited ? 0 : Math.max(0, Math.floor(Number(limit) || 0));
    if (!unlimited && n <= 0) return [];
    // 先回收超租约的 running：跟 reap 一个账（attempts+1，超限 dead），不然崩在半路的毒账
    // 走这条路会被永远捞回、永远死不了。
    await (await this.backend.queues.pendingOpsOps({ leaseMs })).reap({ now, channel: '', kinds: [], maxAttempts: MAX_ATTEMPTS });
    const rows = await this.backend.queues.duePendingOps({ now, kind, exclude, limit: unlimited ? null : n });
    if (!rows.length) return [];
    const queues = this.backend.queues;
    const out = [];
    for (const row of rows) {
      if (await queues.markRunningOp(row.id as LedgerId, now) !== 1) continue;
      let payload = null;
      try {
        payload = JSON.parse(row.payload_json as string);
      } catch {
        payload = null;
      }
      out.push({
        id: row.id as number,
        kind: row.kind as string,
        dedupeKey: row.dedupe_key as string,
        payload,
        payloadJson: row.payload_json as string,
        attempts: Number(row.attempts) || 0,
        nextTryAt: Number(row.next_try_at) || 0,
        lastError: String(row.last_error || ''),
      });
    }
    return out;
  }

  /**
   * 收尾一个任务：status='done' 直接标；status='pending' 表示这次没成——attempts+1、
   * 按 1/5/15 分钟退避、attempts>3 转 dead；status='dead' 直接躺平等人工捞。
   *
   * increment:false（2026-11-05 t-fix-truncate）：有些重放路径里 attempts 已经由下面那层
   * （比如 dedupe 的 enqueue ON CONFLICT）加过了，这里只把 running 放回 pending、不重复计数。
   */
  async markOp(id: LedgerId, status: string, err: unknown = null, { now = Date.now(), dryRun = false, log = null, increment = true }: { now?: number; dryRun?: boolean; log?: ((line: string) => void) | null; increment?: boolean } = {}): Promise<Row | null> {
    if (dryRunSkip(dryRun, log, `markOp id=${id} status=${status}`)) {
      return { id, status: 'dry_run', dryRun: true };
    }
    const row = await this.backend.queues.pendingOp(id);
    if (!row) return null;
    const message = err === null || err === undefined ? row.last_error as string | null : String((err as Error && ((err as Error).message || err)) || err as string).slice(0, 500);
    // 状态迁移交给 ledger：pending→fail（attempts+1，到 5 转 dead）、done→finish、dead→kill。
    // 阈值不再在这里写死；increment:false 是「attempts 已在别处加过」，只放回 pending。
    const ledger = await this.ledgerFor(row.channel as string || channelOfKind(row.kind), [], LEASE_MS);
    if (status === 'pending' && increment === false) {
      await ledger.release(id, { error: message, now });
    } else if (status === 'pending') {
      await ledger.fail(id, { attempts: row.attempts as number | undefined, error: message, now });
    } else if (status === 'done') {
      await ledger.finish(id, { error: message, now });
    } else if (status === 'dead') {
      await ledger.kill(id, { error: message, now });
    } else {
      // running 这类原始状态迁移不经过状态机（重放时会直接改回 running）
      await this.backend.queues.updatePendingOp(id, { status, lastError: message, updatedTs: now });
    }
    return await this.backend.queues.pendingOp(id) as Row | null;
  }

  /**
   * 手动回捞（§6.3），默认不触发：
   *   --backfill /abs/path.jsonl → 该文件 status='pending'、last_acked_ts=0；
   *   --backfill 2026-10-01     → 最后事件时间晚于该日期的文件置 pending，
   *                               last_acked_ts = min(当前 ack, 该日 00:00)，不强制覆盖。
   * 只改 ingest_files，不跑模型。返回 {mode, changed, skipped, since?}。
   */
  async backfill(spec: string, { files = null, cache = null, now = Date.now() }: { files?: SessionFileInfo[] | null; cache?: Map<string, SessionEvent[]> | null; now?: number } = {}): Promise<BackfillResult> {
    const raw = String(spec || '').trim();
    if (!raw) throw new Error('--backfill 需要一个绝对路径或 YYYY-MM-DD');
    const out: BackfillResult = { mode: '', changed: [], skipped: [], since: null };

    if (!/^\d{4}-\d{2}-\d{2}$/.test(raw)) {
      const abs = path.resolve(raw);
      const row = await rowOf(this.#target, abs);
      if (row) {
        await this.backend.queues.updateIngestPending(abs, 0, now);
      } else {
        const st = statFile(abs);
        if (!st) {
          out.mode = 'path';
          out.skipped.push({ path: abs, reason: 'not_found' });
          return out;
        }
        await this.backend.queues.insertIngestFileIfMissing({
          path: abs, mtime: Number(st.mtime), size: Number(st.size), lastAcked: 0, updatedTs: now,
        });
      }
      out.mode = 'path';
      out.changed.push(abs);
      return out;
    }

    const since = parseSinceDay(raw);
    if (since === null) throw new Error(`看不懂的 --backfill 参数：${raw}`);
    out.mode = 'since';
    out.since = since;
    const list = files || scanSessions(paths.sessionsRoot());
    const queues = this.backend.queues;
    for (const file of list || []) {
      const row = await rowOf(this.#target, file.path);
      const events = file.lastEventTs !== undefined ? null : loadEvents(file.path, cache);
      if (file.lastEventTs === undefined && !events) {
        out.skipped.push({ path: file.path, reason: 'unreadable' });
        continue;
      }
      const lastTs = file.lastEventTs !== undefined ? Number(file.lastEventTs) || 0 : lastEventTsOf(events);
      if (lastTs <= since) {
        out.skipped.push({ path: file.path, reason: 'before_since' });
        continue;
      }
      if (row) {
        await queues.updateIngestPending(file.path, Math.min(Number(row.last_acked_ts) || 0, since), now);
      } else {
        const st = file.mtime !== undefined ? { mtime: file.mtime, size: file.size } : statFile(file.path);
        if (!st) {
          out.skipped.push({ path: file.path, reason: 'not_found' });
          continue;
        }
        await queues.insertIngestFileIfMissing({
          path: file.path, mtime: Number(st.mtime), size: Number(st.size), lastAcked: since, updatedTs: now,
        });
      }
      out.changed.push(file.path);
    }
    return out;
  }
}

