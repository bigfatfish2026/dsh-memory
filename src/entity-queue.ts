/**
 * entity_extract 队列（2026-11-13，docs/dsh-memory-save-queue-2026.md §2.4）。
 *
 * 本文件只碰 curate_queue 一张表：入队 + 表适配（SQL）/ 业务入口。
 * 状态机（领活 CAS、收尾、attempts 阈值、退避、租约）在 src/ledger.ts，两套队列共用一套。
 * 不调模型（那是 src/agents/entity.ts）、不写实体（那是 src/entity-gate.ts + 消费端）。
 *
 * 状态机照设计稿 §10.3：ready → leased → done，闸全拒 → skipped，3 次失败 → dead。
 * 幂等靠 UNIQUE(channel, kind, dedupe_key)，entity_extract 的 dedupe_key 就是 memory_id：
 * 同一条记忆重复入队只刷新 payload/updated_ts，不加行、不重置状态。
 *
 * 表由 scripts/apply-curate-schema.mjs 建，本文件不建表；缺表由调用方决定跳过。
 */
import os from 'node:os';
import { createLedger } from './ledger.js';
import type { Ledger, LedgerCounts, LedgerId, LedgerItem } from './ledger.js';
import type { AsyncLedgerOps } from './store/backend-async.js';
import { backendTarget } from './store/backend-target.js';
import type { BackendTarget } from './store/backend-target.js';

/**
 * 领到手的 curate 行：ledger 的 LedgerItem 加这张表的键列。
 *
 * 队列协议类型单点在这里（2026-11-15 刀 6）：entity-worker 只认这个形状，
 * 不自己照着 SQL 再写一份。字段名跟 curate_queue 表走，改列名要一起改。
 */
export interface CurateClaim extends LedgerItem {
  dedupe_key: string;
  payload_json: string;
  next_try_at: number;
}

/** enqueueEntityExtract 的入参；只认这些键，其余一概不读。 */
export interface EnqueueEntityExtractOptions {
  memoryId?: unknown;
  priority?: unknown;
  now?: unknown;
  dryRun?: unknown;
  log?: ((line: string) => void) | null;
}

export const CHANNEL = 'curate';
export const KIND = 'entity_extract';
/** 租约 180s：2-4s × 最多 3 次 + 余量（§10.4 的 L3）。 */
export const LEASE_MS = 180000;
/** 失败上限，超了 dead，不再重试。 */
export const MAX_ATTEMPTS = 3;
/** 退避阶梯（ms）：1 / 5 / 30 分钟，第 4 次 dead。 */
export const BACKOFF_MS = [60000, 5 * 60000, 30 * 60000];
/** 单批 8 条；并发由消费端控制（默认 2）。 */
export const BATCH = 8;

/** 三张表在不在（curate_run 也要，消费端写 run 记录才有意义）。 */
export async function hasCurateTables(target: BackendTarget | null | undefined): Promise<boolean> {
  if (!target) return false;
  try {
    return await backendTarget(target).queues.hasCurateTables();
  } catch {
    return false;
  }
}

/** 缺表提示每连接只打一次：表没建时每写一条记忆都 WARN 会把 memory_store.log 刷满。 */
const NO_TABLE_WARNED = new WeakSet<object>();

/** 本进程的租约 owner：host:pid，排障时一眼看出是谁领的。 */
export function leaseOwner(): string {
  return `${os.hostname()}:${process.pid}`;
}

/**
 * curate_queue 的表适配器：SQL 留在这里，状态机在 ledger。
 * 字段/状态名跟表走，ledger 只认「待领 / 在跑 / 完成 / 死 / 跳过」五个语义。
 */
export function curateQueueOps(target: BackendTarget): Promise<AsyncLedgerOps> {
  return backendTarget(target).queues.curateOps({ channel: CHANNEL, kind: KIND, leaseMs: LEASE_MS });
}

/** 建这张表的账本。阈值/退避/attempts 时机都由这里传，ledger 不硬编码。 */
export async function curateLedger(target: BackendTarget, { leaseMs = LEASE_MS }: { leaseMs?: number } = {}): Promise<Ledger> {
  return createLedger({
    channel: `curate/${KIND}`,
    kinds: [KIND],
    maxAttempts: MAX_ATTEMPTS,
    leaseMs: Number(leaseMs) || LEASE_MS,
    attemptsAt: 'claim',
    backoffMs: (attempts) => BACKOFF_MS[Math.min(Math.max(Number(attempts) || 1, 1) - 1, BACKOFF_MS.length - 1)],
    ops: await curateQueueOps(target),
  });
}

/**
 * 入队一条待抽实体的记忆。
 * @param {import('node:sqlite').DatabaseSync} db
 * @param {object} item
 * @param {string} item.memoryId 记忆 id（dedupe_key 就是它）
 * @param {number} [item.priority=50]
 * @param {number} [item.now]
 * @param {boolean} [item.dryRun]
 * @param {(line:string)=>void} [item.log]
 * @returns {{key:string, id:number|null, created:boolean}|null} 没有库/没表/失败返回 null
 */
export async function enqueueEntityExtract(target: BackendTarget | null, item: EnqueueEntityExtractOptions = {}): Promise<{ key: string; id: number | null; created: boolean } | null> {
  const memoryId = String(item.memoryId || '').trim();
  const log = typeof item.log === 'function' ? item.log : null;
  if (!memoryId) return null;
  if (!target) {
    log?.(`[entity-queue] 没有库可入队 memory=${memoryId}`);
    return null;
  }
  if (!(await hasCurateTables(target))) {
    if (!NO_TABLE_WARNED.has(target as object)) {
      NO_TABLE_WARNED.add(target as object);
      log?.('[entity-queue] curate_queue/curate_run 不在，入队静默跳过（先跑 scripts/apply-curate-schema.mjs）');
    }
    return null;
  }
  const payload = JSON.stringify({ memory_id: memoryId });
  if (item.dryRun) {
    log?.(`[entity-queue][dry-run] 不入队 memory=${memoryId}`);
    return { key: memoryId, id: null, created: false };
  }
  const now = Number(item.now) || Date.now();
  try {
    const queues = backendTarget(target).queues;
    const before = await queues.curateQueueRow(CHANNEL, KIND, memoryId);
    const id = await queues.enqueueCurate({
      channel: CHANNEL, kind: KIND, dedupeKey: memoryId, payload,
      priority: Number(item.priority) || 50, now,
    });
    return { key: memoryId, id: id || null, created: !before };
  } catch (error) {
    log?.(`[entity-queue] 入队失败 memory=${memoryId}：${String((error && (error as { message?: unknown }).message) || error)}`);
    return null;
  }
}

/**
 * 原子领取：两步 CAS（先选后改，UPDATE 带 state='ready' 条件），逻辑在 ledger。
 * @returns {Array<{id:number, dedupe_key:string, payload_json:string, attempts:number, next_try_at:number}>}
 */
export async function claimBatch(target: BackendTarget | null, { owner = leaseOwner(), batch = BATCH, now = Date.now(), leaseMs = LEASE_MS }: { owner?: string; batch?: number; now?: number; leaseMs?: number } = {}): Promise<CurateClaim[]> {
  if (!target || !(await hasCurateTables(target))) return [];
  return await (await curateLedger(target, { leaseMs })).claim(batch, { now, owner }) as CurateClaim[];
}

/** 一批处理完：逐条 state='done'，返回真正改到的条数。 */
export async function markDone(target: BackendTarget | null, ids: LedgerId[] | null | undefined, { now = Date.now() }: { now?: number } = {}): Promise<number> {
  if (!target || !ids?.length) return 0;
  const ledger = await curateLedger(target);
  let n = 0;
  for (const id of ids) n += Number(await ledger.finish(id, { now })) || 0;
  return n;
}

/** 一条都没抽到 / 全被闸拒：state='skipped'（不占重试额度）。 */
export async function markSkipped(target: BackendTarget | null, ids: LedgerId[] | null | undefined, { now = Date.now(), reason = '' }: { now?: number; reason?: string } = {}): Promise<number> {
  if (!target || !ids?.length) return 0;
  const ledger = await curateLedger(target);
  let n = 0;
  for (const id of ids) n += Number(await ledger.skip(id, { error: reason, now })) || 0;
  return n;
}

/**
 * 一条失败：attempts 到上限就 dead，否则回 ready 并按阶梯退避。
 * attempts 是领取时 +1 后的值（claimBatch 返回的就是它）。
 */
export async function failOne(target: BackendTarget | null, { id, attempts, error, now = Date.now() }: { id?: LedgerId | null; attempts?: number; error?: unknown; now?: number } = {}): Promise<{ state: string; attempts: number; nextTryAt?: number }> {
  if (!target || !id) return { state: 'unknown', attempts: 0 };
  return (await curateLedger(target)).fail(id, { attempts, error, now });
}

/** 租约过期的捞回 ready（attempts 领取时已经 +1，这里不再加）。 */
export async function reapExpired(target: BackendTarget | null, { now = Date.now() }: { now?: number } = {}): Promise<number> {
  if (!target || !(await hasCurateTables(target))) return 0;
  return (await curateLedger(target)).reap({ now });
}

/** 队列现状：消费端日志和验收都用它。 */
export async function queueStats(target: BackendTarget | null | undefined): Promise<LedgerCounts | null> {
  if (!target || !(await hasCurateTables(target))) return null;
  return (await curateLedger(target)).stats();
}
