/**
 * observation 任务队列（2026-11-21，docs/observation-plan-v2.md §2/§3）。
 *
 * 只碰 observe_task 一张表：写侧登记、按租约领取、版本校验收尾。
 * 表由 scripts/apply-observe-schema.mjs 手建，本文件不建表；缺表时入队返回 null，
 * 领活返回空数组，收尾返回 false，调用方自己决定跳过还是报错。
 *
 * 事务口径：四个函数内部不开 BEGIN/COMMIT/SAVEPOINT，只用单条语句 + 带条件 CAS。
 * 调用方在写事务里可以直接调，出错由外层事务回滚；同一事务里反复 enqueue 只让
 * version 往上涨，不会多出行。
 *
 * 版本防旧结果：claim 返回领取后的 version，complete/fail 都带 version 条件；
 * 期间只要有人 enqueue（证据变了）或租约过期被别人重领，version 就变，旧结果落不进去、
 * 也不会把新任务标 done。complete/fail 传了 owner 时再校验 lease_owner，双保险。
 *
 * 领活侧防御（2026-11-22，t-mwr4i2td-7n7n）：写侧只挡自己的登记，历史脏行或别的入口
 * 写进来的 file/config/tool/unknown 实体照样会被领走、白烧模型调用。claim 领到候选后按
 * entity_key ≈ entities.norm 查 etype（复用 entityEtypeOf），命中 SKIP_OBSERVE_ETYPES 的行
 * 不返回，就地 CAS 置 done + last_error='skipped:non-entity-etype'：不删行、不涨 version、
 * 不动 tries。用 done 而不是新状态，是因为状态机只有 pending/leased/done 三态，新增状态会给
 * 所有按 done/pending 统计的读取方带进未知值；done + last_error 是既有字段，complete/fail
 * 的 WHERE 只认 leased，不会误清。之后若有人重新 enqueue，version+1 把行拉回 pending，
 * 再被跳过一次（轻量查表，不调模型）。查不到实体行、etype 为空一律放行：和写侧同一口径，
 * 「不知道类型」不当脏键。
 */
import type { BackendTarget } from './backend-target.js';
import { backendTarget } from './backend-target.js';

/** 默认租约：模型一次生成 + 落库 10 分钟够用；过期由 claim 直接重领，不另跑 reap。 */
export const OBSERVE_LEASE_MS = 10 * 60 * 1000;
/** 每轮默认最多 20 个实体（灰度预算，见 docs/observation-plan-v2.md §8）。 */
export const OBSERVE_BATCH = 20;
/** 失败回队列时 last_error 只留前 500 字，和 pending_ops 一个口径。 */
const LAST_ERROR_MAX = 500;

/**
 * 不该排队的实体类：文件 / 配置 / 工具 / 未知。
 *
 * 单一来源在本文件：写侧 observe-notify.ts 从这里 import（并按原路径 re-export），
 * 领活侧 claimObserveTasks 用同一份判定，两处不许各写一份清单。
 */
export const SKIP_OBSERVE_ETYPES: ReadonlySet<string> = new Set(['file', 'config', 'tool', 'unknown']);

/** claim 跳过非实体类行时写进 last_error 的固定文案，排障按它 grep。 */
export const OBSERVE_SKIP_ERROR = 'skipped:non-entity-etype';

export type ObserveStatus = 'pending' | 'leased' | 'done';

/** 写侧登记参数：只有这几个键会被读。 */
export interface EnqueueObserveOptions {
  /** 实体 id（entities.id）；空串表示暂未解析到实体行。 */
  entityId?: string;
  /** 为什么重新排队：save / archive / merge / split / text_update / unmount …，排障用。 */
  reason?: string;
  /** 覆盖当前时间（毫秒），测试用。 */
  now?: number;
  /** 出错时的日志出口；不传就静默返回 null。 */
  log?: (line: string) => void;
}

/** 入队结果；db 为空 / 键为空 / 缺表时返回 null。 */
export interface EnqueueObserveResult {
  entityKey: string;
  version: number;
  /** true = 新插一行；false = 命中已有行、version 涨了一次。 */
  created: boolean;
}

/** 领活参数。 */
export interface ClaimObserveOptions {
  limit?: number;
  owner?: string;
  leaseMs?: number;
  now?: number;
  /** 跳过非实体类行时的日志出口；不传就静默。 */
  log?: (line: string) => void;
}

/** 领到手的一项：version 必须原样带回 complete/fail。 */
export interface ObserveClaim {
  entityKey: string;
  entityId: string;
  version: number;
  reason: string;
  tries: number;
}

/** 收尾结果：false = 版本不符 / 状态不符 / owner 不符 / 缺表，旧结果作废，行未被改动。 */
export type ObserveSettleResult = boolean;

/** 收尾选项：owner 只有显式传了才校验，旧调用不传时行为不变。 */
export interface ObserveSettleOptions {
  now?: number;
  /** 领取时的 lease_owner；传了才要求库里一致，不传不校验。 */
  owner?: string;
}

/** 表在不在：老库没跑迁移时调用方要能优雅跳过。 */
export async function hasObserveTaskTable(target: BackendTarget | null | undefined): Promise<boolean> {
  if (!target) return false;
  try {
    return await backendTarget(target).queues.hasObserveTaskTable();
  } catch {
    return false;
  }
}

/**
 * 该实体键在 entities 表里的 etype（小写）。
 *
 * 缺 entities 表、查不到行、etype 为空/异常一律返回空串：调用方按「不知道类型」放行，
 * 不因为旧库没跑实体迁移就把登记 / 领活整段关掉。写侧与 claim 侧共用这一处查询。
 */
export async function entityEtypeOf(target: BackendTarget | null | undefined, key: unknown): Promise<string> {
  const norm = String(key ?? '').trim();
  if (!target || !norm) return '';
  try {
    return (await backendTarget(target).entities.etypeByNorm(norm)).trim().toLowerCase();
  } catch {
    return '';
  }
}

function toInt(value: unknown, fallback: number): number {
  const n = Number(value);
  return Number.isFinite(n) ? Math.trunc(n) : fallback;
}

function messageOf(error: unknown): string {
  return String((error && (error as { message?: unknown }).message) || error);
}

/**
 * 登记一个待重算 observation 的实体。
 *
 * 新建：version=1、status='pending'、enqueued_ts=updated_ts=now、entity_id/reason 取入参。
 * 已有：version=version+1、status 拉回 'pending'、清租约、updated_ts=now、reason 覆盖；
 *       enqueued_ts 不动（排队先后仍按第一次登记算，避免证据一变更就插队）。
 * 证据变更打断在跑的任务就靠这一条：version 变了，旧结果 complete/fail 都会返回 false。
 */
export async function enqueueObserveTask(
  target: BackendTarget | null | undefined,
  entityKey: string,
  opts: EnqueueObserveOptions = {},
): Promise<EnqueueObserveResult | null> {
  const key = String(entityKey ?? '').trim();
  const log = typeof opts.log === 'function' ? opts.log : null;
  if (!key) return null;
  if (!target || !(await hasObserveTaskTable(target))) {
    log?.(`[observe] 没有 observe_task，登记跳过 key=${key}（先跑 scripts/apply-observe-schema.mjs）`);
    return null;
  }
  const now = toInt(opts.now, Date.now());
  const entityId = String(opts.entityId ?? '');
  const reason = String(opts.reason ?? '');
  try {
    const out = await backendTarget(target).queues.enqueueObserveTask({ entityKey: key, entityId, reason, now });
    return { entityKey: key, version: out.version, created: out.created };
  } catch (error) {
    log?.(`[observe] 登记失败 key=${key}：${messageOf(error)}`);
    return null;
  }
}

/**
 * 领一批活：pending 的，或 leased 但租约已过期（lease_until < now）的。
 *
 * 先按 enqueued_ts 升序（同时间按 entity_key 稳定排序）取候选，再逐行 CAS：
 * UPDATE 同时校验 version 与「pending 或已过期」，只有真正改到的行才返回，
 * 同一进程/同一事务里不会被领两次。
 *
 * 过期重领（原来是 leased）同时让 version+1：旧 owner 手里那一版立即失效，
 * 迟到 complete/fail 的版本条件不再命中。pending 首次领取不涨 version。
 * 返回的 version 是领取后行上的版本（重领时已加过 1），必须原样带回 complete/fail。
 *
 * 领到候选后先查 entities.etype：命中 SKIP_OBSERVE_ETYPES 的行不返回，也不留在 pending，
 * 带同样的 version + 「pending 或已过期」条件 CAS 置 done、last_error='skipped:non-entity-etype'；
 * 不删行、不涨 version、不动 tries，CAS 没改到说明并发改了行，交给下一轮。
 * 查不到实体行 / etype 为空照旧领取（entityEtypeOf 返回空串）。
 */
export async function claimObserveTasks(
  target: BackendTarget | null | undefined,
  { limit = OBSERVE_BATCH, owner = '', leaseMs = OBSERVE_LEASE_MS, now = Date.now(), log }: ClaimObserveOptions = {},
): Promise<ObserveClaim[]> {
  if (!target || !(await hasObserveTaskTable(target))) return [];
  const cap = Math.max(1, toInt(limit, OBSERVE_BATCH));
  const lease = Math.max(1000, toInt(leaseMs, OBSERVE_LEASE_MS));
  const at = toInt(now, Date.now());
  const ownerText = String(owner ?? '');
  const logLine = typeof log === 'function' ? log : null;
  const queues = backendTarget(target).queues;
  const rows = await queues.observeTaskPending(at, cap) as Array<{
    entity_key?: unknown;
    entity_id?: unknown;
    status?: unknown;
    version?: unknown;
    reason?: unknown;
    tries?: unknown;
  }>;
  if (!rows.length) return [];
  const out: ObserveClaim[] = [];
  for (const row of rows) {
    const entityKey = String(row.entity_key ?? '');
    const version = toInt(row.version, 0);
    const etype = await entityEtypeOf(target, entityKey);
    if (SKIP_OBSERVE_ETYPES.has(etype)) {
      const marked = await queues.markObserveSkipped(entityKey, version, at, OBSERVE_SKIP_ERROR);
      if (marked > 0) {
        logLine?.(`[observe] 领活跳过非实体类 key=${entityKey} etype=${etype} version=${version}`);
      }
      continue;
    }
    const res = await queues.leaseObserveTask({ entityKey, version, owner: ownerText, leaseUntil: at + lease, now: at });
    if (res > 0) {
      // 候选取到的 status 与 CAS 修改的是同一行同一版本：leased 的都已涨到 version+1
      const claimedVersion = String(row.status ?? '') === 'leased' ? version + 1 : version;
      out.push({
        entityKey,
        entityId: String(row.entity_id ?? ''),
        version: claimedVersion,
        reason: String(row.reason ?? ''),
        tries: toInt(row.tries, 0),
      });
    }
  }
  return out;
}

/**
 * 提交结果：只有「还在租约里、version 没变、owner 对得上」才置 done。
 * 返回 false 时一行都不改——证据在模型跑期间变了，或租约已被别人重领，
 * 这份结果作废，任务留给当前 owner / 下一轮。
 */
export async function completeObserveTask(
  target: BackendTarget | null | undefined,
  entityKey: string,
  version: number,
  { now = Date.now(), owner }: ObserveSettleOptions = {},
): Promise<ObserveSettleResult> {
  if (!target || !(await hasObserveTaskTable(target))) return false;
  const at = toInt(now, Date.now());
  // owner 不传时绑 NULL，条件恒真，旧调用行为不变
  const ownerText = owner === undefined ? null : String(owner);
  return await backendTarget(target).queues.completeObserveTask(String(entityKey ?? '').trim(), toInt(version, -1), at, ownerText) > 0;
}

/**
 * 失败收尾：version 与 owner 一致才回 pending、tries+1、记 last_error、清租约。
 * 返回 false（版本已被 enqueue 顶掉 / 已过期重领 / owner 不符）时不改任何行，
 * 旧任务的失败账不记在新任务头上，也不会清掉新 owner 的租约。
 */
export async function failObserveTask(
  target: BackendTarget | null | undefined,
  entityKey: string,
  version: number,
  error: unknown,
  { now = Date.now(), owner }: ObserveSettleOptions = {},
): Promise<ObserveSettleResult> {
  if (!target || !(await hasObserveTaskTable(target))) return false;
  const at = toInt(now, Date.now());
  const message = messageOf(error).slice(0, LAST_ERROR_MAX);
  const ownerText = owner === undefined ? null : String(owner);
  return await backendTarget(target).queues.failObserveTask(String(entityKey ?? '').trim(), toInt(version, -1), at, message, ownerText) > 0;
}
