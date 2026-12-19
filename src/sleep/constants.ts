/** 睡觉链的归档红线：稳定条目永不自动归档。 */
export const PROTECTED_TAGS = ['identity', 'preference', 'hardware', 'account', 'style', 'interest'];

/**
 * 合并簇的成员数硬上限（2026-12-03，t-mx7ijtl9-e9qx）。
 *
 * 2026-11-14 删掉 clusterMaxSize 后，3286 条的连通分量被整簇送进一轮：切批只看 token，
 * 窗口未知（budget=0）时整簇一批；增量复审又在全命中/部分变化两支各按 n(n-1)/2 扫对，
 * 64770 那笔 2746 个变化项 × 3286 成员 ≈ 9,020,610 对、18M 次 SHA1，一轮跑不完。
 * 30 是原 clusterMaxSize 的默认值：簇内任意两对只需 435 次 SHA1，110 个 30 条子批
 * 仍能被并发池并行问完。它同时约束四层：聚类（similar-graph / cluster）、token 切批、
 * 增量复审的成对扫描、以及 replay/prepare 消费老账时的隔离重排。
 */
export const DEFAULT_CLUSTER_MAX_SIZE = 30;

/**
 * 合并簇上限的唯一读法：只认配置 clusterMaxSize。
 *   - 没配 / 读坏 / 配 1 → 默认 30；
 *   - 配 0 或负数 → Infinity，显式「不限」（回滚口子，与 similar-graph 的 <=0 语义一致）。
 * 所有消费入口（聚类 / 切批 / 复审 / replay / prepare）都从这里取，别在调用点写死。
 */
export function clusterMaxSizeOf(cfg: { clusterMaxSize?: unknown } | null | undefined): number {
  const raw = cfg?.clusterMaxSize;
  if (raw === undefined || raw === null) return DEFAULT_CLUSTER_MAX_SIZE;
  const n = Math.floor(Number(raw));
  if (Number.isFinite(n)) {
    if (n >= 2) return n;
    if (n <= 0) return Infinity;
  }
  return DEFAULT_CLUSTER_MAX_SIZE;
}

export const ARCHIVABLE_TAGS = ['status', 'task', 'tmp', 'temp', 'progress', 'state'];
// 没有标签但明显是「某时点的进度快照」的，也算可归档
export const ARCHIVABLE_PATTERN = /^(20\d{2}[-年]\d{1,2}|截至|目前|当前状态)|还剩\s*\d|进度[:：]|队列|截至/;
// 正文在宣告某旧说法作废/失效的，也算可归档
export const REVOCATION_PATTERN = /作废|废止|不再适用|已废弃|已失效|已被取代|不再成立|已被推翻/;

/**
 * 生命周期第三段淘汰规则：active 且 useCount=0 且 ts 早于 90 天的零命中超龄条。
 * 提示词里让模型可提议 archive，落库层按同一条规则放行；纯函数给两边共用一份口径。
 */
export const STALE_USE_DAYS = 90;
export const STALE_USE_MS = STALE_USE_DAYS * 24 * 60 * 60 * 1000;

/** 是否为可淘汰的零命中超龄条：active、从未被 recall 命中（useCount=0）、ts 早于 90 天。 */
export function isStaleZeroUse(
  m: { status?: unknown; useCount?: unknown; ts?: unknown } | null | undefined,
  now: number = Date.now(),
): boolean {
  if (!m) return false;
  if (String(m.status || 'active') !== 'active') return false;
  if ((Number(m.useCount ?? 0) || 0) !== 0) return false;
  const ts = Date.parse(String(m.ts || ''));
  return Number.isFinite(ts) && now - ts > STALE_USE_MS;
}

/** sleep 归档候选里的零命中超龄批：按原顺序挑出满足 isStaleZeroUse 的条目。 */
export function staleArchiveCandidates<T extends { status?: unknown; useCount?: unknown; ts?: unknown }>(
  list: T[],
  now: number = Date.now(),
): T[] {
  return (Array.isArray(list) ? list : []).filter((m) => isStaleZeroUse(m, now));
}
