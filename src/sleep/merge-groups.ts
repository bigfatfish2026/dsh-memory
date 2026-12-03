/**
 * 合批包的「按完整组」落地与超限重排（2026-12-03，t-mx7ijtl9-e9qx）。
 *
 * 从 sleep/pool.ts 的 commitPackedMerge 抽出来，pool 与 replay 共用一份：
 *   - 组内 op 留、跨组 op 作废；某组没结论/全 invalid 时只降级这一组，别的组照常落库；
 *   - 组内成员失活只淘汰该组（调用方在 prepare 阶段筛组），落地这里只认完整组；
 *   - 成员数超过 clusterMaxSize 时按完整组切包重排，不猜原边界。
 */
import { groupOpsOf, validateOps } from '../agents/merge.js';
import { enqueue } from '../ingest-index.js';
import { reviewAdditionsFromOps } from '../item-review-cache.js';
import { chunkBySize, chunkGroups } from './batching.js';
import type { DatabaseSync } from 'node:sqlite';
import type { AgentOp, AgentClusterItem } from './agent-ops.js';
import type { BackendTarget } from '../store/backend-target.js';
import type { ItemReviewCache } from '../item-review-cache.js';
import type { MemoryView } from '../store/types.js';
import type { SleepCfg } from './env.js';

/** 合批包落地结果（与 MergeCommitResult 的 applied/acted/degraded 同形）。 */
export interface PackedCommitResult {
  acted: number;
  applied: {
    merged: unknown[]; updated: unknown[]; archived: unknown[]; added: unknown[]; split: unknown[]; rejected: unknown[];
    [key: string]: unknown[];
  };
  degraded: number;
}

/** 按组落地要用到的依赖（pool / replay 各自注入自己的句柄）。 */
export interface PackedCommitDeps {
  cfg: SleepCfg;
  log: (line: string) => void;
  pendingDb: () => DatabaseSync | null;
  applyAgentOps: (ops: AgentOp[], opts: { cluster: AgentClusterItem[]; dryRun: boolean; fp: string }) => Promise<{
    merged: unknown[]; updated: unknown[]; archived: unknown[]; added: unknown[]; split: unknown[]; rejected: unknown[];
  }>;
  putItemReview?: (additions: ItemReviewCache) => unknown;
  /** 降级单对重排的入队目标（pending_ops 所在后端）。 */
  target: BackendTarget;
}

/**
 * 合批包的 commit：ops 按组分桶，跨组 op 作废；某组没给结论 / 给的 op 全 invalid 时，
 * 只把这一组降级成单对 merge_batch 重新入队，别的组照常落库——「只失败那组」。
 */
export async function commitPackedGroups(
  deps: PackedCommitDeps,
  { batchLabel, groups, ops }: { batchLabel: string; groups: MemoryView[][]; ops: unknown[] },
): Promise<PackedCommitResult> {
  const { cfg, log, pendingDb, applyAgentOps, putItemReview, target } = deps;
  const { byGroup, cross } = groupOpsOf(ops, groups.map((g) => g.map((m) => ({ id: String(m.id) }))));
  if (cross.length) {
    log(`[pack] batch=${batchLabel.slice(0, 12)} 跨组 op ${cross.length} 条作废（ids=${cross.map((o) => (o.ids || []).join('+')).join(',')}）`);
  }
  let acted = 0;
  const merged: PackedCommitResult['applied'] = {
    merged: [], updated: [], archived: [], added: [], split: [], rejected: [],
  };
  let degraded = 0;
  for (let i = 0; i < groups.length; i += 1) {
    const gItems = groups[i].map((m) => ({ id: String(m.id), text: String(m.text || '') }));
    const gOps = byGroup.get(i) || [];
    let done = 0;
    if (gOps.length) {
      const checked = validateOps(gOps, gItems, {
        maxChars: Number(cfg.splitMaxChars) || 200,
        db: pendingDb(),
        batchId: `${batchLabel}#g${i + 1}`,
        log: (line: string) => log(line),
      });
      if (checked.valid.length) {
        const applied = await applyAgentOps(checked.valid, { cluster: groups[i], dryRun: false, fp: `${batchLabel}#g${i + 1}` });
        for (const k of Object.keys(merged)) {
          if (Array.isArray(applied[k as keyof typeof applied])) merged[k].push(...applied[k as keyof typeof applied]);
        }
        done = applied.merged.length + applied.updated.length + applied.archived.length
          + applied.added.length + applied.split.length;
        // 条目级结论：只有真的进过校验、模型明确点到的 id 才记；校验被拒/写入闸打回的一条不记
        putItemReview?.(reviewAdditionsFromOps(groups[i] as unknown as never[], checked.valid, {
          rejected: [
            ...checked.invalid.map((x) => ({ ids: x.ids })),
            ...applied.rejected as { ids?: unknown; id?: unknown }[],
          ],
        }));
        acted += done;
      }
    }
    if (!done) {
      // 这组没落成：降级成单对请求，独立 attempts；整包不因它卡住
      const [a, b] = groups[i];
      const label = `single:${a.id}+${b.id}`;
      await enqueue(target, 'merge_batch', label, {
        batch: label,
        ids: [String(a.id), String(b.id)].sort(),
        items: [a, b].map((m) => ({ id: String(m.id), text: String(m.text || '') }))
          .sort((x, y) => (x.id < y.id ? -1 : 1)),
        reason: 'pack_degrade',
      }, {
        dryRun: false, reviveDead: true, reviveKeys: ['batch', 'ids', 'items'], log: (line: string) => log(line),
      });
      degraded += 1;
    }
  }
  log(`[pack] batch=${batchLabel.slice(0, 12)} 组 ${groups.length} 落 ${groups.length - degraded} 降级 ${degraded} 动作 ${acted}`);
  return { acted, applied: merged, degraded };
}

/** 一条重排出来的 merge_batch payload（与 planPoolQueues 入队形状一致）。 */
export interface ReplanBatch {
  label: string;
  ids: string[];
  items: Array<{ id: string; text: string }>;
  groups?: string[][];
}

/**
 * 超限隔离重排：把一条超限的老账切成 <=maxItems 的子批，不猜原边界。
 *   - 有组：按完整组切包（组本身不拆），子批继续带 groups；
 *   - 无组（缺组）：按成员原顺序切块，子批不带 groups。
 * 返回 <=1 个包时调用方不必重排（交给原路径）。
 */
export function replanOversized(
  cluster: MemoryView[],
  groups: MemoryView[][] | null,
  maxItems: number,
  batchLabel: string,
): ReplanBatch[] {
  const list = Array.isArray(cluster) ? cluster : [];
  if (!list.length) return [];
  const groupChunks = groups && groups.length
    ? chunkGroups(groups, maxItems)
    : chunkBySize(list, maxItems);
  if (groupChunks.length <= 1) return [];
  return groupChunks.map((chunk, index) => {
    const gs = groups && groups.length ? chunk as MemoryView[][] : null;
    const members = gs ? gs.flat() : chunk as MemoryView[];
    const label = `${batchLabel}#r${index + 1}`;
    const sortedIds = members.map((m) => String(m.id)).sort();
    const items = members
      .map((m) => ({ id: String(m.id), text: String(m.text || '') }))
      .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    return {
      label,
      ids: sortedIds,
      items,
      ...(gs ? { groups: gs.map((g) => g.map((m) => String(m.id))) } : {}),
    };
  });
}

/** 把重排包逐条幂等入队（reviveDead：同键的 dead 账也能复活成一轮新活）。 */
export async function enqueueReplans(
  target: BackendTarget,
  plans: ReplanBatch[],
  log: (line: string) => void,
): Promise<number> {
  let n = 0;
  for (const plan of plans) {
    await enqueue(target, 'merge_batch', plan.label, {
      batch: plan.label,
      ids: plan.ids,
      items: plan.items,
      ...(plan.groups ? { groups: plan.groups } : {}),
      reason: 'oversized_replan',
    }, { dryRun: false, reviveDead: true, reviveKeys: ['batch', 'ids', 'items'], log });
    n += 1;
  }
  return n;
}
