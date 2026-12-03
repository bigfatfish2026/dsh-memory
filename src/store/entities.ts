/**
 * 实体挂载的写与读。
 *
 * 写：事务内落粗实体行（origin='rule'），失败只记日志、不回滚整条记忆。
 * 读：entityMatches / entityView，给 memory_entity 工具用。
 * 详细路径（agent 抽取、队列消费）在 src/entity-*.ts，这里只管 store 这一侧。
 */
import { insertMemoryEntity } from '../entity-gate.js';
import { keyLog } from '../file-log.js';
import type { KeyLogConfig } from '../file-log.js';
import { isHiddenObservation } from '../memory-link.js';
import { personResolverOf } from '../person-resolve.js';
import { clamp01, dateOnly, normalizeType } from './types.js';
import { isActive } from './rows.js';
import { logStore } from './log.js';
import type { CoarseHit, EntityView, MemoryRecord, StoreState } from './types.js';

/** 事务内写粗实体行：命中就 role='about', origin='rule'，幂等。 */
export async function writeCoarseEntities(state: StoreState, memoryId: string, hits: CoarseHit[] | null | undefined, ts?: string): Promise<number> {
  if (!hits?.length) return 0;
  const { cfg } = state;
  let n = 0;
  for (const h of hits) {
    try {
      // 同步写入就在这行记账：memory_entity 真插进去时由 insertMemoryEntity 同事务维护
      // entity_surface（count+1 / 建 surface 行），不再等异步 entity_extract 补
      if (await insertMemoryEntity(state.backend, {
        memoryId,
        entityId: h.id,
        ts,
        attrs: {},
        origin: 'rule',
        log: (line: string) => keyLog(cfg as KeyLogConfig, line),
      })) n += 1;
    } catch (error) {
      // 实体表坏了不该回滚整条记忆：粗实体是加分项，丢了下轮队列会补
      logStore(cfg, 'WARN', '粗实体落库失败（记忆照写）', `${memoryId}/${h.norm}：${String((error && (error as { message?: unknown }).message) || error)}`);
    }
  }
  return n;
}

export function entityMatches(m: MemoryRecord, name: unknown): boolean {
  const target = String(name || '').toLowerCase().trim();
  if (!target) return false;
  if ((m.entities || []).some((e) => e.toLowerCase().includes(target) || target.includes(e.toLowerCase()))) {
    return true;
  }
  // 老条目没有 entities 字段：名字够长就按文本包含兜底
  return target.length >= 2 && String(m.text || '').toLowerCase().includes(target);
}

/**
 * 查询串 → 这个人在库里的挂载记忆 id（S4-4：entityMatches 之外的第二路）。
 * 走 person_names/person_identifiers 反查实体，再按 memory_entity 取记忆；
 * 三表不在或解析不到就是空集，entityView 行为与今天一致。
 */
async function mountedMemoryIds(state: StoreState, name: unknown): Promise<Set<string>> {
  try {
    const resolver = personResolverOf(state.backend);
    const ids = await resolver.entityIdsForQuery(name);
    return ids.length ? new Set(await resolver.memoryIdsOf(ids)) : new Set();
  } catch {
    return new Set();
  }
}

/** 把一批记忆折成 EntityView（计数与列表同一口径）。 */
function viewFromPool(pool: MemoryRecord[], name: unknown, limit: number): EntityView {
  const byType: Record<string, MemoryRecord[]> = { world: [], experience: [], opinion: [], observation: [] };
  for (const m of pool) {
    const type = normalizeType(m.type, m.tags, m.text);
    byType[type].push(m);
  }
  const opinions = byType.opinion;
  const avgConfidence = opinions.length
    ? Number((opinions.reduce((s, m) => s + clamp01(m.confidence, 0.7), 0) / opinions.length).toFixed(3))
    : null;
  const flat = pool
    .slice()
    .sort((a, b) => String(b.validFrom || b.ts).localeCompare(String(a.validFrom || a.ts)))
    .slice(0, Math.max(1, limit));
  return {
    name: String(name),
    total: pool.length,
    counts: {
      world: byType.world.length,
      experience: byType.experience.length,
      opinion: byType.opinion.length,
      observation: byType.observation.length,
    },
    avgConfidence,
    items: flat.map((m) => ({
      id: m.id,
      type: normalizeType(m.type, m.tags, m.text),
      text: m.text,
      ...(m.confidence === undefined ? {} : { confidence: Number(m.confidence) }),
      date: m.validFrom || dateOnly(m.ts),
    })),
  };
}

/** 按实体聚合：观察网络（S）的本机简化版，不生成摘要，只把相关的 W/B/O 摆齐 */
export async function entityView(state: StoreState, name: unknown, limit: number = 8): Promise<EntityView> {
  // 计数与列表同一口径：隐藏的自动观察（待复核 / evidence- 归档）不计数也不列出；
  // 手工 observation 没有 autoObservation 标记，isHiddenObservation 为假，行为不变。
  const mounted = await mountedMemoryIds(state, name);
  const pool = state.metas.filter(
    (m) => isActive(m) && !isHiddenObservation(m) && (entityMatches(m, name) || mounted.has(m.id)),
  );
  return viewFromPool(pool, name, limit);
}

/**
 * 按 entity_id 精确聚合（memory_entity 工具用）：只算挂在这些实体上的记忆，
 * 不再按文本包含捞——「鱼鱼」有歧义时，不能把另一个鱼鱼的条目混进来。
 */
export async function entityViewOf(state: StoreState, entityIds: number[], name: unknown, limit: number = 8): Promise<EntityView> {
  const ids = [...new Set(entityIds.map(Number).filter((n) => Number.isFinite(n)))];
  if (!ids.length) return viewFromPool([], name, limit);
  let mounted = new Set<string>();
  try {
    mounted = new Set(await personResolverOf(state.backend).memoryIdsOf(ids));
  } catch {
    mounted = new Set();
  }
  const pool = state.metas.filter((m) => isActive(m) && !isHiddenObservation(m) && mounted.has(m.id));
  return viewFromPool(pool, name, limit);
}
