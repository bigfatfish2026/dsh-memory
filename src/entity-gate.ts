/**
 * 实体准入闸的对外面。
 *
 * 实现在 src/entity-graph.ts 的 EntityGraph 类：entity_surface/origin 缓存、实体 upsert、
 * 闸判定、挂载计数都归实例私有。本文件只保留旧导出名和旧函数签名（测试、脚本照用），
 * 每个函数按 db 取同一个实例再转调。
 */
import { EntityGraph, entityGraphOf, ROLES, KNOWN_ETYPES } from './entity-graph.js';
import type { BackendTarget } from './store/backend-target.js';
import type {
  DeleteMemoryEntityOptions,
  EntityIssueOptions,
  GateEntityOptions,
  GateVerdict,
  InsertMemoryEntityOptions,
  MaintainSurfaceOptions,
  MaintainSurfaceResult,
  SurfaceCache,
  UpsertEntityOptions,
  UpsertEntityResult,
} from './entity-graph.js';

export { EntityGraph, entityGraphOf, ROLES, KNOWN_ETYPES };

/** gateEntityName 的入参：target 决定取哪个实体图实例（生产传 state.backend）。 */
export type GateEntityNameOptions = GateEntityOptions & { target: BackendTarget };

/** memory_entity 有没有 origin 列（老库可能还没跑 apply-curate-schema.mjs）。 */
export function hasOriginColumn(target: BackendTarget): Promise<boolean> {
  return entityGraphOf(target).hasOriginColumn();
}

export function activeMemoryCount(target: BackendTarget): Promise<number> {
  return entityGraphOf(target).activeMemoryCount();
}

/** 某实体的 df：在 memory_entity 里出现多少次。 */
export function entityDf(target: BackendTarget, entityId: number): Promise<number> {
  return entityGraphOf(target).entityDf(entityId);
}

/** 泛词判定：df / active > genericDf，且 df 至少到 genericDfMin（默认 20）。 */
export function isGenericEntity(target: BackendTarget, entityId: number, genericDf = 0.05, genericDfMin = 20): Promise<boolean> {
  return entityGraphOf(target).isGenericEntity(entityId, genericDf, genericDfMin);
}

export function entityIssue(target: BackendTarget, opts: EntityIssueOptions): Promise<void> {
  return entityGraphOf(target).entityIssue(opts);
}

/** entities.mem_count 的唯一维护入口。 */
export function bumpEntityMemCount(target: BackendTarget, entityId: number, delta = 1): Promise<number> {
  return entityGraphOf(target).bumpEntityMemCount(entityId, delta);
}

/** 读整张 entity_surface 进内存缓存；版本没变就复用，force=true 强制重读。 */
export function loadSurfaceCache(target: BackendTarget, opts: { force?: boolean } = {}): Promise<SurfaceCache> {
  return entityGraphOf(target).loadSurfaceCache(opts);
}

/** 按 norm/surface 查 entity_surface 取或建实体；返回 {id, etype}。 */
export function upsertEntity(target: BackendTarget, opts: UpsertEntityOptions = {} as UpsertEntityOptions): Promise<UpsertEntityResult> {
  return entityGraphOf(target).upsertEntity(opts);
}

/** 一条记忆真正挂上某实体时，同步维护 entity_surface。 */
export function maintainSurfaceForEntity(target: BackendTarget, opts: MaintainSurfaceOptions = {}): Promise<MaintainSurfaceResult> {
  return entityGraphOf(target).maintainSurfaceForEntity(opts);
}

/** 过四道闸 + df 闸，返回能不能落库。 */
export function gateEntityName(opts: GateEntityNameOptions = {} as GateEntityNameOptions): Promise<GateVerdict> {
  return entityGraphOf(opts.target).gateEntityName(opts);
}

/** 落一条 memory_entity（幂等）。 */
export function insertMemoryEntity(target: BackendTarget, opts: InsertMemoryEntityOptions = {} as InsertMemoryEntityOptions): Promise<boolean> {
  return entityGraphOf(target).insertMemoryEntity(opts);
}

/** 删一批 memory_entity（按 memory_id，可选 origin）。 */
export function deleteMemoryEntity(target: BackendTarget, opts: DeleteMemoryEntityOptions = {}): Promise<number> {
  return entityGraphOf(target).deleteMemoryEntity(opts);
}

/** entity_surface.count -1。 */
export function bumpSurfaceCount(target: BackendTarget, entityId: number, delta = -1): Promise<number> {
  return entityGraphOf(target).bumpSurfaceCount(entityId, delta);
}
