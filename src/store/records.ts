/**
 * 记忆的增删改查：save / update / archive / merge / reflect。
 *
 * 三条写路径（save / update / merge）的事务收尾统一走 commitWrite：
 * 写事务、snapshotVersion 更新、向量索引、挂载维护、metas/rowSeq 同步、异步入队
 * 这七件事只在这里做一遍。事务体本身的差异（新条插入 vs 老条替换）由各路径提供，
 * 但边界与账目不再各写一套——2026-11-15 拆 store.js 时收的口子。
 */
import { hasOriginColumn, deleteMemoryEntity } from '../entity-gate.js';
import { allocRowSeq, existingRowSeq, upsertRow } from './rows.js';
import { assertTextLint, assertWriteAllowed, discardedRecord, supersededRow } from './gate.js';
import { writeCoarseEntities } from './entities.js';
import { entityKeysMountedOn, entityKeysOf, notifyEntityNamesChanged } from './observe-notify.js';
import { reviewObservationsOnEvidenceChange } from './observation-review.js';
import type { ReviewResult } from './observation-review.js';
import { clamp01, dateFromHead, dateOnly, entityList, normalizeType } from './types.js';
import { inheritScope } from '../shared/scope.js';
import { logStore } from './log.js';
import type {
  CoarseHit, DiscardedRecord, MemoryPatch, MemoryRecord, MemoryView, RecordMeta, SavedRecord,
  StoreState, WriteGateResult,
} from './types.js';

/** commitWrite 的入参：事务体 + 事务外要同步的内存账。 */
interface CommitWriteInput {
  action: string;
  work: () => Promise<number> | number;
  nextMetas: MemoryRecord[];
  rowSeqId?: string | null;
  enqueueId?: string | null;
}

/** 新条落库的事务体入参。 */
interface WriteNewRecordInput {
  record: MemoryRecord;
  supersededUpdates?: MemoryRecord[];
  coarseHits?: CoarseHit[];
  vec: ArrayLike<number>;
}

/** 组装新记录的入参（save / merge / observation 同一口径）。 */
export interface NewRecordInput {
  trimmed: string;
  tagList: string[];
  type: string;
  source?: string;
  meta: RecordMeta;
  entities?: string[];
  validFrom?: unknown;
  supersedes?: string[];
}

/** 被取代旧条的入参。 */
interface SupersededInput {
  record: MemoryRecord;
  supersedes?: string[];
  archivedByGate?: string[];
  extraArchive?: string[];
}

/** 正文修订（lint → 向量 → 过闸）的结果。 */
interface TextRevision {
  next: MemoryRecord;
  nextVec: Float32Array;
  gateResult: WriteGateResult | null;
  coarseHits: CoarseHit[] | null;
}

/** 合并时带过去的结构字段。 */
interface MergeFields {
  entities: Set<string>;
  type?: string;
  confidence?: number;
  validFrom: string;
  /** 合并后条目的来源场合：源条一致才继承，否则 unknown（S4）。 */
  scope: string;
}

/**
 * 唯一的写入收尾。事务体的差异由 work(d) 提供；事务边界、版本号、内存索引、
 * 事件只在这里动，save / update / merge 共用。
 */
export async function commitWrite(state: StoreState, { action, work, nextMetas, rowSeqId, enqueueId = null }: CommitWriteInput): Promise<number> {
  const seq = await state.writeTx(action, () => work());
  state.metas = nextMetas;
  if (rowSeqId) {
    state.rowSeqById.set(rowSeqId, seq);
    state.maxRowSeq = Math.max(state.maxRowSeq || 0, seq);
  }
  if (enqueueId) state.enqueueEntityLater(enqueueId);
  return seq;
}

/**
 * 证据复核改了别的观察行，要把新状态并回 nextMetas。
 * commitWrite 的 nextMetas 在事务体之前求值，事务里改的行不并进去，下一次写会拿旧状态。
 */
function mergeReviewUpdates(nextMetas: MemoryRecord[], results: ReviewResult[]): void {
  for (const result of results) {
    for (const record of result.updated) {
      const at = nextMetas.findIndex((m) => m.id === record.id);
      if (at >= 0) nextMetas[at] = record;
      else nextMetas.push(record);
    }
  }
}

/**
 * 新条落库的事务体（save / merge 共用）：取 rowSeq + 正文 + 被取代的旧条 + 粗实体 + 向量。
 *
 * 2026-11-15（审计存储高-1）：以前 mergeMemories 先调 saveMemory 落新条，
 * 再对每个源条单独 updateMemory，三笔以上事务；中途抛错就留下「新条已落、源条还 active」。
 * 抽成这个函数后 merge 能在同一笔里再写源条的 merged 状态。
 */
export async function writeNewRecordTx(state: StoreState, { record, supersededUpdates = [], coarseHits = [], vec }: WriteNewRecordInput): Promise<number> {
  const rowSeq = await allocRowSeq(state);
  await upsertRow(state, record, rowSeq);
  for (const update of supersededUpdates) {
    await upsertRow(state, update, (await existingRowSeq(state, update.id)) ?? await allocRowSeq(state));
  }
  // 粗实体跟记忆同事务：新条落库那一刻就有实体，近邻/实体通道不空窗
  await writeCoarseEntities(state, record.id, coarseHits, record.ts);
  const vector = Float32Array.from(vec);
  await state.backend.vectors.insert(record.id, vector);
  state.vecIndex.set(record.id, vector);
  return rowSeq;
}

/**
 * 组装要落库的新记录（save / merge 共用）。
 * 两边口径必须一致：id/ts 生成、opinion 置信度、entities 老列、validFrom/validTo、supersedes。
 * 2026-11-15 抽出来——merge 改成一笔事务后不能再借 saveMemory，不抽就会两处漂移。
 */
export function buildNewRecord({ trimmed, tagList, type, source, meta, entities = [], validFrom = '', supersedes = [] }: NewRecordInput): MemoryRecord {
  const record: MemoryRecord = {
    id: `m_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`,
    text: trimmed,
    tags: tagList,
    type,
    source: source || 'agent',
    ts: new Date().toISOString(),
    useCount: 0,
  };
  // 来源场合（S4）：调用方知道就填，不知道落 unknown，别留空让人以为没写
  record.scope = String(meta.scope ?? '').trim() || 'unknown';
  if (type === 'opinion') record.confidence = clamp01(meta.confidence, 0.7);
  else if (meta.confidence !== undefined) record.confidence = clamp01(meta.confidence, 1);
  // 拆分子段要「写入那一刻就不可召回」：status 在同一笔 save 事务里落库，别事后再补一次 UPDATE。
  if (meta.status) record.status = String(meta.status);
  // 组标记进 extra（recordToRow 把非标准列全塞 extra），整组收尾时按 source/expected/index 对账。
  if (meta.__splitGroup) record.splitGroup = meta.__splitGroup;
  // memories.entities 老列留着做双读对照：工具路径写粗实体名，内部路径仍写自己给的
  if (entities.length) record.entities = [...new Set(entities)];
  // validFrom 服务端写：调用方给的（内部路径）优先，工具路径靠正文头部日期反抽
  const from = dateOnly(validFrom) || dateFromHead(trimmed);
  if (from) record.validFrom = from;
  const to = dateOnly(meta.validTo);
  if (to) record.validTo = to;
  if (supersedes.length) record.supersedes = supersedes;
  return record;
}

/**
 * 生命周期第三段：被取代/并入的旧条把 useCount 并给新条。
 * 旧条自己保留原计数（归档后不再被召回）；新条从 base 起累加，避免重复算同一条。
 */
function useCountOfSuperseded(state: StoreState, ids: unknown[], base = 0): number {
  let total = Number(base) || 0;
  for (const id of new Set(ids.map(String).filter(Boolean))) {
    const prior = state.metas.find((m) => m.id === id);
    if (prior) total += Number(prior.useCount ?? 0) || 0;
  }
  return total;
}

/**
 * 被取代的旧条目：supersededBy / validTo，跟新条目同一笔事务落库。
 * archivedByGate 里的要真归档（status=archived），其余只补 supersededBy/validTo（老行为）。
 */
function buildSupersededUpdates(state: StoreState, { record, supersedes = [], archivedByGate = [], extraArchive = [] }: SupersededInput): MemoryRecord[] {
  const archived = new Set(archivedByGate);
  const updates: MemoryRecord[] = [];
  for (const id of [...new Set([...supersedes, ...extraArchive])]) {
    if (archived.has(id)) {
      const row = supersededRow(state, id, record.id, record.ts);
      if (row) updates.push(row);
      continue;
    }
    const prior = state.metas.find((m) => m.id === id);
    if (!prior) continue;
    updates.push({
      ...prior,
      supersededBy: record.id,
      validTo: prior.validTo || record.validFrom || dateOnly(record.ts),
    });
  }
  return updates;
}

export async function saveMemory(
  state: StoreState,
  text: unknown,
  tags: unknown,
  source: string | undefined,
  meta: RecordMeta = {},
): Promise<SavedRecord | DiscardedRecord> {
  const trimmed = String(text || '').trim();
  if (!trimmed) throw new Error('text is empty');
  // 正文 lint 在 embed / 过闸之前：不合格的条目不花 embedding 的钱，也不进任何表
  if (!meta.__lintChecked) await assertTextLint(state, 'save', trimmed, source, meta.__lintReview);
  const tagList = Array.isArray(tags) ? tags.map(String) : [];
  const type = normalizeType(meta.type, tagList, trimmed);

  let vec = meta.__vector;
  if (!vec) [vec] = await state.embedTexts([trimmed]);
  if (!vec || !vec.length) throw new Error('embedding returned empty vector');
  if (state.dim === 0) state.dim = vec.length;
  if (vec.length !== state.dim) throw new Error(`dimension mismatch: got ${vec.length}, expected ${state.dim}`);

  // 唯一写入闸：mergeMemories 已经用同一份正文过闸，所以传 __gateChecked 免得问两遍
  // 2026-11-05 t-fix-first-run：带 supersedes 时把被取代的 id 也排除出召回，
  // 否则「新条取代旧条」会被旧条自己判成 DUPLICATE，整个 SUPERSEDES 路径走不通。
  const supersedes = entityList(meta.supersedes).filter((id) => state.metas.some((m) => m.id === id));
  // 只排除出闸、不建立取代关系：拆分子段保存时原条不能把子段判成 DUPLICATE，
  // 但 supersededBy/validTo 要等归档那笔事务再写（本票的 supersedes 副作用修复）。
  const gateExclude = [...new Set([...supersedes, ...entityList(meta.__gateExclude)])]
    .filter((id) => state.metas.some((m) => m.id === id));
  // 2026-11-13：实体必须在过闸之前算（写入闸 related 通道吃 entities），
  // 内部路径（sleep/consolidate/split）自带 entities 就照用，工具路径没有就靠粗实体兜。
  const explicitEntities = entityList(meta.entities);
  const coarseHits = explicitEntities.length ? [] : state.coarseMatcher!.match(trimmed);
  const gateEntities = explicitEntities.length ? explicitEntities : coarseHits.map((h) => h.display || h.norm);
  const gateResult = meta.__gateChecked
    ? null
    : await assertWriteAllowed(state, 'save', {
      text: trimmed, type, tags: tagList, entities: gateEntities, source, sourceFile: meta.sourceFile,
    }, { vector: vec, excludeIds: gateExclude, ids: [], lintReview: meta.__lintReview });
  if (gateResult?.verdict === 'DUPLICATE') return discardedRecord(trimmed, tagList, type, gateResult);

  // supersedes 上面已经算好（过闸前就要用它排除召回），这里只补写入闸判定的那条
  const archivedByGate = gateResult?.verdict === 'SUPERSEDES' && gateResult.matchedId ? [gateResult.matchedId] : [];
  if (archivedByGate.length && !supersedes.includes(archivedByGate[0])) supersedes.push(archivedByGate[0]);

  const record = buildNewRecord({
    trimmed, tagList, type, source, meta, entities: gateEntities, validFrom: meta.validFrom, supersedes,
  });
  if (supersedes.length) record.useCount = useCountOfSuperseded(state, supersedes);
  const supersededUpdates = buildSupersededUpdates(state, {
    record, supersedes, archivedByGate, extraArchive: entityList(meta.__archive),
  });
  const nextMetas = state.metas
    .map((m) => supersededUpdates.find((u) => u.id === m.id) || m)
    .concat(record);
  // 向量与正文同事务：都走 state.backend（同一连接/同一笔）；rowSeq 也在事务里取（见 allocRowSeq）
  await commitWrite(state, {
    action: 'save',
    work: async () => {
      const rowSeq = await writeNewRecordTx(state, { record, supersededUpdates, coarseHits, vec });
      // 新条实体与记忆同笔事务登记（docs/observation-plan-v2.md §4）：交给 observation 侧重算。
      // 拆分子段传 __observeReason='split'；其余新建路径默认 'new-memory'。
      await notifyEntityNamesChanged(state.backend, state.cfg, record.entities || [], String(meta.__observeReason || 'new-memory'));
      return rowSeq;
    },
    nextMetas,
    rowSeqId: record.id,
    // 事务外异步入队，交给 entity_extract 补实体（同一进程里排一次就够，dedupe_key=memory_id）
    enqueueId: record.id,
  });
  return record;
}

/**
 * 正文变了才走的那一段：lint → 向量 → 过闸。
 * 抽出来只为让 updateMemory 留在 80 行内，判定顺序与原实现逐行一致。
 */
async function prepareTextRevision(state: StoreState, id: string, prev: MemoryRecord, patch: MemoryPatch): Promise<TextRevision> {
  const trimmed = String(patch.text).trim();
  if (!trimmed) throw new Error('text is empty');
  // 只有正文变了才判（archive / 置信度调整不引入新事实）
  if (!patch.__lintChecked) await assertTextLint(state, 'update', trimmed, 'update', patch.__lintReview);
  const [vec] = await state.embedTexts([trimmed]);
  if (!vec || !vec.length) throw new Error('embedding returned empty vector');
  if (state.dim === 0) state.dim = state.backend.vectors.dim || vec.length;
  if (vec.length !== state.dim) throw new Error(`dimension mismatch: got ${vec.length}, expected ${state.dim}`);
  // 只有正文变了才需要过闸：archive / 置信度调整这类不引入新事实
  // 2026-11-05 t-fix-first-run：排除它自己与它 supersedes 的 id——否则改一个字就把自己判成重复，
  // 修订和 SUPERSEDES 全部 22/22 撞 DUPLICATE。
  const excludeIds = [id, ...entityList(patch.supersedes)];
  // 正文改了但没显式给实体：现算一遍粗实体喂给写入闸（同 save 的理由）。
  // 2026-11-15（审计实体中-8）：不再只在 entities 列为空时才算——
  // 重写后的挂载要按新正文换，否则旧正文抽出来的 agent 挂载会一直挂着。
  let coarseHits: CoarseHit[] | null = null;
  if (patch.entities === undefined) coarseHits = state.coarseMatcher!.match(trimmed);
  const gateEntities = patch.entities !== undefined
    ? patch.entities
    : (coarseHits?.length ? coarseHits.map((h) => h.display || h.norm) : entityList(prev.entities));
  const gateResult = await assertWriteAllowed(state, 'update', {
    text: trimmed,
    type: patch.type ?? prev.type,
    tags: patch.tags ?? prev.tags,
    entities: gateEntities,
    source: 'update',
    sourceFile: patch.sourceFile,
    ids: [String(id)],
  }, { vector: vec, excludeIds, lintReview: patch.__lintReview });
  const next: MemoryRecord = { ...prev, text: trimmed };
  return { next, nextVec: Float32Array.from(vec), gateResult, coarseHits };
}

/** 字段补丁（不含正文与 lint/向量）：顺序与老实现一致，tag 变了要重推 type。 */
function applyPatchFields(state: StoreState, next: MemoryRecord, patch: MemoryPatch, coarseHits: CoarseHit[] | null): void {
  if (patch.tags !== undefined) {
    next.tags = Array.isArray(patch.tags) ? patch.tags.map(String) : [];
    // 标签变了但没显式给 type：重新推断，别留着旧类型
    if (patch.type === undefined) next.type = normalizeType(undefined, next.tags, next.text);
  }
  if (patch.type !== undefined) next.type = normalizeType(patch.type, next.tags, next.text);
  if (patch.confidence !== undefined) next.confidence = clamp01(patch.confidence, 0.7);
  if (patch.entities !== undefined) {
    const entities = entityList(patch.entities);
    if (entities.length) next.entities = entities;
    else delete next.entities;
  }
  // 正文重写又没给实体：粗实体顺手换掉 memories.entities 老列（新表那几行在事务里换）
  if (coarseHits) {
    if (coarseHits.length) next.entities = [...new Set(coarseHits.map((h) => h.display || h.norm))];
    else delete next.entities;
  }
  if (patch.validFrom !== undefined) {
    const from = dateOnly(patch.validFrom);
    if (from) next.validFrom = from;
  }
  if (patch.validTo !== undefined) {
    const to = dateOnly(patch.validTo);
    if (to) next.validTo = to;
    else delete next.validTo;
  }
  if (patch.supersedes !== undefined) {
    const list = entityList(patch.supersedes).filter((x) => x !== next.id && state.metas.some((m) => m.id === x));
    if (list.length) next.supersedes = list;
  }
  if (patch.supersededBy !== undefined) next.supersededBy = patch.supersededBy;
  if (patch.status !== undefined) next.status = patch.status;
  if (patch.reason !== undefined) next.reason = patch.reason;
  next.updatedAt = new Date().toISOString();
}

export async function updateMemory(state: StoreState, id: string, patch: MemoryPatch): Promise<SavedRecord | DiscardedRecord> {
  const idx = state.metas.findIndex((m) => m.id === id);
  if (idx < 0) throw new Error(`memory not found: ${id}`);
  const prev = state.metas[idx];
  let next: MemoryRecord = { ...prev };
  let nextVec: Float32Array | null = null;
  let gateResult: WriteGateResult | null = null;
  let coarseHits: CoarseHit[] | null = null;
  if (patch.text !== undefined) {
    const rev = await prepareTextRevision(state, id, prev, patch);
    if (rev.gateResult?.verdict === 'DUPLICATE') {
      return {
        ...prev,
        discarded: true,
        verdict: rev.gateResult.verdict,
        matchedId: rev.gateResult.matchedId || null,
        reason: rev.gateResult.reason || '',
      };
    }
    next = rev.next;
    nextVec = rev.nextVec;
    gateResult = rev.gateResult;
    coarseHits = rev.coarseHits;
  }
  applyPatchFields(state, next, patch, coarseHits);
  // 写入闸判 SUPERSEDES：旧条归档跟这次修订同一笔事务，别拆成两次
  let archiveRow: MemoryRecord | null = null;
  if (gateResult?.verdict === 'SUPERSEDES' && gateResult.matchedId && gateResult.matchedId !== id) {
    archiveRow = supersededRow(state, gateResult.matchedId, id, next.updatedAt);
    if (archiveRow) {
      next.supersedes = [...new Set([...(next.supersedes || []), gateResult.matchedId])];
      next.useCount = useCountOfSuperseded(state, [gateResult.matchedId], Number(prev.useCount ?? 0));
    }
  }
  const nextMetas = state.metas.slice();
  nextMetas[idx] = next;
  if (archiveRow) {
    const at = nextMetas.findIndex((m) => m.id === archiveRow.id);
    if (at >= 0) nextMetas[at] = archiveRow;
  }
  await commitWrite(state, {
    action: 'update',
    work: async () => {
      // 旧挂载必须在 deleteMemoryEntity 之前取：改写/归档的受影响实体是「旧 ∪ 新」，
      // 光看 memories.entities 老列会漏掉 agent 后补的挂载（docs/observation-plan-v2.md §4）。
      const observeChanged = patch.text !== undefined || patch.entities !== undefined || patch.status === 'archived';
      const priorKeys = observeChanged ? await entityKeysMountedOn(state.backend, id) : [];
      const rowSeq = (await existingRowSeq(state, id)) ?? await allocRowSeq(state);
      await upsertRow(state, next, rowSeq);
      if (nextVec) {
        await state.backend.vectors.replace(id, nextVec);
        state.vecIndex.set(id, nextVec);
      }
      if (archiveRow) await upsertRow(state, archiveRow, (await existingRowSeq(state, archiveRow.id)) ?? await allocRowSeq(state));
      // 正文重写后旧挂载要跟着换：按 memory_id 全删（rule / agent 一起清），
      // 只删 origin='rule' 的话 agent 从旧正文抽出来的挂载会留在新正文上（2026-11-15，审计实体中-8）。
      // 老库没有 origin 列时整段跳过——宁可留旧行，也不能误删
      if (coarseHits && await hasOriginColumn(state.backend)) {
        await deleteMemoryEntity(state.backend, { memoryId: id, skipReview: true });
        await writeCoarseEntities(state, id, coarseHits, next.ts || '');
      }
      // 归档 reason='archive'；正文/实体改写 reason='rewrite'；拆分由 archive 的
      // opts.observeReason 覆盖成 'split'，并把子段实体一起带进来（同一笔事务）。
      if (observeChanged) {
        const reason = String(patch.__observeReason || (patch.status === 'archived' ? 'archive' : 'rewrite'));
        await notifyEntityNamesChanged(state.backend, state.cfg, [
          ...priorKeys,
          ...entityKeysOf(prev.entities || []),
          ...entityKeysOf(next.entities || []),
          ...entityKeysOf((patch.__observeEntities as unknown[]) || []),
        ], reason);
      }
      // 证据失效 / 正文改写：引用它的自动观察就地复核。
      // 放在登记之后：复核转 pending_review 时的 reason='review' 要盖过上面的 archive/rewrite。
      const becameArchived = patch.status === 'archived'
        && String(prev.status || 'active').toLowerCase() !== 'archived';
      const textChanged = patch.text !== undefined && String(next.text) !== String(prev.text || '');
      if (becameArchived || textChanged) {
        mergeReviewUpdates(nextMetas, [await reviewObservationsOnEvidenceChange(state.backend, {
          kind: becameArchived ? 'archive' : 'rewrite',
          evidenceIds: [id],
        }, { cfg: state.cfg })]);
      }
      return rowSeq;
    },
    nextMetas,
    rowSeqId: id,
  });
  return next;
}

/** archive 的附加字段：取代关系/有效期只在真正归档的这一笔事务里写，不跟子段保存同事务。 */
export interface ArchiveOptions {
  /** 指向承接原条的落库条目（拆分时是最后一个子段 id）。 */
  supersededBy?: string;
  /** 子段的结构字段，用来推 validTo；老口径是 prior.validTo || child.validFrom || child.ts。 */
  childValidFrom?: string;
  childTs?: string;
  /** 拆分场景：子段实体也在这笔归档事务里一起登记待观察（去重由 observe-notify 做）。 */
  observeEntities?: string[];
  /** 覆盖登记原因；默认按 status 走 'archive'，拆分传 'split'。 */
  observeReason?: string;
}

export async function archiveMemory(state: StoreState, id: string, reason?: string, opts: ArchiveOptions = {}): Promise<SavedRecord | DiscardedRecord> {
  const patch: MemoryPatch = { status: 'archived', reason: reason || '' };
  if (opts.observeReason) patch.__observeReason = opts.observeReason;
  if (opts.observeEntities?.length) patch.__observeEntities = opts.observeEntities;
  if (opts.supersededBy) {
    const prev = state.metas.find((m) => m.id === id);
    patch.supersededBy = opts.supersededBy;
    const to = prev?.validTo || dateOnly(opts.childValidFrom) || dateOnly(opts.childTs) || dateOnly(new Date().toISOString());
    if (to) patch.validTo = to;
  }
  // 归档状态与 supersededBy/validTo 一起走 updateMemory 的同一笔 writeTx
  return updateMemory(state, id, patch);
}

/** 合并时把结构字段带过去：取最早的 validFrom、最高置信度、实体并集。 */
function aggregateMergeFields(sources: MemoryRecord[], meta: RecordMeta): MergeFields {
  const entities = new Set<string>();
  let type = meta.type;
  let confidence = meta.confidence;
  let validFrom = dateOnly(meta.validFrom);
  const scopes = sources.map((m) => m.scope as string | undefined);
  for (const m of sources) {
    for (const e of m.entities || []) entities.add(e);
    if (!type) type = m.type;
    if (m.confidence !== undefined) {
      confidence = confidence === undefined ? m.confidence : Math.max(Number(confidence) || 0, m.confidence);
    }
    const from = dateOnly(m.validFrom) || dateOnly(m.ts);
    if (from && (!validFrom || from < validFrom)) validFrom = from;
  }
  const scope = String(meta.scope ?? '').trim() || inheritScope(scopes);
  return { entities, type, confidence, validFrom, scope };
}

/**
 * 合并多条记忆：新条 + supersedes 归档 + 源条转 merged + 源条旧挂载清理，全部落在**一笔** writeTx。
 *
 * 2026-11-15（审计存储高-1）：以前是 saveMemory 一笔 + 每个源条 updateMemory 各一笔，
 * 中途崩/抛错会留下新条已落、部分源条还 active，重跑又生成一条。现在：
 *   ① ids 先按内存里的记录过滤，过滤后不足 2 条直接抛，不产生任何写入；
 *   ② 所有 upsert / 挂载删除都在同一个 BEGIN IMMEDIATE 里，失败整笔回滚。
 */
export async function mergeMemories(
  state: StoreState,
  ids: unknown,
  text: unknown,
  tags: unknown,
  meta: RecordMeta = {},
): Promise<SavedRecord | DiscardedRecord> {
  const list = [...new Set(entityList(ids))].filter((id) => state.metas.some((m) => m.id === id));
  if (list.length < 2) throw new Error('merge needs at least 2 existing ids');
  const trimmed = String(text || '').trim();
  if (!trimmed) throw new Error('text is empty');
  if (!meta.__lintChecked) await assertTextLint(state, 'merge', trimmed, meta.sourceFile || 'merge', meta.__lintReview);
  const tagList = Array.isArray(tags) ? tags.map(String) : [];
  const sources = list.map((id) => state.metas.find((m) => m.id === id)) as MemoryRecord[];
  const { entities, type, confidence, validFrom, scope } = aggregateMergeFields(sources, meta);

  // 写入闸先于任何落库：DUPLICATE 连新条带旧条都不动
  // 2026-11-05 t-fix-first-run：本批源 id + supersedes 里点名的 id 全部排除出召回。
  // 不排除的话合并结果必然跟自己的成员撞 DUPLICATE（首跑 22/22 全灭，一条没落库）。
  const [vec] = await state.embedTexts([trimmed]);
  if (!vec || !vec.length) throw new Error('embedding returned empty vector');
  if (state.dim === 0) state.dim = vec.length;
  if (vec.length !== state.dim) throw new Error(`dimension mismatch: got ${vec.length}, expected ${state.dim}`);
  const excludeIds = [...new Set([
    ...list.map(String),
    ...entityList(meta.supersedes),
    ...entityList(meta.__archive),
  ])];
  const gateResult = await assertWriteAllowed(state, 'merge', {
    text: trimmed, type, tags: tagList, entities: [...entities], source: 'sleep:merge', sourceFile: meta.sourceFile,
    ids: list.map(String),
  }, { vector: vec, excludeIds, lintReview: meta.__lintReview });
  if (gateResult?.verdict === 'DUPLICATE') {
    return discardedRecord(trimmed, tagList, normalizeType(type, tagList, trimmed), gateResult);
  }

  // 新条按 saveMemory 的老口径组装（这里不能再调 saveMemory，否则又是一笔独立事务）
  const archiveIds = gateResult?.verdict === 'SUPERSEDES' && gateResult.matchedId ? [gateResult.matchedId] : [];
  const supersedes = entityList(meta.supersedes === undefined ? list : meta.supersedes)
    .filter((id) => state.metas.some((m) => m.id === id));
  for (const id of archiveIds) if (!supersedes.includes(id)) supersedes.push(id);
  const record = buildNewRecord({
    trimmed,
    tagList,
    type: normalizeType(type, tagList, trimmed),
    source: 'sleep:merge',
    meta: { ...meta, confidence, scope },
    entities: [...entities],
    validFrom,
    supersedes,
  });
  // 合并掉的源条也是旧版本：它们的效用并给新条（supersedes 可能只写了其中一部分）
  record.useCount = useCountOfSuperseded(state, [...supersedes, ...list]);
  const supersededUpdates = buildSupersededUpdates(state, {
    record, supersedes, archivedByGate: archiveIds, extraArchive: entityList(meta.__archive),
  });
  const now = new Date().toISOString();
  const mergedUpdates = list.map((id): MemoryRecord => {
    const prior = supersededUpdates.find((u) => u.id === id) || state.metas.find((m) => m.id === id);
    return { ...prior, status: 'merged', reason: `merged into ${record.id}`, updatedAt: now } as MemoryRecord;
  });
  const nextMetas = state.metas
    .map((m) => mergedUpdates.find((u) => u.id === m.id) || supersededUpdates.find((u) => u.id === m.id) || m)
    .concat(record);

  await commitWrite(state, {
    action: 'merge',
    work: async () => {
      // 源条挂载在这笔事务里会被删，实体键必须在删除前取；和源条 entities、新条实体并集登记
      const sourceKeys: string[] = [];
      for (const id of list) {
        sourceKeys.push(...await entityKeysMountedOn(state.backend, id));
        const prior = state.metas.find((m) => m.id === id);
        sourceKeys.push(...entityKeysOf(prior?.entities || []));
      }
      const rowSeq = await writeNewRecordTx(state, { record, supersededUpdates, vec });
      for (const update of mergedUpdates) {
        await upsertRow(state, update, (await existingRowSeq(state, update.id)) ?? await allocRowSeq(state));
      }
      // 源条退场，挂载跟着清：合并掉的记忆不该还挂在实体上占 mem_count / surface.count，
      // 也不该再被实体通道召回（审计实体中-7/中-8/中-9 的删除面）。
      for (const id of list) {
        try {
          await deleteMemoryEntity(state.backend, { memoryId: id, skipReview: true });
        } catch (error) {
          logStore(state.cfg, 'WARN', '合并时清挂载失败（合并照做）', `${id}：${String((error && (error as { message?: unknown }).message) || error)}`);
        }
      }
      await notifyEntityNamesChanged(state.backend, state.cfg, [
        ...sourceKeys,
        ...entityKeysOf(record.entities || []),
        ...entityKeysOf([...entities]),
      ], 'merge');
      // 源条并进新条：引用源条的自动观察改指后继（不合法就删边），再按来源根重算。
      // 新条与源条的 merged 状态都已在本笔事务里落库，后继校验读到的是最新状态。
      const successorOf: Record<string, string> = {};
      for (const id of list) successorOf[id] = record.id;
      mergeReviewUpdates(nextMetas, [await reviewObservationsOnEvidenceChange(state.backend, {
        kind: 'merge',
        evidenceIds: list,
        successorOf,
      }, { cfg: state.cfg })]);
      return rowSeq;
    },
    nextMetas,
    rowSeqId: record.id,
    // 事务外异步入队，交给 entity_extract 给新条补实体
    enqueueId: record.id,
  });
  return record;
}

/** opinion 置信度调整，照 Hindsight：矛盾掉得比削弱快一倍 */
export async function reflect(state: StoreState, id: string, signal: unknown): Promise<SavedRecord | DiscardedRecord> {
  const m = state.metas.find((x) => x.id === id);
  if (!m) throw new Error(`memory not found: ${id}`);
  const type = normalizeType(m.type, m.tags, m.text);
  if (type !== 'opinion') throw new Error(`不是 opinion 条目：${id}（${type}）`);
  const alpha = Math.max(0.01, Math.min(0.5, Number(state.cfg.opinionAlpha) || 0.1));
  const before = clamp01(m.confidence, 0.7);
  const kind = String(signal || '').toLowerCase();
  let after: number;
  if (kind === 'reinforce') after = Math.min(before + alpha, 1);
  else if (kind === 'weaken') after = Math.max(before - alpha, 0);
  else if (kind === 'contradict') after = Math.max(before - 2 * alpha, 0);
  else throw new Error('signal 只能是 reinforce / weaken / contradict');
  return updateMemory(state, id, { confidence: Number(after.toFixed(3)) });
}

/** 单条记忆的对外视图（listAll / 快照共用一份，别各写各的字段）。 */
export function listView(m: MemoryRecord): MemoryView {
  return {
    id: m.id,
    text: m.text,
    tags: m.tags || [],
    type: normalizeType(m.type, m.tags, m.text),
    confidence: m.confidence === undefined ? null : m.confidence,
    entities: m.entities || [],
    validFrom: m.validFrom || '',
    validTo: m.validTo || '',
    ts: m.ts,
    status: m.status || 'active',
    reason: m.reason || '',
    useCount: Number(m.useCount ?? 0) || 0,
    lastUsedAt: m.lastUsedAt || '',
  };
}

export function listAllItems(state: StoreState): MemoryView[] {
  return state.metas.map(listView);
}
