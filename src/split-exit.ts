/**
 * 「不可拆」出口（2026-12-01，t-mx445iwq-lonb F1）。
 *
 * 预检无切点 / 判定缓存命中这两支以前只会 recordSplitFailure 回 pending，attempts 不涨，
 * 于是永远回 pending（线上 1267 条）。现在给它们一个终态出口：
 *
 *   - 原条还在（有 memories 行且 active）→ 原条本来就是库里的，不写库：
 *     op done `keep_unsplittable`；
 *   - 没有原条（merge add 候选）→ 原文照 store.save 落库，打 tag `unsplit`：
 *     op done `landed_unsplittable`；
 *   - 写入闸判重 → done `unsplittable_duplicate`（原文已有承接，不新增）；
 *   - 正文 lint 拒 → dead `unsplittable_lint_reject`（payload 留着给人看）；
 *   - 写入闸未决（WRITE_GATE_PENDING）→ 回 pending，attempts 不涨（不是模型的错）。
 *
 * 写库由消费端放在 writeLock 里调；本模块只做「这一条 op 的出口」，不碰批次调度。
 * 开关语义在调用方（pipeline.unsplittableExit：off / dry / on）；off 与 dry 走旧回队路径。
 */
import { markOp } from './ingest-index.js';
import { partSourceOf, savedPartId, splitTypeOf } from './split-identity.js';
import type { DatabaseSync } from 'node:sqlite';
import type { MemoryRecord, Row } from './store/types.js';

/** 出口需要的 store 面（真实 store 与测试假 store 都满足）。 */
export interface UnsplitExitStore {
  metas?: () => MemoryRecord[];
  typeOf?: (m: MemoryRecord) => string;
  save: (text: string, tags: string[], source: string, extra: Record<string, unknown>) => Promise<{
    id?: string | number;
    discarded?: boolean;
    entities?: string[];
  }>;
}

export type UnsplitExitAction = 'keep' | 'landed' | 'duplicate' | 'lint_reject' | 'gate_pending' | 'error';

/** 一次出口的结果：action 给统计与日志，status 是 op 行最终状态（null = 没落成行）。 */
export interface UnsplitExitResult {
  action: UnsplitExitAction;
  status: string;
  reason: string;
  id?: string;
  replay?: boolean;
  error?: unknown;
}

export interface UnsplitExitInput {
  db: DatabaseSync;
  store: UnsplitExitStore;
  /** pending_ops 行 id（状态迁移直接按它写）。 */
  opId: string | number;
  /** 原条 id（payload.source_id 优先，其次队列键）。 */
  sourceId: string;
  /** op 的 dedupe_key（队列键来源时用它拼 partSource）。 */
  dedupeKey: string;
  text: string;
  source: MemoryRecord | null;
  payload: Row | null;
  /** 为什么走到出口：precheck | cache。 */
  why: string;
  now: number;
  log?: ((line: string) => void) | null;
}

/** 把一条不可拆 op 落地（调用方负责 writeLock 串行）。 */
export async function exitUnsplittable(input: UnsplitExitInput): Promise<UnsplitExitResult> {
  const { db, store, opId, sourceId, dedupeKey, text, source, payload, why, now, log } = input;
  const tagsOf = (): string[] => (Array.isArray(source?.tags)
    ? source.tags.map(String)
    : (Array.isArray(payload?.tags) ? (payload.tags as unknown[]).map(String) : []));
  const entitiesOf = (): string[] => (Array.isArray(source?.entities)
    ? source.entities.map(String)
    : (Array.isArray(payload?.entities) ? (payload.entities as unknown[]).map(String) : []));

  // scope 要在 source 收窄成 null 之前取（有原条时它才是真来源）。
  const scope = String(source?.scope ?? '').trim() || String(payload?.scope ?? '').trim();

  // 有原条：它本来就在库里，原文没丢，别重复写一条。
  if (source) {
    markOp(db, opId, 'done', 'keep_unsplittable', { now, log });
    log?.(`[split] 不可拆出口 item=${sourceId} action=keep len=${text.length} why=${why}`);
    return { action: 'keep', status: 'done', reason: 'keep_unsplittable' };
  }

  const partSource = partSourceOf(String(payload?.source_id || ''), dedupeKey);
  // 崩溃重入幂等：上一轮已经把同一段原文落在同一个来源标记下，直接复用，不再写一次。
  const prior = savedPartId(store, partSource, text);
  if (prior) {
    markOp(db, opId, 'done', 'landed_unsplittable', { now, log });
    log?.(`[split] 不可拆出口 item=${sourceId} action=landed replay=1 len=${text.length} why=${why}`);
    return { action: 'landed', status: 'done', reason: 'landed_unsplittable', id: prior, replay: true };
  }

  const tags = [...new Set([...tagsOf(), 'unsplit'])];
  try {
    const rec = await store.save(text, tags, partSource, {
      type: splitTypeOf(store, payload, source),
      entities: entitiesOf(),
      scope: scope || undefined,
      sourceFile: partSource,
      // 原样落库不是拆分产物：观察登记按 new-memory 记，别挂 split（没有子段 edge）。
      __observeReason: 'new-memory',
    });
    if (rec?.discarded) {
      markOp(db, opId, 'done', 'unsplittable_duplicate', { now, log });
      log?.(`[split] 不可拆出口 item=${sourceId} action=dup len=${text.length} why=${why}`);
      return { action: 'duplicate', status: 'done', reason: 'unsplittable_duplicate' };
    }
    markOp(db, opId, 'done', 'landed_unsplittable', { now, log });
    log?.(`[split] 不可拆出口 item=${sourceId} action=landed len=${text.length} why=${why} id=${String(rec?.id ?? '')}`);
    return { action: 'landed', status: 'done', reason: 'landed_unsplittable', id: String(rec?.id ?? '') };
  } catch (error) {
    const code = String((error as { code?: unknown } | null)?.code || '');
    if (code === 'WRITE_GATE_PENDING') {
      // 闸未决：不是这条活的问题，回 pending 等下一轮，不涨 attempts。
      markOp(db, opId, 'pending', 'write_gate_pending', { now, increment: false, log });
      log?.(`[split] 不可拆出口 item=${sourceId} action=gate_pending len=${text.length} why=${why}`);
      return { action: 'gate_pending', status: 'pending', reason: 'write_gate_pending' };
    }
    if (code === 'LINT_REJECT') {
      markOp(db, opId, 'dead', 'unsplittable_lint_reject', { now, log });
      log?.(`[split] 不可拆出口 item=${sourceId} action=lint_reject len=${text.length} why=${why}`);
      return { action: 'lint_reject', status: 'dead', reason: 'unsplittable_lint_reject', error };
    }
    const message = `unsplittable_save_error:${String((error as Error | null)?.message || error).slice(0, 120)}`;
    markOp(db, opId, 'pending', message, { now, log });
    log?.(`[split] 不可拆出口 item=${sourceId} action=error len=${text.length} why=${why} err=${message}`);
    return { action: 'error', status: 'pending', reason: message, error };
  }
}
