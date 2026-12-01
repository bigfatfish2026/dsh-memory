/**
 * 拆分链的身份口径（2026-12-01，t-mx445iwq-lonb 从 pipeline-split 抽出）。
 *
 * 一个 split_item 有两种来源，别再混：
 *   - 有记忆 id：子段来源写 `sleep:split:<id>`；
 *   - 没有记忆 id（merge 的 add 候选）：dedupe_key 只是队列键 `split:<sha1 前16>`，
 *     子段来源写 `sleep:split:queue:<key>`。
 * 以前拿队列键冒充 memories.id，拼出 `sleep:split:split:<hex>`，按 `sleep:split:<id>`
 * 回查父条必然 MISSING。这里只放这三个纯函数，供消费端与不可拆出口共用。
 */
import { PENDING_SPLIT_STATUS } from './store/split-group.js';
import type { MemoryRecord, Row } from './store/types.js';

/** 子段来源标记。有记忆 id 用历史格式；队列键来源单独一段，别让 split:<hash> 冒充 id。 */
export function partSourceOf(memoryId: string, dedupeKey: string): string {
  const id = String(memoryId || '').trim();
  if (id) return `sleep:split:${id}`;
  return `sleep:split:queue:${String(dedupeKey || '').trim()}`;
}

/**
 * 重试幂等：子段一旦落库，重试时靠来源标记 + 正文认出它，直接复用 id。
 * 认 active 与 pending_split 两种（后者是中间态，同样已落库）；认不出来返回空串。
 */
export function savedPartId(store: { metas?: () => MemoryRecord[] }, sourceTag: string, text: unknown): string {
  const want = String(text || '').trim();
  if (!sourceTag || !want) return '';
  let metas: MemoryRecord[] = [];
  try {
    metas = typeof store.metas === 'function' ? store.metas() : [];
  } catch {
    return '';
  }
  const hit = metas.find((m) => m
    && m.source === sourceTag
    && String(m.text || '').trim() === want
    && ['active', PENDING_SPLIT_STATUS].includes(String(m.status || 'active').toLowerCase()));
  return hit ? String(hit.id) : '';
}

/** 类型口径：payload.type → store.typeOf(source) → 'world'。缓存回队与出口落库共用。 */
export function splitTypeOf(
  store: { typeOf?: (m: MemoryRecord) => string },
  payload: Row | null,
  source: MemoryRecord | null,
): string {
  return String(payload?.type || '')
    || (source && typeof store.typeOf === 'function' ? String(store.typeOf(source)) : '')
    || 'world';
}

