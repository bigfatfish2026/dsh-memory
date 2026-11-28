/**
 * 会话来源 → scope（S4 第 1 条）。
 *
 * scope 词表与 person_names.scope 同一套（稿 §4.2）：
 *   g:<群 openid>      群会话
 *   c2c:<私聊 openid>  私聊会话
 *   c:<camp_id>        跑团（ingest 带团号时）
 *   s:<会话 id>        本机其它会话（含无 QQ 会话头的主会话）
 *   unknown            来源定不了（历史回填 / 后台轮）
 *
 * 判据不新造：走 dsh-qqbot 的只读出口 `qqbot/prefs`，sessionKey 形如
 * `qqbot:<appId>:<scope>:<peerId>`，scope 段只有 'c2c' / 'group'
 * （src/consolidate.ts:586 的 qqScopeOf 用的是同一个出口；这里多取一段 peerId 当 scope）。
 * 会话 header 本身没有这个信息，只能按 sessionId 反查。
 */
import type { RecallExecLike } from './../store/log.js';

/** scope 的解析结果。 */
export interface ScopeInfo {
  scope: string;
  kind: 'group' | 'c2c' | 'session' | 'unknown';
  /** 群 openid 或私聊 openid；非 QQ 会话为空串。 */
  peerId: string;
  /** 群 openid（person_identifiers 的 qq:group scope）。 */
  groupOpenid: string;
  /** 私聊 openid（qq:c2c 的 key）。 */
  c2cOpenid: string;
}

/** 只读 qqbot/prefs 的最小面。 */
export interface ScopeCtxLike {
  get?: (name: string) => unknown;
}

const UNKNOWN: ScopeInfo = { scope: 'unknown', kind: 'unknown', peerId: '', groupOpenid: '', c2cOpenid: '' };

/** tool exec / agent 上取 session id（跟 recallSessionInfo 同一条路径）。 */
export function sessionIdOf(_ctx: ScopeCtxLike | null | undefined, exec: RecallExecLike | null | undefined): string {
  const session = exec?.agent?.session;
  if (session?.id) return String(session.id);
  const agentId = exec?.agent?.id;
  if (agentId) return String(agentId);
  return '';
}

/** sessionId → 群/私聊。返回 null = prefs 里查不到（调用方按会话级兜底）。 */
export function qqPeerOf(ctx: ScopeCtxLike | null | undefined, sessionId: string): { kind: 'group' | 'c2c'; peerId: string } | null {
  const id = String(sessionId || '');
  if (!id) return null;
  try {
    const prefs = (typeof ctx?.get === 'function' ? ctx.get('qqbot/prefs') : undefined) as
      | { payload?: () => { sessionIds?: Record<string, unknown> } }
      | undefined;
    const ids = prefs?.payload?.()?.sessionIds;
    if (!ids || typeof ids !== 'object') return null;
    for (const [key, sid] of Object.entries(ids)) {
      if (String(sid) !== id) continue;
      const parts = String(key).split(':');
      const kind = parts[2];
      const peerId = parts.slice(3).join(':');
      if (kind === 'group') return { kind: 'group', peerId: String(peerId).toUpperCase() };
      if (kind === 'c2c') return { kind: 'c2c', peerId: String(peerId).toUpperCase() };
      return null;
    }
  } catch {
    /* 判据读不到就按缺失处理 */
  }
  return null;
}

/** 会话 → ScopeInfo；拿不到会话就 unknown。 */
export function scopeOfSession(ctx: ScopeCtxLike | null | undefined, sessionId: string): ScopeInfo {
  const id = String(sessionId || '');
  if (!id) return UNKNOWN;
  const peer = qqPeerOf(ctx, id);
  if (peer?.kind === 'group') {
    return { scope: `g:${peer.peerId}`, kind: 'group', peerId: peer.peerId, groupOpenid: peer.peerId, c2cOpenid: '' };
  }
  if (peer?.kind === 'c2c') {
    return { scope: `c2c:${peer.peerId}`, kind: 'c2c', peerId: peer.peerId, groupOpenid: '', c2cOpenid: peer.peerId };
  }
  return { scope: `s:${id}`, kind: 'session', peerId: '', groupOpenid: '', c2cOpenid: '' };
}

/** 跑团来源：camp_id 已知时用 c:<camp>，否则按会话。 */
export function scopeOfCamp(campId: unknown): string {
  const camp = String(campId ?? '').trim();
  return camp ? `c:${camp}` : 'unknown';
}

/** scope 串拆回类型（工具回执 / 回填脚本共用）。 */
export function scopeKindOf(scope: unknown): { kind: 'group' | 'c2c' | 'camp' | 'session' | 'global' | 'unknown'; value: string } {
  const s = String(scope ?? '').trim();
  if (!s) return { kind: 'unknown', value: '' };
  if (s === 'global') return { kind: 'global', value: '' };
  if (s === 'unknown') return { kind: 'unknown', value: '' };
  if (s.startsWith('g:')) return { kind: 'group', value: s.slice(2) };
  if (s.startsWith('c2c:')) return { kind: 'c2c', value: s.slice(4) };
  if (s.startsWith('c:')) return { kind: 'camp', value: s.slice(2) };
  if (s.startsWith('s:')) return { kind: 'session', value: s.slice(2) };
  return { kind: 'unknown', value: s };
}

/**
 * 子条目的 scope 继承：全部源相同就取它，否则 unknown（不猜）。
 * 合并 / 拆分 / 观察派生都走这一条。
 */
export function inheritScope(scopes: Array<string | null | undefined>): string {
  const list = [...new Set(scopes.map((s) => String(s ?? '').trim()).filter((s) => s && s !== 'unknown'))];
  if (list.length === 1) return list[0];
  return 'unknown';
}
