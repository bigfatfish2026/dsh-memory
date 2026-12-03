/**
 * memory_* 工具的注册：一个工具一段，参数 schema 与回执文案逐字保留。
 *
 * 工具只做参数整形与回执，写库/检索一律走 store 的公开方法；
 * 超长正文的「先拆再落」也在这里入队，不在 store 内部悄悄截断。
 */
import { defineTool } from '@deepseek-ai/dsh-tools';
import { assertMayWrite } from '../write-guard.js';
import { needsSplitText, clampLogLine } from '../text-limit.js';
import { enqueueSplitItem } from '../split-queue.js';
import { observationEvidence } from './observation-records.js';
import { whoisRelationsOf, formatRelationForViewer, sliceRelationLines, WHOIS_RELATION_LIMIT } from '../person-relation.js';
import {
  resolveFishEntity, isFishSelfEntity, whoisAttitudeOf, formatWhoisAttitude, type WhoisAttitude,
} from '../person-affect.js';
import { scopeOfSession, sessionIdOf } from '../shared/scope.js';
import { scopeKindOf } from '../shared/scope.js';
import { normalizeType } from './types.js';
import { brief, logStore, recallSessionInfo } from './log.js';
import type { ToolDefinition, ToolRunContext } from '@deepseek-ai/dsh-tools';
import { backendOf } from './sqlite-backend.js';
import type { MemoryStore } from './memory-store.js';
import type { EntityViewItem, StoreConfig } from './types.js';
import type { RecallCtxLike, RecallExecLike } from './log.js';

/** render 的返回块：与宿主 ContentBlock 的 text 变体同形，不额外依赖 dsh-llm 类型。 */
interface RenderBlock {
  type: 'text';
  text: string;
}

/** 插件上下文里 registerStoreTools 真正用到的两处：tools.register 与 sessions 服务。 */
export interface ToolContextLike extends RecallCtxLike {
  tools: { register(definition: ToolDefinition): unknown };
}

/** memory_save 的参数（工具 schema 推断后的形状）。 */
interface SaveArgs {
  text: string;
  type?: string;
  tags?: string;
  [key: string]: unknown;
}

/** 各工具 output.schema 推断出来的回执形状；execute 返回与 render 共用。 */
interface SaveOutputValue {
  id: string;
  type: string;
  saved: boolean;
  total: number;
  queued?: boolean;
  length?: number;
}

interface RecallOutputItem {
  text: string;
  score: number;
  type: string;
  confidence?: number;
  tags: string;
  entities: string;
  date: string;
  match: string;
  ts: string;
  status: string;
}

interface RecallOutputValue {
  items: RecallOutputItem[];
}

interface ListOutputValue {
  total: number;
  items: Array<{ text: string; type: string; confidence?: number; tags: string; ts: string }>;
}

interface ArchiveOutputValue {
  id: string;
  status: string;
  total: number;
}

interface MergeOutputValue {
  id: string;
  type: string;
  merged: number;
  total: number;
  queued?: boolean;
  length?: number;
}

interface ReflectOutputValue {
  id: string;
  confidence: number;
  text: string;
}

/** memory_entity 的一条：observation 额外带证据 id（渲染层拼「证据：…」用）。 */
interface EntityOutputItem extends EntityViewItem {
  evidence?: string[];
}

interface EntityOutputValue {
  name: string;
  total: number;
  world: number;
  experience: number;
  opinion: number;
  observation: number;
  avgConfidence?: number;
  items: EntityOutputItem[];
  identity?: EntityIdentityOut;
}

function saveParameters(cfg: StoreConfig) {
  return {
    text: {
      type: 'string',
      required: true,
      description:
        `The memory content: ONE self-contained fact, at most ${Number(cfg.splitMaxChars) || 200} characters.` +
        ' Put an absolute date at the head when the fact has one (the server uses it as validFrom).' +
        ' Longer entries are not dropped: they go to the split queue as-is, but pre-splitting one fact per entry is better.',
    },
    type: { type: 'string', description: 'world | experience | opinion | observation. Defaults to inference from tags/text.' },
    tags: { type: 'string', description: 'Optional comma-separated tags, e.g. "preference,raspberrypi".' },
  } as const;
}

function saveOutput(cfg: StoreConfig) {
  return {
    schema: {
      type: 'object',
      additionalProperties: false,
      properties: {
        id: { type: 'string', required: true },
        type: { type: 'string', required: true },
        saved: { type: 'boolean', required: true },
        total: { type: 'number', required: true },
        queued: { type: 'boolean' },
        length: { type: 'number' },
      },
    },
    render: (_args: unknown, value: SaveOutputValue): RenderBlock[] => [{
      type: 'text',
      text: value.queued
        ? `正文 ${value.length} 字超过 ${Number(cfg.splitMaxChars) || 200}，已入队拆分（pending_ops kind=split_item），原文没丢也没截`
        : `已记住（${value.type}，共 ${value.total} 条）`,
    }],
  } as const;
}

async function executeSave(ctx: ToolContextLike, store: MemoryStore, cfg: StoreConfig, args: SaveArgs, exec: ToolRunContext): Promise<SaveOutputValue> {
  assertMayWrite(exec, 'memory_save');
  const text = String(args.text ?? '').trim();
  // S4：来源场合跟着会话走（群 openid / 私聊 openid / 本机会话），落 memories.scope
  const scope = scopeOfSession(ctx, sessionIdOf(ctx, exec)).scope;
  // 2026-11-05 t-fix-first-run：超长不再当场退回（退回等于丢），原样入队交给拆分 agent。
  // 写库路径一律不丢不截，这里只是「先拆再落」。
  if (needsSplitText(text)) {
    let pendingDbHandle = null;
    try { pendingDbHandle = store.db(); } catch { pendingDbHandle = null; }
    const queued = await enqueueSplitItem(pendingDbHandle, {
      sourceId: '',
      text,
      tags: args.tags ? String(args.tags).split(',').map((s) => s.trim()).filter(Boolean) : [],
      type: String(args.type || ''),
      op: 'add',
      batch: 'memory_save',
      reason: 'save_over_max',
      scope,
      log: (line: string) => logStore(cfg, 'WARN', 'memory_save 超长入队', line),
    });
    logStore(cfg, 'WARN', 'memory_save 正文超长', clampLogLine('入队拆分', '', text.length, text.length, text));
    if (!queued) {
      // 没 pending_ops 就真没处放了：明说，别装成成功
      throw new Error(
        `这条记忆 ${text.length} 字超过 ${Number(cfg.splitMaxChars) || 200}，且没有 pending_ops 可入队` +
          '（先跑 scripts/apply-pipeline-schema.mjs）；这条一个字都没存',
      );
    }
    return {
      id: `queued:${queued.key}`,
      type: normalizeType(args.type, [], text),
      saved: false,
      total: store.metas().length,
      queued: true,
      length: text.length,
    };
  }
  const tags = args.tags ? String(args.tags).split(',').map((s) => s.trim()).filter(Boolean) : [];
  // 2026-11-13：参数硬切到 3 个（text / tags / type）。
  // supersedes 已删：取代关系由后台整理（entity_extract 队列 + 整理轮）自己判，调用方不该知道它取代了谁。
  // entities / validFrom / validTo / confidence 也已删：实体由写入时粗匹配 + 后台队列补，
  // 日期服务端从正文头部反抽。老调用方还传就忽略，不报错——但记一行 WARN 抓没改的提示词。
  const legacy = ['entities', 'validFrom', 'validTo', 'confidence', 'supersedes'].filter((k) => args[k] !== undefined);
  if (legacy.length) {
    logStore(cfg, 'WARN', 'memory_save 收到已删参数（忽略）', `keys=${legacy.join(',')} text=${brief(text, 40)}`);
  }
  const rec = await store.save(text, tags, 'agent', {
    type: args.type,
    scope,
  });
  // 写入闸判 DUPLICATE：不写库，但工具要给出可读的回执，别让上层以为存进去了
  if (rec.discarded) {
    return { id: rec.matchedId || 'duplicate', type: rec.type as string, saved: false, total: store.metas().length };
  }
  return { id: rec.id, type: rec.type as string, saved: true, total: store.metas().length };
}

function registerSave(ctx: ToolContextLike, store: MemoryStore, cfg: StoreConfig): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_save',
      description:
        'Save a durable fact, preference, or decision about the user or an ongoing task into long-term memory. Use it when the user states something worth remembering across sessions. Only write the text (plus type/tags when they help): entities and dates are the server\'s job, and supersession is judged by background consolidation, so do not try to fill any of them in.',
      parameters: saveParameters(cfg),
      output: saveOutput(cfg),
      async execute(args, exec) {
        return executeSave(ctx, store, cfg, args, exec);
      },
    }),
  );
}

function registerRecall(ctx: ToolContextLike, store: MemoryStore): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_recall',
      description:
        'Search long-term memory by meaning. Fuses semantic, keyword, entity and time channels. Returns the most relevant memories with type, confidence and why each matched. Use it before answering questions about past preferences, decisions, or earlier work.',
      parameters: {
        query: { type: 'string', required: true, description: 'What to look for, in natural language.' },
        k: { type: 'number', description: 'How many results. Defaults to the configured topK.' },
        type: { type: 'string', description: 'Only return this type: world | experience | opinion | observation.' },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            items: {
              type: 'array',
              required: true,
              items: {
                type: 'object',
                additionalProperties: false,
                properties: {
                  text: { type: 'string', required: true },
                  score: { type: 'number', required: true },
                  type: { type: 'string', required: true },
                  confidence: { type: 'number' },
                  tags: { type: 'string', required: true },
                  entities: { type: 'string', required: true },
                  date: { type: 'string', required: true },
                  match: { type: 'string', required: true },
                  ts: { type: 'string', required: true },
                  status: { type: 'string', required: true },
                },
              },
            },
          },
        },
        render: (_args: unknown, value: RecallOutputValue): RenderBlock[] => [
          {
            type: 'text',
            text: value.items.length === 0
              ? '没有相关记忆'
              : value.items
                  .map((it) => {
                    const conf = it.confidence === null || it.confidence === undefined ? '' : ` ${it.confidence}`;
                    const head = `· [${it.type}${conf}] ${it.text}`;
                    const tail = `（${it.score}${it.match ? ` · ${it.match}` : ''}${it.date ? ` · ${it.date}` : ''}）`;
                    return head + tail;
                  })
                  .join('\n'),
          },
        ],
      },
      async execute(args, exec) {
        // session / origin 只喂日志；拿不到就 null，不瞎填
        const who = recallSessionInfo(ctx, exec as unknown as RecallExecLike);
        const items = await store.recall(String(args.query), args.k, {
          type: args.type,
          caller: 'tool',
          session: who.session,
          origin: who.origin,
          callId: exec?.callId ?? null,
        });
        return { items } as unknown as RecallOutputValue;
      },
    }),
  );
}

function registerList(ctx: ToolContextLike, store: MemoryStore): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_list',
      description: 'List the most recently saved long-term memories, newest first.',
      parameters: {
        limit: { type: 'number', description: 'How many to return. Defaults to 10.' },
        all: { type: 'boolean', description: 'Include archived/merged entries.' },
        type: { type: 'string', description: 'Only list this type: world | experience | opinion | observation.' },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            total: { type: 'number', required: true },
            items: {
              type: 'array',
              required: true,
              items: {
                type: 'object',
                additionalProperties: false,
                properties: {
                  text: { type: 'string', required: true },
                  type: { type: 'string', required: true },
                  confidence: { type: 'number' },
                  tags: { type: 'string', required: true },
                  ts: { type: 'string', required: true },
                },
              },
            },
          },
        },
        render: (_args: unknown, value: ListOutputValue): RenderBlock[] => [
          {
            type: 'text',
            text: value.items.length === 0
              ? '还没有任何记忆'
              : `共 ${value.total} 条，最近：\n` +
                value.items.map((it) => `· [${it.type}] ${it.text}`).join('\n'),
          },
        ],
      },
      async execute(args) {
        const limit = Math.max(1, Math.min(Number(args.limit) || 10, 100));
        const wantType = String(args.type || '').toLowerCase();
        const all = store.metas();
        const pool = (args.all ? all : all.filter(store.isActive)).filter(
          (m) => !wantType || store.typeOf(m) === wantType,
        );
        const items = pool
          .slice(-limit)
          .reverse()
          .map((m) => ({
            text: (store.isActive(m) ? '' : `[${m.status}] `) + m.text,
            type: store.typeOf(m),
            ...(m.confidence === undefined ? {} : { confidence: Number(m.confidence) }),
            tags: (m.tags || []).join(','),
            ts: m.ts,
          }));
        return { total: pool.length, items } as unknown as ListOutputValue;
      },
    }),
  );
}

function registerArchive(ctx: ToolContextLike, store: MemoryStore): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_archive',
      description:
        'Mark one long-term memory as archived (作废或过期). It stays on disk for history but drops behind active memories in recall. Use when an entry is wrong, superseded, or no longer true.',
      parameters: {
        id: { type: 'string', required: true, description: 'Memory id, e.g. m_mvo1zf0u_pnd7' },
        reason: { type: 'string', description: 'Why it is archived' },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            id: { type: 'string', required: true },
            status: { type: 'string', required: true },
            total: { type: 'number', required: true },
          },
        },
        render: (_args: unknown, value: ArchiveOutputValue): RenderBlock[] => [{ type: 'text', text: `已归档 ${value.id}（${value.status}），共 ${value.total} 条` }],
      },
      async execute(args, exec) {
        assertMayWrite(exec, 'memory_archive');
        const id = String(args.id || '').trim();
        if (!id) throw new Error('memory_archive needs an id');
        const rec = await store.archive(id, String(args.reason || 'archived manually'));
        return { id, status: (rec && rec.status) as string || 'archived', total: store.metas().length };
      },
    }),
  );
}

function registerMerge(ctx: ToolContextLike, store: MemoryStore, cfg: StoreConfig): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_merge',
      description:
        'Merge several long-term memories into one rewritten entry; the originals are marked merged and kept for history. Use for near-duplicates, or when an entry was superseded by a later correction.',
      parameters: {
        ids: { type: 'string', required: true, description: 'Comma-separated memory ids, at least 2' },
        text: { type: 'string', required: true, description: 'The merged, self-contained text' },
        type: { type: 'string', description: 'world | experience | opinion | observation. Defaults to the first source type.' },
        tags: { type: 'string', description: 'Optional comma-separated tags' },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            id: { type: 'string', required: true },
            type: { type: 'string', required: true },
            merged: { type: 'number', required: true },
            total: { type: 'number', required: true },
            queued: { type: 'boolean', description: '正文超长、已入队拆分（pending_ops kind=split_item）' },
            length: { type: 'number', description: '被入队拆分的正文长度' },
          },
        },
        render: (_args: unknown, value: MergeOutputValue): RenderBlock[] => [{
          type: 'text',
          text: value.queued
            ? `合并后正文 ${value.length} 字超过 200，已入队拆分（pending_ops kind=split_item），原条一条都没动`
            : `已把 ${value.merged} 条合成 ${value.id}（${value.type}），共 ${value.total} 条`,
        }],
      },
      async execute(args, exec) {
        assertMayWrite(exec, 'memory_merge');
        const ids = String(args.ids || '').split(',').map((s) => s.trim()).filter(Boolean);
        const tags = args.tags ? String(args.tags).split(',').map((s) => s.trim()).filter(Boolean) : [];
        const text = String(args.text || '');
        // 2026-11-05 t-fix-first-run：超长不再抛错、也不截断，原样入队交给拆分 agent。
        // 写库路径一律不丢不截，这条只不过是「先拆再合」而不是「拒绝合并」。
        if (needsSplitText(text)) {
          // registerStoreTools 这层拿不到 createStore 里的 tableExists/connect，走 store.db()；
          // 没有 pending_ops 时 enqueueSplitItem 自己会 catch 并返回 null
          let pendingDbHandle = null;
          try { pendingDbHandle = store.db(); } catch { pendingDbHandle = null; }
          const queued = await enqueueSplitItem(pendingDbHandle, {
            sourceId: '',
            text,
            ids,
            tags,
            type: String(args.type || ''),
            op: 'merge',
            batch: 'memory_merge',
            reason: 'merge_over_max',
            log: (line: string) => logStore(cfg, 'WARN', 'memory_merge 超长入队', line),
          });
          logStore(cfg, 'WARN', 'memory_merge 正文超长', clampLogLine('入队拆分', ids.join('+'), text.length, text.length, text));
          if (!queued) {
            // 没 pending_ops 就真没处放了：明说，别装成成功
            throw new Error(
              `合并后正文 ${text.length} 字超过 200，且没有 pending_ops 可入队（先跑 scripts/apply-pipeline-schema.mjs）；原条一条都没动`,
            );
          }
          return {
            id: `queued:${queued.key}`,
            type: String(args.type || 'world'),
            merged: 0,
            total: store.metas().length,
            queued: true,
            length: text.length,
          } as unknown as MergeOutputValue;
        }
        const rec = await store.merge(ids, text, tags, { type: args.type });
        if (rec.discarded) {
          return { id: rec.matchedId || 'duplicate', type: rec.type as string, merged: 0, saved: false, total: store.metas().length } as unknown as MergeOutputValue;
        }
        return { id: rec.id, type: rec.type as string, merged: ids.length, total: store.metas().length };
      },
    }),
  );
}

function registerReflect(ctx: ToolContextLike, store: MemoryStore): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_reflect',
      description:
        'Adjust the confidence of an opinion memory: reinforce (a later fact supports it), weaken (new evidence softens it), contradict (new evidence contradicts it; drops twice as fast). Opinions are never deleted, only re-weighted.',
      parameters: {
        id: { type: 'string', required: true, description: 'Memory id of an opinion entry' },
        signal: { type: 'string', required: true, description: 'reinforce | weaken | contradict' },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            id: { type: 'string', required: true },
            confidence: { type: 'number', required: true },
            text: { type: 'string', required: true },
          },
        },
        render: (_args: unknown, value: ReflectOutputValue): RenderBlock[] => [
          { type: 'text', text: `已调整 ${value.id} 的置信度到 ${value.confidence}：${value.text.slice(0, 50)}` },
        ],
      },
      async execute(args, exec) {
        assertMayWrite(exec, 'memory_reflect');
        const rec = await store.reflect(String(args.id || '').trim(), String(args.signal || ''));
        return { id: rec.id as string, confidence: Number(rec.confidence), text: rec.text };
      },
    }),
  );
}

/** 一条人名在 aliases 里的合并视图：同一个 norm 的多个 scope 折成一行。 */
interface AliasOut {
  name: string;
  kind: string;
  scopes: string[];
  confidence: number;
}

/** whois 的「态度」段（S9）：数值直接来自 person_affect 读侧，text 是给人看的一句。 */
interface AttitudeOut {
  label: string;
  valence: number;
  evidence: number;
  latest: string;
  confidence: string;
  algoVersion: string;
  /** 按 at 时点重算时的 ISO 时刻；读当前行时不出现。 */
  at?: string;
  text: string;
}

/** memory_entity 回执里的身份块（S4-5）。 */
interface EntityIdentityOut {
  path: string;
  scope: string;
  display: string;
  aliases: AliasOut[];
  openids: Array<{ namespace: string; scope: string; short: string }>;
  plays: Array<{ camp: string; role: string }>;
  /** 关系边（§7.5）：一行一条「与 <对方>：…」，已按权重×置信排好；asserted 带记忆 id。 */
  relations: Array<{ text: string; source: string; kind: string }>;
  /** S9：与鱼鱼的态度一行（开关关 / 查鱼鱼本人 / 非 person 时不出现）。 */
  attitude?: AttitudeOut;
  memCount: number;
  candidates?: Array<{ display: string; scope: string; memCount: number; chosen: boolean }>;
  note?: string;
}

/** openid 缩略：前 8 + … + 后 5（稿 §6 的展示口径，日志/回执里不铺全串）。 */
function shortId(id: unknown): string {
  const v = String(id ?? '');
  return v.length > 16 ? `${v.slice(0, 8)}…${v.slice(-5)}` : v;
}

/** scope 给人看的说法。 */
function scopeLabel(scope: unknown): string {
  const { kind, value } = scopeKindOf(scope);
  if (kind === 'group') return `群 ${shortId(value)}`;
  if (kind === 'c2c') return `私聊 ${shortId(value)}`;
  if (kind === 'camp') return `跑团 ${value}`;
  if (kind === 'session') return `会话 ${shortId(value)}`;
  if (kind === 'global') return '全局';
  return '无场合信息';
}

/** whois 态度段的输出形状：数值来自读侧，text 与渲染共用 formatWhoisAttitude。 */
function attitudeOutOf(a: WhoisAttitude): AttitudeOut {
  return {
    label: a.label,
    valence: Number(Number(a.valence).toFixed(2)),
    evidence: a.evidenceCount,
    latest: a.latestAt,
    confidence: a.confidence,
    algoVersion: a.algoVersion,
    ...(a.at ? { at: a.at } : {}),
    text: formatWhoisAttitude(a),
  };
}

/** 没有 affect 行时的态度段：不硬造数值，只如实说没记录。 */
function missingAttitudeOut(): AttitudeOut {
  return {
    label: '还没有足够记录',
    valence: 0,
    evidence: 0,
    latest: '',
    confidence: 'unknown',
    algoVersion: '',
    text: '还没有足够记录',
  };
}

/** 把 profile 的名字行折成 aliases（同 norm 合并 scope）。 */
function aliasesOf(names: Array<{ scope: string; display: string; norm: string; kind: string; confidence: number }>): AliasOut[] {
  const byNorm = new Map<string, AliasOut>();
  for (const n of names) {
    const key = n.norm || n.display;
    const slot = byNorm.get(key);
    if (!slot) {
      byNorm.set(key, { name: n.display, kind: n.kind, scopes: [n.scope], confidence: n.confidence });
    } else {
      if (!slot.scopes.includes(n.scope)) slot.scopes.push(n.scope);
      slot.confidence = Math.max(slot.confidence, n.confidence);
    }
  }
  return [...byNorm.values()].sort((a, b) => b.confidence - a.confidence);
}

function registerEntityTool(ctx: ToolContextLike, store: MemoryStore, cfg: StoreConfig): void {
  ctx.tools.register(
    defineTool({
      name: 'memory_entity',
      description:
        'Who is this entity? Resolves the name through the person index first (person_identifiers / person_names), then aggregates memories mounted on the resolved person. Returns the canonical name, aliases, openids, played characters and related-memory counts; when the name is ambiguous it lists the candidates and says which one the current scope picks. Use before answering "what do you know about X".',
      parameters: {
        name: { type: 'string', required: true, description: 'Entity name or openid, e.g. "Alice" or "example-host" or "dsh-memory"' },
        limit: { type: 'number', description: 'How many entries to list. Defaults to 8.' },
        scope: { type: 'string', description: 'Optional scope override, e.g. "c:sky-post" or "g:<group openid>". Defaults to the current session.' },
        at: {
          type: 'string',
          description:
            'Optional ISO 8601 instant. Recompute the attitude section from events before that instant (display only, writes nothing). Omit for now.',
        },
      },
      output: {
        schema: {
          type: 'object',
          additionalProperties: false,
          properties: {
            name: { type: 'string', required: true },
            total: { type: 'number', required: true },
            world: { type: 'number', required: true },
            experience: { type: 'number', required: true },
            opinion: { type: 'number', required: true },
            observation: { type: 'number', required: true },
            avgConfidence: { type: 'number' },
            items: {
              type: 'array',
              required: true,
              items: {
                type: 'object',
                additionalProperties: false,
                properties: {
                  id: { type: 'string', required: true },
                  type: { type: 'string', required: true },
                  text: { type: 'string', required: true },
                  confidence: { type: 'number' },
                  date: { type: 'string', required: true },
                  evidence: { type: 'array', items: { type: 'string' } },
                },
              },
            },
            identity: {
              type: 'object',
              additionalProperties: false,
              properties: {
                path: { type: 'string', required: true },
                scope: { type: 'string', required: true },
                display: { type: 'string', required: true },
                memCount: { type: 'number', required: true },
                aliases: {
                  type: 'array',
                  required: true,
                  items: {
                    type: 'object',
                    additionalProperties: false,
                    properties: {
                      name: { type: 'string', required: true },
                      kind: { type: 'string', required: true },
                      scopes: { type: 'array', required: true, items: { type: 'string' } },
                      confidence: { type: 'number', required: true },
                    },
                  },
                },
                openids: {
                  type: 'array',
                  required: true,
                  items: {
                    type: 'object',
                    additionalProperties: false,
                    properties: {
                      namespace: { type: 'string', required: true },
                      scope: { type: 'string', required: true },
                      short: { type: 'string', required: true },
                    },
                  },
                },
                plays: {
                  type: 'array',
                  required: true,
                  items: {
                    type: 'object',
                    additionalProperties: false,
                    properties: {
                      camp: { type: 'string', required: true },
                      role: { type: 'string', required: true },
                    },
                  },
                },
                relations: {
                  type: 'array',
                  required: true,
                  items: {
                    type: 'object',
                    additionalProperties: false,
                    properties: {
                      text: { type: 'string', required: true },
                      source: { type: 'string', required: true },
                      kind: { type: 'string', required: true },
                    },
                  },
                },
                attitude: {
                  type: 'object',
                  additionalProperties: false,
                  properties: {
                    label: { type: 'string', required: true },
                    valence: { type: 'number', required: true },
                    evidence: { type: 'number', required: true },
                    latest: { type: 'string', required: true },
                    confidence: { type: 'string', required: true },
                    algoVersion: { type: 'string', required: true },
                    at: { type: 'string' },
                    text: { type: 'string', required: true },
                  },
                },
                candidates: {
                  type: 'array',
                  items: {
                    type: 'object',
                    additionalProperties: false,
                    properties: {
                      display: { type: 'string', required: true },
                      scope: { type: 'string', required: true },
                      memCount: { type: 'number', required: true },
                      chosen: { type: 'boolean', required: true },
                    },
                  },
                },
                note: { type: 'string' },
              },
            },
          },
        },
        render: (_args: unknown, value: EntityOutputValue): RenderBlock[] => {
          const head: string[] = [];
          const id = value.identity;
          if (id) {
            head.push(`「${id.display || value.name}」（解析 ${id.path} @ ${scopeLabel(id.scope)}）`);
            if (id.memCount) head.push(`  挂载 ${id.memCount} 条（memory_entity 总行，含非 active）`);
            if (id.aliases.length) {
              const alias = id.aliases
                .slice(0, 12)
                .map((a) => `${a.name}(${a.kind})@${a.scopes.length > 2 ? `${a.scopes.slice(0, 2).join('/')} 等 ${a.scopes.length} 个场合` : a.scopes.map(scopeLabel).join('/')}`)
                .join('、');
              head.push(`  别名 ${alias}${id.aliases.length > 12 ? ` 等 ${id.aliases.length} 个` : ''}`);
            }
            if (id.openids.length) {
              head.push(`  标识 ${id.openids.map((o) => `${o.namespace === 'qq:group' ? '群聊' : o.namespace === 'qq:c2c' ? '私聊' : o.namespace} ${o.short}`).join('、')}`);
            }
            if (id.plays.length) {
              const plays = id.plays.slice(0, 20).map((p) => `${p.camp}→${p.role}`).join('、');
              // 团与角色分开数：Jellyfish 是 15 个团 / 17 个（角色,团）对（瑞秋、艾莎各跨两团）。
              // 文案口径见稿 §7.1：别再把（角色,团）对数写成「团」。
              const camps = new Set(id.plays.map((p) => p.camp)).size;
              head.push(`  饰演 ${camps} 个团 / ${id.plays.length} 个角色：${plays}${id.plays.length > 20 ? ` 等 ${id.plays.length} 个` : ''}`);
            }
            if (id.relations.length) {
              // §7.5：每行前缀是「与 <对方 display>：」，最多 WHOIS_RELATION_LIMIT 条，
              // 其余折成「还有 N 条」；排序仍由 liveRelationsOf 的权重×置信×valid_from 决定。
              const { shown, remaining } = sliceRelationLines(id.relations.map((r) => r.text));
              head.push(
                `  关系 ${id.relations.length} 条（active/待核；按 kind 权重×置信度×valid_from 降序，`
                + `最多显示 ${WHOIS_RELATION_LIMIT} 条）`,
              );
              for (const line of shown) head.push(`  ${line}`);
              if (remaining) head.push(`  还有 ${remaining} 条`);
            }
            // S9：态度单独一行（attitude 边不再混进上面的关系清单，避免同一件事写两遍）。
            if (id.attitude) head.push(`  态度 ${id.attitude.text}`);
            if (id.path === 'none' && id.candidates?.length) {
              head.push('  近似候选（按同前缀 / 包含 / 编辑距离，非向量）：');
              for (const [i, c] of id.candidates.entries()) {
                head.push(`  ${i + 1}. ${c.display}（${scopeLabel(c.scope)}）${c.memCount} 条`);
              }
            }
            if (id.candidates?.length && id.path !== 'none') {
              head.push(`「${value.name}」有 ${id.candidates.length} 个候选：`);
              for (const [i, c] of id.candidates.entries()) {
                head.push(`  ${i + 1}. ${c.display}（${scopeLabel(c.scope)}）${c.memCount} 条${c.chosen ? ' ←' : ''}`);
              }
            }
            if (id.note) head.push(`  ${id.note}`);
          }
          if (value.total === 0) {
            return [{ type: 'text', text: [...head, `没有关于「${value.name}」的记忆`].join('\n') }];
          }
          const stat =
            `  记忆 共 ${value.total} 条：world ${value.world} / experience ${value.experience}` +
            ` / opinion ${value.opinion} / observation ${value.observation}` +
            (value.avgConfidence === undefined ? '' : `，opinion 平均置信度 ${value.avgConfidence}`);
          const body = value.items.map((it) => {
            const line = `· [${it.type}] ${it.text}（${it.date}）`;
            // 观察要能看出结论从哪来：证据 id 只对 observation 条拼，其它类型保持原样
            return it.type === 'observation' && it.evidence?.length
              ? `${line}\n  证据：${it.evidence.join(', ')}（${it.evidence.length} 条独立来源）`
              : line;
          });
          return [{ type: 'text', text: [...head, stat, ...body].join('\n') }];
        },
      },
      async execute(args, exec) {
        const name = String(args.name || '');
        const limit = Math.max(1, Math.min(Number(args.limit) || 8, 100));
        const resolver = store.personResolver();
        const current = scopeOfSession(ctx, sessionIdOf(ctx, exec as unknown as RecallExecLike));
        const scope = String(args.scope || '').trim() || current.scope;
        const resolved = await resolver.resolve(name, scope);
        const profile = resolved.entityId !== null ? await resolver.profile(resolved.entityId) : null;
        // 歧义时按当前场合的排序取第一个，但把全部候选列出来；不静默只留一个。
        // none 的 candidates 是近似写法（没有 entityId），不算歧义，仍走原文匹配那条路。
        // 不歧义时走老的 entityView（文本包含 + 人物索引反查两条并集），
        // 老条目只靠 entities 标签也能查到，行为不回归。
        const ambiguous = resolved.path === 'ambiguous'
          || (resolved.path !== 'none' && resolved.candidates.length > 1 && resolved.entityId === null);
        const chosenIds = resolved.entityId !== null
          ? [resolved.entityId]
          : resolved.candidates.map((c) => c.entityId).filter((n): n is number => n !== null);
        const view = ambiguous
          ? await store.entityViewOf(chosenIds, profile?.display || name, limit)
          : await store.entityView(profile?.display || name, limit);
        const counts = await resolver.memCounts(resolved.candidates.map((c) => c.entityId));
        const identity: EntityIdentityOut = {
          path: resolved.path,
          scope,
          display: profile?.display || name,
          aliases: profile ? aliasesOf(profile.names) : [],
          openids: profile
            ? profile.identifiers
              .filter((i) => i.namespace.startsWith('qq:'))
              .map((i) => ({ namespace: i.namespace, scope: i.scope, short: shortId(i.key) }))
            : [],
          plays: profile ? profile.plays.map((p) => ({ camp: p.campId || '(未知团)', role: p.role })) : [],
          relations: profile && resolved.entityId !== null
            // whoisRelationsOf：活边去掉 attitude（态度单独成段，见下面的 attitude 字段），
            // pending 行照读，文案由 formatRelationForViewer 补「待核」。
            ? whoisRelationsOf(store.db(), Number(resolved.entityId), { limit: 200 })
              .map((r) => ({
                text: formatRelationForViewer(r, Number(resolved.entityId)), source: r.source, kind: r.kind,
              }))
            : [],
          memCount: profile?.memCount ?? 0,
        };
        // S9：命中 person 时读 person_affect 当前行；at 给了就按该时刻用同一套 scoreEvents 重算展示。
        // 开关关（whoisAttitude=false）、查鱼鱼本人、非 person 实体都不出这段，回到一期输出。
        const atRaw = String(args.at ?? '').trim();
        if (resolved.entityId !== null && cfg.whoisAttitude !== false) {
          const db = store.db();
          const entityId = Number(resolved.entityId);
          try {
            const fishId = (await resolveFishEntity(db)).entityId;
            const ent = backendOf(db).entities.findById(entityId);
            const self = await isFishSelfEntity(db, entityId, fishId);
            if (!self && String(ent?.etype ?? '') === 'person' && String(ent?.status ?? '') === 'active') {
              const a = await whoisAttitudeOf(db, entityId, { fishId, at: atRaw || null });
              identity.attitude = a ? attitudeOutOf(a) : missingAttitudeOut();
            }
          } catch {
            // 老库没有 person_affect / person 索引：如实退回一期输出，不让 whois 整条失败。
          }
        }
        if (resolved.path === 'ambiguous' || (resolved.candidates.length > 1 && resolved.entityId !== null)
          || (resolved.path === 'none' && resolved.candidates.length > 0)) {
          identity.candidates = resolved.candidates.map((c, i) => ({
            display: c.display || String(c.entityId),
            scope: c.scope,
            memCount: counts.get(Number(c.entityId)) ?? 0,
            chosen: i === 0 && resolved.path !== 'none',
          }));
        }
        if (resolved.path === 'none') {
          identity.note = `解析不到（${resolved.reason}），下面按原文匹配列记忆；近似候选仅供参考，不自动采纳`;
        } else if (resolved.path === 'ambiguous') {
          identity.note = `当前场合：${scopeLabel(scope)} → 按 1（${resolved.candidates[0]?.display || '?'}）`;
        } else if (resolved.candidates.length > 1) {
          identity.note = `当前场合：${scopeLabel(scope)} → 按 1（${resolved.candidates[0]?.display || '?'}），其余候选在别的场合`;
        }
        // 证据链在这里补：observationEvidence 读 memory_link 的 derived_from 边，
        // 库里没有边（老观察 / 缺表）就返回空数组，条目不因此消失。
        const items: EntityOutputItem[] = await Promise.all(view.items.map(async (it) => (
          it.type === 'observation'
            ? { ...it, evidence: await observationEvidence(store.db(), it.id) }
            : it
        )));
        const out: EntityOutputValue = {
          name: view.name,
          total: view.total,
          world: view.counts.world,
          experience: view.counts.experience,
          opinion: view.counts.opinion,
          observation: view.counts.observation,
          items,
          identity,
        };
        if (view.avgConfidence !== null) out.avgConfidence = view.avgConfidence;
        return out;
      },
    }),
  );
}

export function registerStoreTools(ctx: ToolContextLike, store: MemoryStore, cfg: StoreConfig): void {
  registerSave(ctx, store, cfg);
  registerRecall(ctx, store);
  registerList(ctx, store);
  registerArchive(ctx, store);
  registerMerge(ctx, store, cfg);
  registerReflect(ctx, store);
  registerEntityTool(ctx, store, cfg);
}
