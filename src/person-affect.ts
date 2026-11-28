/**
 * 人物态度（二期「态度」核心链）：抽事件 → 算分 → 投影 attitude 边。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §7（关系与情感）/ §8 S7-S9 / §9.5：
 *
 *   - 态度不是另起一套按人一行的统计，是一条 src=某人、dst=鱼鱼、kind='attitude' 的边（§7.2）；
 *     person_affect 只是这条边的数值载荷，键用 (src_entity_id, dst_entity_id, algo_version)（§7.6 末条）。
 *   - 只对 actor 算：被算的人必须是 etype='person' 且 active，角色名/surface 不算（复用
 *     person-relation.ts 的 isRoleOnlyEntity，不另写一套判定）。
 *   - 事件四类由模型读原句定类，不靠情绪词典：criticize -1.0 / praise +1.0 / tease -0.4 / help +1.0。
 *     rubric 固定、temperature 0、每批 ≤50 条；同一句判两次不一致标 needs_review 且不计分。
 *   - 打分：按事件时间做指数衰减，半衰期 30 天；
 *     valence = 衰减后带符号和 / 衰减后绝对值和（空则 0）；
 *     intensity = tanh(衰减后绝对值和)，落在 [0,1)。
 *   - 整表可重刷：规则一改就换 algo_version 重算，不修记忆正文；旧版本行留档不动，
 *     旧版本 attitude 边置 superseded（§7.3 留两行，不 UPDATE 覆盖）。
 *   - 鱼鱼实体从库里解析（person_names / person_identifiers），解析不到就报错，不硬编码 id。
 *
 * 依赖面：只读 memories / memory_entity / entities / person_* / entity_surface；
 * 写 person_affect 与 person_relations（attitude 边统一走 recordRelation）。
 */
import type { DatabaseSync } from 'node:sqlite';
import { collectTurnChunks } from './sleep/tool-calls.js';
import { personResolverOf } from './person-resolve.js';
import { isRoleOnlyEntity, recordRelation, roleNormSet } from './person-relation.js';
import type { LlmServiceLike } from './llm-service.js';
import { withNestedTransaction } from './shared/tx.js';

/** 算法版本：换规则改这里，整表按新版本重刷，旧版本行留档。 */
export const AFFECT_ALGO_VERSION = 'affect-v1';

/** 衰减半衰期（天）。 */
export const AFFECT_HALF_LIFE_DAYS = 30;

/** 四类事件的带符号基础权重；tease 是「负面但轻」，强度打折到 0.4。 */
export const AFFECT_EVENT_WEIGHTS = {
  criticize: -1.0,
  praise: 1.0,
  tease: -0.4,
  help: 1.0,
} as const;

/** 模型可回的第五类：不是这四类，或这句话不是该人物在说/做。 */
export type AffectEvent = keyof typeof AFFECT_EVENT_WEIGHTS | 'none';

/** 计分实际用到的四类（none 不入 evidence）。 */
export type AffectScoredEvent = keyof typeof AFFECT_EVENT_WEIGHTS;

const SCORED_EVENTS = Object.keys(AFFECT_EVENT_WEIGHTS) as AffectScoredEvent[];
const ALL_EVENTS: AffectEvent[] = [...SCORED_EVENTS, 'none'];

/** 单批上限（票面口径：每批不超过 50 条）。 */
export const AFFECT_BATCH_CAP = 50;

/** 每人候选记忆上限：防一个人挂了几千条把整轮拖死。 */
export const AFFECT_PER_PERSON_CAP = 200;

/** 置信度词表（票面要求 TEXT；稿里没有定义，按票面口径落 high/medium/low/unknown）。 */
export type AffectConfidence = 'high' | 'medium' | 'low' | 'unknown';

/** evidence 数组的一项（票面字段：{memory_id, event, quote(≤40字), at, weight}）。 */
export interface AffectEvidence {
  memory_id: string;
  event: AffectScoredEvent;
  quote: string;
  at: string;
  /** 带符号基础权重（-1 / +1 / -0.4 / +1），衰减在算分时按 at 现算。 */
  weight: number;
}

/** person_affect 一行（读侧与测试用）。 */
export interface AffectRow {
  id: number;
  srcEntityId: number;
  dstEntityId: number;
  srcDisplay: string;
  valence: number;
  intensity: number;
  confidence: AffectConfidence;
  basis: string;
  evidence: AffectEvidence[];
  algoVersion: string;
  updatedAt: string;
}

/** 置信度 → 边的 confidence 数值（derived 边，§7.4 按算法给）。 */
export const AFFECT_CONFIDENCE_VALUE: Record<AffectConfidence, number> = {
  high: 0.9,
  medium: 0.7,
  low: 0.5,
  unknown: 0.3,
};

/** 一句话的判定（含模型给的引句）。 */
interface Judgment {
  event: AffectEvent;
  quote: string;
}

/**
 * 事件去重键用的 quote 归一：去日期、空白、标点、符号，截 40 字（明细 §9.4 第 3 条）。
 * 同一句「免费了以后笨笨的」被两条记忆各记一次时，归一后同键。
 */
export function normalizeEventQuote(quote: string): string {
  return String(quote ?? '')
    .replace(/\d{4}\s*[-/年]\s*\d{1,2}\s*[-/月]\s*\d{1,2}\s*日?/g, '')
    .replace(/[\s\p{P}\p{S}]/gu, '')
    .slice(0, 40);
}

/** 只有代词、没有专名的指代写法（明细 §9.3 的 A20：「你俩在非洲区浪费了多久」）。 */
const PRONOUN_TOKENS = ['你俩', '你们', '他们', '她们', '咱俩', '我们', '他', '她', '你'];

/** 复数指代：对象是第三方一群人（A20 的「你俩」=阿丽莎/吉诺），不是鱼鱼一个人。 */
const PLURAL_TOKENS = ['你俩', '你们', '他们', '她们', '咱俩', '我们', '他俩', '她俩'];

/**
 * 引句里主体能不能定位：命中 actor 写法（明确指名）或鱼鱼写法 → 能；
 * 只出现代词、没有专名 → 不能（上下文消解不了，不许硬算）。
 * 空引句不拦（模型偶尔不抄引句，交给模型的 event 判定；别在这里误杀）。
 */
export function quoteSubjectResolvable(quote: string, names: string[], fishNames: string[]): boolean {
  const low = String(quote ?? '').toLowerCase();
  if (!low) return true;
  if (mentionsAny(low, fishNames)) return true;
  // 复数指代且没提鱼鱼 → 对象是第三方，对鱼鱼的态度不成立（A20）。
  if (PLURAL_TOKENS.some((p) => low.includes(p))) return false;
  if (mentionsAny(low, names)) return true;
  return !PRONOUN_TOKENS.some((p) => low.includes(p));
}

/** 需要模型判的一条候选。 */
interface CandidateMemory {
  memoryId: string;
  text: string;
  at: string;
}

/** 一个人这一轮的事件账。 */
interface PersonTally {
  entityId: number;
  display: string;
  counts: Record<AffectScoredEvent, number>;
  review: number;
  evidence: AffectEvidence[];
}

/** recalcAffect 的入参。 */
export interface RecalcAffectOptions {
  db: DatabaseSync;
  /** 当前时间（ms）；衰减基准，测试要固定它。 */
  now?: number;
  /** 人数上限（按 mem_count 降序取）。 */
  limit?: number;
  /** 只算一个人（必须是 actor）。 */
  entityId?: number;
  /** 只算不写。 */
  dryRun?: boolean;
  /** 模型服务（要有 stream）；有候选却没给会抛错，免得把旧行误删。 */
  llm?: LlmServiceLike | null;
  provider?: string;
  model?: string;
  /** 每人候选上限，默认 AFFECT_PER_PERSON_CAP。 */
  perPersonCap?: number;
  /** 每批条数，默认 AFFECT_BATCH_CAP（硬上限 50）。 */
  batchSize?: number;
  log?: ((line: string) => void) | null;
  /** 收集逐条判定明细（--dump 用；含 none，便于人核）。 */
  dumpJudgments?: boolean;
}

/** 一个人一行的产出摘要（top 榜与测试用）。 */
export interface AffectPersonSummary {
  entityId: number;
  display: string;
  valence: number;
  intensity: number;
  confidence: AffectConfidence;
  counts: Record<AffectScoredEvent, number>;
}

/** 一轮重算的账。 */
export interface RecalcAffectResult {
  algoVersion: string;
  dryRun: boolean;
  fishEntityId: number;
  fishDisplay: string;
  /** 本轮参与计算的人数（有事件、写了行的）。 */
  persons: number;
  /** person_affect 里该版本的最终行数。 */
  rows: number;
  /** 本轮删除的陈旧行（同版本、人已不是 actor / 无事件）。 */
  removedRows: number;
  /** attitude 边：本轮插入 / 撤销（superseded）。 */
  edgesInserted: number;
  edgesSuperseded: number;
  /** valence 分布：正 (>0) / 中 (=0) / 负 (<0)。 */
  valence: { positive: number; neutral: number; negative: number };
  /** 低置信（low + unknown）人数。 */
  lowConfidence: number;
  /** 两次判定不一致、被排除的人-记忆对。 */
  review: Array<{ entityId: number; display: string; memoryId: string; labels: string[] }>;
  /** 模型调用失败的批次数（只记日志、跳过该批，不拖整轮）。 */
  failedBatches: number;
  /** 判为 none 的条数（只用于观测，不落库）。 */
  noneCount: number;
  /** 同 (actor, 鱼鱼, 归一 quote) 的重复事件被合并掉的条数（只留最早那条、只计一次权）。 */
  dedupedEvents: number;
  /** 引句只有代词、指代主体消解不了而被剔除的条数。 */
  pronounSkipped: number;
  /** 候选池账：扫过的 actor、有候选的人、过筛总数/截断后、去重记忆数、送模型的对数、批数。 */
  pool: {
    actorsScanned: number;
    personsWithCandidates: number;
    matchedPairs: number;
    candidatePairs: number;
    distinctMemories: number;
    sentPairs: number;
    batches: number;
    /** 过筛后被本地「原文没提到本人」挡掉的条数。 */
    actorNotInText: number;
    /** 双判不一致的 (人, 记忆) 对数与一致率（一致 = 1 - conflicts/sent）。 */
    conflictPairs: number;
    agreementRate: number;
  };
  criticized: AffectPersonSummary[];
  praised: AffectPersonSummary[];
  helped: AffectPersonSummary[];
  summaries: AffectPersonSummary[];
  /** 逐条判定（dumpJudgments=true 时填）：谁、哪条记忆、判什么、引句、原文前 120 字。 */
  judgments: Array<{ entityId: number; display: string; memoryId: string; event: AffectEvent; quote: string; text: string }>;
}

const nowIso = (now: number) => new Date(now).toISOString();

/** 本地日期 YYYY-MM-DD：valid_from 用本地日，别用 UTC（北京时间 0–8 点会差一天）。 */
function localDay(now: number): string {
  const d = new Date(now);
  const p = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
}

/** 把 at 解析成 ms；解析不了当「就是现在」（衰减权重 1），不丢证据。 */
function timeOf(at: string, fallback: number): number {
  const t = Date.parse(String(at || ''));
  return Number.isFinite(t) ? t : fallback;
}

/** 指数衰减权重：0.5^(Δt / 半衰期)。未来时间按 1 算。 */
export function decayWeight(atMs: number, nowMs: number, halfLifeDays = AFFECT_HALF_LIFE_DAYS): number {
  const dt = Math.max(0, nowMs - atMs);
  return Math.pow(0.5, dt / (halfLifeDays * 86400000));
}

/**
 * 从库里解析鱼鱼实体：只走 person_names / person_identifiers 的解析链（person-resolve）。
 * 解析不到、指向已合并实体、不是 person 都报错——不许硬编码 id（票面口径）。
 */
export function resolveFishEntity(db: DatabaseSync): { entityId: number; display: string; norm: string } {
  const r = personResolverOf(db).resolve('鱼鱼', 'global');
  if (!r.entityId) throw new Error(`recalcAffect：解析不到鱼鱼实体（person_names/identifiers 里没有「鱼鱼」：${r.reason}）`);
  const row = db.prepare('SELECT id, display, norm, etype, status FROM entities WHERE id=?').get(r.entityId) as
    | { id?: unknown; display?: unknown; norm?: unknown; etype?: unknown; status?: unknown }
    | undefined;
  if (!row) throw new Error(`recalcAffect：鱼鱼实体 ${r.entityId} 在 entities 里不存在`);
  if (String(row.status) !== 'active') throw new Error(`recalcAffect：鱼鱼实体 ${r.entityId} 不是 active（status=${row.status}）`);
  if (String(row.etype) !== 'person') throw new Error(`recalcAffect：鱼鱼实体 ${r.entityId} 的 etype=${row.etype}，不是 person`);
  return { entityId: Number(row.id), display: String(row.display ?? ''), norm: String(row.norm ?? '') };
}

/**
 * 鱼鱼自己的实体集合：鱼鱼实体 + 与它共用同一个名字 norm 的实体。
 * 「Jellyfish也是鱼」在跑团场合也叫「鱼鱼」（person_names 里 c:* 的鱼鱼），
 * 是同一个人在另一套名字下的实体；对他算「对鱼鱼的态度」就是自己对自己（自边）。
 * 判定只认人名表里的同名 norm，不写死 id。
 */
export function fishSelfIds(db: DatabaseSync, fish: { entityId: number; norm: string }): Set<number> {
  const ids = new Set<number>([fish.entityId]);
  if (!fish.norm) return ids;
  try {
    for (const r of db.prepare('SELECT DISTINCT entity_id FROM person_names WHERE norm=? AND entity_id IS NOT NULL').all(fish.norm) as Array<{ entity_id?: unknown }>) {
      ids.add(Number(r.entity_id));
    }
  } catch { /* 老库没 person_names：只有鱼鱼本体 */ }
  return ids;
}

/**
 * 是不是鱼鱼自己的实体：鱼鱼主实体，或在 sbi 里用「鱼鱼」当玩家名的同一实体。
 *
 * 跑团库把玩家名「鱼鱼」的 sbi:player 硬键挂在 Jellyfish也是鱼（141）上；whois 查它时
 * person_affect 里 src=141、dst=99 的那条其实是同一个人对同一个人，别展示成自我评价。
 * 只认硬键，不按 display 猜——角色名/别名都可能撞「鱼鱼」。
 */
export function isFishSelfEntity(
  db: DatabaseSync,
  entityId: number,
  fishId?: number | null,
): boolean {
  const id = Number(entityId);
  if (!id) return false;
  const fish = Number(fishId) || resolveFishEntity(db).entityId;
  if (id === fish) return true;
  const fishRow = db.prepare('SELECT display, norm FROM entities WHERE id=?').get(fish) as
    | { display?: unknown; norm?: unknown }
    | undefined;
  const keys = new Set<string>();
  for (const k of [fishRow?.display, fishRow?.norm]) {
    const v = String(k ?? '').trim();
    if (v) keys.add(v);
  }
  for (const key of keys) {
    const row = db.prepare(
      "SELECT entity_id FROM person_identifiers WHERE namespace='sbi:player' AND key=? LIMIT 1",
    ).get(key) as { entity_id?: unknown } | undefined;
    if (Number(row?.entity_id) === id) return true;
  }
  return false;
}

/** 鱼鱼的写法池（找候选记忆用）：display + person_names + entity_surface。 */
function fishSurfaces(db: DatabaseSync, fishId: number, fishDisplay: string): string[] {
  const out = new Set<string>();
  if (fishDisplay) out.add(fishDisplay);
  try {
    for (const r of db.prepare('SELECT display FROM person_names WHERE entity_id=?').all(fishId) as Array<{ display?: unknown }>) {
      const s = String(r.display ?? '').trim();
      if (s) out.add(s);
    }
  } catch { /* 老库没 person_names：只认 display */ }
  try {
    for (const r of db.prepare('SELECT surface FROM entity_surface WHERE entity_id=? LIMIT 50').all(fishId) as Array<{ surface?: unknown }>) {
      const s = String(r.surface ?? '').trim();
      if (s) out.add(s);
    }
  } catch { /* 老库没 entity_surface：只认 display */ }
  // LIKE 只拿够具体的写法：两字的「小鱼」「鱼鱼娘」会命中「小鱼干」这类无关文本，
  // 只保留「鱼鱼」本身和 3 字以上的写法；共挂口径不受此限（那条最准）。
  return [...out]
    .filter((s) => s.length > 0 && s.length <= 20 && (s.length >= 3 || s === '鱼鱼'))
    .slice(0, 20);
}

/** actor 的别名池：模型判「主体是不是这个人」时要知道 自由睡觉者=Anri、深雪=Julia。 */
function actorAliases(db: DatabaseSync, entityId: number): string[] {
  const out = new Set<string>();
  try {
    for (const r of db.prepare('SELECT display FROM person_names WHERE entity_id=? ORDER BY id LIMIT 12').all(entityId) as Array<{ display?: unknown }>) {
      const s = String(r.display ?? '').trim();
      if (s) out.add(s);
    }
  } catch { /* 老库没 person_names：只认 display */ }
  // 「主人」是关系不是名字（稿 §11），但正文里就是用它指 Julia：master-servant 边的 src 端认这个称呼。
  try {
    const rel = db.prepare(
      "SELECT 1 AS ok FROM person_relations WHERE src_entity_id=? AND kind='master-servant' AND status='active' LIMIT 1",
    ).get(entityId);
    if (rel) out.add('主人');
  } catch { /* 老库没边表：跳过 */ }
  return [...out].slice(0, 13);
}

/** 原文里是否真的出现了这个人（display/别名/关系称呼）；本地兜一道，防模型把「只是挂在他名下」算成他做的。 */
function mentionsAny(text: string, names: string[]): boolean {
  const t = String(text || '');
  const low = t.toLowerCase();
  return names.some((n) => n && low.includes(n.toLowerCase()));
}

/** 候选 actor：etype='person'、active、不是纯角色（复用关系表的角色判定）。 */
function listActors(db: DatabaseSync, { entityId, limit }: { entityId?: number; limit?: number }): Array<{ entityId: number; display: string }> {
  const rows = (entityId
    ? db.prepare("SELECT id, norm, display FROM entities WHERE id=? AND etype='person' AND status='active'").all(entityId)
    : db.prepare("SELECT id, norm, display FROM entities WHERE etype='person' AND status='active' ORDER BY mem_count DESC, id").all()
  ) as Array<{ id?: unknown; norm?: unknown; display?: unknown }>;
  const roles = roleNormSet(db);
  const out: Array<{ entityId: number; display: string }> = [];
  for (const r of rows) {
    const id = Number(r.id);
    if (isRoleOnlyEntity(db, id, roles)) continue;
    out.push({ entityId: id, display: String(r.display ?? '') });
  }
  return typeof limit === 'number' && limit > 0 ? out.slice(0, limit) : out;
}

/** 某人候选 SQL 的公共 where 片段（计数与取行共用同一口径）。 */
function candidateSql(surfaces: string[]): { where: string; args: (personId: number, fishId: number) => Array<string | number> } {
  const likeClause = surfaces.length ? ` OR ${surfaces.map(() => 'm.text LIKE ?').join(' OR ')}` : '';
  return {
    where: `FROM memory_entity me JOIN memories m ON m.id = me.memory_id
      WHERE me.entity_id = ?
        AND coalesce(nullif(m.status,''),'active') = 'active'
        AND (EXISTS (SELECT 1 FROM memory_entity f WHERE f.memory_id = m.id AND f.entity_id = ?)${likeClause})`,
    args: (personId, fishId) => [personId, fishId, ...surfaces.map((s) => `%${s}%`)],
  };
}

/** 某人候选记忆的「过筛总数」（不受每人上限截断）。 */
function countCandidates(db: DatabaseSync, { personId, fishId, surfaces }: { personId: number; fishId: number; surfaces: string[] }): number {
  const { where, args } = candidateSql(surfaces);
  try {
    const r = db.prepare(`SELECT count(DISTINCT m.id) AS n ${where}`).get(...args(personId, fishId)) as { n?: unknown } | undefined;
    return Number(r?.n || 0);
  } catch {
    return 0;
  }
}

/** 某人的候选记忆：与鱼鱼共挂，或正文里出现鱼鱼写法；按挂载/记忆时间倒序。 */
function candidateMemories(
  db: DatabaseSync,
  { personId, fishId, surfaces, cap }: { personId: number; fishId: number; surfaces: string[]; cap: number },
): CandidateMemory[] {
  const hasMeTs = columnSet(db, 'memory_entity').has('ts');
  const atExpr = hasMeTs
    ? "coalesce(nullif(me.ts,''), nullif(m.ts,''), nullif(m.validFrom,''), '')"
    : "coalesce(nullif(m.ts,''), nullif(m.validFrom,''), '')";
  const { where, args: whereArgs } = candidateSql(surfaces);
  const sql = `SELECT DISTINCT m.id AS id, m.text AS text, ${atExpr} AS at ${where} ORDER BY at DESC, m.id DESC LIMIT ?`;
  const args: Array<string | number> = [...whereArgs(personId, fishId), cap];
  try {
    const rows = db.prepare(sql).all(...args) as Array<{ id?: unknown; text?: unknown; at?: unknown }>;
    return rows.map((r) => ({ memoryId: String(r.id ?? ''), text: String(r.text ?? ''), at: String(r.at ?? '') })).filter((r) => r.memoryId && r.text);
  } catch (error) {
    throw new Error(`recalcAffect：读候选记忆失败（${String((error as Error | null)?.message || error)}）`);
  }
}

const COLUMN_CACHE = new WeakMap<DatabaseSync, Map<string, Set<string>>>();

function columnSet(db: DatabaseSync, table: string): Set<string> {
  let m = COLUMN_CACHE.get(db);
  if (!m) { m = new Map(); COLUMN_CACHE.set(db, m); }
  const hit = m.get(table);
  if (hit) return hit;
  let cols = new Set<string>();
  try {
    cols = new Set((db.prepare(`PRAGMA table_info(${table})`).all() as Array<{ name?: unknown }>).map((r) => String(r.name)));
  } catch { /* 表不在：空集 */ }
  m.set(table, cols);
  return cols;
}

/* ---------- 模型定类 ---------- */

/** 固定 rubric（票面：固定 rubric、temperature 0、不靠情绪词典）。 */
const AFFECT_SYSTEM = `你在给「人物对鱼鱼的态度」打证据标签。
鱼鱼＝这台机器上的 AI 女仆，群聊/私聊里那个 bot。注意：跑团 log 里的玩家名/角色名「鱼鱼」是另一个人
（Jellyfish也是鱼），打趣的是鱼鱼扮演的角色或跑团身份时，对这里的鱼鱼判 none。
给定若干条记忆原文，逐条判断：这条里，指定人物（person 字段，person_aliases 是他的别名）对鱼鱼做了什么。
按顺序判：
1. 指定人物必须在这条原文里真的出现（用 person 或 person_aliases 里的写法）；原文里找不到这个人，
   即使这条记忆挂在他名下，也判 none。
2. 找动作主体：谁对鱼鱼做了这件事。主体不是指定人物——只是提到他的名字、他在场、别人做的事被转述
   ——一律 none。转述第三方看法时主体按直接说话人算；听不出是谁 → none。
3. 原文是跑团剧情/角色扮演/小说正文（鱼鱼是玩家名或角色名）→ none。
   只在「由主人点头/经主人批准/得主人同意」这类从句、或引述某条规则时出现此人，
   也不算他做的 → none（那是在说审批权，不是在训/夸/逗/帮鱼鱼）。
4. 只有明确读出「指定人物 → 鱼鱼」的动作，才归下面五类之一：
- criticize：训斥、责怪、数落、埋怨鱼鱼；或明确否定、退回、纠正鱼鱼的回答。
  只是提问、鱼鱼自己答错、原文没有对该回答的否定表态，不算 criticize。
- praise：夸奖、称赞、认可、表扬鱼鱼
- tease：拿鱼鱼开玩笑、打趣、调侃、逗（负面但轻）
- help：替鱼鱼做事、帮鱼鱼解决问题、给鱼鱼解围、护着鱼鱼。
  给鱼鱼派活、提要求、让鱼鱼去做事，不算 help。
- none：以上都不是，或不满足 1-3
只按原文能读到的行为判，不靠情绪词猜，不脑补原文没有的事。
quote 抄出含「主体 + 动作」的那一段原文，不超过 40 个字。
输出一个 JSON 对象，形如：
{"results":[{"id":"m_xxx","event":"criticize","quote":"原文片段"}]}
每条输入的 id 必须出现且只出现一次。`;
/** 从模型回包里抠 JSON；解析失败返回 null。 */
function parseJudgments(text: string, ids: Set<string>): Map<string, Judgment> | null {
  const start = text.indexOf('{');
  const end = text.lastIndexOf('}');
  if (start < 0 || end <= start) return null;
  let obj: unknown;
  try { obj = JSON.parse(text.slice(start, end + 1)); } catch { return null; }
  const results = (obj as { results?: unknown })?.results;
  if (!Array.isArray(results)) return null;
  const out = new Map<string, Judgment>();
  for (const item of results) {
    const id = String((item as { id?: unknown })?.id ?? '');
    const event = String((item as { event?: unknown })?.event ?? '').trim() as AffectEvent;
    if (!ids.has(id) || !ALL_EVENTS.includes(event)) continue;
    const quote = String((item as { quote?: unknown })?.quote ?? '').trim().slice(0, 40);
    out.set(id, { event, quote });
  }
  return out;
}

/** 一批的判定结果：两次独立请求的并集，同一句两次不一致的进 conflicts。 */
interface BatchJudgment {
  judged: Map<string, Judgment>;
  conflicts: Map<string, [string, string]>;
  /** 两次请求里有一次失败（用了另一份），只记日志不当整批失败。 */
  degraded: boolean;
}

/** 问一次：失败抛错。 */
async function askOnce(
  llm: LlmServiceLike,
  { person, aliases, fish, items, provider, model }: {
    person: string;
    aliases: string[];
    fish: string;
    items: CandidateMemory[];
    provider?: string;
    model?: string;
  },
): Promise<Map<string, Judgment>> {
  const payload = {
    person,
    person_aliases: aliases,
    target: fish,
    items: items.map((m) => ({ id: m.memoryId, text: m.text, at: m.at })),
  };
  const stream = llm.stream({
    provider,
    model,
    system: AFFECT_SYSTEM,
    messages: [{ role: 'user', content: [{ type: 'text', text: JSON.stringify(payload) }] }],
    temperature: 0,
  });
  const turn = await collectTurnChunks(stream as AsyncIterable<import('./sleep/tool-calls.js').StreamChunk>, {
    errorLabel: 'affect 定类模型调用失败',
  });
  const ids = new Set(items.map((m) => m.memoryId));
  const parsed = parseJudgments(turn.text, ids);
  if (!parsed) throw new Error(`affect 定类返回解析不出 JSON（前 120 字：${turn.text.slice(0, 120)}）`);
  return parsed;
}

/**
 * 问一批：同一批发两次（temperature 0 仍可能抖），逐条比对。
 * 两次都失败 → 抛错（调用方跳过该批）；一次失败 → 用成功那份，degraded 只记日志；
 * 同一句两次判出不同的 event → 进 conflicts，调用方标 needs_review 且不计分。
 * 为什么整批发两次：票面要求「同一句两次判不一致标 needs_review」，这是唯一能真正测到
 * 模型自洽性的口径；跨人物上下文比对会把「A 训鱼鱼、B 在旁边」误判成不一致。
 */
async function askBatch(
  llm: LlmServiceLike,
  { person, aliases, fish, items, provider, model }: {
    person: string;
    aliases: string[];
    fish: string;
    items: CandidateMemory[];
    provider?: string;
    model?: string;
  },
): Promise<BatchJudgment> {
  const args = { person, aliases, fish, items, provider, model };
  const [a, b] = await Promise.allSettled([askOnce(llm, args), askOnce(llm, args)]);
  if (a.status === 'rejected' && b.status === 'rejected') throw a.reason;
  const degraded = a.status === 'rejected' || b.status === 'rejected';
  const first = a.status === 'fulfilled' ? a.value : null;
  const second = b.status === 'fulfilled' ? b.value : null;
  const judged = new Map<string, Judgment>();
  const conflicts = new Map<string, [string, string]>();
  for (const m of items) {
    const x = first?.get(m.memoryId);
    const y = second?.get(m.memoryId);
    if (x && y && x.event !== y.event) {
      conflicts.set(m.memoryId, [x.event, y.event]);
      continue;
    }
    const pick = x || y;
    if (pick) judged.set(m.memoryId, pick);
  }
  return { judged, conflicts, degraded };
}

/* ---------- 算分 ---------- */

const clamp = (v: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, v));
const round = (v: number, n = 4) => Number(v.toFixed(n));

/** 由事件账算一行数值（票面公式；空账返回 null）。 */
export function scoreEvents(
  evidence: AffectEvidence[],
  { now, reviewCount = 0 }: { now: number; reviewCount?: number },
): { valence: number; intensity: number; confidence: AffectConfidence } | null {
  if (!evidence.length) return null;
  let signed = 0;
  let abs = 0;
  for (const e of evidence) {
    const w = decayWeight(timeOf(e.at, now), now);
    signed += e.weight * w;
    abs += Math.abs(e.weight) * w;
  }
  if (abs <= 0) return null;
  const valence = round(clamp(signed / abs, -1, 1));
  const intensity = round(clamp(Math.tanh(abs), 0, 1));
  const signs = new Set(evidence.map((e) => Math.sign(e.weight)));
  const n = evidence.length;
  // 票面口径：≥3 且方向一致 high、2 条 medium、1 条或两次不一致 low/unknown。
  // needs_review 只在这一人的样本本来就不足时降级（1 条被推翻 → unknown），
  // 不能一票否决已经 ≥2 条的一致证据——否则 26 条同向也会被一条分歧打成 unknown。
  let confidence: AffectConfidence;
  if (n >= 3 && signs.size === 1) confidence = 'high';
  else if (n >= 2) confidence = 'medium';
  else if (n === 1) confidence = reviewCount > 0 ? 'unknown' : 'low';
  else confidence = 'unknown';
  return { valence, intensity, confidence };
}

/* ---------- whois 读侧（§7.5 / S9） ---------- */

/** 态度三档的分界：|valence| 小于它算中性（两位小数展示，避免 0.01 也被说成正/负）。 */
export const AFFECT_LABEL_EPSILON = 0.05;

/** valence → 「偏负面 / 中性 / 正面」三档。 */
export function attitudeLabelOf(valence: number): '偏负面' | '中性' | '正面' {
  const v = Number(valence);
  if (v >= AFFECT_LABEL_EPSILON) return '正面';
  if (v <= -AFFECT_LABEL_EPSILON) return '偏负面';
  return '中性';
}

/** whois「态度」段的读侧数值（不写库）。 */
export interface WhoisAttitude {
  /** 偏负面 / 中性 / 正面；没有 affect 行时是「还没有足够记录」。 */
  label: string;
  valence: number;
  intensity: number;
  confidence: AffectConfidence;
  /** 计入的证据条数（按 at 重算时只数该时刻之前的）。 */
  evidenceCount: number;
  /** 最近一条证据的日期（YYYY-MM-DD）；没有为空串。 */
  latestAt: string;
  algoVersion: string;
  /** 按 at 重算时的 ISO 时刻；读当前行为空串。 */
  at: string;
}

/**
 * 读一个人的态度（whois 用）。不写库。
 *
 * - 不传 at：直接读 person_affect 当前 algo_version 那一行（S8 落地口径：whois 只读表）；
 * - 传 at：拿当前行的 evidence 里「该时刻之前」的事件，按同一套 scoreEvents 重算展示值。
 *   公式只此一份，别在调用点复制衰减/置信度规则。
 * - 没有 affect 行、或 at 之前一条事件都没有 → null（调用方写「还没有足够记录」）。
 */
export function whoisAttitudeOf(
  db: DatabaseSync,
  personId: number,
  { fishId = null, at = null }: { fishId?: number | null; at?: string | null } = {},
): WhoisAttitude | null {
  const id = Number(personId);
  if (!id) return null;
  const fish = Number(fishId) || resolveFishEntity(db).entityId;
  // 鱼鱼自己：不读 affect 行（并发票会剔自边，读侧也兜一道，别把自评当态度）。
  if (isFishSelfEntity(db, id, fish)) return null;
  const row = readAffect(db, id, fish);
  if (!row) return null;
  const atRaw = String(at ?? '').trim();
  const atMs = atRaw ? Date.parse(atRaw) : NaN;
  if (!atRaw || !Number.isFinite(atMs)) {
    let latestMs = -Infinity;
    let latest = '';
    for (const e of row.evidence) {
      const t = Date.parse(String(e.at ?? ''));
      if (Number.isFinite(t) && t > latestMs) {
        latestMs = t;
        latest = String(e.at);
      }
    }
    return {
      label: attitudeLabelOf(row.valence),
      valence: row.valence,
      intensity: row.intensity,
      confidence: row.confidence,
      evidenceCount: row.evidence.length,
      latestAt: latest.slice(0, 10),
      algoVersion: row.algoVersion,
      at: '',
    };
  }
  const before = row.evidence.filter((e) => {
    const t = Date.parse(String(e.at ?? ''));
    return Number.isFinite(t) && t <= atMs;
  });
  const score = scoreEvents(before, { now: atMs, reviewCount: row.confidence === 'unknown' ? 1 : 0 });
  if (!score) return null;
  let latestMs = -Infinity;
  let latest = '';
  for (const e of before) {
    const t = Date.parse(String(e.at ?? ''));
    if (t > latestMs) {
      latestMs = t;
      latest = String(e.at);
    }
  }
  return {
    label: attitudeLabelOf(score.valence),
    valence: score.valence,
    intensity: score.intensity,
    confidence: score.confidence,
    evidenceCount: before.length,
    latestAt: latest.slice(0, 10),
    algoVersion: row.algoVersion,
    at: new Date(atMs).toISOString(),
  };
}

/** 把 whois 态度段拼成一句（工具渲染与测试共用一处文案）。 */
export function formatWhoisAttitude(a: WhoisAttitude): string {
  const head = `${a.label}（valence ${Number(a.valence).toFixed(2)}，证据 ${a.evidenceCount} 条`
    + `${a.latestAt ? `，最近 ${a.latestAt}` : ''}）`;
  const hint = a.confidence === 'low' ? '样本不足，仅供参考' : a.confidence === 'unknown' ? '样本不足' : '';
  const at = a.at ? `（按 ${a.at} 时点重算）` : '';
  return [head, hint, at].filter(Boolean).join(' ');
}

/** 事件计数写成 whois 能直接用的一行。 */
function basisOf(counts: Record<AffectScoredEvent, number>, absSum: number): string {
  const parts: string[] = [];
  if (counts.criticize) parts.push(`被训 ${counts.criticize} 次`);
  if (counts.praise) parts.push(`被夸 ${counts.praise} 次`);
  if (counts.tease) parts.push(`被开玩笑 ${counts.tease} 次`);
  if (counts.help) parts.push(`被帮忙 ${counts.help} 次`);
  return `${parts.length ? parts.join('、') : '无影响事件'}；衰减绝对值和 ${round(absSum, 3)}`;
}

/* ---------- 写库 ---------- */

function upsertAffect(db: DatabaseSync, { personId, fishId, row, now }: {
  personId: number;
  fishId: number;
  row: { valence: number; intensity: number; confidence: AffectConfidence; basis: string; evidence: AffectEvidence[] };
  now: number;
}): void {
  db.prepare(
    `INSERT INTO person_affect(src_entity_id, dst_entity_id, valence, intensity, confidence, basis, evidence, algo_version, updated_at)
     VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(src_entity_id, dst_entity_id, algo_version) DO UPDATE SET
       valence=excluded.valence, intensity=excluded.intensity, confidence=excluded.confidence,
       basis=excluded.basis, evidence=excluded.evidence, updated_at=excluded.updated_at`,
  ).run(
    personId, fishId, row.valence, row.intensity, row.confidence, row.basis,
    JSON.stringify(row.evidence), AFFECT_ALGO_VERSION, nowIso(now),
  );
}

function parseEvidence(raw: unknown): AffectEvidence[] {
  try {
    const v = JSON.parse(String(raw ?? '[]'));
    return Array.isArray(v) ? (v as AffectEvidence[]) : [];
  } catch {
    return [];
  }
}

/** 读该版本的一行（测试与 whois 用）。 */
export function readAffect(db: DatabaseSync, personId: number, fishId: number, algoVersion = AFFECT_ALGO_VERSION): AffectRow | null {
  const r = db.prepare(
    `SELECT a.*, e.display AS src_display FROM person_affect a LEFT JOIN entities e ON e.id = a.src_entity_id
     WHERE a.src_entity_id=? AND a.dst_entity_id=? AND a.algo_version=?`,
  ).get(personId, fishId, algoVersion) as Record<string, unknown> | undefined;
  if (!r) return null;
  return {
    id: Number(r.id),
    srcEntityId: Number(r.src_entity_id),
    dstEntityId: Number(r.dst_entity_id),
    srcDisplay: String(r.src_display ?? ''),
    valence: Number(r.valence),
    intensity: Number(r.intensity),
    confidence: String(r.confidence) as AffectConfidence,
    basis: String(r.basis ?? ''),
    evidence: parseEvidence(r.evidence),
    algoVersion: String(r.algo_version),
    updatedAt: String(r.updated_at ?? ''),
  };
}

/**
 * 撤掉「该版本不该再活着」的 attitude 边，保留历史（superseded + valid_to）：
 *   1) 版本标记不是当前 algo_version 的旧边（换规则重算时）；
 *   2) src 不在本轮 keep 集合里的同版本边（人已合并/不再是 actor/没有事件）。
 * 同版本且 src 在 keep 里的边不在这里动：内容没变时 recordRelation 是 no-op，变了它会自己先撤再插。
 */
function supersedeStaleEdges(
  db: DatabaseSync,
  { fishId, keep, now }: { fishId: number; keep: Set<number>; now: number },
): number {
  const marker = `recalc_affect:${AFFECT_ALGO_VERSION}`;
  const rows = db.prepare(
    `SELECT id, src_entity_id, evidence FROM person_relations
     WHERE kind='attitude' AND dst_entity_id=? AND scope='global' AND source='derived'
       AND valid_to='' AND status='active'`,
  ).all(fishId) as Array<{ id?: unknown; src_entity_id?: unknown; evidence?: unknown }>;
  let n = 0;
  const stmt = db.prepare("UPDATE person_relations SET valid_to=?, status='superseded', updated_at=? WHERE id=?");
  for (const r of rows) {
    const src = Number(r.src_entity_id);
    let evidenceList: string[] = [];
    try {
      const v = JSON.parse(String(r.evidence ?? '[]'));
      evidenceList = Array.isArray(v) ? v.map(String) : [];
    } catch { evidenceList = []; }
    const versionMarker = evidenceList.find((s) => s.startsWith('recalc_affect:')) || '';
    const stale = versionMarker !== marker || !keep.has(src);
    if (!stale) continue;
    stmt.run(nowIso(now), nowIso(now), Number(r.id));
    n += 1;
  }
  return n;
}

/** 边的 evidence：记忆 id + 原句（票面要求），末尾带算法版本标记。 */
function edgeEvidence(evidence: AffectEvidence[]): string[] {
  const out = evidence.slice(0, 5).map((e) => `${e.memory_id}: ${e.quote}`);
  out.push(`recalc_affect:${AFFECT_ALGO_VERSION}`);
  return out;
}

/* ---------- 主入口 ---------- */

/**
 * 整表重算态度（票面入口）。
 *
 * 一轮 = 解析鱼鱼 → 取 actor → 按人取候选记忆 → 模型定类 → 衰减算分 → 写 person_affect
 *      → 撤陈旧行/旧版本边 → 投影 attitude 边。
 *
 * @throws 鱼鱼解析不到、person_affect 表不在、有候选但没给 llm 时抛错（不静默写空）。
 */
export async function recalcAffect(opts: RecalcAffectOptions): Promise<RecalcAffectResult> {
  const {
    db, now = Date.now(), limit, entityId, dryRun = false, llm = null,
    provider, model, perPersonCap = AFFECT_PER_PERSON_CAP, log = null, dumpJudgments = false,
  } = opts;
  const emit: (line: string) => void = typeof log === 'function' ? log : () => {};
  const batchSize = Math.max(1, Math.min(AFFECT_BATCH_CAP, Number(opts.batchSize) || AFFECT_BATCH_CAP));

  if (!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='person_affect'").get()) {
    throw new Error('recalcAffect：person_affect 表不在，先跑 scripts/apply-person-schema.mjs --apply');
  }
  const fish = resolveFishEntity(db);
  const selfIds = fishSelfIds(db, fish);
  const surfaces = fishSurfaces(db, fish.entityId, fish.display);
  emit(`[affect] 鱼鱼实体=${fish.entityId}（${fish.display}）写法池=${surfaces.length} 版本=${AFFECT_ALGO_VERSION} dryRun=${dryRun}`);

  const actors = listActors(db, { entityId, limit }).filter((a) => !selfIds.has(a.entityId));
  if (entityId) {
    const selfHit = selfIds.has(Number(entityId));
    if (!actors.length) {
      throw new Error(selfHit
        ? `recalcAffect：实体 ${entityId} 是鱼鱼自己（或同名实体），不计「对鱼鱼的态度」自边`
        : `recalcAffect：实体 ${entityId} 不是可算的 actor（要 etype=person、active、非纯角色）`);
    }
  }

  const out: RecalcAffectResult = {
    algoVersion: AFFECT_ALGO_VERSION,
    dryRun,
    fishEntityId: fish.entityId,
    fishDisplay: fish.display,
    persons: 0,
    rows: 0,
    removedRows: 0,
    edgesInserted: 0,
    edgesSuperseded: 0,
    valence: { positive: 0, neutral: 0, negative: 0 },
    lowConfidence: 0,
    review: [],
    failedBatches: 0,
    noneCount: 0,
    dedupedEvents: 0,
    pronounSkipped: 0,
    pool: {
      actorsScanned: actors.length,
      personsWithCandidates: 0,
      matchedPairs: 0,
      candidatePairs: 0,
      distinctMemories: 0,
      sentPairs: 0,
      batches: 0,
      actorNotInText: 0,
      conflictPairs: 0,
      agreementRate: 0,
    },
    criticized: [],
    praised: [],
    helped: [],
    summaries: [],
    judgments: [],
  };

  // 每人在自己的上下文里判（prompt 带「这个人」），不跨人复用标签：
  // 同一句「A 训鱼鱼、B 在旁边」对 A 是 criticize、对 B 是 none，跨人比对只会造假阳性。
  // 同一句在本轮被任意一次双判判出分歧 → 进 disputed，全局不再计分（票面「并不计入」）。
  const disputed = new Map<string, [string, string]>();
  const tallies: PersonTally[] = [];
  const seenMemories = new Set<string>();
  let sawCandidates = 0;

  for (const actor of actors) {
    const matched = countCandidates(db, { personId: actor.entityId, fishId: fish.entityId, surfaces });
    const raw = candidateMemories(db, { personId: actor.entityId, fishId: fish.entityId, surfaces, cap: perPersonCap });
    out.pool.matchedPairs += matched;
    if (!raw.length) continue;
    // 本地先核一道：原文里没出现这个人的记忆不算他的证据（记忆挂在他名下不算）。
    const names = [actor.display, ...actorAliases(db, actor.entityId)];
    const candidates = raw.filter((c) => mentionsAny(c.text, names));
    out.pool.actorNotInText += raw.length - candidates.length;
    if (!candidates.length) continue;
    out.pool.personsWithCandidates += 1;
    sawCandidates += candidates.length;
    out.pool.candidatePairs += candidates.length;
    for (const c of candidates) seenMemories.add(c.memoryId);
    if (!llm) throw new Error('recalcAffect：有候选记忆但没给 llm（模型定类要用），拒绝写空结果');
    const tally: PersonTally = {
      entityId: actor.entityId,
      display: actor.display,
      counts: { criticize: 0, praise: 0, tease: 0, help: 0 },
      review: 0,
      evidence: [],
    };
    const aliases = actorAliases(db, actor.entityId);
    // 同一个 (actor, 归一 quote) 只算一次：同一句被多条记忆各记一次时，重复的只留最早那条。
    const evidenceIndex = new Map<string, number>();
    const pending = candidates.filter((c) => !disputed.has(c.memoryId));
    for (let i = 0; i < pending.length; i += batchSize) {
      const batch = pending.slice(i, i + batchSize);
      out.pool.sentPairs += batch.length;
      out.pool.batches += 1;
      let got: BatchJudgment;
      try {
        got = await askBatch(llm, { person: actor.display, aliases, fish: fish.display, items: batch, provider, model });
      } catch (error) {
        out.failedBatches += 1;
        emit(`[affect] 批失败 person=${actor.entityId}（${actor.display}）n=${batch.length}：${String((error as Error | null)?.message || error)}`);
        continue;
      }
      if (got.degraded) emit(`[affect] 批降级 person=${actor.entityId} n=${batch.length}：两次请求只有一份成功`);
      out.pool.conflictPairs += got.conflicts.size;
      for (const [id, labels] of got.conflicts) {
        if (!disputed.has(id)) disputed.set(id, labels);
        out.review.push({ entityId: actor.entityId, display: actor.display, memoryId: id, labels });
        if (dumpJudgments) {
          const item = batch.find((b) => b.memoryId === id);
          out.judgments.push({
            entityId: actor.entityId, display: actor.display, memoryId: id, event: 'none',
            quote: `[needs_review] ${labels.join(' vs ')}`, text: String(item?.text ?? '').slice(0, 120),
          });
        }
      }
      for (const item of batch) {
        const j = got.judged.get(item.memoryId);
        if (!j) continue;
        if (dumpJudgments) {
          out.judgments.push({
            entityId: actor.entityId, display: actor.display, memoryId: item.memoryId, event: j.event,
            quote: j.quote, text: item.text.slice(0, 120),
          });
        }
        if (j.event === 'none') { out.noneCount += 1; continue; }
        if (!SCORED_EVENTS.includes(j.event)) continue;
        // 主体校验：引句只有「你俩/你们/他」这类代词、既没指名 actor 也没提鱼鱼 → 消解不了，不计入。
        if (!quoteSubjectResolvable(j.quote, names, surfaces)) {
          out.pronounSkipped += 1;
          emit(`[affect] 代词无主体剔除 person=${actor.entityId}（${actor.display}）mem=${item.memoryId} quote=${j.quote.slice(0, 40)}`);
          continue;
        }
        const quoteKey = normalizeEventQuote(j.quote) || `mem:${item.memoryId}`;
        const prevAt = evidenceIndex.get(quoteKey);
        if (prevAt !== undefined) {
          out.dedupedEvents += 1;
          const prev = tally.evidence[prevAt];
          // 只留最早那条：新来的更早才替换（计数跟着换，重复句只留一份权）。
          if (timeOf(item.at, Number.POSITIVE_INFINITY) < timeOf(prev.at, Number.POSITIVE_INFINITY)) {
            tally.counts[prev.event] = Math.max(0, tally.counts[prev.event] - 1);
            tally.evidence[prevAt] = {
              memory_id: item.memoryId,
              event: j.event,
              quote: j.quote.slice(0, 40),
              at: item.at,
              weight: AFFECT_EVENT_WEIGHTS[j.event],
            };
            tally.counts[j.event] += 1;
          }
          emit(`[affect] 事件去重 person=${actor.entityId} 保留=${tally.evidence[prevAt].memory_id} 重复=${item.memoryId} quote=${quoteKey.slice(0, 40)}`);
          continue;
        }
        tally.counts[j.event] += 1;
        evidenceIndex.set(quoteKey, tally.evidence.length);
        tally.evidence.push({
          memory_id: item.memoryId,
          event: j.event,
          quote: j.quote.slice(0, 40),
          at: item.at,
          weight: AFFECT_EVENT_WEIGHTS[j.event],
        });
      }
      emit(`[affect] 批 person=${actor.entityId}（${actor.display}）n=${batch.length} 命中=${got.judged.size} 分歧=${got.conflicts.size}`);
    }
    // 本轮判出分歧、但已经被跳过的候选：这个人的账里记 review（行照出，置信度 unknown）。
    for (const c of candidates) if (disputed.has(c.memoryId)) tally.review += 1;
    // 只有 needs_review、零有效证据的人不落行：表里每行都得有可解释的证据。
    if (tally.evidence.length) tallies.push(tally);
  }

  out.pool.distinctMemories = seenMemories.size;
  out.pool.agreementRate = out.pool.sentPairs
    ? Number((1 - out.pool.conflictPairs / out.pool.sentPairs).toFixed(4))
    : 0;

  // 算分 + 写库（单事务；dryRun 只算不写）
  const scored = tallies.map((t) => {
    // 全是 needs_review、一条有效证据都没有的人：留一行 unknown 载荷（valence/intensity 都是 0），
    // 别让「判过但不一致」在表里彻底消失；边照样投影，confidence 压到 0.3。
    const s = scoreEvents(t.evidence, { now, reviewCount: t.review })
      ?? { valence: 0, intensity: 0, confidence: 'unknown' as AffectConfidence };
    let absSum = 0;
    for (const e of t.evidence) absSum += Math.abs(e.weight) * decayWeight(timeOf(e.at, now), now);
    return { tally: t, score: s, basis: basisOf(t.counts, absSum) };
  });
  const keep = new Set(scored.map((s) => s.tally.entityId));

  const write = () => {
    for (const s of scored) {
      upsertAffect(db, {
        personId: s.tally.entityId,
        fishId: fish.entityId,
        row: { ...s.score, basis: s.basis, evidence: s.tally.evidence },
        now,
      });
      const r = recordRelation(db, {
        srcEntityId: s.tally.entityId,
        dstEntityId: fish.entityId,
        kind: 'attitude',
        scope: 'global',
        source: 'derived',
        confidence: AFFECT_CONFIDENCE_VALUE[s.score.confidence],
        evidence: edgeEvidence(s.tally.evidence),
        validFrom: localDay(now),
        now,
      });
      out.edgesInserted += r.inserted;
      out.edgesSuperseded += r.superseded;
    }
    out.edgesSuperseded += supersedeStaleEdges(db, { fishId: fish.entityId, keep, now });
    // 陈旧行：同版本但人已不是 actor / 本轮没有事件。只做全量刷（按 --entity 单算时不动别人）。
    if (!entityId) {
      const all = db.prepare('SELECT src_entity_id FROM person_affect WHERE dst_entity_id=? AND algo_version=?')
        .all(fish.entityId, AFFECT_ALGO_VERSION) as Array<{ src_entity_id?: unknown }>;
      const del = db.prepare('DELETE FROM person_affect WHERE src_entity_id=? AND dst_entity_id=? AND algo_version=?');
      for (const r of all) {
        const id = Number(r.src_entity_id);
        if (keep.has(id)) continue;
        out.removedRows += Number(del.run(id, fish.entityId, AFFECT_ALGO_VERSION).changes) || 0;
      }
    }
  };
  if (!dryRun) withNestedTransaction(db, 'recalc_affect', write);

  // 账
  out.persons = scored.length;
  for (const s of scored) {
    const summary: AffectPersonSummary = {
      entityId: s.tally.entityId,
      display: s.tally.display,
      valence: s.score.valence,
      intensity: s.score.intensity,
      confidence: s.score.confidence,
      counts: s.tally.counts,
    };
    out.summaries.push(summary);
    if (s.score.valence > 0) out.valence.positive += 1;
    else if (s.score.valence < 0) out.valence.negative += 1;
    else out.valence.neutral += 1;
    if (summary.confidence === 'low' || summary.confidence === 'unknown') out.lowConfidence += 1;
  }
  out.rows = dryRun
    ? scored.length
    : Number((db.prepare('SELECT count(*) AS n FROM person_affect WHERE dst_entity_id=? AND algo_version=?')
      .get(fish.entityId, AFFECT_ALGO_VERSION) as { n?: unknown } | undefined)?.n || 0);

  const top = (key: AffectScoredEvent, n = 5) => out.summaries
    .filter((s) => s.counts[key] > 0)
    .sort((a, b) => b.counts[key] - a.counts[key] || Math.abs(b.valence) - Math.abs(a.valence) || a.entityId - b.entityId)
    .slice(0, n);
  out.criticized = top('criticize');
  out.praised = top('praise');
  out.helped = top('help');

  emit(
    `[affect] 汇总 人数=${out.persons} 行=${out.rows} 边插=${out.edgesInserted} 边撤=${out.edgesSuperseded} ` +
      `valence(正/中/负)=${out.valence.positive}/${out.valence.neutral}/${out.valence.negative} ` +
      `低置信=${out.lowConfidence} review=${out.review.length} 失败批=${out.failedBatches} none=${out.noneCount} ` +
      `去重=${out.dedupedEvents} 代词剔除=${out.pronounSkipped} ` +
      `actor=${out.pool.actorsScanned} 有候选=${out.pool.personsWithCandidates} 过筛=${out.pool.matchedPairs} ` +
      `截断后=${out.pool.candidatePairs} 去重记忆=${out.pool.distinctMemories} 送模型=${out.pool.sentPairs} ` +
      `批=${out.pool.batches} 原文无本人=${out.pool.actorNotInText} dryRun=${dryRun}`,
  );
  return out;
}
