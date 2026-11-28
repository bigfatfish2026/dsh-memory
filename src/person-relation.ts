/**
 * 人物关系边（S6）：kind 字典 + 写边 + whois 反查 + 夜间待审扫描。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §7（关系与情感）/ §8 S6-S9 / §9.7：
 *
 *   - 一张边表 person_relations，节点复用 entities；演员-角色另有 person_plays，
 *     边表只在角色实体化且要跨域查时投影（kind='plays'）。
 *   - kind 只认 relation_kinds 字典里的 10 档，不落自由文本；表外关系进待审清单等人扩表。
 *   - dst_entity_id 可空、dst_label 记写法：「索菲娅的妹妹」这种没建人的端点不硬造实体。
 *   - 现实关系与虚构关系分开：角色与角色之间的边（「安奇是安娜的猫姐姐」）归 sbi，
 *     不进这张表。判定靠 person_plays.role_norm 的角色名全集；kind='plays' 是唯一的饰演桥例外。
 *   - 「当前这条」用部分唯一索引 uq_rel_live 锁：写新行前先给旧行落 valid_to + superseded，
 *     同一事务，顺序反了会撞索引。
 *   - 幂等：同键同内容的 active 行已存在就 no-op（重跑 changes=0），不重复插。
 */
import type { DatabaseSync } from 'node:sqlite';

/** kind 字典初表 10 条（§7.2；与 scripts/apply-person-schema.mjs 的种子逐条对齐）。 */
export const RELATION_KINDS = [
  { kind: 'gm-of', label: 'GM 带的团', direction: 'directed', source: 'asserted', note: 'src=GM→dst=团：团实体化了就填 dst_entity_id，没建就 dst_label 记团名；scope=c:<camp>；不从 co-player 反推' },
  { kind: 'co-player', label: '同团玩家', direction: 'undirected', source: 'derived', note: 'person_plays 同 camp 自连接，scope=c:<camp>，两两按 id 归一' },
  { kind: 'group-owner', label: '群主-群友', direction: 'directed', source: 'asserted', note: 'src=群主→dst=群友，scope=g:<群 openid>；QQ 消息头无群主字段，只认原句' },
  { kind: 'master-servant', label: '主人-从属', direction: 'directed', source: 'asserted', note: 'src=主人→dst=从属；「主人」是关系不是名字' },
  { kind: 'kin', label: '亲属/拟亲缘', direction: 'directed', source: 'asserted', note: 'src=称谓持有者→dst=被称呼者；具体称谓写原句，不细分' },
  { kind: 'cp', label: '伴侣/CP', direction: 'undirected', source: 'asserted', note: '一行，按 id 归一；转述来的 confidence ≤0.6' },
  { kind: 'rival', label: '互损/敌对', direction: 'directed', source: 'asserted', note: 'src=发起方→dst=被损方；单向挑衅一条，不拿玩笑账自动升格' },
  { kind: 'author-of', label: '作者-作品', direction: 'directed', source: 'asserted', note: 'dst 允许 project/concept；作品没实体就不建边' },
  { kind: 'plays', label: '演员-角色', direction: 'directed', source: 'asserted', note: '物理落点仍是 person_plays；角色实体化且要跨域查时才在边表投影' },
  { kind: 'attitude', label: '对鱼鱼的态度', direction: 'directed', source: 'derived', note: 'src=人→dst=鱼鱼，数值仍存 person_affect' },
] as const;

export type RelationKindName = (typeof RELATION_KINDS)[number]['kind'];

/** whois 排序权重（§7.5：master-servant/cp/kin > gm-of > rival > co-player），写死带版本。 */
export const KIND_WEIGHT_VERSION = 1;
const KIND_WEIGHT: Record<string, number> = {
  'master-servant': 5,
  cp: 5,
  kin: 5,
  'group-owner': 4,
  'gm-of': 4,
  'author-of': 4,
  plays: 3,
  rival: 3,
  'co-player': 2,
  attitude: 1,
};

/** 边表一行（whois 与测试用）。 */
export interface RelationEdge {
  id: number;
  srcEntityId: number;
  srcDisplay: string;
  dstEntityId: number | null;
  dstDisplay: string;
  dstLabel: string;
  kind: string;
  kindLabel: string;
  direction: string;
  scope: string;
  source: string;
  confidence: number;
  evidence: string[];
  validFrom: string;
  status: string;
}

/** 写边入参。 */
export interface RecordRelationInput {
  srcEntityId: number;
  /** 目标实体；没建人时留空、给 dstLabel。 */
  dstEntityId?: number | null;
  dstLabel?: string;
  kind: string;
  scope?: string;
  source?: string;
  confidence?: number;
  /** JSON 数组；asserted 至少一项且含记忆 id。 */
  evidence?: string[];
  validFrom?: string;
  /** 允许端点落在角色名集合里（只有 kind='plays' 的饰演桥该开）。 */
  allowRoleEndpoint?: boolean;
  now?: number;
}

export interface RecordRelationResult {
  /** 写入或命中的行 id；跳过时为 0。 */
  id: number;
  inserted: number;
  superseded: number;
  skipped: string;
  /** 落地后的行状态：active / pending（asserted 边证据撑不住 kind 时落待核）/ skipped。 */
  status: 'active' | 'pending' | 'skipped';
}

const nowIso = (now: number) => new Date(now).toISOString();

function tableExists(db: DatabaseSync, name: string): boolean {
  return Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(name));
}

/** 关系两表在不在（老库允许安静跳过）。 */
export function hasRelationTables(db: DatabaseSync): boolean {
  return tableExists(db, 'person_relations') && tableExists(db, 'relation_kinds');
}

/* ---------- 角色名集合：写入侧拦截与夜间待审共用 ---------- */

interface RoleCache {
  key: string;
  norms: Set<string>;
}

const ROLE_CACHE = new WeakMap<DatabaseSync, RoleCache>();

/**
 * 角色名全集：person_plays.role_norm ∪ person_relations 里 kind='plays' 的 dst 实体 norm。
 *
 * 后一半是 S6 补的：NPC 角色（Anri 扮的安奇）不在 person_plays（进了 plays 会把 NPC 算成玩家，
 * 污染 co-player 对数），只能靠饰演桥落进边表，所以角色集合必须两处都读。
 * 用 (count, max(id)) 做版本：表变了自动重读，没变就复用。表不在返回空集。
 */
export function roleNormSet(db: DatabaseSync): Set<string> {
  const parts: string[] = [];
  const countOf = (sql: string): string => {
    try {
      const v = db.prepare(sql).get() as { n?: unknown; m?: unknown } | undefined;
      return `${Number(v?.n || 0)}:${Number(v?.m || 0)}`;
    } catch {
      return 'na';
    }
  };
  const hasPlays = tableExists(db, 'person_plays');
  const hasRel = tableExists(db, 'person_relations');
  parts.push(countOf('SELECT count(*) AS n, coalesce(max(id),0) AS m FROM person_plays'));
  parts.push(countOf("SELECT count(*) AS n, coalesce(max(id),0) AS m FROM person_relations WHERE kind='plays'"));
  const key = parts.join('|');
  const cached = ROLE_CACHE.get(db);
  if (cached && cached.key === key) return cached.norms;
  const norms = new Set<string>();
  if (hasPlays) {
    for (const r of db.prepare('SELECT DISTINCT role_norm FROM person_plays').all() as Array<{ role_norm?: unknown }>) {
      if (r.role_norm) norms.add(String(r.role_norm));
    }
  }
  if (hasRel) {
    const rows = db.prepare(
      `SELECT DISTINCT e.norm AS norm FROM person_relations r JOIN entities e ON e.id = r.dst_entity_id
       WHERE r.kind='plays' AND r.dst_entity_id IS NOT NULL`,
    ).all() as Array<{ norm?: unknown }>;
    for (const r of rows) if (r.norm) norms.add(String(r.norm));
  }
  ROLE_CACHE.set(db, { key, norms });
  return norms;
}

/** 名字是不是角色名（写入侧拦截的入口；norm 由调用方先归一）。 */
export function isRoleNorm(db: DatabaseSync, norm: string): boolean {
  const n = String(norm ?? '');
  return Boolean(n) && roleNormSet(db).has(n);
}

/** 实体是否是「纯角色」：norm 在角色名集合里，且没有硬键（有 openid/sbi:player 的按真人算）。 */
export function isRoleOnlyEntity(db: DatabaseSync, entityId: number, roles = roleNormSet(db)): boolean {
  if (!entityId) return false;
  let row: { norm?: unknown; etype?: unknown; status?: unknown } | undefined;
  try {
    row = db.prepare('SELECT norm, etype, status FROM entities WHERE id=?').get(entityId) as
      | { norm?: unknown; etype?: unknown; status?: unknown }
      | undefined;
  } catch {
    return false;
  }
  if (!row || String(row.status) !== 'active') return false;
  const norm = String(row.norm ?? '');
  if (!norm || !roles.has(norm)) return false;
  try {
    const hard = db.prepare('SELECT 1 AS ok FROM person_identifiers WHERE entity_id=? LIMIT 1').get(entityId);
    if (hard) return false;
  } catch {
    // person_identifiers 不在的老库：只按角色名判
  }
  return true;
}

/* ---------- 证据与 kind 对不对得上（写入校验与展示共用） ---------- */

/**
 * whois 关系段不显示的 kind：态度单独成段（S9），别在关系清单里再来一行
 * 「与 鱼鱼：对鱼鱼的态度」。过滤口径只在这里写一次，工具与测试都调它。
 */
export const WHOIS_RELATION_EXCLUDED_KINDS: readonly string[] = ['attitude'];

/**
 * 各 kind 的证据关键词（稿 §9.4 第 2 条）：asserted 边的 evidence[0] 必须指向含这些词的原句。
 * 只给字典里能落地的 kind 定词；没列出的 kind（attitude / co-player 等）不校验。
 */
export const KIND_EVIDENCE_KEYWORDS: Record<string, string[]> = {
  'gm-of': ['gm', '主持', '带团'],
  'group-owner': ['群主', 'owner'],
  'master-servant': ['主人', '女仆', '从属'],
  kin: ['姐', '妹', '父', '母', '养'],
  cp: ['cp', '伴侣'],
  rival: ['互损', '敌对'],
  'author-of': ['作者', '作品'],
  plays: ['扮演', '演'],
};

/** evidence 项对应的正文：m_ 开头查 memories.text；查不到或不显式带 id 就当原句本身。 */
function evidenceTextOf(db: DatabaseSync, item: string): string {
  const key = String(item ?? '');
  if (!/^m_/.test(key)) return key;
  if (!tableExists(db, 'memories')) return key;
  try {
    const row = db.prepare('SELECT text FROM memories WHERE id=?').get(key) as { text?: unknown } | undefined;
    return row ? String(row.text ?? '') : key;
  } catch {
    return key;
  }
}

/** evidence 每一项是否命中该 kind 的关键词。 */
function evidenceHitFlags(db: DatabaseSync, kind: string, evidence: string[]): boolean[] {
  const words = KIND_EVIDENCE_KEYWORDS[kind];
  if (!words || !words.length) return evidence.map(() => false);
  return evidence.map((item) => {
    const low = evidenceTextOf(db, item).toLowerCase();
    return words.some((w) => low.includes(w.toLowerCase()));
  });
}

/** 单独一项 evidence 能不能撑住这个 kind（whois 只展示 evidence[0]，判定按首项算）。 */
export function evidenceItemSupportsKind(db: DatabaseSync, kind: string, item: string): boolean {
  if (!KIND_EVIDENCE_KEYWORDS[kind]) return true;
  return evidenceHitFlags(db, kind, [item])[0] === true;
}

/** evidence 里有没有一项撑得住这个 kind；没有关键词表的 kind 一律算撑得住。 */
export function evidenceSupportsKind(db: DatabaseSync, kind: string, evidence: string[]): boolean {
  if (!KIND_EVIDENCE_KEYWORDS[kind]) return true;
  if (!evidence.length) return false;
  return evidenceHitFlags(db, kind, evidence).some(Boolean);
}

/**
 * 写入前重排 evidence：命中的 m_ 记忆 id 按原顺序在最前，其次命中的原句，其余保持原序。
 * 明细 §9.4：R04/R06/R07 的群主句排在 evidence[1] 或被漏掉，whois 只展示首项就撑不住 kind；
 * id 排在原句前面是有意的——whois 展示的就是 id，原句只用来校验与旁证。
 */
export function rankEvidenceForKind(db: DatabaseSync, kind: string, evidence: string[]): string[] {
  const flags = evidenceHitFlags(db, kind, evidence);
  if (!flags.some(Boolean)) return [...evidence];
  const isMemoryId = (s: string) => /^m_/.test(String(s));
  return [
    ...evidence.filter((s, i) => flags[i] && isMemoryId(s)),
    ...evidence.filter((s, i) => flags[i] && !isMemoryId(s)),
    ...evidence.filter((_, i) => !flags[i]),
  ];
}

/* ---------- 写边 ---------- */

/**
 * 写一条边（同一事务内调用）。幂等：同键同内容的 active 行已存在就 no-op。
 * 冲突时旧行落 valid_to + superseded 再插新行（§7.3 留两行，不 UPDATE 覆盖）。
 */
export function recordRelation(db: DatabaseSync, input: RecordRelationInput): RecordRelationResult {
  const skip = (why: string): RecordRelationResult => ({ id: 0, inserted: 0, superseded: 0, skipped: why, status: 'skipped' });
  if (!hasRelationTables(db)) return skip('no_relation_tables');
  const src = Number(input.srcEntityId);
  const dst = input.dstEntityId === null || input.dstEntityId === undefined ? null : Number(input.dstEntityId);
  const label = String(input.dstLabel ?? '').trim();
  const kind = String(input.kind ?? '').trim();
  const scope = String(input.scope ?? '').trim() || 'global';
  const source = String(input.source ?? '').trim() || 'manual';
  const confidence = Number.isFinite(Number(input.confidence)) ? Number(input.confidence) : 0.5;
  const rawEvidence = Array.isArray(input.evidence) ? input.evidence.map(String) : [];
  const evidence = rankEvidenceForKind(db, kind, rawEvidence);
  const validFrom = String(input.validFrom ?? '');
  if (!src) return skip('src_missing');
  if (dst === null && !label) return skip('dst_missing');
  if (dst !== null && !label) {
    // 有实体就不要再叠写法；两者同时给时以实体为准，写法只当备注
  }
  const kinds = db.prepare('SELECT kind, direction FROM relation_kinds WHERE kind=?').get(kind) as
    | { kind?: unknown; direction?: unknown }
    | undefined;
  if (!kinds) return skip(`unknown_kind:${kind}`);
  if (!['asserted', 'derived', 'manual'].includes(source)) return skip(`bad_source:${source}`);
  const srcRow = db.prepare("SELECT id, status FROM entities WHERE id=?").get(src) as
    | { id?: unknown; status?: unknown }
    | undefined;
  if (!srcRow || String(srcRow.status) !== 'active') return skip('src_not_active');
  if (dst !== null) {
    const dstRow = db.prepare("SELECT id, status FROM entities WHERE id=?").get(dst) as
      | { id?: unknown; status?: unknown }
      | undefined;
    if (!dstRow || String(dstRow.status) !== 'active') return skip('dst_not_active');
  }
  // 角色与角色之间的关系归 sbi：除饰演桥外，端点落在角色名集合里就拒绝写。
  if (kind !== 'plays' && !input.allowRoleEndpoint) {
    const roles = roleNormSet(db);
    if (isRoleOnlyEntity(db, src, roles)) return skip('src_role_endpoint');
    if (dst !== null && isRoleOnlyEntity(db, dst, roles)) return skip('dst_role_endpoint');
  }
  // asserted 边：evidence 里找不到支撑该 kind 的原句 → 落 pending（whois 显示「待核」），不硬算 active。
  const status = source === 'asserted' && !evidenceSupportsKind(db, kind, evidence) ? 'pending' : 'active';

  const live = db.prepare(
    `SELECT * FROM person_relations
     WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=? AND coalesce(dst_label,'')=?
       AND kind=? AND scope=? AND valid_to='' AND status IN ('active','pending')`,
  ).get(src, dst ?? -1, label, kind, scope) as
    | { id?: unknown; source?: unknown; confidence?: unknown; evidence?: unknown; valid_from?: unknown; status?: unknown }
    | undefined;
  const evidenceJson = JSON.stringify(evidence);
  if (live) {
    const same = String(live.source) === source
      && Number(live.confidence) === Number(confidence)
      && String(live.evidence ?? '[]') === evidenceJson
      && String(live.valid_from ?? '') === validFrom
      && String(live.status ?? '') === status;
    if (same) return { id: Number(live.id), inserted: 0, superseded: 0, skipped: '', status };
    db.prepare("UPDATE person_relations SET valid_to=?, status='superseded', updated_at=? WHERE id=?").run(
      validFrom || nowIso(input.now ?? Date.now()), nowIso(input.now ?? Date.now()), Number(live.id),
    );
  }
  const stamp = nowIso(input.now ?? Date.now());
  const r = db.prepare(
    `INSERT INTO person_relations(src_entity_id, dst_entity_id, dst_label, kind, direction, scope, source,
       confidence, evidence, valid_from, valid_to, status, created_at, updated_at)
     VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)`,
  ).run(
    src, dst, dst === null ? label : (label || null), kind, String(kinds.direction ?? 'directed'),
    scope, source, confidence, evidenceJson, validFrom, status, stamp, stamp,
  );
  return { id: Number(r.lastInsertRowid), inserted: Number(r.changes) || 0, superseded: live ? 1 : 0, skipped: '', status };
}

/* ---------- 读边（whois） ---------- */

function displayOf(db: DatabaseSync, entityId: number | null): string {
  if (!entityId) return '';
  try {
    const row = db.prepare('SELECT display FROM entities WHERE id=?').get(Number(entityId)) as
      | { display?: unknown }
      | undefined;
    return String(row?.display ?? '');
  } catch {
    return '';
  }
}

function parseEvidence(raw: unknown): string[] {
  try {
    const v = JSON.parse(String(raw ?? '[]'));
    return Array.isArray(v) ? v.map(String) : [];
  } catch {
    return [];
  }
}

/** 与某实体相关的活边（src 或 dst，按 §7.5 权重 × 置信降序）。whois 只读表，不实时算。 */
export function liveRelationsOf(db: DatabaseSync, entityId: number, { limit = 20 }: { limit?: number } = {}): RelationEdge[] {
  if (!hasRelationTables(db) || !entityId) return [];
  const rows = db.prepare(
    `SELECT r.*, coalesce(k.label, r.kind) AS kind_label
     FROM person_relations r LEFT JOIN relation_kinds k ON k.kind = r.kind
     WHERE (r.src_entity_id=? OR r.dst_entity_id=?) AND r.valid_to='' AND r.status IN ('active','pending')
     ORDER BY r.updated_at DESC`,
  ).all(entityId, entityId) as Array<Record<string, unknown>>;
  const edges = rows.map((r) => ({
    id: Number(r.id),
    srcEntityId: Number(r.src_entity_id),
    srcDisplay: displayOf(db, Number(r.src_entity_id)),
    dstEntityId: r.dst_entity_id === null ? null : Number(r.dst_entity_id),
    dstDisplay: displayOf(db, r.dst_entity_id === null ? null : Number(r.dst_entity_id)),
    dstLabel: String(r.dst_label ?? ''),
    kind: String(r.kind),
    kindLabel: String(r.kind_label ?? r.kind),
    direction: String(r.direction),
    scope: String(r.scope),
    source: String(r.source),
    confidence: Number(r.confidence),
    evidence: parseEvidence(r.evidence),
    validFrom: String(r.valid_from ?? ''),
    status: String(r.status),
  }));
  // valid_from 可能是空串（derived 边）：Date.parse('') 是 NaN，会把整个排序弄成不确定顺序。
  const rank = (e: RelationEdge) => {
    const at = Date.parse(e.validFrom || '');
    return (KIND_WEIGHT[e.kind] || 0) * 1000 + e.confidence * 100 + (Number.isFinite(at) ? at / 1e12 : 0);
  };
  return edges.sort((a, b) => rank(b) - rank(a)).slice(0, Math.max(0, limit));
}

/** whois 关系段一屏上限（§7.5 老口径「与鱼鱼 2 条 + 与其他人 3 条」合成一档）。 */
export const WHOIS_RELATION_LIMIT = 5;

/**
 * whois 关系段读的边：活边（active + pending）去掉 attitude。
 * 态度在 whois 里单独成段，再在关系清单里来一行「与 鱼鱼：对鱼鱼的态度」就是同一件事写两遍。
 */
export function whoisRelationsOf(
  db: DatabaseSync,
  entityId: number,
  { limit = 200 }: { limit?: number } = {},
): RelationEdge[] {
  return liveRelationsOf(db, entityId, { limit })
    .filter((e) => !WHOIS_RELATION_EXCLUDED_KINDS.includes(e.kind));
}

/** 边在「某人」视角下的另一端是谁：src 是本人取 dst，否则取 src。 */
export function relationPeerOf(edge: RelationEdge, viewerEntityId: number): string {
  const me = Number(viewerEntityId);
  if (edge.srcEntityId === me) {
    return edge.dstEntityId !== null ? (edge.dstDisplay || String(edge.dstEntityId)) : (edge.dstLabel || '?');
  }
  return edge.srcDisplay || String(edge.srcEntityId);
}

/**
 * whois 里的一行：前缀是「与 <对方 display>：」，不再一律写「与鱼鱼」。
 * 箭头按本人视角：→ 本人指向对方，← 对方指向本人，↔ 无向；场合与 asserted/derived 标记照旧。
 */
export function formatRelationForViewer(edge: RelationEdge, viewerEntityId: number): string {
  const rawPeer = relationPeerOf(edge, viewerEntityId);
  const me = Number(viewerEntityId);
  // gm-of 的对方是团：有中文团名优先用团名，并标「团」，别让团名读起来像个人。
  const peer = edge.kind === 'gm-of' && edge.srcEntityId === me
    ? `团《${edge.dstLabel || rawPeer}》`
    : rawPeer;
  const arrow = edge.direction === 'undirected' ? '↔' : (edge.srcEntityId === me ? '→' : '←');
  const mark = edge.source === 'asserted'
    ? `[asserted]（${edge.evidence[0] || '缺证据'}）`
    : edge.source === 'derived' ? '[derived]' : `[${edge.source}]`;
  const at = edge.scope && edge.scope !== 'global' ? ` @ ${edge.scope}` : '';
  const review = edge.status === 'pending' ? '（待核）' : '';
  return `与 ${peer}：${edge.kindLabel}${arrow}${at} ${mark}${review}`;
}

/** 关系段截断：显示前 limit 行，其余折成「还有 N 条」（渲染与测试共用一处口径）。 */
export function sliceRelationLines(
  lines: string[],
  limit = WHOIS_RELATION_LIMIT,
): { shown: string[]; remaining: number } {
  const shown = lines.slice(0, Math.max(0, limit));
  return { shown, remaining: Math.max(0, lines.length - shown.length) };
}

/** 一条边给人看的写法：Anri —GM 带的团→ 鱼鱼 @ c:sky-post [asserted]（m_xxx）。 */
export function formatRelationEdge(edge: RelationEdge): string {
  const arrow = edge.direction === 'undirected' ? '↔' : '→';
  const dst = edge.dstEntityId !== null ? edge.dstDisplay : edge.dstLabel;
  const mark = edge.source === 'asserted'
    ? `[asserted]（${edge.evidence[0] || '缺证据'}）`
    : edge.source === 'derived' ? '[derived]' : `[${edge.source}]`;
  const at = edge.scope && edge.scope !== 'global' ? ` @ ${edge.scope}` : '';
  const review = edge.status === 'pending' ? '（待核）' : '';
  return `${edge.srcDisplay || edge.srcEntityId} —${edge.kindLabel}${arrow} ${dst}${at} ${mark}${review}`;
}

/* ---------- 夜间待审扫描（只报不写） ---------- */

export interface RelationSuspect {
  kind: 'role_endpoint' | 'role_person_entity';
  detail: string;
}

export interface RelationSuspectScan {
  total: number;
  counts: Record<RelationSuspect['kind'], number>;
  items: RelationSuspect[];
  scanned: number;
}

/**
 * §9.7 关系维护：只报不写。
 *   1) person_relations 活边端点落在角色名集合里（kind='plays' 除外）→ 列待审；
 *   2) entities 里 etype='person' 但 norm 只在角色名集合、且没有硬键 → 列待审。
 * 不自动删：角色实体可能哪天被人工确认为人（如角色兼真人同名），删了没法回头。
 */
export function scanRelationSuspects(
  db: DatabaseSync,
  { limit = 20 }: { limit?: number } = {},
): RelationSuspectScan {
  const out: RelationSuspectScan = { total: 0, counts: { role_endpoint: 0, role_person_entity: 0 }, items: [], scanned: 0 };
  if (!hasRelationTables(db)) return out;
  const roles = roleNormSet(db);
  if (!roles.size) return out;
  const edges = db.prepare(
    `SELECT r.id, r.kind, r.src_entity_id, r.dst_entity_id FROM person_relations r
     WHERE r.valid_to='' AND r.status='active' AND r.kind <> 'plays'`,
  ).all() as Array<{ id?: unknown; kind?: unknown; src_entity_id?: unknown; dst_entity_id?: unknown }>;
  out.scanned = edges.length;
  for (const e of edges) {
    const srcRole = isRoleOnlyEntity(db, Number(e.src_entity_id), roles);
    const dstRole = e.dst_entity_id === null ? false : isRoleOnlyEntity(db, Number(e.dst_entity_id), roles);
    if (!srcRole && !dstRole) continue;
    out.total += 1;
    out.counts.role_endpoint += 1;
    if (out.items.length < limit) {
      out.items.push({
        kind: 'role_endpoint',
        detail: `rel#${e.id} ${e.kind} src=${e.src_entity_id}${srcRole ? '(角色)' : ''} dst=${e.dst_entity_id ?? '(label)'}${dstRole ? '(角色)' : ''}`,
      });
    }
  }
  const persons = db.prepare("SELECT id, norm FROM entities WHERE etype='person' AND status='active'").all() as
    Array<{ id?: unknown; norm?: unknown }>;
  for (const p of persons) {
    if (!roles.has(String(p.norm ?? ''))) continue;
    if (!isRoleOnlyEntity(db, Number(p.id), roles)) continue;
    out.total += 1;
    out.counts.role_person_entity += 1;
    if (out.items.length < limit) {
      out.items.push({ kind: 'role_person_entity', detail: `entity#${p.id} ${p.norm} etype=person 但只在角色名集合里` });
    }
  }
  return out;
}
