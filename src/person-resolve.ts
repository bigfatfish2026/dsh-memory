/**
 * 人物解析（S4）：resolve(name, scope) 的唯一入口。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §4.4（解析优先级）/ §4.5（证据分级）/ §8 S4。
 *
 * 三张表（person_identifiers / person_names / person_plays）整表读进内存，版本没变就复用，
 * 做法照 entity-graph 的 surface 缓存：版本 = schema 版本 + surface epoch + 三表行数与 max(id)。
 * 外部脚本（合并、回填）改了表，行数或版本键就变，下一次 resolve 自动重读，不靠人工重启。
 *
 * 规矩（稿里写死的两条）：
 *   - 不跨 scope 自动合并同名：scope 内命中优先，global 只在没有更具体的命中时用；
 *   - 硬键优先于软名：openid 命中了就不再拿名字猜。
 *
 * 本模块只读三表 + entities 的 display/status；写名字行走 recordName（调用方决定要不要补）。
 * 不做的事：不新建实体（那是 entity-worker 的 upsertEntity），不改 norm 归一化链。
 */
import type { DatabaseSync } from 'node:sqlite';
import { normalizeEntity } from './shared/entity-normalize.js';

/** 解析路径：命中硬键 / 命中软名 / 由饰演角色反查演员 / 歧义 / 没命中。 */
export type ResolvePath = 'hit_identifier' | 'hit_name' | 'hit_role' | 'ambiguous' | 'none';

/** 近似候选的命中依据（只做字面比对，不上向量，稿 §6 whois 口径）。 */
export type NearBasis = 'prefix' | 'contains' | 'edit';

/** 解析时可带的提示；没有就按 scope 判。 */
export interface ResolveHints {
  /** 群内成员 openid（qq:group 的 key）。 */
  openid?: string;
  /** 群 openid（qq:group 的 scope）。 */
  groupOpenid?: string;
  /** 私聊 openid（qq:c2c 的 key）。 */
  c2cOpenid?: string;
  /** 跑团玩家名（sbi:player 的 key）。 */
  playerName?: string;
  /** 跑团 camp_id；用于同名多行时按团打分。 */
  campId?: string;
}

/** person_names 的一行（内存缓存用）。 */
interface NameRow {
  id: number;
  entityId: number | null;
  entityDisplay: string;
  scope: string;
  norm: string;
  display: string;
  kind: string;
  evidence: string;
  confidence: number;
}

/** person_identifiers 的一行（内存缓存用）。 */
interface IdentifierRow {
  entityId: number;
  namespace: string;
  scope: string;
  key: string;
  source: string;
  confidence: number;
}

/** person_plays 的一行（内存缓存用）。 */
interface PlayRow {
  entityId: number;
  campId: string;
  roleNorm: string;
  roleDisp: string;
  source: string;
  confidence: number;
}

/** 三表的内存副本；version 变了整份重读。 */
export interface PersonIndex {
  version: string;
  namesByScope: Map<string, NameRow[]>;
  namesByNorm: Map<string, NameRow[]>;
  namesByEntity: Map<number, NameRow[]>;
  identifiers: Map<string, IdentifierRow>;
  identifiersByKey: Map<string, IdentifierRow[]>;
  playsByEntity: Map<number, PlayRow[]>;
  /** 角色名 → 饰演边（反向查演员用；角色名不进 person_names，见稿 §11）。 */
  playsByRole: Map<string, PlayRow[]>;
  /** entity_surface 的写法池（未命中时给近似 top3 用；只留指向活实体的行）。 */
  surfaces: Array<{ surface: string; norm: string; entityId: number; scope: string }>;
}

/** 一个候选（歧义时列给工具看）。 */
export interface ResolveCandidate {
  entityId: number | null;
  display: string;
  scope: string;
  kind: string;
  confidence: number;
  /** 这个候选在 memory_entity 里挂了多少条（-1 = 没查）。 */
  memCount: number;
  /** 未命中时的近似候选：按哪种字面比对进来的（prefix / contains / edit）。 */
  near?: NearBasis;
}

/** resolve 的产物。 */
export interface ResolveResult {
  name: string;
  norm: string;
  scope: string;
  entityId: number | null;
  path: ResolvePath;
  confidence: number;
  candidates: ResolveCandidate[];
  /**
   * 只是可查询候选、还没到「可持久化身份」：跨 scope 唯一命中时置 true（置信 0.5）。
   * 调用方可以拿它当候选展示，但别把名字写成这个场合的已确认 alias（审计 P0-6）。
   */
  needsConfirm: boolean;
  /** 说明「为什么是这个结果」：命中哪条硬键 / 哪一行名字 / 为什么判歧义。 */
  reason: string;
}

/** 一个人物的完整档案（memory_entity 工具用）。 */
export interface PersonProfile {
  entityId: number;
  norm: string;
  display: string;
  etype: string;
  status: string;
  names: Array<{ scope: string; display: string; norm: string; kind: string; confidence: number; evidence: string }>;
  identifiers: Array<{ namespace: string; scope: string; key: string; source: string; confidence: number }>;
  plays: Array<{ campId: string; role: string; roleNorm: string; source: string; confidence: number }>;
  memCount: number;
}

/** 人物索引版本：任一键变了就重读三表。 */
export function personIndexVersion(db: DatabaseSync): string | null {
  try {
    const row = db.prepare(
      `SELECT
         (SELECT value FROM meta WHERE key='person_schema_version') AS schema_version,
         (SELECT value FROM meta WHERE key='entity_surface_epoch') AS epoch,
         (SELECT count(*) FROM person_identifiers) AS ni,
         (SELECT coalesce(max(id), 0) FROM person_identifiers) AS mi,
         (SELECT count(*) FROM person_names) AS nn,
         (SELECT coalesce(max(id), 0) FROM person_names) AS mn,
         (SELECT count(*) FROM person_plays) AS np,
         (SELECT coalesce(max(id), 0) FROM person_plays) AS mp`,
    ).get() as Record<string, unknown> | undefined;
    if (!row) return null;
    return [
      String(row.schema_version ?? ''),
      String(row.epoch ?? ''),
      Number(row.ni), Number(row.mi), Number(row.nn), Number(row.mn), Number(row.np), Number(row.mp),
    ].join('|');
  } catch {
    // 三表没建（老库还没跑 apply-person-schema.mjs）：调用方按「没有人物索引」处理
    return null;
  }
}

/** scope 归一：空 / 非字符串一律当 global（工具无会话时的默认）。 */
export function normalizeScope(scope: unknown): string {
  const s = String(scope ?? '').trim();
  return s || 'global';
}

/** 32 位 openid 也认末 8 位（稿 §6 whois 的 query 口径）。 */
function openidCandidates(query: string): string[] {
  const q = query.trim().toUpperCase();
  if (!/^[0-9A-F]{8,32}$/.test(q)) return [];
  const out = [q];
  if (q.length > 8) out.push(q.slice(-8));
  return out;
}

/** entity_id 去重，保持出现顺序。 */
function uniqueIds(rows: Array<{ entityId: number | null }>): number[] {
  const out: number[] = [];
  const seen = new Set<number>();
  for (const r of rows) {
    if (r.entityId === null) continue;
    if (seen.has(r.entityId)) continue;
    seen.add(r.entityId);
    out.push(r.entityId);
  }
  return out;
}

/**
 * 人物索引与解析器。每库一个实例（personResolverOf 的 WeakMap），跟 entityGraphOf 同一生命周期。
 */
export class PersonResolver {
  #db: DatabaseSync;

  #index: PersonIndex | null = null;

  /** 版本探测语句只 prepare 一次（Pi 上每次 resolve 都编译一遍要 0.1ms 量级）。 */
  #versionStmt: ReturnType<DatabaseSync['prepare']> | null = null;

  constructor(db: DatabaseSync) {
    this.#db = db;
  }

  get db(): DatabaseSync {
    return this.#db;
  }

  /** 读三表进缓存；版本没变直接复用。 @returns null = 三表不在 */
  loadIndex({ force = false }: { force?: boolean } = {}): PersonIndex | null {
    const version = this.#version();
    if (version === null) {
      this.#index = null;
      return null;
    }
    const cached = this.#index;
    if (!force && cached && cached.version === version) return cached;
    const db = this.#db;
    const index: PersonIndex = {
      version,
      namesByScope: new Map(),
      namesByNorm: new Map(),
      namesByEntity: new Map(),
      identifiers: new Map(),
      identifiersByKey: new Map(),
      playsByEntity: new Map(),
      playsByRole: new Map(),
      surfaces: [],
    };
    // 合并链：名字/硬键/饰演落在 merged 实体上时沿链找活终点（审计 P0-8）。
    // 老库没有 entity_merge 就当作「墓碑一律待审」，不硬猜。
    const mergeTo = new Map<number, number>();
    try {
      for (const r of db.prepare("SELECT src_entity, dst_entity FROM entity_merge WHERE undone_at=''").all() as Array<Record<string, unknown>>) {
        mergeTo.set(Number(r.src_entity), Number(r.dst_entity));
      }
    } catch { /* 老库没有合并账本 */ }
    const statusStmt: ReturnType<DatabaseSync['prepare']> | null = (() => {
      try { return db.prepare('SELECT status FROM entities WHERE id=?'); } catch { return null; }
    })();
    /** 实体 id + 已知状态 → 活终点；墓碑沿受验证合并链，链断/悬空返回 null（按待审处理）。 */
    const liveOf = (entityId: number, status: string | null): number | null => {
      let cur = entityId;
      let st = status;
      for (let hops = 0; hops < 16; hops += 1) {
        if (st === 'active') return cur;
        if (st !== 'merged' || !statusStmt) return null;
        const next = mergeTo.get(cur);
        if (!next || next === cur) return null;
        cur = next;
        const row = statusStmt.get(cur) as { status?: unknown } | undefined;
        st = row ? String(row.status ?? '') : null;
        if (!st) return null;
      }
      return null;
    };
    // 只收活实体；pending 名（entity_id 为空）照收，悬空非 NULL 也收但 entityId 置空按待审算。
    const nameRows = db.prepare(
      `SELECT pn.id, pn.entity_id, pn.scope, pn.norm, pn.display, pn.kind, pn.evidence, pn.confidence,
              e.display AS entity_display, e.status AS entity_status
         FROM person_names pn
         LEFT JOIN entities e ON e.id = pn.entity_id`,
    ).all() as Array<Record<string, unknown>>;
    for (const r of nameRows) {
      const rawId = r.entity_id === null || r.entity_id === undefined ? null : Number(r.entity_id);
      const rawStatus = r.entity_status === null || r.entity_status === undefined ? null : String(r.entity_status);
      if (rawStatus === 'archived') continue;
      let entityId: number | null = null;
      if (rawId !== null && rawStatus !== null) {
        // 悬空非 NULL（实体行不在）entityId 保持 null：既不当命中，也不当 pending NULL 复用旧缓存键
        entityId = liveOf(rawId, rawStatus);
        if (entityId === null) continue;
      }
      const row: NameRow = {
        id: Number(r.id),
        entityId,
        entityDisplay: String(r.entity_display ?? ''),
        scope: String(r.scope ?? ''),
        norm: String(r.norm ?? ''),
        display: String(r.display ?? ''),
        kind: String(r.kind ?? ''),
        evidence: String(r.evidence ?? ''),
        confidence: Number(r.confidence ?? 0),
      };
      push(index.namesByScope, `${row.scope}|${row.norm}`, row);
      push(index.namesByNorm, row.norm, row);
      if (row.entityId !== null) push(index.namesByEntity, row.entityId, row);
    }
    const identRows = db.prepare(
      `SELECT pi.entity_id, pi.namespace, pi.scope, pi.key, pi.source, pi.confidence, e.status AS entity_status
         FROM person_identifiers pi
         LEFT JOIN entities e ON e.id = pi.entity_id`,
    ).all() as Array<Record<string, unknown>>;
    for (const r of identRows) {
      const status = r.entity_status === null || r.entity_status === undefined ? null : String(r.entity_status);
      if (status === null) continue; // 悬空非 NULL 的硬键不当命中
      const entityId = liveOf(Number(r.entity_id), status);
      if (entityId === null) continue;
      const row: IdentifierRow = {
        entityId,
        namespace: String(r.namespace ?? ''),
        scope: String(r.scope ?? ''),
        key: String(r.key ?? ''),
        source: String(r.source ?? ''),
        confidence: Number(r.confidence ?? 0),
      };
      index.identifiers.set(`${row.namespace}|${row.scope}|${row.key}`, row);
      push(index.identifiersByKey, String(row.key).toUpperCase(), row);
    }
    const playRows = db.prepare(
      `SELECT p.entity_id, p.camp_id, p.role_norm, p.role_disp, p.source, p.confidence, e.status AS entity_status
         FROM person_plays p LEFT JOIN entities e ON e.id = p.entity_id ORDER BY p.id`,
    ).all() as Array<Record<string, unknown>>;
    for (const r of playRows) {
      const status = r.entity_status === null || r.entity_status === undefined ? null : String(r.entity_status);
      if (status === null) continue; // 饰演指向不存在实体：跳过
      const entityId = liveOf(Number(r.entity_id), status);
      if (entityId === null) continue; // 墓碑链断：不把墓碑 id 当演员返回
      const play: PlayRow = {
        entityId,
        campId: String(r.camp_id ?? ''),
        roleNorm: String(r.role_norm ?? ''),
        roleDisp: String(r.role_disp ?? ''),
        source: String(r.source ?? ''),
        confidence: Number(r.confidence ?? 0),
      };
      push(index.playsByEntity, play.entityId, play);
      if (play.roleNorm) push(index.playsByRole, play.roleNorm, play);
    }
    // 写法池：未命中时给近似 top3（沿 person_names.display 与 entity_surface.surface 两路）。
    // 只留指向活实体的行；老库没有这张表就空着，不影响解析。
    try {
      const surfaceRows = db.prepare(
        `SELECT s.surface, s.norm, s.entity_id, e.status AS entity_status
           FROM entity_surface s LEFT JOIN entities e ON e.id = s.entity_id
          WHERE s.entity_id <> 0`,
      ).all() as Array<Record<string, unknown>>;
      for (const r of surfaceRows) {
        if (String(r.entity_status ?? 'active') !== 'active') continue;
        index.surfaces.push({
          surface: String(r.surface ?? ''),
          norm: String(r.norm ?? ''),
          entityId: Number(r.entity_id),
          scope: 'global',
        });
      }
    } catch {
      /* 没有 entity_surface 就只靠 person_names */
    }
    this.#index = index;
    return index;
  }

  /** 版本串（复用 prepared statement；语句编译失败按「没有人物索引」处理）。 */
  #version(): string | null {
    const sql = `SELECT
         (SELECT value FROM meta WHERE key='person_schema_version') AS schema_version,
         (SELECT value FROM meta WHERE key='entity_surface_epoch') AS epoch,
         (SELECT count(*) FROM person_identifiers) AS ni,
         (SELECT coalesce(max(id), 0) FROM person_identifiers) AS mi,
         (SELECT count(*) FROM person_names) AS nn,
         (SELECT coalesce(max(id), 0) FROM person_names) AS mn,
         (SELECT count(*) FROM person_plays) AS np,
         (SELECT coalesce(max(id), 0) FROM person_plays) AS mp`;
    try {
      if (!this.#versionStmt) this.#versionStmt = this.#db.prepare(sql);
      const row = this.#versionStmt.get() as Record<string, unknown> | undefined;
      if (!row) return null;
      return [
        String(row.schema_version ?? ''),
        String(row.epoch ?? ''),
        Number(row.ni), Number(row.mi), Number(row.nn), Number(row.mn), Number(row.np), Number(row.mp),
      ].join('|');
    } catch {
      this.#versionStmt = null;
      return null;
    }
  }

  /** 硬键命中：群 openid → 私聊 openid → 跑团玩家名。 */
  #hardKeyHit(index: PersonIndex, hints: ResolveHints, scope: string): { row: IdentifierRow; how: string } | null {
    const openid = String(hints.openid ?? '').trim().toUpperCase();
    const group = String(hints.groupOpenid ?? '').trim().toUpperCase();
    if (openid && group) {
      const row = index.identifiers.get(`qq:group|${group}|${openid}`);
      if (row) return { row, how: `qq:group/${group}/${openid}` };
    }
    const c2c = String(hints.c2cOpenid ?? (group ? '' : openid)).trim().toUpperCase();
    if (c2c) {
      const row = index.identifiers.get(`qq:c2c||${c2c}`);
      if (row) return { row, how: `qq:c2c/${c2c}` };
    }
    const player = String(hints.playerName ?? '').trim();
    if (player) {
      const row = index.identifiers.get(`sbi:player||${player}`)
        || index.identifiers.get(`sbi:speaker|${scope}|${player}`);
      if (row) return { row, how: `${row.namespace}/${row.scope}/${row.key}` };
    }
    return null;
  }

  /** 名字行打分：同 scope +0.3、同团 +0.2、global 在无场合时 +0.15。 */
  #nameScore(row: NameRow, scope: string, hints: ResolveHints): number {
    let score = Number.isFinite(row.confidence) ? row.confidence : 0.5;
    if (row.scope === scope) score += 0.3;
    const camp = String(hints.campId ?? '').trim();
    const scopeCamp = scope.startsWith('c:') ? scope.slice(2) : '';
    const rowCamp = row.scope.startsWith('c:') ? row.scope.slice(2) : '';
    if (camp && rowCamp === camp) score += 0.2;
    else if (!camp && scopeCamp && rowCamp === scopeCamp) score += 0.1;
    if (scope === 'unknown' && row.scope === 'global') score += 0.15;
    return score;
  }

  /** 候选组装（memCount 留 -1，工具按需查）。 */
  #candidate(entityId: number | null, display: string, scope: string, kind: string, confidence: number): ResolveCandidate {
    return { entityId, display, scope, kind, confidence, memCount: -1 };
  }

  /**
   * 未命中的近似 top3。候选池 = person_names.display + entity_surface.surface，
   * 判据只有三种字面关系：同前缀 / 包含 / 编辑距离（阈值 = 较长串长度/3，至少 1）。
   * 同一实体只留最高分那条；返回空数组就是确实没有相近写法。
   */
  #nearCandidates(index: PersonIndex, norm: string, scope: string, k = 3): ResolveCandidate[] {
    const pool = new Map<number, ResolveCandidate & { score: number }>();
    const consider = (entityId: number, display: string, at: string, kind: string, confidence: number): void => {
      const hit = nearBasisOf(norm, display);
      if (!hit) return;
      const prev = pool.get(entityId);
      if (prev && prev.score >= hit.score) return;
      pool.set(entityId, {
        ...this.#candidate(entityId, display, at, kind, confidence),
        near: hit.basis,
        score: hit.score,
      });
    };
    for (const list of index.namesByNorm.values()) {
      for (const row of list) {
        if (row.entityId === null) continue;
        consider(row.entityId, row.display, row.scope || scope, row.kind, row.confidence);
      }
    }
    for (const s of index.surfaces) {
      if (!s.surface) continue;
      consider(s.entityId, s.surface, s.scope, 'surface', 0.5);
    }
    return [...pool.entries()]
      .sort((a, b) => b[1].score - a[1].score || a[0] - b[0])
      .slice(0, Math.max(0, k))
      .map(([, c]) => ({ entityId: c.entityId, display: c.display, scope: c.scope, kind: c.kind, confidence: c.confidence, memCount: -1, near: c.near }));
  }

  /**
   * 解析一个写法。优先级照稿 §4.4：
   * 硬键 → scope 内唯一 → global 唯一 → 全局同一实体 → 同名多实体打分（差 0.2 才采信）。
   */
  resolve(name: unknown, scope?: unknown, hints: ResolveHints = {}): ResolveResult {
    const raw = String(name ?? '').trim();
    const norm = normalizeEntity(raw).norm;
    const sc = normalizeScope(scope);
    const base: ResolveResult = {
      name: raw, norm, scope: sc, entityId: null, path: 'none', confidence: 0, candidates: [], needsConfirm: false, reason: '',
    };
    if (!norm) return { ...base, reason: 'empty' };
    const index = this.loadIndex();
    if (!index) return { ...base, reason: 'no_person_tables' };
    return this.#resolveWith(index, raw, norm, sc, hints);
  }

  /** 取一份索引快照给批量调用方（夜间重算待审名字）；null = 三表不在。 */
  indexSnapshot(): PersonIndex | null {
    return this.loadIndex();
  }

  /** 用给定快照解析一条：不查版本、不重载整表，批量重算用。 */
  resolveWithIndex(index: PersonIndex, name: unknown, scope?: unknown, hints: ResolveHints = {}): ResolveResult {
    const raw = String(name ?? '').trim();
    const norm = normalizeEntity(raw).norm;
    const sc = normalizeScope(scope);
    const base: ResolveResult = {
      name: raw, norm, scope: sc, entityId: null, path: 'none', confidence: 0, candidates: [], needsConfirm: false, reason: '',
    };
    if (!norm) return { ...base, reason: 'empty' };
    return this.#resolveWith(index, raw, norm, sc, hints);
  }

  /**
   * 给定索引快照解析。夜间待审名字要逐条重算，不能每条都查版本重载整表，
   * 所以主体逻辑放在这里，公开入口只负责取快照。
   */
  #resolveWith(index: PersonIndex, raw: string, norm: string, sc: string, hints: ResolveHints): ResolveResult {
    const base: ResolveResult = {
      name: raw, norm, scope: sc, entityId: null, path: 'none', confidence: 0, candidates: [], needsConfirm: false, reason: '',
    };

    const hard = this.#hardKeyHit(index, hints, sc);
    if (hard) {
      return {
        ...base,
        entityId: hard.row.entityId,
        path: 'hit_identifier',
        confidence: hard.row.confidence,
        candidates: [this.#candidate(hard.row.entityId, this.#displayOf(hard.row.entityId), hard.row.scope, hard.row.namespace, hard.row.confidence)],
        reason: `hit identifier ${hard.how}`,
      };
    }

    // scope 内命中（scope 精确）
    const inScope = index.namesByScope.get(`${sc}|${norm}`) || index.namesByScope.get(`${sc.toLowerCase()}|${norm}`) || [];
    const inScopeIds = uniqueIds(inScope);
    if (inScopeIds.length === 1) {
      const row = inScope.find((r) => r.entityId === inScopeIds[0])!;
      return {
        ...base,
        entityId: inScopeIds[0],
        path: 'hit_name',
        confidence: row.confidence,
        candidates: [this.#candidate(inScopeIds[0], row.entityDisplay || row.display, row.scope, row.kind, row.confidence)],
        reason: `hit name in scope ${sc}`,
      };
    }

    // global 唯一
    const global = index.namesByScope.get(`global|${norm}`) || [];
    const globalIds = uniqueIds(global);
    if (!inScopeIds.length && globalIds.length === 1) {
      const row = global.find((r) => r.entityId === globalIds[0])!;
      // 别的场合还叫这个名字的其他人一并列出：判给 global 是「当前场合按它算」，
      // 不是「只有它叫这个名字」，别让调用方以为没有歧义（稿 §6 的「鱼鱼」两候选）。
      const others = uniqueIds(index.namesByNorm.get(norm) || []).filter((id) => id !== globalIds[0]);
      const candidates = [
        this.#candidate(globalIds[0], row.entityDisplay || row.display, row.scope, row.kind, row.confidence),
        ...others.map((id) => {
          const r = (index.namesByNorm.get(norm) || []).find((x) => x.entityId === id)!;
          return this.#candidate(id, r.entityDisplay || r.display, r.scope, r.kind, r.confidence);
        }),
      ];
      return {
        ...base,
        entityId: globalIds[0],
        path: 'hit_name',
        confidence: row.confidence,
        candidates,
        reason: `hit global name${others.length ? `（另 ${others.length} 个候选在别的场合）` : ''}`,
      };
    }

    // 待审行（entity_id IS NULL）不是「同名」，不能挡住解析：夜间重算时待审行还在表里，
    // 若把它算进 rows，会永远落在 ambiguous 分支、每晚都解不出来。
    const rows = (index.namesByNorm.get(norm) || []).filter((r) => r.entityId !== null);
    if (!rows.length) {
      // 角色名不当别名（稿 §11），但「输入角色名反出演员」要通（稿 §6 反向）。
      // 只在人名一个都没命中时才走这步，不抢人名的优先级。
      const byRole = this.#roleHit(index, norm, sc, hints);
      if (byRole) return byRole;
      // 一个都没中：给近似 top3（稿 §6 whois 口径）。只做字面比对，不上向量。
      return {
        ...base,
        candidates: this.#nearCandidates(index, norm, sc),
        reason: `no name row for norm=${norm}`,
      };
    }
    const ids = uniqueIds(rows);
    if (ids.length === 1) {
      const row = rows.find((r) => r.entityId === ids[0])!;
      // 跨 scope 只命中同一个人：置信压到 0.5，标 needs_confirm 口径（稿 §4.4-5）。
      // 这是「可查询候选」不是「可持久化身份」：别把它写成目标场合的 alias（审计 P0-6）。
      return {
        ...base,
        entityId: ids[0],
        path: 'hit_name',
        confidence: Math.min(0.5, row.confidence),
        needsConfirm: true,
        candidates: [this.#candidate(ids[0], row.entityDisplay || row.display, row.scope, row.kind, row.confidence)],
        reason: 'hit name across scopes (needs_confirm)',
      };
    }

    // 同名多实体：按场合打分，第一名领先 0.2 才采信，否则 ambiguous（稿 §4.4-6）
    const byEntity = new Map<number, { score: number; rows: NameRow[] }>();
    for (const row of rows) {
      if (row.entityId === null) continue;
      const slot = byEntity.get(row.entityId) || { score: 0, rows: [] };
      slot.score = Math.max(slot.score, this.#nameScore(row, sc, hints));
      slot.rows.push(row);
      byEntity.set(row.entityId, slot);
    }
    const ranked = [...byEntity.entries()].sort((a, b) => b[1].score - a[1].score || a[0] - b[0]);
    const candidates = ranked.map(([entityId, slot]) => {
      const best = slot.rows.slice().sort((a, b) => this.#nameScore(b, sc, hints) - this.#nameScore(a, sc, hints))[0];
      return this.#candidate(entityId, best.entityDisplay || best.display, best.scope, best.kind, best.confidence);
    });
    const top = ranked[0];
    const second = ranked[1];
    if (top && (!second || top[1].score - second[1].score >= 0.2)) {
      return {
        ...base,
        entityId: top[0],
        path: 'hit_name',
        confidence: Math.min(0.9, top[1].score),
        candidates,
        reason: second ? `hit name by scope margin ${(top[1].score - second[1].score).toFixed(2)}` : 'single entity for norm',
      };
    }
    return {
      ...base,
      path: 'ambiguous',
      candidates,
      reason: second
        ? `ambiguous: ${candidates.map((c) => `${c.display}(${c.scope})`).join(' / ')}`
        : 'ambiguous',
    };
  }

  /**
   * 角色名 → 演员：按 person_plays.role_norm 反查。
   * 唯一演员 → hit_role（置信 0.8，speaker 级证据）；同团同名角色多个演员 → 按场合打分，
   * 差 0.2 才采信，否则 ambiguous。角色名只在这里用，不进 person_names。
   */
  #roleHit(index: PersonIndex, norm: string, scope: string, hints: ResolveHints): ResolveResult | null {
    const plays = index.playsByRole.get(norm) || [];
    if (!plays.length) return null;
    const base: ResolveResult = {
      name: '', norm, scope, entityId: null, path: 'none', confidence: 0, candidates: [], needsConfirm: false, reason: '',
    };
    const byEntity = new Map<number, { score: number; play: PlayRow }>();
    for (const p of plays) {
      let score = Number.isFinite(p.confidence) ? p.confidence : 0.8;
      if (p.campId && scope === `c:${p.campId}`) score += 0.3;
      if (hints.campId && hints.campId === p.campId) score += 0.2;
      const slot = byEntity.get(p.entityId);
      if (!slot || score > slot.score) byEntity.set(p.entityId, { score, play: p });
    }
    const ranked = [...byEntity.entries()].sort((a, b) => b[1].score - a[1].score || a[0] - b[0]);
    const candidates = ranked.map(([entityId, slot]) => this.#candidate(
      entityId, this.#displayOf(entityId), slot.play.campId ? `c:${slot.play.campId}` : '', 'role', slot.play.confidence,
    ));
    const top = ranked[0];
    const second = ranked[1];
    if (top && (!second || top[1].score - second[1].score >= 0.2)) {
      return {
        ...base,
        entityId: top[0],
        path: 'hit_role',
        confidence: top[1].play.confidence,
        candidates,
        reason: `hit role ${top[1].play.roleDisp}${top[1].play.campId ? `@c:${top[1].play.campId}` : ''}`,
      };
    }
    return { ...base, path: 'ambiguous', candidates, reason: `ambiguous role: ${candidates.length} 个演员` };
  }

  /** 实体本名（entities.display），取不到就给空串。 */
  #displayOf(entityId: number): string {
    try {
      const row = this.#db.prepare('SELECT display FROM entities WHERE id=?').get(Number(entityId)) as { display?: unknown } | undefined;
      return String(row?.display ?? '');
    } catch {
      return '';
    }
  }

  /** 按名字/标识符反查实体 id 集（召回那一路用；歧义时全部候选都带上）。 */
  entityIdsForQuery(query: unknown): number[] {
    const raw = String(query ?? '').trim();
    if (!raw) return [];
    const index = this.loadIndex();
    if (!index) return [];
    const out = new Set<number>();
    const norm = normalizeEntity(raw).norm;
    if (norm) {
      for (const row of index.namesByNorm.get(norm) || []) if (row.entityId !== null) out.add(row.entityId);
      const scoped = this.resolve(raw, 'global').entityId;
      if (scoped !== null) out.add(scoped);
    }
    for (const key of openidCandidates(raw)) {
      for (const row of index.identifiersByKey.get(key) || []) out.add(row.entityId);
    }
    return [...out];
  }

  /** 一批实体的相关记忆 id（memory_entity 反查）。 */
  memoryIdsOf(entityIds: number[]): string[] {
    const ids = [...new Set(entityIds.map(Number).filter((n) => Number.isFinite(n)))];
    if (!ids.length) return [];
    try {
      const rows = this.#db.prepare(
        `SELECT DISTINCT memory_id FROM memory_entity WHERE entity_id IN (${ids.map(() => '?').join(',')})`,
      ).all(...ids) as Array<{ memory_id?: unknown }>;
      return rows.map((r) => String(r.memory_id ?? '')).filter(Boolean);
    } catch {
      return [];
    }
  }

  /** 一个人物的完整档案；实体不存在返回 null。 */
  profile(entityId: number): PersonProfile | null {
    const index = this.loadIndex();
    if (!index) return null;
    let row: Record<string, unknown> | undefined;
    try {
      row = this.#db.prepare('SELECT id, norm, display, etype, status FROM entities WHERE id=?').get(Number(entityId)) as Record<string, unknown> | undefined;
    } catch {
      row = undefined;
    }
    if (!row) return null;
    const names = (index.namesByEntity.get(Number(entityId)) || [])
      .map((n) => ({ scope: n.scope, display: n.display, norm: n.norm, kind: n.kind, confidence: n.confidence, evidence: n.evidence }))
      .sort((a, b) => b.confidence - a.confidence);
    const identifiers = [...index.identifiers.values()]
      .filter((i) => i.entityId === Number(entityId))
      .map((i) => ({ namespace: i.namespace, scope: i.scope, key: i.key, source: i.source, confidence: i.confidence }));
    const plays = (index.playsByEntity.get(Number(entityId)) || [])
      .map((p) => ({ campId: p.campId, role: p.roleDisp, roleNorm: p.roleNorm, source: p.source, confidence: p.confidence }));
    let memCount = 0;
    try {
      memCount = Number((this.#db.prepare('SELECT count(*) AS n FROM memory_entity WHERE entity_id=?').get(Number(entityId)) as { n?: unknown } | undefined)?.n || 0);
    } catch {
      memCount = 0;
    }
    return {
      entityId: Number(row.id),
      norm: String(row.norm ?? ''),
      display: String(row.display ?? ''),
      etype: String(row.etype ?? ''),
      status: String(row.status ?? ''),
      names,
      identifiers,
      plays,
      memCount,
    };
  }

  /** 候选的挂载数（工具列候选时才查，不进 resolve 热路径）。 */
  memCounts(entityIds: Array<number | null>): Map<number, number> {
    const ids = [...new Set(entityIds.filter((n): n is number => typeof n === 'number' && Number.isFinite(n)))];
    const out = new Map<number, number>();
    if (!ids.length) return out;
    try {
      const rows = this.#db.prepare(
        `SELECT entity_id, count(*) AS n FROM memory_entity
          WHERE entity_id IN (${ids.map(() => '?').join(',')}) GROUP BY entity_id`,
      ).all(...ids) as Array<{ entity_id?: unknown; n?: unknown }>;
      for (const r of rows) out.set(Number(r.entity_id), Number(r.n ?? 0));
    } catch {
      /* 没 memory_entity 表就是 0 */
    }
    return out;
  }

  /**
   * 命中后补一行软名（幂等：同 (entity_id, scope, norm) 只留一行）。
   * 稿 §4.2 故意不给 person_names 加唯一约束，所以查重在这里做。
   * @returns 'inserted' | 'exists' | 'skipped'
   */
  recordName({ entityId, scope, display, kind, evidence = '', confidence = 0.5 }: {
    entityId: number | null;
    scope: string;
    display: string;
    kind: string;
    evidence?: string;
    confidence?: number;
  }): 'inserted' | 'exists' | 'skipped' {
    const norm = normalizeEntity(display).norm;
    if (!norm) return 'skipped';
    const sc = normalizeScope(scope);
    try {
      const dup = this.#db.prepare(
        'SELECT 1 AS ok FROM person_names WHERE entity_id IS ? AND scope = ? AND norm = ? LIMIT 1',
      ).get(entityId === null ? null : Number(entityId), sc, norm);
      if (dup) {
        this.#db.prepare('UPDATE person_names SET last_seen = ? WHERE entity_id IS ? AND scope = ? AND norm = ?')
          .run(new Date().toISOString(), entityId === null ? null : Number(entityId), sc, norm);
        return 'exists';
      }
      this.#db.prepare(
        `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
         VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ).run(entityId === null ? null : Number(entityId), sc, norm, String(display), String(kind), String(evidence).slice(0, 400), Number(confidence), new Date().toISOString(), new Date().toISOString());
      return 'inserted';
    } catch {
      return 'skipped';
    }
  }

  /** 解析并（可选）把这次写法记进 person_names；解析失败也落待审行（稿 §4.4-7）。 */
  resolveAndRecord(name: unknown, scope: unknown, hints: ResolveHints = {}, { record = true }: { record?: boolean } = {}): ResolveResult {
    const r = this.resolve(name, scope, hints);
    if (record && r.norm) {
      if (r.entityId !== null && r.path === 'hit_name') {
        if (r.needsConfirm) {
          // 跨域猜出来的名字保持待审：可查询候选 ≠ 可持久化身份（审计 P0-6）。
          // 旧实现会补一条本场合的 0.6 alias，下一次查询就变成「本场合精确命中」，猜测被洗成事实。
          this.recordName({ entityId: null, scope: normalizeScope(scope), display: r.name, kind: 'epithet', evidence: `needs_confirm ${r.reason}`, confidence: r.confidence });
        } else if (!r.reason.startsWith('hit name in scope') && !r.reason.startsWith('hit global')) {
          // 命中软名的写法不用重复记（已有行）；只有「跨 scope 唯一命中」那种才补一条本场合的软名
          this.recordName({ entityId: r.entityId, scope: normalizeScope(scope), display: r.name, kind: 'alias', evidence: r.reason, confidence: 0.6 });
        }
      } else if (r.entityId === null) {
        this.recordName({ entityId: null, scope: normalizeScope(scope), display: r.name, kind: 'epithet', evidence: r.reason, confidence: 0.4 });
      }
    }
    return r;
  }
}

function push<K, V>(map: Map<K, V[]>, key: K, value: V): void {
  const list = map.get(key);
  if (list) list.push(value);
  else map.set(key, [value]);
}

/** 编辑距离（按码点；人名都短，O(n*m) 够用）。 */
function editDistance(a: string, b: string): number {
  const x = [...a];
  const y = [...b];
  if (!x.length) return y.length;
  if (!y.length) return x.length;
  let prev = Array.from({ length: y.length + 1 }, (_, i) => i);
  for (let i = 1; i <= x.length; i += 1) {
    const cur: number[] = [i];
    for (let j = 1; j <= y.length; j += 1) {
      const cost = x[i - 1] === y[j - 1] ? 0 : 1;
      cur[j] = Math.min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + cost);
    }
    prev = cur;
  }
  return prev[y.length];
}

/**
 * 近似判据：同前缀 > 包含 > 编辑距离。
 * 短串至少 2 字、且长度不超过长串的 1/3 倍（避免「小」「sh」「qq」这类两字串到处蹭）；
 * 编辑距离阈值按较短串长度/3 取整（2 字允许 1 处不同，长名更严）。
 * 完全相等不算近似（那会走正常命中路径）。返回分数只用于排序，不对外承诺。
 */
export function nearBasisOf(a: string, b: string): { basis: NearBasis; score: number } | null {
  const x = String(a ?? '').trim();
  const y = String(b ?? '').trim();
  if (!x || !y || x === y) return null;
  const [short, long] = x.length <= y.length ? [x, y] : [y, x];
  if (short.length < 2 || short.length * 3 < long.length) return null;
  if (long.startsWith(short)) {
    return { basis: 'prefix', score: 0.6 + 0.2 * (short.length / long.length) };
  }
  if (long.includes(short)) {
    return { basis: 'contains', score: 0.4 + 0.2 * (short.length / long.length) };
  }
  const limit = Math.max(1, Math.round([...short].length / 3));
  const d = editDistance(x, y);
  if (d <= limit) return { basis: 'edit', score: 0.3 * (1 - d / limit) + 0.1 };
  return null;
}

/** 每库一个解析器：缓存跟连接同一生命周期（照 entityGraphOf 的 WeakMap 注册表）。 */
const RESOLVERS = new WeakMap<DatabaseSync, PersonResolver>();

export function personResolverOf(db: DatabaseSync): PersonResolver {
  let r = RESOLVERS.get(db);
  if (!r) {
    r = new PersonResolver(db);
    RESOLVERS.set(db, r);
  }
  return r;
}

/** 顶层便捷入口：resolve(name, scope, hints)。 */
export function resolvePerson(db: DatabaseSync, name: unknown, scope?: unknown, hints: ResolveHints = {}): ResolveResult {
  return personResolverOf(db).resolve(name, scope, hints);
}

/** 顶层便捷入口：实体 id 反查记忆 id。 */
export function personMemoryIds(db: DatabaseSync, entityIds: number[]): string[] {
  return personResolverOf(db).memoryIdsOf(entityIds);
}
