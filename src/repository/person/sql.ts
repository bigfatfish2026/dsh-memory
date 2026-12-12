/**
 * person 域的 SQL 定义（2026-12-12，repository 层重构第一步）。
 *
 * 这一层只写「查什么」：所有 SQL 文本都在这里出现一次，用 sqlite 方言写
 * （`?` 占位、裸标识符、`IN (?, …)` 展开），不再让每个后端各抄一份。
 *
 * 与 Db 抽象的衔接：
 *   - 表名限定、JSON 取键、JSON 合法性三处方言差异由 `PersonSqlDialect` 提供，
 *     sqlite / pg 各自实现，SQL 里不出现 `if (backend === 'pg')`；
 *   - 主键：pg 侧 person 表没有 sequence，`nextId` 由端口给；sqlite 端口返回 null，
 *     让 INTEGER PRIMARY KEY 自增。INSERT 的 id 列统一显式写，两边同一份 SQL；
 *   - pg 的 `$n` 占位与 schema 前缀由执行端口负责（src/store/pg-backend 的 dollarSql、
 *     src/db/sql-translate），本文件不感知。
 */
import type { Row } from '../../store/types.js';

/** 一条待执行语句：文本 + 绑定参数。 */
export interface Stmt {
  sql: string;
  params: unknown[];
}

/** 方言差异面：SQL 里只调这三个函数，不写 db 判断。 */
export interface PersonSqlDialect {
  /** 表名（pg 侧带 schema，sqlite 裸名）。 */
  tbl(name: string): string;
  /** 标识符（pg 侧给保留大小写的列加引号，sqlite 原样）。 */
  ident(name: string): string;
  /** 从文本列取 JSON 键；非法 JSON 返回 NULL，不抛。 */
  jsonText(column: string, key: string): string;
  /** JSON 文本是否合法（sqlite json_valid；pg 用正则判首字符）。 */
  jsonValid(column: string): string;
}

/** 去重后的整型 id 列表（与旧实现口径一致：丢非有限值）。 */
export function intIds(ids: number[]): number[] {
  return [...new Set(ids.map(Number).filter(Number.isFinite))];
}

/** `?, ?, ?`。 */
export function marks(count: number): string {
  return Array.from({ length: count }, () => '?').join(', ');
}

/** 正文 LIKE 过滤：surface 命中任意一个即可。 */
export function likeClause(surfaces: string[]): string {
  return surfaces.length ? ` OR ${surfaces.map(() => 'm.text LIKE ?').join(' OR ')}` : '';
}

/** likeClause 的参数。 */
export function likeParams(surfaces: string[]): string[] {
  return surfaces.map((x) => `%${x}%`);
}

/** 候选记忆的时间列：memory_entity 有 ts 列就用它，否则退回记忆自己的时间。 */
export function atExprOf(d: PersonSqlDialect, hasMeTs: boolean): string {
  const validFrom = `m.${d.ident('validFrom')}`;
  return hasMeTs
    ? `coalesce(nullif(me.ts,''), nullif(m.ts,''), nullif(${validFrom},''), '')`
    : `coalesce(nullif(m.ts,''), nullif(${validFrom},''), '')`;
}

/** person 域全部 SQL。表名与方言函数只在这里出现。 */
export function personSqlOf(d: PersonSqlDialect) {
  const t = d.tbl;
  const count = (table: string, where = ''): Stmt => ({
    sql: `SELECT count(*) AS n FROM ${t(table)}${where ? ` WHERE ${where}` : ''}`,
    params: [],
  });

  return {
    /* ───────────────────────────── 索引与人物行 ───────────────────────────── */

    indexVersion: (): Stmt => ({
      sql: `SELECT
              (SELECT value FROM ${t('meta')} WHERE key='person_schema_version') AS schema_version,
              (SELECT value FROM ${t('meta')} WHERE key='entity_surface_epoch') AS epoch,
              (SELECT count(*) FROM ${t('person_identifiers')}) AS ni,
              (SELECT coalesce(max(id), 0) FROM ${t('person_identifiers')}) AS mi,
              (SELECT count(*) FROM ${t('person_names')}) AS nn,
              (SELECT coalesce(max(id), 0) FROM ${t('person_names')}) AS mn,
              (SELECT count(*) FROM ${t('person_plays')}) AS np,
              (SELECT coalesce(max(id), 0) FROM ${t('person_plays')}) AS mp`,
      params: [],
    }),

    mergePairs: (): Stmt => ({
      sql: `SELECT src_entity, dst_entity FROM ${t('entity_merge')} WHERE undone_at=''`,
      params: [],
    }),

    entityStatus: (id: number): Stmt => ({
      sql: `SELECT status FROM ${t('entities')} WHERE id=?`,
      params: [Number(id)],
    }),

    entityBrief: (id: number): Stmt => ({
      sql: `SELECT id, norm, display, etype, status FROM ${t('entities')} WHERE id=?`,
      params: [Number(id)],
    }),

    nameRows: (): Stmt => ({
      sql: `SELECT pn.id, pn.entity_id, pn.scope, pn.norm, pn.display, pn.kind, pn.evidence, pn.confidence,
                   e.display AS entity_display, e.status AS entity_status
              FROM ${t('person_names')} pn
              LEFT JOIN ${t('entities')} e ON e.id = pn.entity_id`,
      params: [],
    }),

    identifierRows: (): Stmt => ({
      sql: `SELECT pi.entity_id, pi.namespace, pi.scope, pi.key, pi.source, pi.confidence, e.status AS entity_status
              FROM ${t('person_identifiers')} pi
              LEFT JOIN ${t('entities')} e ON e.id = pi.entity_id`,
      params: [],
    }),

    playRows: (): Stmt => ({
      sql: `SELECT p.entity_id, p.camp_id, p.role_norm, p.role_disp, p.source, p.confidence, e.status AS entity_status
              FROM ${t('person_plays')} p LEFT JOIN ${t('entities')} e ON e.id = p.entity_id
             ORDER BY p.id`,
      params: [],
    }),

    surfaceRowsWithStatus: (): Stmt => ({
      sql: `SELECT s.surface, s.norm, s.entity_id, e.status AS entity_status
              FROM ${t('entity_surface')} s LEFT JOIN ${t('entities')} e ON e.id = s.entity_id
             WHERE s.entity_id <> 0`,
      params: [],
    }),

    memoryIdsOfEntities(ids: number[]): Stmt {
      const list = intIds(ids);
      return {
        sql: `SELECT DISTINCT memory_id FROM ${t('memory_entity')} WHERE entity_id IN (${marks(list.length)})`,
        params: list,
      };
    },

    memCounts(ids: number[]): Stmt {
      const list = intIds(ids);
      return {
        sql: `SELECT entity_id, count(*) AS n FROM ${t('memory_entity')}
               WHERE entity_id IN (${marks(list.length)}) GROUP BY entity_id`,
        params: list,
      };
    },

    /* ───────────────────────────── 人名待审与解析 ───────────────────────────── */

    /** 幂等判定：entity_id 可为 NULL，用 coalesce 让 sqlite / pg 同一句。 */
    nameRowExists: (entityId: number | null, scope: string, norm: string): Stmt => ({
      sql: `SELECT 1 AS ok FROM ${t('person_names')}
             WHERE coalesce(entity_id, -1) = coalesce(?, -1) AND scope = ? AND norm = ? LIMIT 1`,
      params: [entityId === null ? null : Number(entityId), String(scope), String(norm)],
    }),

    touchName: (entityId: number | null, scope: string, norm: string, lastSeen: string): Stmt => ({
      sql: `UPDATE ${t('person_names')} SET last_seen = ?
             WHERE coalesce(entity_id, -1) = coalesce(?, -1) AND scope = ? AND norm = ?`,
      params: [String(lastSeen), entityId === null ? null : Number(entityId), String(scope), String(norm)],
    }),

    insertName: (input: {
      id: number | null; entityId: number | null; scope: string; norm: string; display: string;
      kind: string; evidence: string; confidence: number; firstSeen: string; lastSeen: string;
    }): Stmt => ({
      sql: `INSERT INTO ${t('person_names')}
              (id, entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      params: [
        input.id, input.entityId, String(input.scope), String(input.norm), String(input.display), String(input.kind),
        String(input.evidence).slice(0, 400), Number(input.confidence), String(input.firstSeen), String(input.lastSeen),
      ],
    }),

    pendingNameRows: (): Stmt => ({
      sql: `SELECT id, scope, display FROM ${t('person_names')} WHERE entity_id IS NULL ORDER BY id`,
      params: [],
    }),

    resolveName: (id: number, entityId: number, input: {
      confidence: number; evidence: string; lastSeen: string; display: string; scope: string;
    }): Stmt => ({
      sql: `UPDATE ${t('person_names')} SET entity_id = ?, confidence = ?, evidence = ?, last_seen = ?
             WHERE id = ? AND entity_id IS NULL AND display = ? AND scope = ?
               AND EXISTS (SELECT 1 FROM ${t('entities')} e WHERE e.id = ? AND e.status = 'active')`,
      params: [
        Number(entityId), Number(input.confidence), String(input.evidence), String(input.lastSeen), Number(id),
        String(input.display), String(input.scope), Number(entityId),
      ],
    }),

    nameStats: () => ({
      pending: count('person_names', 'entity_id IS NULL'),
      low: count('person_names', 'entity_id IS NULL AND confidence < 0.5'),
      conflict: {
        sql: `SELECT count(*) AS n FROM (SELECT scope, norm FROM ${t('person_names')}
                WHERE entity_id IS NOT NULL GROUP BY scope, norm HAVING count(DISTINCT entity_id) > 1) AS x`,
        params: [],
      },
      multi: {
        sql: `SELECT count(*) AS n FROM (SELECT entity_id FROM ${t('person_names')}
                WHERE entity_id IS NOT NULL AND scope = 'global'
                GROUP BY entity_id HAVING count(DISTINCT norm) > 1) AS x`,
        params: [],
      },
      merged: {
        sql: `SELECT count(*) AS n FROM ${t('person_names')} pn
                JOIN ${t('entities')} e ON e.id = pn.entity_id WHERE e.status = 'merged'`,
        params: [],
      },
    }),

    pendingLowRows: (limit: number): Stmt => ({
      sql: `SELECT id, scope, norm, display, confidence FROM ${t('person_names')}
             WHERE entity_id IS NULL AND confidence < 0.5 ORDER BY confidence ASC, id ASC LIMIT ?`,
      params: [Number(limit)],
    }),

    /** 同 scope+norm 指向多个 actor 的行；ids 由实现层用 JS 拼（group_concat/string_agg 方言差异）。 */
    scopeConflictRows: (): Stmt => ({
      sql: `SELECT scope, norm, entity_id FROM ${t('person_names')}
             WHERE entity_id IS NOT NULL ORDER BY scope, norm, entity_id`,
      params: [],
    }),

    /** 一个 actor 在 global scope 下有多个名字的行；norms 由实现层拼。 */
    multiGlobalRows: (): Stmt => ({
      sql: `SELECT entity_id, norm FROM ${t('person_names')}
             WHERE entity_id IS NOT NULL AND scope = 'global' ORDER BY entity_id, norm`,
      params: [],
    }),

    mergedNameRows: (): Stmt => ({
      sql: `SELECT pn.id, pn.entity_id, pn.scope, pn.norm FROM ${t('person_names')} pn
              JOIN ${t('entities')} e ON e.id = pn.entity_id WHERE e.status = 'merged' ORDER BY pn.id`,
      params: [],
    }),

    /* ───────────────────────────── 指标 ───────────────────────────── */

    metrics: () => ({
      ambiguous: {
        sql: `SELECT count(*) AS n FROM ${t('memory_entity')} me WHERE ${d.jsonText('me.attrs', 'resolve')} = 'ambiguous'`,
        params: [],
      },
      needsConfirm: {
        sql: `SELECT count(*) AS n FROM ${t('memory_entity')} me
               WHERE ${d.jsonText('me.attrs', 'resolve')} = 'hit_name'
                 AND CAST(${d.jsonText('me.attrs', 'resolve_confidence')} AS DOUBLE PRECISION) <= 0.5`,
        params: [],
      },
      personIssue: {
        sql: `SELECT count(*) AS n FROM ${t('entity_issue')}
               WHERE reason IN ('person_unresolved', 'person_ambiguous')`,
        params: [],
      },
      resolved: {
        sql: `SELECT count(*) AS n FROM ${t('memory_entity')} me
                JOIN ${t('entities')} e ON e.id = me.entity_id
               WHERE e.etype = 'person' AND ${d.jsonValid('me.attrs')}
                 AND ${d.jsonText('me.attrs', 'resolve')} IS NOT NULL`,
        params: [],
      },
      pendingNames: count('person_names', 'entity_id IS NULL'),
      persons: count('entities', "etype = 'person' AND status = 'active'"),
    }),

    /* ───────────────────────────── 关系 ───────────────────────────── */

    liveRelations: (entityId: number): Stmt => ({
      sql: `SELECT r.*, coalesce(k.label, r.kind) AS kind_label
              FROM ${t('person_relations')} r LEFT JOIN ${t('relation_kinds')} k ON k.kind = r.kind
             WHERE (r.src_entity_id=? OR r.dst_entity_id=?) AND r.valid_to='' AND r.status IN ('active','pending')
             ORDER BY r.updated_at DESC`,
      params: [Number(entityId), Number(entityId)],
    }),

    playRoleVersionPlays: (): Stmt => ({
      sql: `SELECT count(*) AS n, coalesce(max(id),0) AS m FROM ${t('person_plays')}`,
      params: [],
    }),

    playRoleVersionRelations: (): Stmt => ({
      sql: `SELECT count(*) AS n, coalesce(max(id),0) AS m FROM ${t('person_relations')} WHERE kind='plays'`,
      params: [],
    }),

    playRoleNorms: (): Stmt => ({
      sql: `SELECT DISTINCT role_norm FROM ${t('person_plays')}`,
      params: [],
    }),

    relationPlayNorms: (): Stmt => ({
      sql: `SELECT DISTINCT e.norm AS norm FROM ${t('person_relations')} r JOIN ${t('entities')} e ON e.id = r.dst_entity_id
             WHERE r.kind='plays' AND r.dst_entity_id IS NOT NULL`,
      params: [],
    }),

    identifierExists: (entityId: number): Stmt => ({
      sql: `SELECT 1 AS ok FROM ${t('person_identifiers')} WHERE entity_id=? LIMIT 1`,
      params: [Number(entityId)],
    }),

    findLiveRelation: (input: { src: number; dst: number | null; dstLabel: string; kind: string; scope: string }): Stmt => ({
      sql: `SELECT * FROM ${t('person_relations')}
             WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=? AND coalesce(dst_label,'')=?
               AND kind=? AND scope=? AND valid_to='' AND status IN ('active','pending')`,
      params: [
        Number(input.src), input.dst === null ? -1 : Number(input.dst), String(input.dstLabel),
        String(input.kind), String(input.scope),
      ],
    }),

    relationKind: (kind: string): Stmt => ({
      sql: `SELECT kind, direction FROM ${t('relation_kinds')} WHERE kind=?`,
      params: [String(kind)],
    }),

    insertRelation: (input: {
      id: number | null; src: number; dst: number | null; dstLabel: string; kind: string; direction: string;
      scope: string; source: string; confidence: number; evidence: string; validFrom: string; status: string; now: string;
    }): Stmt => ({
      sql: `INSERT INTO ${t('person_relations')}
              (id, src_entity_id, dst_entity_id, dst_label, kind, direction, scope, source,
               confidence, evidence, valid_from, valid_to, status, created_at, updated_at)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)`,
      params: [
        input.id, Number(input.src), input.dst === null ? null : Number(input.dst),
        input.dst === null ? String(input.dstLabel) : (String(input.dstLabel) || null),
        String(input.kind), String(input.direction), String(input.scope), String(input.source),
        Number(input.confidence), String(input.evidence), String(input.validFrom),
        String(input.status), String(input.now), String(input.now),
      ],
    }),

    supersedeRelation: (id: number, validTo: string, now: string): Stmt => ({
      sql: `UPDATE ${t('person_relations')} SET valid_to=?, status='superseded', updated_at=? WHERE id=?`,
      params: [String(validTo), String(now), Number(id)],
    }),

    relationEdges: (entityId: number | null | undefined): Stmt => entityId === null || entityId === undefined
      ? {
        sql: `SELECT r.id, r.kind, r.src_entity_id, r.dst_entity_id FROM ${t('person_relations')} r
               WHERE r.valid_to='' AND r.status='active' AND r.kind <> 'plays'`,
        params: [],
      }
      : {
        sql: `SELECT * FROM ${t('person_relations')} WHERE (src_entity_id=? OR dst_entity_id=?) AND valid_to=''`,
        params: [Number(entityId), Number(entityId)],
      },

    activePersons: (): Stmt => ({
      sql: `SELECT id, norm FROM ${t('entities')} WHERE etype='person' AND status='active'`,
      params: [],
    }),

    nameRowsOf(ids: number[]): Stmt {
      const list = intIds(ids);
      return {
        sql: `SELECT * FROM ${t('person_names')} WHERE entity_id IN (${marks(list.length)}) ORDER BY id`,
        params: list,
      };
    },

    playRoleNormsOf(ids: number[]): Stmt {
      const list = intIds(ids);
      return {
        sql: `SELECT DISTINCT role_norm FROM ${t('person_plays')} WHERE entity_id IN (${marks(list.length)})`,
        params: list,
      };
    },

    identifierRowsOf(ids: number[]): Stmt {
      const list = intIds(ids);
      return {
        sql: `SELECT * FROM ${t('person_identifiers')} WHERE entity_id IN (${marks(list.length)}) ORDER BY id`,
        params: list,
      };
    },

    relationCountByKind: (): Stmt => ({
      sql: `SELECT kind, count(*) AS n FROM ${t('person_relations')} WHERE valid_to='' GROUP BY kind`,
      params: [],
    }),

    identifierCountByKind: (): Stmt => ({
      sql: `SELECT source, count(*) AS n FROM ${t('person_identifiers')} GROUP BY source`,
      params: [],
    }),

    entityRowsLike: (etype: string, status: string, limit: number): Stmt => ({
      sql: `SELECT id, norm, display FROM ${t('entities')}
             WHERE etype=? AND status=? ORDER BY mem_count DESC, id LIMIT ?`,
      params: [String(etype), String(status), Number(limit)],
    }),

    nameDisplaysOf: (entityId: number): Stmt => ({
      sql: `SELECT display FROM ${t('person_names')} WHERE entity_id=? ORDER BY id`,
      params: [Number(entityId)],
    }),

    surfacesOfEntity: (entityId: number, limit: number): Stmt => ({
      sql: `SELECT surface FROM ${t('entity_surface')} WHERE entity_id=? LIMIT ?`,
      params: [Number(entityId), Number(limit)],
    }),

    relationRowsTouching(ids: number[]): Stmt {
      const list = intIds(ids);
      const mk = marks(list.length);
      return {
        sql: `SELECT r.* FROM ${t('person_relations')} r
               WHERE r.valid_to='' AND r.status IN ('active','pending')
                 AND (r.src_entity_id IN (${mk}) OR r.dst_entity_id IN (${mk}))`,
        params: [...list, ...list],
      };
    },

    playActorsOfRole: (roleNorm: string): Stmt => ({
      sql: `SELECT entity_id, camp_id FROM ${t('person_plays')} WHERE role_norm=?`,
      params: [String(roleNorm)],
    }),

    playCamps: (): Stmt => ({
      sql: `SELECT DISTINCT pp.entity_id AS entity_id, pp.camp_id AS camp_id
              FROM ${t('person_plays')} pp JOIN ${t('entities')} e ON e.id = pp.entity_id
             WHERE pp.camp_id <> '' AND e.status = 'active' AND e.etype IN ('person','account')`,
      params: [],
    }),

    entityTypeStatus: (id: number): Stmt => ({
      sql: `SELECT etype, status FROM ${t('entities')} WHERE id=?`,
      params: [Number(id)],
    }),

    deleteDerivedRelations: (kind: string, source: string): Stmt => ({
      sql: `DELETE FROM ${t('person_relations')} WHERE kind=? AND source=?`,
      params: [String(kind), String(source)],
    }),

    countDerivedRelations: (kind: string, source: string, liveOnly: boolean): Stmt => ({
      sql: liveOnly
        ? `SELECT count(*) AS n FROM ${t('person_relations')}
            WHERE kind=? AND source=? AND valid_to='' AND status='active'`
        : `SELECT count(*) AS n FROM ${t('person_relations')} WHERE kind=? AND source=?`,
      params: [String(kind), String(source)],
    }),

    entityIdsByNameNorm: (norm: string): Stmt => ({
      sql: `SELECT DISTINCT entity_id FROM ${t('person_names')} WHERE norm=? AND entity_id IS NOT NULL`,
      params: [String(norm)],
    }),

    identifierByNamespaceKey: (namespace: string, key: string): Stmt => ({
      sql: `SELECT entity_id FROM ${t('person_identifiers')} WHERE namespace=? AND key=? LIMIT 1`,
      params: [String(namespace), String(key)],
    }),

    hasActiveRelation: (src: number, kind: string): Stmt => ({
      sql: `SELECT 1 AS ok FROM ${t('person_relations')}
             WHERE src_entity_id=? AND kind=? AND status='active' LIMIT 1`,
      params: [Number(src), String(kind)],
    }),

    /* ───────────────────────────── 候选记忆（person-affect 口径） ───────────────────────────── */

    candidateCount: (personId: number, fishId: number, surfaces: string[]): Stmt => ({
      sql: `SELECT count(DISTINCT m.id) AS n
              FROM ${t('memory_entity')} me JOIN ${t('memories')} m ON m.id = me.memory_id
             WHERE me.entity_id = ?
               AND coalesce(nullif(m.status,''),'active') = 'active'
               AND (EXISTS (SELECT 1 FROM ${t('memory_entity')} f WHERE f.memory_id = m.id AND f.entity_id = ?)${likeClause(surfaces)})`,
      params: [Number(personId), Number(fishId), ...likeParams(surfaces)],
    }),

    candidateMemories: (personId: number, fishId: number, surfaces: string[], cap: number, hasMeTs: boolean): Stmt => ({
      sql: `SELECT DISTINCT m.id AS id, m.text AS text, ${atExprOf(d, hasMeTs)} AS at
              FROM ${t('memory_entity')} me JOIN ${t('memories')} m ON m.id = me.memory_id
             WHERE me.entity_id = ?
               AND coalesce(nullif(m.status,''),'active') = 'active'
               AND (EXISTS (SELECT 1 FROM ${t('memory_entity')} f WHERE f.memory_id = m.id AND f.entity_id = ?)${likeClause(surfaces)})
             ORDER BY at DESC, m.id DESC LIMIT ?`,
      params: [Number(personId), Number(fishId), ...likeParams(surfaces), Number(cap)],
    }),

    /* ───────────────────────────── 态度（person_affect） ───────────────────────────── */

    upsertAffect: (input: {
      id: number | null; srcEntityId: number; dstEntityId: number; valence: number; intensity: number;
      confidence: string; basis: string; evidence: string; algoVersion: string; updatedAt: string;
    }): Stmt => ({
      sql: `INSERT INTO ${t('person_affect')}
              (id, src_entity_id, dst_entity_id, valence, intensity, confidence, basis, evidence, algo_version, updated_at)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (src_entity_id, dst_entity_id, algo_version) DO UPDATE SET
              valence=excluded.valence, intensity=excluded.intensity, confidence=excluded.confidence,
              basis=excluded.basis, evidence=excluded.evidence, updated_at=excluded.updated_at`,
      params: [
        input.id, Number(input.srcEntityId), Number(input.dstEntityId), Number(input.valence), Number(input.intensity),
        String(input.confidence), String(input.basis), String(input.evidence), String(input.algoVersion), String(input.updatedAt),
      ],
    }),

    readAffect: (personId: number, fishId: number, algoVersion: string): Stmt => ({
      sql: `SELECT a.*, e.display AS src_display FROM ${t('person_affect')} a
              LEFT JOIN ${t('entities')} e ON e.id = a.src_entity_id
             WHERE a.src_entity_id=? AND a.dst_entity_id=? AND a.algo_version=?`,
      params: [Number(personId), Number(fishId), String(algoVersion)],
    }),

    staleAttitudeEdges: (fishId: number): Stmt => ({
      sql: `SELECT id, src_entity_id, evidence FROM ${t('person_relations')}
             WHERE kind='attitude' AND dst_entity_id=? AND scope='global' AND source='derived'
               AND valid_to='' AND status='active'`,
      params: [Number(fishId)],
    }),

    affectRows: (dstEntityId: number, algoVersion: string): Stmt => ({
      sql: `SELECT src_entity_id FROM ${t('person_affect')} WHERE dst_entity_id=? AND algo_version=?`,
      params: [Number(dstEntityId), String(algoVersion)],
    }),

    deleteAffect: (srcEntityId: number, dstEntityId: number, algoVersion: string): Stmt => ({
      sql: `DELETE FROM ${t('person_affect')} WHERE src_entity_id=? AND dst_entity_id=? AND algo_version=?`,
      params: [Number(srcEntityId), Number(dstEntityId), String(algoVersion)],
    }),

    affectCount: (dstEntityId: number, algoVersion: string): Stmt => ({
      sql: `SELECT count(*) AS n FROM ${t('person_affect')} WHERE dst_entity_id=? AND algo_version=?`,
      params: [Number(dstEntityId), String(algoVersion)],
    }),
  };
}

export type PersonSql = ReturnType<typeof personSqlOf>;

/** 一条 SQL 行的数字列 → number（缺省 0）。 */
export function numOf(value: unknown): number {
  const n = Number((value as { n?: unknown; c?: unknown } | undefined)?.n ?? (value as { c?: unknown } | undefined)?.c ?? 0);
  return Number.isFinite(n) ? n : 0;
}

/** `nameStats` 的返回形状（与 PersonRepository 契约一致）。 */
export interface PersonNameStats {
  pending: number;
  low: number;
  conflict: number;
  multi: number;
  merged: number;
}

/** `metrics` 的返回形状。 */
export interface PersonMetrics {
  ambiguous: number;
  needsConfirm: number;
  personIssue: number;
  resolved: number;
  pendingNames: number;
  persons: number;
}

/** 把「scope,norm,entity_id」明细按 scope+norm 聚成冲突行（ids/norms 由实现层拼）。 */
export function groupConflicts(rows: Row[]): Row[] {
  const map = new Map<string, { scope: unknown; norm: unknown; ids: number[] }>();
  for (const r of rows) {
    const key = `${String(r.scope)}\u0000${String(r.norm)}`;
    const hit = map.get(key);
    if (hit) hit.ids.push(Number(r.entity_id));
    else map.set(key, { scope: r.scope, norm: r.norm, ids: [Number(r.entity_id)] });
  }
  return [...map.values()]
    .filter((x) => new Set(x.ids).size > 1)
    .map((x) => {
      const ids = [...new Set(x.ids)].sort((a, b) => a - b);
      return { scope: x.scope, norm: x.norm, n: ids.length, ids: ids.join(',') } as Row;
    })
    .sort((a, b) => Number(b.n) - Number(a.n) || String(a.scope).localeCompare(String(b.scope)) || String(a.norm).localeCompare(String(b.norm)));
}

/** 把「entity_id,norm」明细按 entity 聚成「一名多值」行。 */
export function groupGlobalNames(rows: Row[]): Row[] {
  const map = new Map<number, string[]>();
  for (const r of rows) {
    const id = Number(r.entity_id);
    const list = map.get(id) ?? [];
    list.push(String(r.norm));
    map.set(id, list);
  }
  return [...map.entries()]
    .filter(([, norms]) => new Set(norms).size > 1)
    .map(([id, norms]) => {
      const uniq = [...new Set(norms)].sort();
      return { entity_id: id, n: uniq.length, ids: '', norms: uniq.join(',') } as Row;
    })
    .sort((a, b) => Number(b.n) - Number(a.n) || Number(a.entity_id) - Number(b.entity_id));
}
