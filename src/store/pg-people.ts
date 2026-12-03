/**
 * pg 版 people 仓储（2026-12-03，t-mx71b0xm-4fsi）。
 *
 * SQL 与 sqlite-backend.ts 的同名仓储逐条对应，只做方言替换：
 * `?` 占位符、INSERT ... ON CONFLICT、string_agg、jsonb 取键、GREATEST。
 * 返回结构与语义保持 sqlite 版不变；缺表/脏 JSON 的容错也照旧返回空值。
 */
import type { PersonRepository } from './backend.js';
import type { PgRuntime } from './pg-runtime.js';
import type { Row } from './types.js';

export function createPgPersonRepository(rt: PgRuntime): PersonRepository {
  return {
    indexVersion() {
      try {
        const row = rt.one(
          `SELECT
             (SELECT "value" FROM ${rt.tbl('meta')} WHERE "key"='person_schema_version') AS schema_version,
             (SELECT "value" FROM ${rt.tbl('meta')} WHERE "key"='entity_surface_epoch') AS epoch,
             (SELECT count(*) FROM ${rt.tbl('person_identifiers')}) AS ni,
             (SELECT coalesce(max("id"), 0) FROM ${rt.tbl('person_identifiers')}) AS mi,
             (SELECT count(*) FROM ${rt.tbl('person_names')}) AS nn,
             (SELECT coalesce(max("id"), 0) FROM ${rt.tbl('person_names')}) AS mn,
             (SELECT count(*) FROM ${rt.tbl('person_plays')}) AS np,
             (SELECT coalesce(max("id"), 0) FROM ${rt.tbl('person_plays')}) AS mp`,
        );
        if (!row) return null;
        return [
          String(row.schema_version ?? ''), String(row.epoch ?? ''),
          Number(row.ni), Number(row.mi), Number(row.nn), Number(row.mn), Number(row.np), Number(row.mp),
        ].join('|');
      } catch {
        return null;
      }
    },
    mergePairs() {
      try {
        return (rt.all(`SELECT "src_entity", "dst_entity" FROM ${rt.tbl('entity_merge')} WHERE "undone_at"=''`) as Row[])
          .map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    entityStatus(id) {
      try {
        const row = rt.one(`SELECT "status" FROM ${rt.tbl('entities')} WHERE "id"=?`, [Number(id)]);
        return row ? String(row.status ?? '') : null;
      } catch {
        return null;
      }
    },
    entityBrief(id) {
      return rt.one(`SELECT "id","norm","display","etype","status" FROM ${rt.tbl('entities')} WHERE "id"=?`, [Number(id)]);
    },
    nameRows() {
      return rt.all(
        `SELECT pn."id", pn."entity_id", pn."scope", pn."norm", pn."display", pn."kind", pn."evidence", pn."confidence",
                e."display" AS "entity_display", e."status" AS "entity_status"
           FROM ${rt.tbl('person_names')} pn
           LEFT JOIN ${rt.tbl('entities')} e ON e."id" = pn."entity_id"`,
      );
    },
    identifierRows() {
      return rt.all(
        `SELECT pi."entity_id", pi."namespace", pi."scope", pi."key", pi."source", pi."confidence", e."status" AS "entity_status"
           FROM ${rt.tbl('person_identifiers')} pi
           LEFT JOIN ${rt.tbl('entities')} e ON e."id" = pi."entity_id"`,
      );
    },
    playRows() {
      return rt.all(
        `SELECT p."entity_id", p."camp_id", p."role_norm", p."role_disp", p."source", p."confidence", e."status" AS "entity_status"
           FROM ${rt.tbl('person_plays')} p LEFT JOIN ${rt.tbl('entities')} e ON e."id" = p."entity_id" ORDER BY p."id"`,
      );
    },
    surfaceRowsWithStatus() {
      try {
        return rt.all(
          `SELECT s."surface", s."norm", s."entity_id", e."status" AS "entity_status"
             FROM ${rt.tbl('entity_surface')} s LEFT JOIN ${rt.tbl('entities')} e ON e."id" = s."entity_id"
            WHERE s."entity_id" <> 0`,
        );
      } catch {
        return [];
      }
    },
    memoryIdsOfEntities(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return (rt.all(`SELECT DISTINCT "memory_id" FROM ${rt.tbl('memory_entity')} WHERE "entity_id" = ANY(?::bigint[])`, [list]) as Row[])
          .map((r) => String(r.memory_id ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    memCounts(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      const out = new Map<number, number>();
      if (!list.length) return out;
      try {
        const rows = rt.all(`SELECT "entity_id", count(*) AS "n" FROM ${rt.tbl('memory_entity')}
                              WHERE "entity_id" = ANY(?::bigint[]) GROUP BY "entity_id"`, [list]) as Row[];
        for (const r of rows) out.set(Number(r.entity_id), Number(r.n ?? 0));
      } catch { /* 没 memory_entity 表就是 0 */ }
      return out;
    },
    recordName({ entityId, scope, norm, display, kind, evidence = '', confidence = 0.5 }) {
      const key = String(norm || '');
      const owner = entityId === null ? null : Number(entityId);
      try {
        const dup = rt.one(`SELECT 1 AS "ok" FROM ${rt.tbl('person_names')}
                             WHERE "entity_id" IS NOT DISTINCT FROM ? AND "scope"=? AND "norm"=? LIMIT 1`,
        [owner, String(scope), key]);
        if (dup) {
          rt.run(`UPDATE ${rt.tbl('person_names')} SET "last_seen"=?
                   WHERE "entity_id" IS NOT DISTINCT FROM ? AND "scope"=? AND "norm"=?`,
          [new Date().toISOString(), owner, String(scope), key]);
          return 'exists';
        }
        rt.run(`INSERT INTO ${rt.tbl('person_names')}
                  ("id","entity_id","scope","norm","display","kind","evidence","confidence","first_seen","last_seen")
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [rt.nextId('person_names'), owner, String(scope), key, String(display), String(kind),
          String(evidence).slice(0, 400), Number(confidence), new Date().toISOString(), new Date().toISOString()]);
        return 'inserted';
      } catch {
        return 'skipped';
      }
    },
    pendingNameRows() {
      try {
        return rt.all(`SELECT "id","scope","display" FROM ${rt.tbl('person_names')} WHERE "entity_id" IS NULL ORDER BY "id"`);
      } catch {
        return [];
      }
    },
    resolveName(id, entityId, confidence, evidence, lastSeen, display, scope) {
      return rt.run(`UPDATE ${rt.tbl('person_names')} SET "entity_id"=?, "confidence"=?, "evidence"=?, "last_seen"=?
                      WHERE "id"=? AND "entity_id" IS NULL AND "display"=? AND "scope"=?
                        AND EXISTS (SELECT 1 FROM ${rt.tbl('entities')} e WHERE e."id"=? AND e."status"='active')`,
      [Number(entityId), Number(confidence), String(evidence), String(lastSeen), Number(id),
        String(display), String(scope), Number(entityId)]);
    },
    nameStats() {
      const one = (sql: string): number => {
        try {
          const row = rt.one(sql) as Row | undefined;
          return Number(row?.n ?? row?.c ?? 0) || 0;
        } catch { return 0; }
      };
      return {
        pending: one(`SELECT count(*) AS "n" FROM ${rt.tbl('person_names')} WHERE "entity_id" IS NULL`),
        low: one(`SELECT count(*) AS "n" FROM ${rt.tbl('person_names')} WHERE "entity_id" IS NULL AND "confidence" < 0.5`),
        conflict: one(`SELECT count(*) AS "n" FROM (SELECT "scope","norm" FROM ${rt.tbl('person_names')}
                        WHERE "entity_id" IS NOT NULL GROUP BY "scope","norm" HAVING count(DISTINCT "entity_id") > 1) x`),
        multi: one(`SELECT count(*) AS "n" FROM (SELECT "entity_id" FROM ${rt.tbl('person_names')}
                     WHERE "entity_id" IS NOT NULL AND "scope"='global' GROUP BY "entity_id" HAVING count(DISTINCT "norm") > 1) x`),
        merged: one(`SELECT count(*) AS "n" FROM ${rt.tbl('person_names')} pn
                      JOIN ${rt.tbl('entities')} e ON e."id" = pn."entity_id" WHERE e."status"='merged'`),
      };
    },
    pendingLowRows(limit) {
      return rt.all(`SELECT "id","scope","norm","display","confidence" FROM ${rt.tbl('person_names')}
                      WHERE "entity_id" IS NULL AND "confidence" < 0.5 ORDER BY "confidence" ASC, "id" ASC LIMIT ?`,
      [Number(limit)]);
    },
    scopeConflictRows() {
      return rt.all(`SELECT "scope","norm", count(DISTINCT "entity_id") AS "n",
                            string_agg(DISTINCT "entity_id"::text, ',') AS "ids"
                       FROM ${rt.tbl('person_names')} WHERE "entity_id" IS NOT NULL
                      GROUP BY "scope","norm" HAVING count(DISTINCT "entity_id") > 1 ORDER BY "n" DESC, "scope","norm"`);
    },
    multiGlobalRows() {
      return rt.all(`SELECT "entity_id", count(DISTINCT "norm") AS "n",
                            string_agg(DISTINCT "norm", ',') AS "norms"
                       FROM ${rt.tbl('person_names')} WHERE "entity_id" IS NOT NULL AND "scope" = 'global'
                      GROUP BY "entity_id" HAVING count(DISTINCT "norm") > 1 ORDER BY "n" DESC, "entity_id"`);
    },
    mergedNameRows() {
      return rt.all(`SELECT pn."id", pn."entity_id", pn."scope", pn."norm" FROM ${rt.tbl('person_names')} pn
                       JOIN ${rt.tbl('entities')} e ON e."id" = pn."entity_id" WHERE e."status" = 'merged' ORDER BY pn."id"`);
    },
    metrics() {
      const one = (sql: string): number => {
        try {
          const row = rt.one(sql) as Row | undefined;
          return Number(row?.n ?? row?.c ?? 0) || 0;
        } catch { return 0; }
      };
      const json = (key: string) => `CASE WHEN me."attrs" ~ '^\\s*[\\{\\[]' THEN (me."attrs"::jsonb ->> '${key}') ELSE NULL END`;
      return {
        ambiguous: one(`SELECT count(*) AS "n" FROM ${rt.tbl('memory_entity')} me WHERE ${json('resolve')} = 'ambiguous'`),
        needsConfirm: one(`SELECT count(*) AS "n" FROM ${rt.tbl('memory_entity')} me
                            WHERE ${json('resolve')} = 'hit_name'
                              AND (${json('resolve_confidence')})::double precision <= 0.5`),
        personIssue: one(`SELECT count(*) AS "n" FROM ${rt.tbl('entity_issue')}
                           WHERE "reason" IN ('person_unresolved', 'person_ambiguous')`),
        resolved: one(`SELECT count(*) AS "n" FROM ${rt.tbl('memory_entity')} me JOIN ${rt.tbl('entities')} e ON e."id" = me."entity_id"
                        WHERE e."etype" = 'person' AND ${json('resolve')} IS NOT NULL`),
        pendingNames: one(`SELECT count(*) AS "n" FROM ${rt.tbl('person_names')} WHERE "entity_id" IS NULL`),
        persons: one(`SELECT count(*) AS "n" FROM ${rt.tbl('entities')} WHERE "etype" = 'person' AND "status" = 'active'`),
      };
    },
    liveRelations(entityId, limit) {
      try {
        return rt.all(
          `SELECT r.*, coalesce(k."label", r."kind") AS "kind_label"
             FROM ${rt.tbl('person_relations')} r LEFT JOIN ${rt.tbl('relation_kinds')} k ON k."kind" = r."kind"
            WHERE (r."src_entity_id"=? OR r."dst_entity_id"=?) AND r."valid_to"='' AND r."status" IN ('active','pending')
            ORDER BY r."updated_at" DESC`,
        [Number(entityId), Number(entityId)]).slice(0, Math.max(0, Number(limit) || 20));
      } catch {
        return [];
      }
    },
    playRoleVersion() {
      const one = (sql: string): string => {
        try {
          const row = rt.one(sql) as Row | undefined;
          return `${Number(row?.n ?? 0) || 0}:${Number(row?.m ?? 0) || 0}`;
        } catch { return 'na'; }
      };
      return [
        one(`SELECT count(*) AS "n", coalesce(max("id"),0) AS "m" FROM ${rt.tbl('person_plays')}`),
        one(`SELECT count(*) AS "n", coalesce(max("id"),0) AS "m" FROM ${rt.tbl('person_relations')} WHERE "kind"='plays'`),
      ].join('|');
    },
    playRoleNorms() {
      try {
        return (rt.all(`SELECT DISTINCT "role_norm" FROM ${rt.tbl('person_plays')}`) as Row[])
          .map((r) => String(r.role_norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    relationPlayNorms() {
      try {
        return (rt.all(`SELECT DISTINCT e."norm" AS "norm" FROM ${rt.tbl('person_relations')} r
                          JOIN ${rt.tbl('entities')} e ON e."id" = r."dst_entity_id"
                         WHERE r."kind"='plays' AND r."dst_entity_id" IS NOT NULL`) as Row[])
          .map((r) => String(r.norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    identifierExists(entityId) {
      try {
        return Boolean(rt.one(`SELECT 1 AS "ok" FROM ${rt.tbl('person_identifiers')} WHERE "entity_id"=? LIMIT 1`, [Number(entityId)]));
      } catch {
        return false;
      }
    },
    findLiveRelation({ src, dst, dstLabel, kind, scope }) {
      try {
        return rt.one(
          `SELECT * FROM ${rt.tbl('person_relations')}
            WHERE "src_entity_id"=? AND coalesce("dst_entity_id",-1)=? AND coalesce("dst_label",'')=?
              AND "kind"=? AND "scope"=? AND "valid_to"='' AND "status" IN ('active','pending')`,
        [Number(src), dst === null ? -1 : Number(dst), String(dstLabel), String(kind), String(scope)]);
      } catch {
        return undefined;
      }
    },
    relationKind(kind) {
      try {
        return rt.one(`SELECT "kind","direction" FROM ${rt.tbl('relation_kinds')} WHERE "kind"=?`, [String(kind)]);
      } catch {
        return undefined;
      }
    },
    insertRelation(input) {
      const id = rt.nextId('person_relations');
      rt.run(
        `INSERT INTO ${rt.tbl('person_relations')}
           ("id","src_entity_id","dst_entity_id","dst_label","kind","direction","scope","source",
            "confidence","evidence","valid_from","valid_to","status","created_at","updated_at")
         VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)`,
        [id, Number(input.src), input.dst === null ? null : Number(input.dst),
          input.dst === null ? String(input.dstLabel) : (String(input.dstLabel) || null),
          String(input.kind), String(input.direction), String(input.scope), String(input.source),
          Number(input.confidence), JSON.stringify(input.evidence), String(input.validFrom),
          String(input.status), String(input.now), String(input.now)],
      );
      return id;
    },
    supersedeRelation(id, validTo, now) {
      return rt.run(`UPDATE ${rt.tbl('person_relations')} SET "valid_to"=?, "status"='superseded', "updated_at"=? WHERE "id"=?`,
        [String(validTo), String(now), Number(id)]);
    },
    relationEdges(entityId = null) {
      try {
        return entityId === null || entityId === undefined
          ? rt.all(`SELECT r."id", r."kind", r."src_entity_id", r."dst_entity_id" FROM ${rt.tbl('person_relations')} r
                     WHERE r."valid_to"='' AND r."status"='active' AND r."kind" <> 'plays'`)
          : rt.all(`SELECT * FROM ${rt.tbl('person_relations')} WHERE ("src_entity_id"=? OR "dst_entity_id"=?) AND "valid_to"=''`,
            [Number(entityId), Number(entityId)]);
      } catch {
        return [];
      }
    },
    activePersons() {
      try {
        return (rt.all(`SELECT "id","norm" FROM ${rt.tbl('entities')} WHERE "etype"='person' AND "status"='active'`) as Row[])
          .map((r) => ({ id: Number(r.id), norm: String(r.norm ?? '') }));
      } catch {
        return [];
      }
    },
    nameRowsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return rt.all(`SELECT * FROM ${rt.tbl('person_names')} WHERE "entity_id" = ANY(?::bigint[]) ORDER BY "id"`, [list]);
      } catch {
        return [];
      }
    },
    playRoleNormsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return rt.all(`SELECT DISTINCT "role_norm" FROM ${rt.tbl('person_plays')} WHERE "entity_id" = ANY(?::bigint[])`, [list]);
      } catch {
        return [];
      }
    },
    identifierRowsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return rt.all(`SELECT * FROM ${rt.tbl('person_identifiers')} WHERE "entity_id" = ANY(?::bigint[]) ORDER BY "id"`, [list]);
      } catch {
        return [];
      }
    },
    relationCountByKind() {
      const out = new Map<string, number>();
      try {
        const rows = rt.all(`SELECT "kind", count(*) AS "n" FROM ${rt.tbl('person_relations')} WHERE "valid_to"='' GROUP BY "kind"`) as Row[];
        for (const r of rows) out.set(String(r.kind), Number(r.n) || 0);
      } catch { /* 表不在就是空 */ }
      return out;
    },
    identifierCountByKind() {
      const out = new Map<string, number>();
      try {
        const rows = rt.all(`SELECT "source", count(*) AS "n" FROM ${rt.tbl('person_identifiers')} GROUP BY "source"`) as Row[];
        for (const r of rows) out.set(String(r.source), Number(r.n) || 0);
      } catch { /* 表不在就是空 */ }
      return out;
    },
    entityRowsLike(etype, status, limit = 50) {
      try {
        return rt.all(`SELECT "id","norm","display" FROM ${rt.tbl('entities')}
                        WHERE "etype"=? AND "status"=? ORDER BY "mem_count" DESC, "id" LIMIT ?`,
        [String(etype), String(status), Number(limit)]);
      } catch {
        return [];
      }
    },
    nameDisplaysOf(entityId) {
      try {
        return (rt.all(`SELECT "display" FROM ${rt.tbl('person_names')} WHERE "entity_id"=? ORDER BY "id"`, [Number(entityId)]) as Row[])
          .map((r) => String(r.display ?? ''));
      } catch {
        return [];
      }
    },
    surfacesOfEntity(entityId, limit = 50) {
      try {
        return (rt.all(`SELECT "surface" FROM ${rt.tbl('entity_surface')} WHERE "entity_id"=? LIMIT ?`,
          [Number(entityId), Number(limit)]) as Row[]).map((r) => String(r.surface ?? ''));
      } catch {
        return [];
      }
    },
    relationRowsTouching(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return rt.all(`SELECT r.* FROM ${rt.tbl('person_relations')} r
                        WHERE r."valid_to"='' AND r."status" IN ('active','pending')
                          AND (r."src_entity_id" = ANY(?::bigint[]) OR r."dst_entity_id" = ANY(?::bigint[]))`,
        [list, list]);
      } catch {
        return [];
      }
    },
    playActorsOfRole(roleNorm) {
      try {
        return rt.all(`SELECT "entity_id","camp_id" FROM ${rt.tbl('person_plays')} WHERE "role_norm"=?`, [String(roleNorm)]);
      } catch {
        return [];
      }
    },
    playCamps() {
      return rt.all(`SELECT DISTINCT pp."entity_id" AS "entity_id", pp."camp_id" AS "camp_id"
                       FROM ${rt.tbl('person_plays')} pp JOIN ${rt.tbl('entities')} e ON e."id" = pp."entity_id"
                      WHERE pp."camp_id" <> '' AND e."status" = 'active' AND e."etype" IN ('person','account')`);
    },
    entityTypeStatus(id) {
      const row = rt.one(`SELECT "etype","status" FROM ${rt.tbl('entities')} WHERE "id"=?`, [Number(id)]);
      return row ? { etype: String(row.etype ?? ''), status: String(row.status ?? '') } : undefined;
    },
    deleteDerivedRelations(kind, source) {
      return rt.run(`DELETE FROM ${rt.tbl('person_relations')} WHERE "kind"=? AND "source"=?`, [String(kind), String(source)]);
    },
    countDerivedRelations(kind, source, liveOnly) {
      const sql = liveOnly
        ? `SELECT count(*) AS "n" FROM ${rt.tbl('person_relations')} WHERE "kind"=? AND "source"=? AND "valid_to"='' AND "status"='active'`
        : `SELECT count(*) AS "n" FROM ${rt.tbl('person_relations')} WHERE "kind"=? AND "source"=?`;
      try {
        return Number(rt.one(sql, [String(kind), String(source)])?.n) || 0;
      } catch { return 0; }
    },
    entityIdsByNameNorm(norm) {
      try {
        return (rt.all(`SELECT DISTINCT "entity_id" FROM ${rt.tbl('person_names')} WHERE "norm"=? AND "entity_id" IS NOT NULL`,
          [String(norm)]) as Row[]).map((r) => Number(r.entity_id));
      } catch {
        return [];
      }
    },
    identifierByNamespaceKey(namespace, key) {
      try {
        return rt.one(`SELECT "entity_id" FROM ${rt.tbl('person_identifiers')} WHERE "namespace"=? AND "key"=? LIMIT 1`,
          [String(namespace), String(key)]);
      } catch {
        return undefined;
      }
    },
    hasActiveRelation(src, kind) {
      try {
        return Boolean(rt.one(`SELECT 1 AS "ok" FROM ${rt.tbl('person_relations')}
                               WHERE "src_entity_id"=? AND "kind"=? AND "status"='active' LIMIT 1`,
        [Number(src), String(kind)]));
      } catch {
        return false;
      }
    },
    candidateCount(personId, fishId, surfaces) {
      const like = surfaces.length ? ` OR ${surfaces.map(() => 'm."text" LIKE ?').join(' OR ')}` : '';
      try {
        return Number(rt.one(`SELECT count(DISTINCT m."id") AS "n"
          FROM ${rt.tbl('memory_entity')} me JOIN ${rt.tbl('memories')} m ON m."id" = me."memory_id"
          WHERE me."entity_id" = ?
            AND coalesce(nullif(m."status",''),'active') = 'active'
            AND (EXISTS (SELECT 1 FROM ${rt.tbl('memory_entity')} f WHERE f."memory_id" = m."id" AND f."entity_id" = ?)${like})`,
        [Number(personId), Number(fishId), ...surfaces.map((x) => `%${x}%`)])?.n) || 0;
      } catch {
        return 0;
      }
    },
    candidateMemories(personId, fishId, surfaces, cap) {
      const hasMeTs = rt.columnNames('memory_entity').includes('ts');
      const atExpr = hasMeTs
        ? "coalesce(nullif(me.\"ts\",''), nullif(m.\"ts\",''), nullif(m.\"validFrom\",''), '')"
        : "coalesce(nullif(m.\"ts\",''), nullif(m.\"validFrom\",''), '')";
      const like = surfaces.length ? ` OR ${surfaces.map(() => 'm."text" LIKE ?').join(' OR ')}` : '';
      return rt.all(`SELECT DISTINCT m."id" AS "id", m."text" AS "text", ${atExpr} AS "at"
        FROM ${rt.tbl('memory_entity')} me JOIN ${rt.tbl('memories')} m ON m."id" = me."memory_id"
        WHERE me."entity_id" = ?
          AND coalesce(nullif(m."status",''),'active') = 'active'
          AND (EXISTS (SELECT 1 FROM ${rt.tbl('memory_entity')} f WHERE f."memory_id" = m."id" AND f."entity_id" = ?)${like})
        ORDER BY "at" DESC, m."id" DESC LIMIT ?`,
      [Number(personId), Number(fishId), ...surfaces.map((x) => `%${x}%`), Number(cap)]);
    },
    upsertAffect({ srcEntityId, dstEntityId, valence, intensity, confidence, basis, evidence, algoVersion, updatedAt }) {
      rt.run(`INSERT INTO ${rt.tbl('person_affect')}
                ("id","src_entity_id","dst_entity_id","valence","intensity","confidence","basis","evidence","algo_version","updated_at")
              VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT ("src_entity_id","dst_entity_id","algo_version") DO UPDATE SET
                "valence"=excluded."valence", "intensity"=excluded."intensity", "confidence"=excluded."confidence",
                "basis"=excluded."basis", "evidence"=excluded."evidence", "updated_at"=excluded."updated_at"`,
      [rt.nextId('person_affect'), Number(srcEntityId), Number(dstEntityId), Number(valence), Number(intensity),
        String(confidence), String(basis), JSON.stringify(evidence), String(algoVersion), String(updatedAt)]);
    },
    readAffect(personId, fishId, algoVersion) {
      try {
        return rt.one(`SELECT a.*, e."display" AS "src_display" FROM ${rt.tbl('person_affect')} a
                        LEFT JOIN ${rt.tbl('entities')} e ON e."id" = a."src_entity_id"
                        WHERE a."src_entity_id"=? AND a."dst_entity_id"=? AND a."algo_version"=?`,
        [Number(personId), Number(fishId), String(algoVersion)]);
      } catch {
        return undefined;
      }
    },
    staleAttitudeEdges(fishId) {
      try {
        return rt.all(`SELECT "id","src_entity_id","evidence" FROM ${rt.tbl('person_relations')}
                        WHERE "kind"='attitude' AND "dst_entity_id"=? AND "scope"='global' AND "source"='derived'
                          AND "valid_to"='' AND "status"='active'`, [Number(fishId)]);
      } catch {
        return [];
      }
    },
    affectTableExists() {
      return rt.tableExists('person_affect');
    },
    affectRows(dstEntityId, algoVersion) {
      try {
        return rt.all(`SELECT "src_entity_id" FROM ${rt.tbl('person_affect')} WHERE "dst_entity_id"=? AND "algo_version"=?`,
          [Number(dstEntityId), String(algoVersion)]);
      } catch {
        return [];
      }
    },
    deleteAffect(srcEntityId, dstEntityId, algoVersion) {
      return rt.run(`DELETE FROM ${rt.tbl('person_affect')} WHERE "src_entity_id"=? AND "dst_entity_id"=? AND "algo_version"=?`,
        [Number(srcEntityId), Number(dstEntityId), String(algoVersion)]);
    },
    affectCount(dstEntityId, algoVersion) {
      try {
        return Number(rt.one(`SELECT count(*) AS "n" FROM ${rt.tbl('person_affect')}
                               WHERE "dst_entity_id"=? AND "algo_version"=?`,
        [Number(dstEntityId), String(algoVersion)])?.n) || 0;
      } catch {
        return 0;
      }
    },
  };
}
