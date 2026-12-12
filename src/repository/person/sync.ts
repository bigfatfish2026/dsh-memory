/**
 * person 域仓储的同步实现（2026-12-12，repository 层重构第一步）。
 *
 * 用途：DatabaseBackend（同步契约）的 people 仓储——sqlite 直连、pg 同步壳两条路共用。
 * 业务方法只调 `personSqlOf()` 的语句与端口原语，自己的 SQL 一行不写；
 * 方言（表名 / JSON / 主键）由端口提供，实现里不出现 `backend === 'pg'`。
 */
import type { PersonRepository } from '../../store/backend.js';
import type { Row } from '../../store/types.js';
import {
  groupConflicts, groupGlobalNames, intIds, numOf, personSqlOf,
  type PersonMetrics, type PersonNameStats, type PersonSqlDialect,
} from './sql.js';

/** run() 的返回形状（与 DatabaseBackend 的 SqlValue 无关，只取这两个字段）。 */
export interface PersonRunResult {
  changes: number;
  lastInsertRowid: number | bigint;
}

/** 同步执行端口：一个 sqlite 连接，或 pg 同步壳。 */
export interface PersonSyncPort {
  dialect: PersonSqlDialect;
  all(sql: string, params: unknown[]): Row[];
  one(sql: string, params: unknown[]): Row | undefined;
  run(sql: string, params: unknown[]): PersonRunResult;
  tableExists(name: string): boolean;
  columnNames(table: string): string[];
  /** 需要显式主键的后端返回新 id；sqlite 返回 null（INTEGER PRIMARY KEY 自增）。 */
  nextId(table: string): number | null;
}

/** 同步版 person 仓储。 */
export function createPersonRepository(port: PersonSyncPort): PersonRepository {
  const sql = personSqlOf(port.dialect);
  const countOne = (stmt: { sql: string; params: unknown[] }): number => {
    try { return numOf(port.one(stmt.sql, stmt.params)); } catch { return 0; }
  };

  return {
    indexVersion() {
      try {
        const row = port.one(sql.indexVersion().sql, []) as Row | undefined;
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
        return (port.all(sql.mergePairs().sql, []) as Row[])
          .map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },

    entityStatus(id) {
      try {
        const q = sql.entityStatus(id);
        const row = port.one(q.sql, q.params);
        return row ? String(row.status ?? '') : null;
      } catch {
        return null;
      }
    },

    entityBrief(id) {
      const q = sql.entityBrief(id);
      return port.one(q.sql, q.params);
    },

    nameRows() {
      return port.all(sql.nameRows().sql, []) as Row[];
    },

    identifierRows() {
      return port.all(sql.identifierRows().sql, []) as Row[];
    },

    playRows() {
      return port.all(sql.playRows().sql, []) as Row[];
    },

    surfaceRowsWithStatus() {
      try {
        return port.all(sql.surfaceRowsWithStatus().sql, []) as Row[];
      } catch {
        return [];
      }
    },

    memoryIdsOfEntities(ids) {
      const list = intIds(ids);
      if (!list.length) return [];
      try {
        const q = sql.memoryIdsOfEntities(list);
        return (port.all(q.sql, q.params) as Row[])
          .map((r) => String(r.memory_id ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },

    memCounts(ids) {
      const list = intIds(ids);
      const out = new Map<number, number>();
      if (!list.length) return out;
      try {
        const q = sql.memCounts(list);
        for (const r of port.all(q.sql, q.params) as Row[]) out.set(Number(r.entity_id), Number(r.n ?? 0));
      } catch { /* 没 memory_entity 表就是 0 */ }
      return out;
    },

    recordName({ entityId, scope, norm, display, kind, evidence = '', confidence = 0.5 }) {
      const key = String(norm || '');
      const owner = entityId === null ? null : Number(entityId);
      const now = new Date().toISOString();
      try {
        const dup = sql.nameRowExists(owner, String(scope), key);
        if (port.one(dup.sql, dup.params)) {
          const touch = sql.touchName(owner, String(scope), key, now);
          port.run(touch.sql, touch.params);
          return 'exists';
        }
        const insert = sql.insertName({
          id: port.nextId('person_names'), entityId: owner, scope: String(scope), norm: key,
          display: String(display), kind: String(kind), evidence: String(evidence),
          confidence: Number(confidence), firstSeen: now, lastSeen: now,
        });
        port.run(insert.sql, insert.params);
        return 'inserted';
      } catch {
        return 'skipped';
      }
    },

    pendingNameRows() {
      try {
        return port.all(sql.pendingNameRows().sql, []) as Row[];
      } catch {
        return [];
      }
    },

    resolveName(id, entityId, confidence, evidence, lastSeen, display, scope) {
      const q = sql.resolveName(id, entityId, {
        confidence, evidence, lastSeen, display, scope,
      });
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    nameStats(): PersonNameStats {
      const stmts = sql.nameStats();
      return {
        pending: countOne(stmts.pending),
        low: countOne(stmts.low),
        conflict: countOne(stmts.conflict),
        multi: countOne(stmts.multi),
        merged: countOne(stmts.merged),
      };
    },

    pendingLowRows(limit) {
      const q = sql.pendingLowRows(limit);
      return port.all(q.sql, q.params) as Row[];
    },

    scopeConflictRows() {
      const q = sql.scopeConflictRows();
      return groupConflicts(port.all(q.sql, q.params) as Row[]);
    },

    multiGlobalRows() {
      const q = sql.multiGlobalRows();
      return groupGlobalNames(port.all(q.sql, q.params) as Row[]);
    },

    mergedNameRows() {
      return port.all(sql.mergedNameRows().sql, []) as Row[];
    },

    metrics(): PersonMetrics {
      const stmts = sql.metrics();
      return {
        ambiguous: countOne(stmts.ambiguous),
        needsConfirm: countOne(stmts.needsConfirm),
        personIssue: countOne(stmts.personIssue),
        resolved: countOne(stmts.resolved),
        pendingNames: countOne(stmts.pendingNames),
        persons: countOne(stmts.persons),
      };
    },

    liveRelations(entityId, limit) {
      try {
        const q = sql.liveRelations(entityId);
        return (port.all(q.sql, q.params) as Row[]).slice(0, Math.max(0, Number(limit) || 20));
      } catch {
        return [];
      }
    },

    playRoleVersion() {
      const one = (q: { sql: string; params: unknown[] }): string => {
        try {
          const row = port.one(q.sql, q.params) as Row | undefined;
          return `${numOf(row)}:${Number(row?.m ?? 0) || 0}`;
        } catch { return 'na'; }
      };
      return [one(sql.playRoleVersionPlays()), one(sql.playRoleVersionRelations())].join('|');
    },

    playRoleNorms() {
      try {
        return (port.all(sql.playRoleNorms().sql, []) as Row[])
          .map((r) => String(r.role_norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },

    relationPlayNorms() {
      try {
        return (port.all(sql.relationPlayNorms().sql, []) as Row[])
          .map((r) => String(r.norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },

    identifierExists(entityId) {
      try {
        const q = sql.identifierExists(entityId);
        return Boolean(port.one(q.sql, q.params));
      } catch {
        return false;
      }
    },

    findLiveRelation({ src, dst, dstLabel, kind, scope }) {
      try {
        const q = sql.findLiveRelation({ src, dst, dstLabel, kind, scope });
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    relationKind(kind) {
      try {
        const q = sql.relationKind(kind);
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    insertRelation(input) {
      const id = port.nextId('person_relations');
      const q = sql.insertRelation({
        id, src: input.src, dst: input.dst, dstLabel: input.dstLabel, kind: input.kind,
        direction: input.direction, scope: input.scope, source: input.source, confidence: input.confidence,
        evidence: JSON.stringify(input.evidence), validFrom: input.validFrom, status: input.status, now: input.now,
      });
      const res = port.run(q.sql, q.params);
      return Number(id ?? res.lastInsertRowid);
    },

    supersedeRelation(id, validTo, now) {
      const q = sql.supersedeRelation(id, validTo, now);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    relationEdges(entityId = null) {
      try {
        const q = sql.relationEdges(entityId);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    activePersons() {
      try {
        return (port.all(sql.activePersons().sql, []) as Row[])
          .map((r) => ({ id: Number(r.id), norm: String(r.norm ?? '') }));
      } catch {
        return [];
      }
    },

    nameRowsOf(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.nameRowsOf(list);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    playRoleNormsOf(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.playRoleNormsOf(list);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    identifierRowsOf(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.identifierRowsOf(list);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    relationCountByKind() {
      const out = new Map<string, number>();
      try {
        for (const r of port.all(sql.relationCountByKind().sql, []) as Row[]) {
          out.set(String(r.kind), numOf(r));
        }
      } catch { /* 表不在就是空 */ }
      return out;
    },

    identifierCountByKind() {
      const out = new Map<string, number>();
      try {
        for (const r of port.all(sql.identifierCountByKind().sql, []) as Row[]) {
          out.set(String(r.source), numOf(r));
        }
      } catch { /* 表不在就是空 */ }
      return out;
    },

    entityRowsLike(etype, status, limit = 50) {
      try {
        const q = sql.entityRowsLike(etype, status, limit);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    nameDisplaysOf(entityId) {
      try {
        const q = sql.nameDisplaysOf(entityId);
        return (port.all(q.sql, q.params) as Row[]).map((r) => String(r.display ?? ''));
      } catch {
        return [];
      }
    },

    surfacesOfEntity(entityId, limit = 50) {
      try {
        const q = sql.surfacesOfEntity(entityId, limit);
        return (port.all(q.sql, q.params) as Row[]).map((r) => String(r.surface ?? ''));
      } catch {
        return [];
      }
    },

    relationRowsTouching(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.relationRowsTouching(list);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    playActorsOfRole(roleNorm) {
      try {
        const q = sql.playActorsOfRole(roleNorm);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    playCamps() {
      return port.all(sql.playCamps().sql, []) as Row[];
    },

    entityTypeStatus(id) {
      const q = sql.entityTypeStatus(id);
      const row = port.one(q.sql, q.params);
      return row ? { etype: String(row.etype ?? ''), status: String(row.status ?? '') } : undefined;
    },

    deleteDerivedRelations(kind, source) {
      const q = sql.deleteDerivedRelations(kind, source);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    countDerivedRelations(kind, source, liveOnly) {
      try {
        const q = sql.countDerivedRelations(kind, source, liveOnly);
        return numOf(port.one(q.sql, q.params));
      } catch {
        return 0;
      }
    },

    entityIdsByNameNorm(norm) {
      try {
        const q = sql.entityIdsByNameNorm(norm);
        return (port.all(q.sql, q.params) as Row[]).map((r) => Number(r.entity_id));
      } catch {
        return [];
      }
    },

    identifierByNamespaceKey(namespace, key) {
      try {
        const q = sql.identifierByNamespaceKey(namespace, key);
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    hasActiveRelation(src, kind) {
      try {
        const q = sql.hasActiveRelation(src, kind);
        return Boolean(port.one(q.sql, q.params));
      } catch {
        return false;
      }
    },

    candidateCount(personId, fishId, surfaces) {
      try {
        const q = sql.candidateCount(personId, fishId, surfaces);
        return numOf(port.one(q.sql, q.params));
      } catch {
        return 0;
      }
    },

    candidateMemories(personId, fishId, surfaces, cap) {
      const hasMeTs = port.columnNames('memory_entity').includes('ts');
      const q = sql.candidateMemories(personId, fishId, surfaces, cap, hasMeTs);
      return port.all(q.sql, q.params) as Row[];
    },

    upsertAffect({ srcEntityId, dstEntityId, valence, intensity, confidence, basis, evidence, algoVersion, updatedAt }) {
      const q = sql.upsertAffect({
        id: port.nextId('person_affect'), srcEntityId, dstEntityId, valence, intensity, confidence,
        basis, evidence: JSON.stringify(evidence), algoVersion, updatedAt,
      });
      port.run(q.sql, q.params);
    },

    readAffect(personId, fishId, algoVersion) {
      try {
        const q = sql.readAffect(personId, fishId, algoVersion);
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    staleAttitudeEdges(fishId) {
      try {
        const q = sql.staleAttitudeEdges(fishId);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    affectTableExists() {
      return port.tableExists('person_affect');
    },

    affectRows(dstEntityId, algoVersion) {
      try {
        const q = sql.affectRows(dstEntityId, algoVersion);
        return port.all(q.sql, q.params) as Row[];
      } catch {
        return [];
      }
    },

    deleteAffect(srcEntityId, dstEntityId, algoVersion) {
      const q = sql.deleteAffect(srcEntityId, dstEntityId, algoVersion);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    affectCount(dstEntityId, algoVersion) {
      try {
        const q = sql.affectCount(dstEntityId, algoVersion);
        return numOf(port.one(q.sql, q.params));
      } catch {
        return 0;
      }
    },
  };
}
