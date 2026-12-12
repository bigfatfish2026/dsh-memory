/**
 * person 域仓储的异步实现（2026-12-12，repository 层重构第一步）。
 *
 * 用途：BackendAsync 的 people 仓储——kysely-sqlite / kysely-pg 两条路共用。
 * 与 sync.ts 逐方法同构，只把端口返回值 await；SQL 全部来自 sql.ts，方法体里不写 SQL。
 */
import type { PersonRepositoryAsync } from '../../store/backend-async.js';
import type { Row } from '../../store/types.js';
import {
  groupConflicts, groupGlobalNames, intIds, numOf, personSqlOf,
  type PersonMetrics, type PersonNameStats, type PersonSqlDialect,
} from './sql.js';
import type { PersonRunResult } from './sync.js';

/** 异步执行端口：Kysely 的两种方言。 */
export interface PersonAsyncPort {
  dialect: PersonSqlDialect;
  all(sql: string, params: unknown[]): Promise<Row[]>;
  one(sql: string, params: unknown[]): Promise<Row | undefined>;
  run(sql: string, params: unknown[]): Promise<PersonRunResult>;
  tableExists(name: string): Promise<boolean>;
  columnNames(table: string): Promise<string[]>;
  /** 需要显式主键的后端返回新 id；sqlite 返回 null（INTEGER PRIMARY KEY 自增）。 */
  nextId(table: string): Promise<number | null>;
}

/** 异步版 person 仓储。 */
export function createAsyncPersonRepository(port: PersonAsyncPort): PersonRepositoryAsync {
  const sql = personSqlOf(port.dialect);
  const countOne = async (stmt: { sql: string; params: unknown[] }): Promise<number> => {
    try { return numOf(await port.one(stmt.sql, stmt.params)); } catch { return 0; }
  };

  return {
    async indexVersion() {
      try {
        const row = await port.one(sql.indexVersion().sql, []);
        if (!row) return null;
        return [
          String(row.schema_version ?? ''), String(row.epoch ?? ''),
          Number(row.ni), Number(row.mi), Number(row.nn), Number(row.mn), Number(row.np), Number(row.mp),
        ].join('|');
      } catch {
        return null;
      }
    },

    async mergePairs() {
      try {
        const rows = await port.all(sql.mergePairs().sql, []);
        return rows.map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },

    async entityStatus(id) {
      try {
        const row = await port.one(sql.entityStatus(id).sql, sql.entityStatus(id).params);
        return row ? String(row.status ?? '') : null;
      } catch {
        return null;
      }
    },

    async entityBrief(id) {
      const q = sql.entityBrief(id);
      return port.one(q.sql, q.params);
    },

    async nameRows() {
      return port.all(sql.nameRows().sql, []);
    },

    async identifierRows() {
      return port.all(sql.identifierRows().sql, []);
    },

    async playRows() {
      return port.all(sql.playRows().sql, []);
    },

    async surfaceRowsWithStatus() {
      try {
        return await port.all(sql.surfaceRowsWithStatus().sql, []);
      } catch {
        return [];
      }
    },

    async memoryIdsOfEntities(ids) {
      const list = intIds(ids);
      if (!list.length) return [];
      try {
        const q = sql.memoryIdsOfEntities(list);
        const rows = await port.all(q.sql, q.params);
        return rows.map((r) => String(r.memory_id ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },

    async memCounts(ids) {
      const list = intIds(ids);
      const out = new Map<number, number>();
      if (!list.length) return out;
      try {
        const q = sql.memCounts(list);
        for (const r of await port.all(q.sql, q.params)) out.set(Number(r.entity_id), Number(r.n ?? 0));
      } catch { /* 没 memory_entity 表就是 0 */ }
      return out;
    },

    async recordName({ entityId, scope, norm, display, kind, evidence = '', confidence = 0.5 }) {
      const key = String(norm || '');
      const owner = entityId === null ? null : Number(entityId);
      const now = new Date().toISOString();
      try {
        const dup = sql.nameRowExists(owner, String(scope), key);
        if (await port.one(dup.sql, dup.params)) {
          const touch = sql.touchName(owner, String(scope), key, now);
          await port.run(touch.sql, touch.params);
          return 'exists';
        }
        const insert = sql.insertName({
          id: await port.nextId('person_names'), entityId: owner, scope: String(scope), norm: key,
          display: String(display), kind: String(kind), evidence: String(evidence),
          confidence: Number(confidence), firstSeen: now, lastSeen: now,
        });
        await port.run(insert.sql, insert.params);
        return 'inserted';
      } catch {
        return 'skipped';
      }
    },

    async pendingNameRows() {
      try {
        return await port.all(sql.pendingNameRows().sql, []);
      } catch {
        return [];
      }
    },

    async resolveName(id, entityId, confidence, evidence, lastSeen, display, scope) {
      const q = sql.resolveName(id, entityId, {
        confidence, evidence, lastSeen, display, scope,
      });
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async nameStats(): Promise<PersonNameStats> {
      const stmts = sql.nameStats();
      return {
        pending: await countOne(stmts.pending),
        low: await countOne(stmts.low),
        conflict: await countOne(stmts.conflict),
        multi: await countOne(stmts.multi),
        merged: await countOne(stmts.merged),
      };
    },

    async pendingLowRows(limit) {
      const q = sql.pendingLowRows(limit);
      return port.all(q.sql, q.params);
    },

    async scopeConflictRows() {
      const q = sql.scopeConflictRows();
      return groupConflicts(await port.all(q.sql, q.params));
    },

    async multiGlobalRows() {
      const q = sql.multiGlobalRows();
      return groupGlobalNames(await port.all(q.sql, q.params));
    },

    async mergedNameRows() {
      return port.all(sql.mergedNameRows().sql, []);
    },

    async metrics(): Promise<PersonMetrics> {
      const stmts = sql.metrics();
      return {
        ambiguous: await countOne(stmts.ambiguous),
        needsConfirm: await countOne(stmts.needsConfirm),
        personIssue: await countOne(stmts.personIssue),
        resolved: await countOne(stmts.resolved),
        pendingNames: await countOne(stmts.pendingNames),
        persons: await countOne(stmts.persons),
      };
    },

    async liveRelations(entityId, limit) {
      try {
        const q = sql.liveRelations(entityId);
        return (await port.all(q.sql, q.params)).slice(0, Math.max(0, Number(limit) || 20));
      } catch {
        return [];
      }
    },

    async playRoleVersion() {
      const one = async (q: { sql: string; params: unknown[] }): Promise<string> => {
        try {
          const row = await port.one(q.sql, q.params);
          return `${numOf(row)}:${Number(row?.m ?? 0) || 0}`;
        } catch { return 'na'; }
      };
      return [await one(sql.playRoleVersionPlays()), await one(sql.playRoleVersionRelations())].join('|');
    },

    async playRoleNorms() {
      try {
        return (await port.all(sql.playRoleNorms().sql, []))
          .map((r) => String(r.role_norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },

    async relationPlayNorms() {
      try {
        return (await port.all(sql.relationPlayNorms().sql, []))
          .map((r) => String(r.norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },

    async identifierExists(entityId) {
      try {
        const q = sql.identifierExists(entityId);
        return Boolean(await port.one(q.sql, q.params));
      } catch {
        return false;
      }
    },

    async findLiveRelation({ src, dst, dstLabel, kind, scope }) {
      try {
        const q = sql.findLiveRelation({ src, dst, dstLabel, kind, scope });
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    async relationKind(kind) {
      try {
        const q = sql.relationKind(kind);
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    async insertRelation(input) {
      const id = await port.nextId('person_relations');
      const q = sql.insertRelation({
        id, src: input.src, dst: input.dst, dstLabel: input.dstLabel, kind: input.kind,
        direction: input.direction, scope: input.scope, source: input.source, confidence: input.confidence,
        evidence: JSON.stringify(input.evidence), validFrom: input.validFrom, status: input.status, now: input.now,
      });
      const res = await port.run(q.sql, q.params);
      return Number(id ?? res.lastInsertRowid);
    },

    async supersedeRelation(id, validTo, now) {
      const q = sql.supersedeRelation(id, validTo, now);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async relationEdges(entityId = null) {
      try {
        const q = sql.relationEdges(entityId);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async activePersons() {
      try {
        return (await port.all(sql.activePersons().sql, []))
          .map((r) => ({ id: Number(r.id), norm: String(r.norm ?? '') }));
      } catch {
        return [];
      }
    },

    async nameRowsOf(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.nameRowsOf(list);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async playRoleNormsOf(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.playRoleNormsOf(list);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async identifierRowsOf(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.identifierRowsOf(list);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async relationCountByKind() {
      const out = new Map<string, number>();
      try {
        for (const r of await port.all(sql.relationCountByKind().sql, [])) out.set(String(r.kind), numOf(r));
      } catch { /* 表不在就是空 */ }
      return out;
    },

    async identifierCountByKind() {
      const out = new Map<string, number>();
      try {
        for (const r of await port.all(sql.identifierCountByKind().sql, [])) out.set(String(r.source), numOf(r));
      } catch { /* 表不在就是空 */ }
      return out;
    },

    async entityRowsLike(etype, status, limit = 50) {
      try {
        const q = sql.entityRowsLike(etype, status, limit);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async nameDisplaysOf(entityId) {
      try {
        const q = sql.nameDisplaysOf(entityId);
        return (await port.all(q.sql, q.params)).map((r) => String(r.display ?? ''));
      } catch {
        return [];
      }
    },

    async surfacesOfEntity(entityId, limit = 50) {
      try {
        const q = sql.surfacesOfEntity(entityId, limit);
        return (await port.all(q.sql, q.params)).map((r) => String(r.surface ?? ''));
      } catch {
        return [];
      }
    },

    async relationRowsTouching(entityIds) {
      const list = intIds(entityIds);
      if (!list.length) return [];
      try {
        const q = sql.relationRowsTouching(list);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async playActorsOfRole(roleNorm) {
      try {
        const q = sql.playActorsOfRole(roleNorm);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async playCamps() {
      return port.all(sql.playCamps().sql, []);
    },

    async entityTypeStatus(id) {
      const q = sql.entityTypeStatus(id);
      const row = await port.one(q.sql, q.params);
      return row ? { etype: String(row.etype ?? ''), status: String(row.status ?? '') } : undefined;
    },

    async deleteDerivedRelations(kind, source) {
      const q = sql.deleteDerivedRelations(kind, source);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async countDerivedRelations(kind, source, liveOnly) {
      try {
        const q = sql.countDerivedRelations(kind, source, liveOnly);
        return numOf(await port.one(q.sql, q.params));
      } catch {
        return 0;
      }
    },

    async entityIdsByNameNorm(norm) {
      try {
        const q = sql.entityIdsByNameNorm(norm);
        return (await port.all(q.sql, q.params)).map((r) => Number(r.entity_id));
      } catch {
        return [];
      }
    },

    async identifierByNamespaceKey(namespace, key) {
      try {
        const q = sql.identifierByNamespaceKey(namespace, key);
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    async hasActiveRelation(src, kind) {
      try {
        const q = sql.hasActiveRelation(src, kind);
        return Boolean(await port.one(q.sql, q.params));
      } catch {
        return false;
      }
    },

    async candidateCount(personId, fishId, surfaces) {
      try {
        const q = sql.candidateCount(personId, fishId, surfaces);
        return numOf(await port.one(q.sql, q.params));
      } catch {
        return 0;
      }
    },

    async candidateMemories(personId, fishId, surfaces, cap) {
      const hasMeTs = (await port.columnNames('memory_entity')).includes('ts');
      const q = sql.candidateMemories(personId, fishId, surfaces, cap, hasMeTs);
      return port.all(q.sql, q.params);
    },

    async upsertAffect({ srcEntityId, dstEntityId, valence, intensity, confidence, basis, evidence, algoVersion, updatedAt }) {
      const q = sql.upsertAffect({
        id: await port.nextId('person_affect'), srcEntityId, dstEntityId, valence, intensity, confidence,
        basis, evidence: JSON.stringify(evidence), algoVersion, updatedAt,
      });
      await port.run(q.sql, q.params);
    },

    async readAffect(personId, fishId, algoVersion) {
      try {
        const q = sql.readAffect(personId, fishId, algoVersion);
        return port.one(q.sql, q.params);
      } catch {
        return undefined;
      }
    },

    async staleAttitudeEdges(fishId) {
      try {
        const q = sql.staleAttitudeEdges(fishId);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async affectTableExists() {
      return port.tableExists('person_affect');
    },

    async affectRows(dstEntityId, algoVersion) {
      try {
        const q = sql.affectRows(dstEntityId, algoVersion);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async deleteAffect(srcEntityId, dstEntityId, algoVersion) {
      const q = sql.deleteAffect(srcEntityId, dstEntityId, algoVersion);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async affectCount(dstEntityId, algoVersion) {
      try {
        const q = sql.affectCount(dstEntityId, algoVersion);
        return numOf(await port.one(q.sql, q.params));
      } catch {
        return 0;
      }
    },
  };
}
