/**
 * memory 域仓储的同步实现（2026-12-12，repository 层重构第二步）。
 *
 * 用途：DatabaseBackend（同步契约）的 memories / links 仓储——sqlite 直连、
 * pg 同步壳两条路共用。业务方法只调 `memorySqlOf()` / `linkSqlOf()` 的语句与
 * 端口原语，自己的 SQL 一行不写；方言（表名 / 列名）由端口提供，
 * 实现里不出现 `backend === 'pg'`。
 *
 * 边界：memories 与 memory_link 两张表。memory_entity 归 entities 域、
 * vec_items / vec_map 被 vec0 与 pgvector 两套检索方言锁死，都不在这里。
 */
import type { LinkRepository, MemoryRepository } from '../../store/backend.js';
import type { Row } from '../../store/types.js';
import {
  linkSqlOf, memorySqlOf, numberColumn,
  type MemorySqlDialect,
} from './sql.js';

/** run() 的返回形状（与 DatabaseBackend 的 SqlValue 无关，只取这两个字段）。 */
export interface MemoryRunResult {
  changes: number;
  lastInsertRowid: number | bigint;
}

/** 同步执行端口：一个 sqlite 连接，或 pg 同步壳。 */
export interface MemorySyncPort {
  dialect: MemorySqlDialect;
  all(sql: string, params: unknown[]): Row[];
  one(sql: string, params: unknown[]): Row | undefined;
  run(sql: string, params: unknown[]): MemoryRunResult;
  tableExists(name: string): boolean;
  columnNames(table: string): string[];
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** 同步版 memories 仓储。 */
export function createMemoryRepository(port: MemorySyncPort): MemoryRepository {
  const sql = memorySqlOf(port.dialect);

  return {
    columns() {
      return port.columnNames('memories');
    },

    hasColumn(name) {
      return this.columns().includes(name);
    },

    loadAll(columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.loadAll(columns);
      return port.all(q.sql, q.params);
    },

    upsert(row, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.upsert(row as Record<string, unknown>, columns);
      port.run(q.sql, q.params);
    },

    allocRowSeq() {
      return numberColumn(port.one(sql.allocRowSeq().sql, [])) || 1;
    },

    rowSeqOf(id) {
      const q = sql.rowSeqOf(id);
      const row = port.one(q.sql, q.params);
      return row ? Number(row.rowSeq) : null;
    },

    count() {
      return numberColumn(port.one(sql.count().sql, []));
    },

    countActive() {
      return numberColumn(port.one(sql.countActive().sql, []));
    },

    findById(id, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.findById(id, columns);
      return port.one(q.sql, q.params);
    },

    findByIds(ids, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      if (!ids.length) return [];
      const q = sql.findByIds(ids, columns);
      return port.all(q.sql, q.params);
    },

    rowsByIds(ids) {
      if (!ids.length) return [];
      const q = sql.rowsByIds(ids);
      return port.all(q.sql, q.params);
    },

    rowsBySource(source, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.rowsBySource(source, columns);
      return port.all(q.sql, q.params);
    },

    gateRows() {
      return port.all(sql.gateRows().sql, []) as Array<{
        id: string; text: string; entities: string | null; ts: string | null; status: string | null;
      }>;
    },

    allIdText() {
      return port.all(sql.allIdText().sql, [])
        .map((r) => ({ id: String(r.id), text: String(r.text ?? '') }));
    },

    allIdTextStatus() {
      return port.all(sql.allIdTextStatus().sql, []).map((r) => ({
        id: String(r.id),
        text: String(r.text ?? ''),
        status: r.status === null || r.status === undefined ? null : String(r.status),
      }));
    },

    textById(id) {
      const q = sql.textById(id);
      const row = port.one(q.sql, q.params);
      return row ? String(row.text ?? '') : null;
    },

    statusById(id) {
      const q = sql.statusById(id);
      const row = port.one(q.sql, q.params);
      return row ? String(row.status ?? '') : null;
    },

    setStatus(id, status, reason, updatedAt) {
      const q = sql.setStatus(id, status, reason, updatedAt);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    setStatusIf(id, expected, status, reason, updatedAt) {
      const q = sql.setStatusIf(id, expected, status, reason, updatedAt);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    writeReview(record) {
      const extra = record.extra && Object.keys(record.extra).length ? JSON.stringify(record.extra) : null;
      const q = sql.writeReview({
        id: String(record.id),
        status: String(record.status || 'active'),
        reason: String(record.reason || ''),
        updatedAt: String(record.updatedAt || ''),
        extra,
      });
      port.run(q.sql, q.params);
    },

    bumpUse(ids, lastUsedAt) {
      const list = (Array.isArray(ids) ? ids : []).map(String).filter(Boolean);
      if (!list.length) return 0;
      const q = sql.bumpUse(list, String(lastUsedAt));
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    reviewObservation(id, input) {
      const extra = input.extra && Object.keys(input.extra).length ? JSON.stringify(input.extra) : null;
      const q = sql.reviewObservation(id, {
        status: input.status, reason: input.reason, validTo: input.validTo,
        updatedAt: input.updatedAt, extra,
      });
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    rowsByTypeStatus(type, statuses) {
      const list = statuses.map((s) => s.toLowerCase());
      if (!list.length) return [];
      try {
        const q = sql.rowsByTypeStatus(type, list);
        return port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    activeIdsOf(ids) {
      if (!ids.length) return [];
      try {
        const q = sql.activeIdsOf(ids);
        return port.all(q.sql, q.params)
          .filter((row) => String(row.status || 'active').toLowerCase() === 'active')
          .map((row) => String(row.id));
      } catch {
        return [];
      }
    },

    listFiltered({ status = null, type = null, limit = null, columns }) {
      const { where, params } = sql.filterWhere(status, type);
      const cap = Number.isFinite(limit) && (limit as number) >= 0 ? Math.trunc(limit as number) : null;
      const q = sql.listFiltered(columns, where, params, cap);
      return port.all(q.sql, q.params);
    },

    countFiltered({ status = null, type = null }) {
      const { where, params } = sql.filterWhere(status, type);
      const q = sql.countFiltered(where, params);
      return numberColumn(port.one(q.sql, q.params), 'c');
    },

    valueOf(id, column) {
      if (!IDENT_RE.test(column)) return undefined;
      const q = sql.valueOf(id, column);
      const row = port.one(q.sql, q.params);
      return row?.v;
    },
  };
}

/** 同步版 memory_link 仓储。 */
export function createLinkRepository(port: MemorySyncPort): LinkRepository {
  const sql = linkSqlOf(port.dialect);

  return {
    hasTable() {
      return port.tableExists('memory_link');
    },

    targetActive(id) {
      const q = sql.targetActive(id);
      const row = port.one(q.sql, q.params);
      if (!row) return false;
      return String(row.status || 'active').toLowerCase() === 'active';
    },

    evidenceOf(observationId) {
      try {
        const q = sql.evidenceOf(observationId);
        return port.all(q.sql, q.params).map((r) => String(r.dst));
      } catch {
        return [];
      }
    },

    insertEdge({ src, dst, rel, origin, attrKey = '', ts = '', createdTs = Date.now() }) {
      // 老库没 memory_link 表：边是派生数据，正文照写。表在时写失败要往上抛，事务该回滚。
      if (!port.tableExists('memory_link')) return 0;
      const q = sql.insertEdge({
        src: String(src), dst: String(dst), rel: String(rel), origin: String(origin),
        attrKey: String(attrKey), ts: String(ts), createdTs: Number(createdTs),
      });
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    delete(observationId, evidenceId, rel) {
      if (!port.tableExists('memory_link')) return 0;
      const q = sql.delete(observationId, evidenceId, rel);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    move(observationId, from, to, rel) {
      if (!port.tableExists('memory_link')) return 0;
      const q = sql.move(observationId, from, to, rel);
      return Number(port.run(q.sql, q.params).changes) || 0;
    },

    deleteOf(observationId) {
      try {
        const q = sql.deleteOf(observationId);
        return Number(port.run(q.sql, q.params).changes) || 0;
      } catch {
        return 0;
      }
    },

    observationsOf(evidenceIds, rel) {
      if (!evidenceIds.length) return [];
      try {
        const q = sql.observationsOf(evidenceIds, rel);
        return [...new Set(port.all(q.sql, q.params).map((r) => String(r.src)).filter(Boolean))];
      } catch {
        return [];
      }
    },

    touching(ids) {
      if (!ids.length) return [];
      try {
        const q = sql.touching(ids);
        return port.all(q.sql, q.params)
          .map((row) => ({ src: String(row.src), dst: String(row.dst), rel: String(row.rel) }));
      } catch {
        return [];
      }
    },

    edgesOf(src, rel) {
      try {
        const q = sql.edgesOf(src, rel);
        return port.all(q.sql, q.params)
          .map((row) => ({ dst: String(row.dst), origin: String(row.origin || '') }));
      } catch {
        return [];
      }
    },

    deleteMatching(src, dst, rel, origin = '') {
      if (!port.tableExists('memory_link')) return 0;
      try {
        const q = sql.deleteMatching(src, dst, rel, origin);
        return Number(port.run(q.sql, q.params).changes) || 0;
      } catch {
        return 0;
      }
    },

    evidenceRows(observationIds) {
      if (!observationIds.length) return [];
      const q = sql.evidenceRows(observationIds);
      return port.all(q.sql, q.params);
    },
  };
}
