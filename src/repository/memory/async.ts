/**
 * memory 域仓储的异步实现（2026-12-12，repository 层重构第二步）。
 *
 * 用途：BackendAsync 的 memories / links 仓储——kysely-sqlite / kysely-pg 两条路共用。
 * 与 sync.ts 逐方法同构，只把端口返回值 await；SQL 全部来自 sql.ts，方法体里不写 SQL。
 */
import type { LinkRepositoryAsync, MemoryRepositoryAsync } from '../../store/backend-async.js';
import type { Row } from '../../store/types.js';
import {
  linkSqlOf, memorySqlOf, numberColumn,
  type MemorySqlDialect,
} from './sql.js';
import type { MemoryRunResult } from './sync.js';

/** 异步执行端口：Kysely 的两种方言。 */
export interface MemoryAsyncPort {
  dialect: MemorySqlDialect;
  all(sql: string, params: unknown[]): Promise<Row[]>;
  one(sql: string, params: unknown[]): Promise<Row | undefined>;
  run(sql: string, params: unknown[]): Promise<MemoryRunResult>;
  tableExists(name: string): Promise<boolean>;
  columnNames(table: string): Promise<string[]>;
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** 异步版 memories 仓储。 */
export function createAsyncMemoryRepository(port: MemoryAsyncPort): MemoryRepositoryAsync {
  const sql = memorySqlOf(port.dialect);

  return {
    async columns() {
      return port.columnNames('memories');
    },

    async hasColumn(name) {
      return (await this.columns()).includes(name);
    },

    async loadAll(columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.loadAll(columns);
      return port.all(q.sql, q.params);
    },

    async upsert(row, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.upsert(row as Record<string, unknown>, columns);
      await port.run(q.sql, q.params);
    },

    async allocRowSeq() {
      return numberColumn(await port.one(sql.allocRowSeq().sql, [])) || 1;
    },

    async rowSeqOf(id) {
      const q = sql.rowSeqOf(id);
      const row = await port.one(q.sql, q.params);
      return row ? Number(row.rowSeq) : null;
    },

    async count() {
      return numberColumn(await port.one(sql.count().sql, []));
    },

    async countActive() {
      return numberColumn(await port.one(sql.countActive().sql, []));
    },

    async findById(id, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.findById(id, columns);
      return port.one(q.sql, q.params);
    },

    async findByIds(ids, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      if (!ids.length) return [];
      const q = sql.findByIds(ids, columns);
      return port.all(q.sql, q.params);
    },

    async rowsByIds(ids) {
      if (!ids.length) return [];
      const q = sql.rowsByIds(ids);
      return port.all(q.sql, q.params);
    },

    async rowsBySource(source, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const q = sql.rowsBySource(source, columns);
      return port.all(q.sql, q.params);
    },

    async gateRows() {
      return await port.all(sql.gateRows().sql, []) as Array<{
        id: string; text: string; entities: string | null; ts: string | null; status: string | null;
      }>;
    },

    async allIdText() {
      return (await port.all(sql.allIdText().sql, []))
        .map((r) => ({ id: String(r.id), text: String(r.text ?? '') }));
    },

    async allIdTextStatus() {
      return (await port.all(sql.allIdTextStatus().sql, [])).map((r) => ({
        id: String(r.id),
        text: String(r.text ?? ''),
        status: r.status === null || r.status === undefined ? null : String(r.status),
      }));
    },

    async textById(id) {
      const q = sql.textById(id);
      const row = await port.one(q.sql, q.params);
      return row ? String(row.text ?? '') : null;
    },

    async statusById(id) {
      const q = sql.statusById(id);
      const row = await port.one(q.sql, q.params);
      return row ? String(row.status ?? '') : null;
    },

    async setStatus(id, status, reason, updatedAt) {
      const q = sql.setStatus(id, status, reason, updatedAt);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async setStatusIf(id, expected, status, reason, updatedAt) {
      const q = sql.setStatusIf(id, expected, status, reason, updatedAt);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async writeReview(record) {
      const extra = record.extra && Object.keys(record.extra).length ? JSON.stringify(record.extra) : null;
      const q = sql.writeReview({
        id: String(record.id),
        status: String(record.status || 'active'),
        reason: String(record.reason || ''),
        updatedAt: String(record.updatedAt || ''),
        extra,
      });
      await port.run(q.sql, q.params);
    },

    async bumpUse(ids, lastUsedAt) {
      const list = (Array.isArray(ids) ? ids : []).map(String).filter(Boolean);
      if (!list.length) return 0;
      const q = sql.bumpUse(list, String(lastUsedAt));
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async reviewObservation(id, input) {
      const extra = input.extra && Object.keys(input.extra).length ? JSON.stringify(input.extra) : null;
      const q = sql.reviewObservation(id, {
        status: input.status, reason: input.reason, validTo: input.validTo,
        updatedAt: input.updatedAt, extra,
      });
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async rowsByTypeStatus(type, statuses) {
      const list = statuses.map((s) => s.toLowerCase());
      if (!list.length) return [];
      try {
        const q = sql.rowsByTypeStatus(type, list);
        return await port.all(q.sql, q.params);
      } catch {
        return [];
      }
    },

    async activeIdsOf(ids) {
      if (!ids.length) return [];
      try {
        const q = sql.activeIdsOf(ids);
        return (await port.all(q.sql, q.params))
          .filter((row) => String(row.status || 'active').toLowerCase() === 'active')
          .map((row) => String(row.id));
      } catch {
        return [];
      }
    },

    async listFiltered({ status = null, type = null, limit = null, columns }) {
      const { where, params } = sql.filterWhere(status, type);
      const cap = Number.isFinite(limit) && (limit as number) >= 0 ? Math.trunc(limit as number) : null;
      const q = sql.listFiltered(columns, where, params, cap);
      return port.all(q.sql, q.params);
    },

    async countFiltered({ status = null, type = null }) {
      const { where, params } = sql.filterWhere(status, type);
      const q = sql.countFiltered(where, params);
      return numberColumn(await port.one(q.sql, q.params), 'c');
    },

    async valueOf(id, column) {
      if (!IDENT_RE.test(column)) return undefined;
      const q = sql.valueOf(id, column);
      const row = await port.one(q.sql, q.params);
      return row?.v;
    },
  };
}

/** 异步版 memory_link 仓储。 */
export function createAsyncLinkRepository(port: MemoryAsyncPort): LinkRepositoryAsync {
  const sql = linkSqlOf(port.dialect);

  return {
    async hasTable() {
      return port.tableExists('memory_link');
    },

    async targetActive(id) {
      const q = sql.targetActive(id);
      const row = await port.one(q.sql, q.params);
      if (!row) return false;
      return String(row.status || 'active').toLowerCase() === 'active';
    },

    async evidenceOf(observationId) {
      try {
        const q = sql.evidenceOf(observationId);
        return (await port.all(q.sql, q.params)).map((r) => String(r.dst));
      } catch {
        return [];
      }
    },

    async insertEdge({ src, dst, rel, origin, attrKey = '', ts = '', createdTs = Date.now() }) {
      // 老库没 memory_link 表：边是派生数据，正文照写。表在时写失败要往上抛，事务该回滚。
      if (!(await port.tableExists('memory_link'))) return 0;
      const q = sql.insertEdge({
        src: String(src), dst: String(dst), rel: String(rel), origin: String(origin),
        attrKey: String(attrKey), ts: String(ts), createdTs: Number(createdTs),
      });
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async delete(observationId, evidenceId, rel) {
      if (!(await port.tableExists('memory_link'))) return 0;
      const q = sql.delete(observationId, evidenceId, rel);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async move(observationId, from, to, rel) {
      if (!(await port.tableExists('memory_link'))) return 0;
      const q = sql.move(observationId, from, to, rel);
      return Number((await port.run(q.sql, q.params)).changes) || 0;
    },

    async deleteOf(observationId) {
      try {
        const q = sql.deleteOf(observationId);
        return Number((await port.run(q.sql, q.params)).changes) || 0;
      } catch {
        return 0;
      }
    },

    async observationsOf(evidenceIds, rel) {
      if (!evidenceIds.length) return [];
      try {
        const q = sql.observationsOf(evidenceIds, rel);
        return [...new Set((await port.all(q.sql, q.params)).map((r) => String(r.src)).filter(Boolean))];
      } catch {
        return [];
      }
    },

    async touching(ids) {
      if (!ids.length) return [];
      try {
        const q = sql.touching(ids);
        return (await port.all(q.sql, q.params))
          .map((row) => ({ src: String(row.src), dst: String(row.dst), rel: String(row.rel) }));
      } catch {
        return [];
      }
    },

    async edgesOf(src, rel) {
      try {
        const q = sql.edgesOf(src, rel);
        return (await port.all(q.sql, q.params))
          .map((row) => ({ dst: String(row.dst), origin: String(row.origin || '') }));
      } catch {
        return [];
      }
    },

    async deleteMatching(src, dst, rel, origin = '') {
      if (!(await port.tableExists('memory_link'))) return 0;
      try {
        const q = sql.deleteMatching(src, dst, rel, origin);
        return Number((await port.run(q.sql, q.params)).changes) || 0;
      } catch {
        return 0;
      }
    },

    async evidenceRows(observationIds) {
      if (!observationIds.length) return [];
      const q = sql.evidenceRows(observationIds);
      return port.all(q.sql, q.params);
    },
  };
}
