/**
 * vector 域仓储的异步实现（2026-12-12，repository 层重构第三步）。
 *
 * 用途：BackendAsync 的 vectors 仓储——kysely-sqlite / kysely-pg 两条路共用。
 * 与 sync.ts 逐方法同构，只把端口返回值 await；SQL 全部来自 sql.ts / dialect.ts，
 * 方法体里不写 SQL。
 *
 * `dim` / `rows` 是同步 getter，只能给端口缓存值：Kysely 版在 connect() 时由
 * `loadRows()` 读一次，之后 insert / remove 用 `bumpRows()` 维护；sqlite 版
 * 走驱动层同步 count（与改造前一致）。
 */
import type { VectorRepositoryAsync } from '../../store/backend-async.js';
import type { Row, VectorHit } from '../../store/types.js';
import { vectorSqlOf, type Stmt, type VectorSqlDialect } from './sql.js';
import type { VectorRunResult } from './sync.js';

/** 异步执行端口：Kysely 的两种方言（sqlite 侧直连驱动，pg 侧走 Kysely raw）。 */
export interface VectorAsyncPort {
  dialect: VectorSqlDialect;
  all(sql: string, params: unknown[]): Promise<Row[]>;
  one(sql: string, params: unknown[]): Promise<Row | undefined>;
  run(sql: string, params: unknown[]): Promise<VectorRunResult>;
  tableExists(name: string): Promise<boolean>;
  /** 读写前就绪：sqlite 载入 vec0 扩展；pg 连接由后端生命周期保证。 */
  open(): Promise<void>;
  /** 当前向量维度（open() 之后调用）。 */
  dim(): number;
  /** vec_map 行数（同步 getter）：sqlite 现数，pg 给缓存。 */
  rowsCount(stmt: Stmt): number;
  /** 缓存后端在 connect() 时按给定语句读一次行数；sqlite 空实现。 */
  loadRows(stmt: Stmt): Promise<void>;
  /** 插入/删除后同步行数缓存（没缓存的后端空实现）。 */
  bumpRows(delta: number): void;
  rowid(n: number): unknown;
  limit(n: number): unknown;
  vector(vec: Float32Array): unknown;
  decode(value: unknown): Float32Array;
  keep(vec: Float32Array, dim: number): boolean;
  readRow(row: Row): Row;
  checkpoint(): Promise<void>;
  backupTo(dstPath: string): Promise<void>;
  close(): Promise<void>;
}

/** 异步版 vectors 仓储。 */
export function createAsyncVectorRepository(port: VectorAsyncPort): VectorRepositoryAsync {
  const sql = vectorSqlOf(port.dialect);
  const countOf = async (stmt: Stmt): Promise<number> => {
    const n = Number((await port.one(stmt.sql, stmt.params))?.n ?? 0);
    return Number.isFinite(n) ? n : 0;
  };

  return {
    get dim() { return port.dim(); },

    get rows() {
      try { return port.rowsCount(sql.rowsCount()); } catch { return 0; }
    },

    async insert(id, vec) {
      await port.open();
      const n = Number((await port.one(sql.nextRowid().sql, []))?.n ?? 1);
      const next = Number.isFinite(n) ? n : 1;
      const item = sql.insertItem(port.rowid(next), port.vector(vec));
      await port.run(item.sql, item.params);
      const map = sql.insertMap(port.rowid(next), String(id));
      await port.run(map.sql, map.params);
      port.bumpRows(1);
      return next;
    },

    async replace(id, vec) {
      await this.remove([id]);
      return this.insert(id, vec);
    },

    async remove(ids) {
      const list = (ids || []).map(String);
      if (!list.length) return 0;
      await port.open();
      let n = 0;
      for (const id of list) {
        const q = sql.rowidOf(id);
        const row = await port.one(q.sql, q.params);
        if (!row) continue;
        const rowid = port.rowid(Number(row.rowid));
        const item = sql.deleteItem(rowid);
        await port.run(item.sql, item.params);
        const map = sql.deleteMap(rowid);
        await port.run(map.sql, map.params);
        n += 1;
      }
      port.bumpRows(-n);
      return n;
    },

    async search(query, k, { allow = null } = {}): Promise<VectorHit[]> {
      await port.open();
      const q = query instanceof Float32Array ? query : Float32Array.from(query);
      const allowSet = allow === null || allow === undefined ? null : new Set([...allow].map(String));
      if (allowSet && allowSet.size === 0) return [];
      const bound = port.vector(q);
      const allowList = allowSet ? [...allowSet] : null;
      const total = this.rows;
      const ceiling = allowSet ? allowSet.size : (total || 1);
      const want = Math.max(1, Math.min(Math.trunc(k) || 1, ceiling));
      const pageSize = 4096;
      const out = new Map<string, number>();
      const seen = new Set<string>();
      let threshold: number | null = null;
      for (let page = 0; page < 16 && out.size < want; page += 1) {
        const ratio = allowSet ? Math.max(allowSet.size / Math.max(total, 1), 0.02) : 1;
        const pageK = threshold === null
          ? Math.min(pageSize, Math.max(want, Math.ceil(want / ratio) + want))
          : pageSize;
        const plan = threshold === null
          ? port.dialect.candidatesFirst({ query: bound, k: port.limit(pageK), allow: allowList })
          : port.dialect.candidatesAfter({ query: bound, k: port.limit(pageK), allow: allowList, threshold });
        if (!plan) break;
        const rows = await port.all(plan.sql, plan.params) as Array<{ id: unknown; distance: unknown }>;
        if (rows.length === 0) break;
        let added = 0;
        let fresh = 0;
        for (const r of rows) {
          const id = String(r.id);
          if (seen.has(id)) continue;
          seen.add(id);
          fresh += 1;
          if (allowSet && !allowSet.has(id)) continue;
          out.set(id, 1 - Number(r.distance));
          added += 1;
          if (out.size >= want) break;
        }
        threshold = Number(rows[rows.length - 1].distance);
        if (fresh === 0) break;
        if (out.size >= want) break;
        if (!allowSet && added === 0) break;
      }
      return [...out.entries()].map(([id, similarity]) => ({ id, similarity }));
    },

    async viewAll() {
      await port.open();
      const out = new Map<string, Float32Array>();
      const dim = port.dim();
      const q = sql.viewAll();
      for (const r of await port.all(q.sql, q.params)) {
        const vec = port.decode(r.emb);
        if (port.keep(vec, dim)) out.set(String(r.id), vec);
      }
      return out;
    },

    async gaps() {
      if (!(await port.tableExists('vec_map'))) return { orphans: 0, missing: 0 };
      return {
        orphans: await countOf(sql.gapsOrphans()),
        missing: await countOf(sql.gapsMissing()),
      };
    },

    async memoryRowsWithVectors(columns) {
      if (!columns.length) return [];
      if (!(await port.tableExists('vec_map'))) return [];
      await port.open();
      const q = sql.rowsWithVectors(columns);
      return (await port.all(q.sql, q.params)).map((row) => port.readRow(row));
    },

    async memoryRowsWithoutVectors(columns) {
      if (!columns.length) return [];
      if (!(await port.tableExists('vec_map'))) return [];
      await port.open();
      const q = sql.rowsWithoutVectors(columns);
      return port.all(q.sql, q.params);
    },

    async orphanVectors() {
      if (!(await port.tableExists('vec_map'))) return [];
      await port.open();
      const q = sql.orphanVectors();
      return (await port.all(q.sql, q.params)).map((row) => port.readRow(row));
    },

    checkpoint: () => port.checkpoint(),
    backupTo: (dstPath: string) => port.backupTo(dstPath),
    close: () => port.close(),
  };
}
