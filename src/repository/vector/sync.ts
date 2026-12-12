/**
 * vector 域仓储的同步实现（2026-12-12，repository 层重构第三步）。
 *
 * 用途：DatabaseBackend（同步契约）的 vectors 仓储——sqlite 直连、pg 同步壳两条路共用。
 * 业务方法只调 `vectorSqlOf()` / `dialect.candidates*()` 的语句与端口原语，
 * 自己的 SQL 一行不写；方言（表名 / 列转换 / 检索句）由端口提供，
 * 实现里不出现 `backend === 'pg'`。
 *
 * 边界的口径与改造前逐字一致：
 *   - `rows` / `search` 的 total 走端口实时口径（pg 同步壳现数，Kysely 版给缓存）；
 *   - vec0 的 16 页距离翻页只在本实现里；pg 方言没有翻页（candidatesAfter 为 null），
 *     首页即结果；
 *   - `viewAll` 的维度闸、`memoryRowsWithVectors` / `orphanVectors` 的 embedding
 *     解码都走端口，pg 把文本解成 Float32Array，sqlite 原样。
 */
import type { VectorRepository } from '../../store/backend.js';
import type { Row, VectorHit } from '../../store/types.js';
import { vectorSqlOf, type Stmt, type VectorSqlDialect } from './sql.js';

/** run() 的返回形状（与 DatabaseBackend 的 SqlValue 无关，只取这两个字段）。 */
export interface VectorRunResult {
  changes: number;
  lastInsertRowid: number | bigint;
}

/** 同步执行端口：一个 sqlite 连接，或 pg 同步壳。 */
export interface VectorSyncPort {
  dialect: VectorSqlDialect;
  all(sql: string, params: unknown[]): Row[];
  one(sql: string, params: unknown[]): Row | undefined;
  run(sql: string, params: unknown[]): VectorRunResult;
  tableExists(name: string): boolean;
  /** 读写前就绪：sqlite 载入 vec0 扩展；pg 读 meta.dim。 */
  open(): void;
  /** 当前向量维度（open() 之后调用）。 */
  dim(): number;
  /** vec_map 行数；有行数缓存的后端直接给缓存。 */
  rowsCount(stmt: Stmt): number;
  /** 插入/删除后同步行数缓存（没缓存的后端空实现）。 */
  bumpRows(delta: number): void;
  /** rowid 的绑定值（sqlite 用 BigInt，pg 用 number）。 */
  rowid(n: number): unknown;
  /** 检索取数 / LIMIT 的绑定值（sqlite 用 BigInt，pg 用 number）。 */
  limit(n: number): unknown;
  /** 写向量的绑定值（sqlite 给字节视图，pg 给 vector 文本）。 */
  vector(vec: Float32Array): unknown;
  /** 读回的 embedding 列解码成 Float32Array（sqlite 字节、pg 文本）。 */
  decode(value: unknown): Float32Array;
  /** 整表视图的维度闸：sqlite 比对字节数，pg 只在维度不符时丢。 */
  keep(vec: Float32Array, dim: number): boolean;
  /** 只读阅读器的行映射：pg 把 embedding 文本解成 Float32Array，sqlite 原样。 */
  readRow(row: Row): Row;
  checkpoint(): void;
  backupTo(dstPath: string): Promise<void>;
  close(): void;
}

/** 同步版 vectors 仓储。 */
export function createVectorRepository(port: VectorSyncPort): VectorRepository {
  const sql = vectorSqlOf(port.dialect);
  const countOf = (stmt: Stmt): number => {
    const n = Number(port.one(stmt.sql, stmt.params)?.n ?? 0);
    return Number.isFinite(n) ? n : 0;
  };

  return {
    get dim() { return port.dim(); },

    get rows() {
      try { return port.rowsCount(sql.rowsCount()); } catch { return 0; }
    },

    insert(id, vec) {
      port.open();
      const n = Number(port.one(sql.nextRowid().sql, [])?.n ?? 1);
      const next = Number.isFinite(n) ? n : 1;
      const item = sql.insertItem(port.rowid(next), port.vector(vec));
      port.run(item.sql, item.params);
      const map = sql.insertMap(port.rowid(next), String(id));
      port.run(map.sql, map.params);
      port.bumpRows(1);
      return next;
    },

    replace(id, vec) {
      this.remove([id]);
      return this.insert(id, vec);
    },

    remove(ids) {
      const list = (ids || []).map(String);
      if (!list.length) return 0;
      port.open();
      let n = 0;
      for (const id of list) {
        const q = sql.rowidOf(id);
        const row = port.one(q.sql, q.params);
        if (!row) continue;
        const rowid = port.rowid(Number(row.rowid));
        const item = sql.deleteItem(rowid);
        port.run(item.sql, item.params);
        const map = sql.deleteMap(rowid);
        port.run(map.sql, map.params);
        n += 1;
      }
      port.bumpRows(-n);
      return n;
    },

    search(query, k, { allow = null } = {}): VectorHit[] {
      port.open();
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
        const rows = port.all(plan.sql, plan.params) as Array<{ id: unknown; distance: unknown }>;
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

    viewAll() {
      port.open();
      const out = new Map<string, Float32Array>();
      const dim = port.dim();
      const q = sql.viewAll();
      for (const r of port.all(q.sql, q.params)) {
        const vec = port.decode(r.emb);
        if (port.keep(vec, dim)) out.set(String(r.id), vec);
      }
      return out;
    },

    gaps() {
      if (!port.tableExists('vec_map')) return { orphans: 0, missing: 0 };
      return {
        orphans: countOf(sql.gapsOrphans()),
        missing: countOf(sql.gapsMissing()),
      };
    },

    memoryRowsWithVectors(columns) {
      if (!columns.length) return [];
      if (!port.tableExists('vec_map')) return [];
      port.open();
      const q = sql.rowsWithVectors(columns);
      return port.all(q.sql, q.params).map((row) => port.readRow(row));
    },

    memoryRowsWithoutVectors(columns) {
      if (!columns.length) return [];
      if (!port.tableExists('vec_map')) return [];
      port.open();
      const q = sql.rowsWithoutVectors(columns);
      return port.all(q.sql, q.params);
    },

    orphanVectors() {
      if (!port.tableExists('vec_map')) return [];
      port.open();
      const q = sql.orphanVectors();
      return port.all(q.sql, q.params).map((row) => port.readRow(row));
    },

    checkpoint: () => port.checkpoint(),
    backupTo: (dstPath: string) => port.backupTo(dstPath),
    close: () => port.close(),
  };
}
