/**
 * memory 域的 SQL 定义（2026-12-12，repository 层重构第二步）。
 *
 * 这一层只写「查什么」：memories / memory_link 的全部 SQL 文本都在这里出现一次，
 * 用 sqlite 方言写（`?` 占位、裸标识符），不再让每个后端各抄一份。
 *
 * 与 Db 抽象的衔接（与 person 域同形）：
 *   - 表名限定与标识符引号由 `MemorySqlDialect` 提供，sqlite / pg 各自实现，
 *     SQL 里不出现 `if (backend === 'pg')`；
 *   - pg 的 `$n` 占位与 schema 前缀由执行端口负责（pg-backend 的 dollarSql、
 *     repository/memory/kysely-port 的 rawQuery），本文件不感知；
 *   - 动态列名（loadAll / findById / listFiltered …）一律过 `ident`，
 *     pg 的 camelCase 列（rowSeq / updatedAt / validTo …）才不会折成小写。
 */
import type { Row } from '../../store/types.js';

/** 一条待执行语句：文本 + 绑定参数。 */
export interface Stmt {
  sql: string;
  params: unknown[];
}

/** 方言差异面：SQL 里只调这两个函数，不写 db 判断。 */
export interface MemorySqlDialect {
  /** 表名（pg 侧带 schema，sqlite 裸名）。 */
  tbl(name: string): string;
  /** 标识符（pg 侧给保留大小写的列加引号，sqlite 原样）。 */
  ident(name: string): string;
}

/** `?, ?, ?`。 */
export function placeholders(count: number): string {
  return Array.from({ length: count }, () => '?').join(', ');
}

/** 列名列表，逐个过方言的 ident。 */
export function columnList(d: MemorySqlDialect, columns: string[]): string {
  return columns.map((c) => d.ident(c)).join(', ');
}

/** memories 表全部 SQL。表名与方言函数只在这里出现。 */
export function memorySqlOf(d: MemorySqlDialect) {
  const t = d.tbl;
  const id = d.ident;
  const cols = (list: string[]): string => columnList(d, list);
  const mem = (): string => t('memories');

  return {
    /* ───────────────────────────── 读写与取号 ───────────────────────────── */

    loadAll: (columns: string[]): Stmt => ({
      sql: `SELECT ${cols(columns)} FROM ${mem()} ORDER BY ${id('rowSeq')}, ${id('id')}`,
      params: [],
    }),

    /** UPSERT 的列集由调用方给（老库可能少 scope 一列）；id 冲突时整行覆盖。 */
    upsert: (row: Record<string, unknown>, columns: string[]): Stmt => {
      const updates = columns
        .filter((c) => c !== 'id')
        .map((c) => `${id(c)} = excluded.${id(c)}`)
        .join(', ');
      return {
        sql: `INSERT INTO ${mem()} (${cols(columns)})
              VALUES (${placeholders(columns.length)})
              ON CONFLICT (${id('id')}) DO UPDATE SET ${updates || `${id('id')} = excluded.${id('id')}`}`,
        params: columns.map((c) => row[c] ?? null),
      };
    },

    allocRowSeq: (): Stmt => ({
      sql: `SELECT COALESCE(MAX(${id('rowSeq')}), 0) + 1 AS n FROM ${mem()}`,
      params: [],
    }),

    rowSeqOf: (memoryId: string): Stmt => ({
      sql: `SELECT ${id('rowSeq')} FROM ${mem()} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    count: (): Stmt => ({ sql: `SELECT count(*) AS n FROM ${mem()}`, params: [] }),

    countActive: (): Stmt => ({
      sql: `SELECT count(*) AS n FROM ${mem()} WHERE coalesce(${id('status')},'') IN ('','active')`,
      params: [],
    }),

    findById: (memoryId: string, columns: string[]): Stmt => ({
      sql: `SELECT ${cols(columns)} FROM ${mem()} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    findByIds: (memoryIds: string[], columns: string[]): Stmt => {
      const list = memoryIds.map(String);
      return {
        sql: `SELECT ${cols(columns)} FROM ${mem()} WHERE ${id('id')} IN (${placeholders(list.length)})`,
        params: list,
      };
    },

    rowsByIds: (memoryIds: string[]): Stmt => {
      const list = memoryIds.map(String);
      return {
        sql: `SELECT * FROM ${mem()} WHERE ${id('id')} IN (${placeholders(list.length)})`,
        params: list,
      };
    },

    rowsBySource: (source: string, columns: string[]): Stmt => ({
      sql: `SELECT ${cols(columns)} FROM ${mem()} WHERE ${id('source')} = ? ORDER BY ${id('rowSeq')}, ${id('id')}`,
      params: [String(source)],
    }),

    gateRows: (): Stmt => ({
      sql: `SELECT ${cols(['id', 'text', 'entities', 'ts', 'status'])} FROM ${mem()}`,
      params: [],
    }),

    allIdText: (): Stmt => ({
      sql: `SELECT ${cols(['id', 'text'])} FROM ${mem()}`,
      params: [],
    }),

    allIdTextStatus: (): Stmt => ({
      sql: `SELECT ${cols(['id', 'text', 'status'])} FROM ${mem()}`,
      params: [],
    }),

    textById: (memoryId: string): Stmt => ({
      sql: `SELECT ${id('text')} FROM ${mem()} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    statusById: (memoryId: string): Stmt => ({
      sql: `SELECT ${id('status')} FROM ${mem()} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    valueOf: (memoryId: string, column: string): Stmt => ({
      sql: `SELECT ${id(column)} AS v FROM ${mem()} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    /* ───────────────────────────── 状态机 ───────────────────────────── */

    setStatus: (memoryId: string, status: string, reason: string, updatedAt: string): Stmt => ({
      sql: `UPDATE ${mem()} SET ${id('status')} = ?, ${id('reason')} = ?, ${id('updatedAt')} = ? WHERE ${id('id')} = ?`,
      params: [status, reason, updatedAt, String(memoryId)],
    }),

    /** CAS：只有当前 status 等于 expected 才改。 */
    setStatusIf: (memoryId: string, expected: string, status: string, reason: string | null, updatedAt: string): Stmt => ({
      sql: `UPDATE ${mem()} SET ${id('status')} = ?, ${id('reason')} = ?, ${id('updatedAt')} = ? WHERE ${id('id')} = ? AND ${id('status')} = ?`,
      params: [status, reason, updatedAt, String(memoryId), expected],
    }),

    writeReview: (input: { id: string; status: string; reason: string; updatedAt: string; extra: string | null }): Stmt => ({
      sql: `UPDATE ${mem()} SET ${id('status')} = ?, ${id('reason')} = ?, ${id('updatedAt')} = ?, ${id('extra')} = ? WHERE ${id('id')} = ?`,
      params: [input.status, input.reason, input.updatedAt, input.extra, String(input.id)],
    }),
    /** 召回命中批量记效用：useCount+1、lastUsedAt=now（一条 UPDATE，别逐条写）。 */
    bumpUse: (memoryIds: string[], lastUsedAt: string): Stmt => {
      const list = memoryIds.map(String);
      return {
        sql: `UPDATE ${mem()} SET ${id('useCount')} = COALESCE(${id('useCount')}, 0) + 1, ${id('lastUsedAt')} = ?
              WHERE ${id('id')} IN (${placeholders(list.length)})`,
        params: [String(lastUsedAt), ...list],
      };
    },


    reviewObservation: (memoryId: string, input: {
      status: string; reason: string; validTo: string | null; updatedAt: string; extra: string | null;
    }): Stmt => ({
      sql: `UPDATE ${mem()} SET ${id('status')} = ?, ${id('reason')} = ?, ${id('validTo')} = ?, ${id('updatedAt')} = ?, ${id('extra')} = ?
            WHERE ${id('id')} = ? AND lower(${id('status')}) = 'pending_review'`,
      params: [input.status, input.reason, input.validTo, input.updatedAt, input.extra, String(memoryId)],
    }),

    /* ───────────────────────────── 扫描与过滤 ───────────────────────────── */

    rowsByTypeStatus: (type: string, statuses: string[]): Stmt => {
      const list = statuses.map((s) => s.toLowerCase());
      return {
        sql: `SELECT * FROM ${mem()} WHERE ${id('type')} = ? AND lower(${id('status')}) IN (${placeholders(list.length)})`,
        params: [String(type), ...list],
      };
    },

    activeIdsOf: (memoryIds: string[]): Stmt => {
      const list = memoryIds.map(String);
      return {
        sql: `SELECT ${cols(['id', 'status'])} FROM ${mem()} WHERE ${id('id')} IN (${placeholders(list.length)})`,
        params: list,
      };
    },

    /** 只读阅读器的过滤列表：status 空串/NULL 按 active 算。 */
    listFiltered: (columns: string[], where: string[], params: unknown[], limit: number | null): Stmt => {
      if (!columns.length) throw new Error('columns 不能为空');
      let sql = `SELECT ${cols(columns)} FROM ${mem()}`;
      if (where.length) sql += ` WHERE ${where.join(' AND ')}`;
      sql += ` ORDER BY ${id('rowSeq')} ASC`;
      if (limit !== null) {
        sql += ' LIMIT ?';
        params.push(limit);
      }
      return { sql, params };
    },

    /** listFiltered / countFiltered 共用的过滤条件。 */
    filterWhere: (status: string | null | undefined, type: string | null | undefined): { where: string[]; params: unknown[] } => {
      const where: string[] = [];
      const params: unknown[] = [];
      if (status !== null && status !== undefined && status !== '') {
        where.push(`COALESCE(NULLIF(${id('status')}, ''), 'active') = ?`);
        params.push(String(status));
      }
      if (type !== null && type !== undefined && type !== '') {
        where.push(`${id('type')} = ?`);
        params.push(String(type));
      }
      return { where, params };
    },

    countFiltered: (where: string[], params: unknown[]): Stmt => {
      let sql = `SELECT count(*) AS c FROM ${mem()}`;
      if (where.length) sql += ` WHERE ${where.join(' AND ')}`;
      return { sql, params };
    },
  };
}

export type MemorySql = ReturnType<typeof memorySqlOf>;

/** memory_link 的全部 SQL。 */
export function linkSqlOf(d: MemorySqlDialect) {
  const t = d.tbl;
  const id = d.ident;
  const link = (): string => t('memory_link');

  return {
    targetActive: (memoryId: string): Stmt => ({
      sql: `SELECT ${id('status')} FROM ${t('memories')} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    evidenceOf: (observationId: string): Stmt => ({
      sql: `SELECT ${id('dst')} FROM ${link()} WHERE ${id('src')} = ? AND ${id('rel')} = 'derived_from'
            ORDER BY ${id('created_ts')}, ${id('dst')}`,
      params: [String(observationId)],
    }),

    /** 唯一键冲突时忽略（sqlite / pg 同写法）。 */
    insertEdge: (input: {
      src: string; dst: string; rel: string; origin: string; attrKey: string; ts: string; createdTs: number;
    }): Stmt => ({
      sql: `INSERT INTO ${link()}(${id('src')}, ${id('dst')}, ${id('rel')}, ${id('origin')}, ${id('attr_key')}, ${id('ts')}, ${id('created_ts')})
            VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
      params: [input.src, input.dst, input.rel, input.origin, input.attrKey, input.ts, input.createdTs],
    }),

    delete: (observationId: string, evidenceId: string, rel: string): Stmt => ({
      sql: `DELETE FROM ${link()} WHERE ${id('src')} = ? AND ${id('dst')} = ? AND ${id('rel')} = ?`,
      params: [String(observationId), String(evidenceId), String(rel)],
    }),

    move: (observationId: string, from: string, to: string, rel: string): Stmt => ({
      sql: `UPDATE ${link()} SET ${id('dst')} = ? WHERE ${id('src')} = ? AND ${id('dst')} = ? AND ${id('rel')} = ?`,
      params: [String(to), String(observationId), String(from), String(rel)],
    }),

    deleteOf: (observationId: string): Stmt => ({
      sql: `DELETE FROM ${link()} WHERE ${id('src')} = ? AND ${id('rel')} = 'derived_from'`,
      params: [String(observationId)],
    }),

    observationsOf: (evidenceIds: string[], rel: string): Stmt => {
      const list = evidenceIds.map(String);
      return {
        sql: `SELECT DISTINCT ${id('src')} FROM ${link()} WHERE ${id('rel')} = ? AND ${id('dst')} IN (${placeholders(list.length)})`,
        params: [String(rel), ...list],
      };
    },

    touching: (memoryIds: string[]): Stmt => {
      const list = memoryIds.map(String);
      const marks = placeholders(list.length);
      return {
        sql: `SELECT ${id('src')}, ${id('dst')}, ${id('rel')} FROM ${link()}
              WHERE ${id('src')} IN (${marks}) OR ${id('dst')} IN (${marks})`,
        params: [...list, ...list],
      };
    },

    edgesOf: (src: string, rel: string): Stmt => ({
      sql: `SELECT ${id('dst')}, ${id('origin')} FROM ${link()} WHERE ${id('src')} = ? AND ${id('rel')} = ?`,
      params: [String(src), String(rel)],
    }),

    /** origin 为空表示不限来源（与 LinkRepository 契约一致）。 */
    deleteMatching: (src: string, dst: string, rel: string, origin: string | null | undefined): Stmt => {
      const who = String(origin ?? '').trim();
      return who
        ? {
          sql: `DELETE FROM ${link()} WHERE ${id('src')} = ? AND ${id('dst')} = ? AND ${id('rel')} = ? AND ${id('origin')} = ?`,
          params: [String(src), String(dst), String(rel), who],
        }
        : {
          sql: `DELETE FROM ${link()} WHERE ${id('src')} = ? AND ${id('dst')} = ? AND ${id('rel')} = ?`,
          params: [String(src), String(dst), String(rel)],
        };
    },

    evidenceRows: (observationIds: string[]): Stmt => {
      const list = observationIds.map(String);
      return {
        sql: `SELECT * FROM ${link()} WHERE ${id('rel')} = 'derived_from' AND ${id('src')} IN (${placeholders(list.length)})`,
        params: list,
      };
    },
  };
}

export type LinkSql = ReturnType<typeof linkSqlOf>;

/** 行 → 数字（缺省 0），给 count 类语句用。 */
export function numberColumn(row: Row | undefined, key = 'n'): number {
  const n = Number(row?.[key] ?? 0);
  return Number.isFinite(n) ? n : 0;
}
