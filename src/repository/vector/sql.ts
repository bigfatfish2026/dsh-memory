/**
 * vector 域的 SQL 定义（2026-12-12，repository 层重构第三步）。
 *
 * 这一层只写「查什么」：vec_items / vec_map 以及它们与 memories 的核对 SQL 都在这里
 * 出现一次，用 sqlite 写法（`?` 占位、裸标识符），不再让每个后端各抄一份。
 *
 * 与 Db 抽象的衔接（与 person / memory 域同形）：
 *   - 表名限定、标识符引号、pgvector 的写入/读取列转换由 `VectorSqlDialect` 提供，
 *     sqlite / pg 各自实现，SQL 里不出现 `if (backend === 'pg')`；
 *   - 近似检索的整句由 dialect 给（vec0 的 `MATCH ? AND k = ?` + 距离翻页
 *     与 pgvector 的 `<=>` + `LIMIT` 不是同一句，硬拼一份反而难读）；
 *   - pg 的 `$n` 占位与 schema 前缀由执行端口负责（pg-backend 的 dollarSql、
 *     repository/vector 的 kysely 端口），本文件不感知。
 *
 * 绑定值（rowid / 检索 k / 向量本身）由端口先转成该后端能绑的类型再传进来。
 */
import type { Row } from '../../store/types.js';

/** 一条待执行语句：文本 + 绑定参数。 */
export interface Stmt {
  sql: string;
  params: unknown[];
}

/** 方言差异面：表名、标识符、pgvector 的列转换，以及两句检索 SQL。 */
export interface VectorSqlDialect {
  /** 表名（pg 侧带 schema，sqlite 裸名）。 */
  tbl(name: string): string;
  /** 标识符（pg 侧给保留大小写的列加引号，sqlite 原样）。 */
  ident(name: string): string;
  /** 写入 embedding 的值表达式：sqlite `?`；pg `?::vector`。 */
  vecParam(): string;
  /** 读出 embedding 的列表达式：sqlite 原样；pg 加 `::text`。 */
  embRead(column: string): string;
  /** 首页候选（按距离升序，最多 k 条）；query / k 已由端口绑好。 */
  candidatesFirst(input: { query: unknown; k: unknown; allow: string[] | null }): Stmt;
  /** 带距离下界的翻页（vec0 需要；没有这一路的方言返回 null）。 */
  candidatesAfter(input: { query: unknown; k: unknown; allow: string[] | null; threshold: number }): Stmt | null;
}

/** vec_items / vec_map 全部共享 SQL。表名与方言函数只在这里出现。 */
export function vectorSqlOf(d: VectorSqlDialect) {
  const t = d.tbl;
  const id = d.ident;
  const cols = (columns: string[]): string => columns.map((c) => `m.${id(c)}`).join(', ');
  const count = (sql: string): Stmt => ({ sql, params: [] });

  return {
    rowsCount: (): Stmt => count(`SELECT count(*) AS ${id('n')} FROM ${t('vec_map')}`),

    nextRowid: (): Stmt => count(
      `SELECT coalesce(max(${id('rowid')}), 0) + 1 AS ${id('n')} FROM ${t('vec_map')}`,
    ),

    insertItem: (rowid: unknown, vec: unknown): Stmt => ({
      sql: `INSERT INTO ${t('vec_items')}(${id('rowid')}, ${id('embedding')}) VALUES (?, ${d.vecParam()})`,
      params: [rowid, vec],
    }),

    insertMap: (rowid: unknown, memoryId: string): Stmt => ({
      sql: `INSERT INTO ${t('vec_map')}(${id('rowid')}, ${id('id')}) VALUES (?, ?)`,
      params: [rowid, String(memoryId)],
    }),

    rowidOf: (memoryId: string): Stmt => ({
      sql: `SELECT ${id('rowid')} FROM ${t('vec_map')} WHERE ${id('id')} = ?`,
      params: [String(memoryId)],
    }),

    deleteItem: (rowid: unknown): Stmt => ({
      sql: `DELETE FROM ${t('vec_items')} WHERE ${id('rowid')} = ?`,
      params: [rowid],
    }),

    deleteMap: (rowid: unknown): Stmt => ({
      sql: `DELETE FROM ${t('vec_map')} WHERE ${id('rowid')} = ?`,
      params: [rowid],
    }),

    /** 孤儿向量：vec_map 里有、memories 里没有。 */
    gapsOrphans: (): Stmt => count(
      `SELECT count(*) AS ${id('n')} FROM ${t('vec_map')} v
        LEFT JOIN ${t('memories')} m ON m.${id('id')} = v.${id('id')}
       WHERE m.${id('id')} IS NULL`,
    ),

    /** 缺向量：memories 里有、vec_map 里没有。 */
    gapsMissing: (): Stmt => count(
      `SELECT count(*) AS ${id('n')} FROM ${t('memories')} m
        LEFT JOIN ${t('vec_map')} v ON v.${id('id')} = m.${id('id')}
       WHERE v.${id('id')} IS NULL`,
    ),

    rowsWithVectors: (columns: string[]): Stmt => count(
      `SELECT ${cols(columns)}, ${d.embRead(`i.${id('embedding')}`)} AS ${id('embedding')}
         FROM ${t('memories')} m JOIN ${t('vec_map')} v ON v.${id('id')} = m.${id('id')}
         JOIN ${t('vec_items')} i ON i.${id('rowid')} = v.${id('rowid')}
        ORDER BY m.${id('rowSeq')} ASC`,
    ),

    rowsWithoutVectors: (columns: string[]): Stmt => count(
      `SELECT ${cols(columns)}
         FROM ${t('memories')} m LEFT JOIN ${t('vec_map')} v ON v.${id('id')} = m.${id('id')}
        WHERE v.${id('id')} IS NULL ORDER BY m.${id('rowSeq')} ASC`,
    ),

    orphanVectors: (): Stmt => count(
      `SELECT v.${id('id')} AS ${id('id')}, ${d.embRead(`i.${id('embedding')}`)} AS ${id('embedding')},
              v.${id('rowid')} AS ${id('vecRowid')}
         FROM ${t('vec_map')} v JOIN ${t('vec_items')} i ON i.${id('rowid')} = v.${id('rowid')}
         LEFT JOIN ${t('memories')} m ON m.${id('id')} = v.${id('id')}
        WHERE m.${id('id')} IS NULL ORDER BY v.${id('rowid')} ASC`,
    ),

    viewAll: (): Stmt => count(
      `SELECT m.${id('id')} AS ${id('id')}, ${d.embRead(`v.${id('embedding')}`)} AS ${id('emb')}
         FROM ${t('vec_items')} v JOIN ${t('vec_map')} m ON m.${id('rowid')} = v.${id('rowid')}`,
    ),
  };
}

export type VectorSql = ReturnType<typeof vectorSqlOf>;

/** 查询结果里可能出现的行形状（只取向量域用到的字段）。 */
export interface VectorRow extends Row {
  id?: unknown;
  rowid?: unknown;
  distance?: unknown;
  emb?: unknown;
  embedding?: unknown;
  n?: unknown;
}
