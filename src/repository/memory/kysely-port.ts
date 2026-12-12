/**
 * Kysely 两种方言共用的 memory 执行端口（2026-12-12）。
 *
 * memories / memory_link 仓储用 sqlite 文本 SQL（`?` 占位）；这里把文本拆成
 * 「raw 段 + 绑定值」，交给 Kysely 的方言编译器出最终的 `?` / `$n`，所以
 * sqlite / pg 两个 Kysely 后端只差传进来的 Kysely 实例与方言面，不再各写一份 SQL。
 *
 * rawQuery 与 src/repository/person/kysely-port.ts 里的那份逐字同形：两个域各自
 * 闭包一份，避免仓储层互相 import；以后抽公共件时两处一起收。
 */
import { sql, type Kysely } from 'kysely';

/** 两个后端各有一份表形状类型；端口只要求能执行 raw 查询。 */
type AnyKysely = Kysely<any>;
import type { Row } from '../../store/types.js';
import type { MemoryAsyncPort } from './async.js';
import type { MemoryRunResult } from './sync.js';
import type { MemorySqlDialect } from './sql.js';

/** 把 `?` 占位文本编成 Kysely 的 raw + 参数交替片段。 */
function rawQuery(text: string, params: unknown[]) {
  const parts = text.split('?');
  const pieces: Array<ReturnType<typeof sql.val> | ReturnType<typeof sql.raw>> = [];
  for (let i = 0; i < parts.length; i += 1) {
    if (parts[i]) pieces.push(sql.raw(parts[i]));
    if (i < params.length) pieces.push(sql.val(params[i]));
  }
  return sql.join(pieces, sql.raw(''));
}

/** Kysely 后端的 memory 端口。 */
export function kyselyMemoryPort(input: {
  db: () => AnyKysely;
  dialect: MemorySqlDialect;
  tableExists: (name: string) => Promise<boolean>;
  columnNames: (table: string) => Promise<string[]>;
}): MemoryAsyncPort {
  const all = async (text: string, params: unknown[]): Promise<Row[]> => {
    const res = await rawQuery(text, params).execute(input.db());
    return res.rows as unknown as Row[];
  };
  return {
    dialect: input.dialect,
    all,
    async one(text, params) {
      const rows = await all(text, params);
      return rows[0];
    },
    async run(text, params): Promise<MemoryRunResult> {
      const res = await rawQuery(text, params).execute(input.db()) as unknown as {
        numAffectedRows?: bigint | number; insertId?: bigint | number;
      };
      return {
        changes: Number(res.numAffectedRows ?? 0) || 0,
        lastInsertRowid: Number(res.insertId ?? 0) || 0,
      };
    },
    tableExists: input.tableExists,
    columnNames: input.columnNames,
  };
}
