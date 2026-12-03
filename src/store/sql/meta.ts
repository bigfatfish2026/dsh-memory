/**
 * meta 仓储的逻辑查询定义（2026-12-03，t-mx71b0xm-4fsi）。
 *
 * 这里只描述「查什么」，不出现方言文本、不出现 ?/$n、不出现 LIMIT 语法差异；
 * 交给 dialect/compiler 用 Kysely 的 Sqlite/Postgres adapter 各自 compile。
 */
import type { Kysely, SelectQueryBuilder } from 'kysely';
import type { StoreDb } from './types.js';

/** 取一个 meta 键（最多一行）。 */
export function metaGet(db: Kysely<StoreDb>, key: string): SelectQueryBuilder<StoreDb, 'meta', { value: string | null }> {
  return db.selectFrom('meta').select(['value']).where('key', '=', String(key)).limit(1);
}

/** upsert 一个 meta 键；返回写入后的行。 */
export function metaSet(db: Kysely<StoreDb>, key: string, value: string) {
  return db.insertInto('meta')
    .values({ key: String(key), value: String(value) })
    .onConflict((oc) => oc.column('key').doUpdateSet({ value: String(value) }))
    .returning(['key', 'value']);
}

/** meta 表行数（诊断用）。 */
export function metaCount(db: Kysely<StoreDb>) {
  return db.selectFrom('meta').select((eb) => eb.fn.countAll<number>().as('n'));
}
