#!/usr/bin/env node
/**
 * F0 存量修正（2026-12-01，t-mx445iwq-lonb）：把 split_item 回队时被改写的
 * payload.source_id 改回 ''。
 *
 * 背景：recordSplitFailure 旧版整份重写 payload，队列键 split:<sha1 前16> 被塞进
 * source_id；消费端 partSourceOf 拿它拼出 sleep:split:split:<sha1>，回查父条必然 MISSING，
 * 同时 scope/tags/op/batch 也在那次重写里丢了（scope/tags 找不回来，只能记 unknown）。
 *
 * 只改 source_id 恰好等于 dedupe_key 的行：那才是「队列键冒充记忆 id」的证据。
 * 判断逐字节，不 trim、不 normalize。
 *
 *   node scripts/fix-split-payload-source-id.mjs [--db <path>]           # 只打印计划
 *   node scripts/fix-split-payload-source-id.mjs [--db <path>] --apply   # 真改
 */
import path from 'node:path';
import { openDb, resolveDbPath } from './lib/db.mjs';

export const DEFAULT_DB = resolveDbPath();

export const WHERE = "kind = 'split_item' AND status = 'pending' "
  + "AND dedupe_key LIKE 'split:%' AND json_extract(payload_json, '$.source_id') = dedupe_key";

/** 只改读到的这些行；单独导出 SQL 方便用例直接断言。 */
export const FIX_SQL = `UPDATE pending_ops SET payload_json = json_set(payload_json, '$.source_id', '') WHERE ${WHERE}`;

function parseArgs(argv) {
  const out = { db: DEFAULT_DB, apply: false, help: false };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--db') {
      out.db = path.resolve(argv[i + 1] || '');
      i += 1;
    } else if (arg.startsWith('--db=')) out.db = path.resolve(arg.slice(5));
    else if (arg === '--apply') out.apply = true;
    else if (arg === '--help' || arg === '-h') out.help = true;
    else throw new Error(`未知参数：${arg}`);
  }
  return out;
}

function counts(db) {
  const one = (sql) => Number(db.prepare(sql).get()?.n ?? 0);
  return {
    pendingSplit: one("SELECT count(*) AS n FROM pending_ops WHERE kind='split_item' AND status='pending'"),
    target: one(`SELECT count(*) AS n FROM pending_ops WHERE ${WHERE}`),
    queueKeyLeak: one(
      "SELECT count(*) AS n FROM pending_ops WHERE kind='split_item' "
      + "AND json_extract(payload_json, '$.source_id') LIKE 'split:%'",
    ),
  };
}

/** 迁移入口；测试可直接传一个已建表的 DatabaseSync。 */
export function fixSplitPayloadSourceId(db, { apply = false } = {}) {
  const before = counts(db);
  const changed = apply ? Number(db.prepare(FIX_SQL).run().changes) || 0 : 0;
  return { before, after: counts(db), changed, apply };
}

function main(argv) {
  const args = parseArgs(argv);
  if (args.help) {
    console.log('用法：node scripts/fix-split-payload-source-id.mjs [--db <path>] [--apply]');
    return 0;
  }
  const db = openDb(args.db);
  try {
    const out = fixSplitPayloadSourceId(db, { apply: args.apply });
    console.log(`库：${args.db}`);
    console.log(`pending split_item：${out.before.pendingSplit} → ${out.after.pendingSplit}`);
    console.log(`payload.source_id=dedupe_key（目标）：${out.before.target} → ${out.after.target}`);
    console.log(`payload.source_id LIKE 'split:%'：${out.before.queueKeyLeak} → ${out.after.queueKeyLeak}`);
    console.log(args.apply ? `已改 ${out.changed} 行` : 'dry-run：加 --apply 才写库');
    return 0;
  } finally {
    db.close();
  }
}

if (process.argv[1] && import.meta.url === `file://${path.resolve(process.argv[1])}`) {
  try {
    process.exitCode = main(process.argv.slice(2));
  } catch (error) {
    console.error(String(error?.stack || error));
    process.exitCode = 1;
  }
}
