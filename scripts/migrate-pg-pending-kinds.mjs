#!/usr/bin/env node
/**
 * 把 pg 事实源 memory.pending_ops.kind 的 CHECK 补齐到 kind 注册表（2026-12-10）。
 *
 * 为什么需要这个脚本：sqlite 侧有 ensurePendingKinds() 自愈（老库 CHECK 不认新 kind 时
 * 用 12-step 重建），但 pg 侧那条路是 noop（pg 没有 sqlite_master，src/store/pg-backend.ts
 * 的 tableSql 直接返回 undefined）。所以每次往 KIND_DEFS 里加 kind，pg 库要单独补一次，
 * 否则 enqueue 会撞 pending_ops_kind_check，规划整轮报错。
 *
 * pg 支持直接改约束，不用重建表：
 *   ALTER TABLE memory.pending_ops DROP CONSTRAINT pending_ops_kind_check;
 *   ALTER TABLE memory.pending_ops ADD CONSTRAINT pending_ops_kind_check
 *     CHECK (kind = ANY (ARRAY[...]::text[]));
 *
 * 跑法：
 *   node scripts/migrate-pg-pending-kinds.mjs --dry-run   只打印现状与将执行的 SQL
 *   node scripts/migrate-pg-pending-kinds.mjs             真改（幂等：已齐就跳过）
 */
import { openDb } from './lib/db.mjs';
import { KIND_DEFS } from '../lib/kind-handlers.js';

const CONSTRAINT = 'pending_ops_kind_check';

function currentCheck(db) {
  const row = db.prepare(
    "select pg_get_constraintdef(oid) as d from pg_constraint where conrelid = 'memory.pending_ops'::regclass and conname = ?",
  ).get(CONSTRAINT);
  return row ? String(row.d) : '';
}

/** 从 `CHECK ((kind = ANY (ARRAY['a'::text, ...])))` 里抠出 kind 列表。 */
function kindsIn(def) {
  const out = [];
  for (const m of String(def).matchAll(/'([^']+)'::text/g)) out.push(m[1]);
  return out;
}

function main() {
  const dryRun = process.argv.includes('--dry-run');
  const db = openDb(null);
  if (db.kind !== 'pg') {
    console.log(`不是 pg 库（kind=${db.kind}），这个脚本只管 pg；sqlite 侧走 ensurePendingKinds 自愈`);
    db.close();
    return;
  }
  const wanted = KIND_DEFS.map((d) => String(d.kind));
  const before = currentCheck(db);
  const have = new Set(kindsIn(before));
  const missing = wanted.filter((k) => !have.has(k));
  console.log(`wanted=${wanted.length} 现有=${have.size} 缺=${missing.join(',') || '（无）'}`);
  if (!missing.length) {
    console.log('[skip] pg 的 pending_ops.kind CHECK 已覆盖注册表全部 kind');
    db.close();
    return;
  }
  const arraySql = `ARRAY[${wanted.map((k) => `'${k}'::text`).join(', ')}]`;
  const sqls = [
    `ALTER TABLE memory.pending_ops DROP CONSTRAINT IF EXISTS ${CONSTRAINT}`,
    `ALTER TABLE memory.pending_ops ADD CONSTRAINT ${CONSTRAINT} CHECK (kind = ANY (${arraySql}))`,
  ];
  if (dryRun) {
    console.log('[dry-run] 将执行：');
    for (const s of sqls) console.log(`  ${s};`);
    db.close();
    return;
  }
  db.exec('BEGIN;');
  try {
    for (const s of sqls) db.exec(`${s};`);
    db.exec('COMMIT;');
  } catch (error) {
    try { db.exec('ROLLBACK;'); } catch { /* 交给 pg */ }
    db.close();
    throw error;
  }
  const after = currentCheck(db);
  const afterKinds = kindsIn(after);
  console.log(`[ok] 补齐后 kind=${afterKinds.length}：${afterKinds.join(',')}`);
  const still = wanted.filter((k) => !afterKinds.includes(k));
  if (still.length) throw new Error(`补齐后仍缺：${still.join(',')}`);
  db.close();
}

main();
