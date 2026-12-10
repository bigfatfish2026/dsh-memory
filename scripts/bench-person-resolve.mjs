#!/usr/bin/env node
/**
 * S4 验收探针：resolve 性能 + Jellyfish 一次带回（稿 §10-2、§10-4）。
 *
 * 三件事：
 *   1) 冷加载 / 热缓存 / 缓存失效三种状态的 resolve 耗时（p50 / p95 / max）；
 *   2) 模拟一批抽取：32 次 resolve（8 条 × 4 人）的总耗时，对照 10ms 预算；
 *   3) --probe：把「Jellyfish也是鱼」「鱼鱼」的解析结果、名字、openid、团/角色、记忆数打出来，
 *      再按名字查一次 entityIdsForQuery + memoryIdsOf，看反查能带回多少条。
 *
 * 失效测试不碰真库：把 memory.db 拷到临时目录，插一行 person_names 再测下一次 resolve。
 *
 * 用法：
 *   node scripts/bench-person-resolve.mjs [--db /path/to/sqlite-copy.db] [--probe] [--n 200]
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { materializeReplica } from './lib/snapshot.mjs';
import { PersonResolver, resolvePerson } from '../lib/person-resolve.js';

function pct(sorted, p) {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

function stats(list) {
  const sorted = list.slice().sort((a, b) => a - b);
  return {
    n: sorted.length,
    p50: pct(sorted, 0.5),
    p95: pct(sorted, 0.95),
    max: sorted[sorted.length - 1] || 0,
    avg: Number((sorted.reduce((s, v) => s + v, 0) / (sorted.length || 1)).toFixed(3)),
  };
}

/** PersonResolver 的 loadIndex / resolve 都是 async（src/person-resolve.ts:185/:388），必须 await。 */
async function time(fn) {
  const t0 = process.hrtime.bigint();
  const out = await fn();
  const ms = Number(process.hrtime.bigint() - t0) / 1e6;
  return { ms, out };
}

/** 开库走 src/db 适配器：--db 指定副本 → sqlite，默认路径跟事实源走 pg。 */
function open(dbPath) {
  const db = openDb(dbPath || null, { readOnly: true });
  db.exec('PRAGMA busy_timeout = 5000;');
  return db;
}

/** 库里真实的人名样本：person_names 里按 (kind, scope) 各取几条，覆盖 identifier/name/歧义。 */
function nameSamples(db, n) {
  const rows = db.prepare(
    `SELECT display, scope FROM person_names WHERE entity_id IS NOT NULL ORDER BY id LIMIT ?`,
  ).all(Number(n));
  const names = rows.map((r) => ({ name: String(r.display), scope: String(r.scope) }));
  return names.length ? names : [{ name: 'Jellyfish也是鱼', scope: 'global' }];
}

async function bench(db, names, rounds) {
  const resolver = new PersonResolver(db);
  const cold = (await time(() => resolver.loadIndex({ force: true }))).ms;
  // 热路径：版本查询 + 命中缓存
  const hot = [];
  for (let r = 0; r < rounds; r += 1) {
    for (const s of names) hot.push((await time(() => resolver.resolve(s.name, s.scope))).ms);
  }
  // 一批抽取的形态：8 条记忆 × 每人 4 个候选 = 32 次
  const batch = [];
  for (let b = 0; b < rounds; b += 1) {
    batch.push((await time(async () => {
      for (let i = 0; i < 8; i += 1) {
        for (const s of names.slice(0, 4)) await resolver.resolve(s.name, s.scope);
      }
    })).ms);
  }
  return { cold, hot: stats(hot), batch: stats(batch) };
}

/** 在临时副本上量「写一行名字 → 下次 resolve 重载索引」的成本。 */
async function benchInvalidation(dbPath, rounds = 20) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-pr-bench-'));
  const copy = path.join(dir, 'memory.db');
  // 失效测试要可写副本：dbPath 是现存 sqlite 文件就拷，memory.db 已删就从 pg 导快照。
  materializeReplica(dbPath, copy);
  const db = openDb(copy);
  db.exec('PRAGMA busy_timeout = 5000;');
  const resolver = new PersonResolver(db);
  await resolver.loadIndex({ force: true });
  const times = [];
  const victim = db.prepare("SELECT id, display FROM person_names WHERE entity_id IS NOT NULL LIMIT 1").get();
  const display = String(victim?.display || 'bench-name');
  try {
    for (let i = 0; i < rounds; i += 1) {
      db.prepare(
        `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
         VALUES(?, 's:bench', ?, ?, 'alias', 'bench', 0.5, '', '')`,
      ).run(Number(victim?.id || 1), `bench-${i}`, `${display}${i}`);
      times.push((await time(() => resolver.resolve(display, 'global'))).ms);
    }
  } finally {
    try {
      db.close();
      fs.rmSync(dir, { recursive: true, force: true });
    } catch { /* 临时目录清不掉不影响结论 */ }
  }
  return stats(times);
}

async function probe(dbPath) {
  const db = open(dbPath);
  try {
    const out = [];
    for (const name of ['Jellyfish也是鱼', '鱼鱼', '凯瑟琳-库珀']) {
      const r = await resolvePerson(db, name, 'global');
      const resolver = new PersonResolver(db);
      const profile = r.entityId !== null ? await resolver.profile(r.entityId) : null;
      const ids = await resolver.entityIdsForQuery(name);
      const memIds = await resolver.memoryIdsOf(ids);
      out.push({
        query: name,
        path: r.path,
        entityId: r.entityId,
        display: profile?.display || '',
        names: profile ? [...new Set(profile.names.map((n) => n.display))] : [],
        identifiers: maskIdentifiers(profile?.identifiers),
        camps: profile ? [...new Set(profile.plays.map((p) => p.campId).filter(Boolean))] : [],
        roles: profile ? profile.plays.map((p) => `${p.campId}:${p.role}`) : [],
        memCount: profile?.memCount ?? 0,
        reverseEntityIds: ids,
        reverseMemoryIds: memIds.length,
        candidates: r.candidates.map((c) => `${c.display}@${c.scope}`),
      });
    }
    return out;
  } finally {
    db.close();
  }
}

/** 标识符脱敏：只留 namespace 与条数，key 不进日志（审计 P1 开放标识符）。 */
export function maskIdentifiers(identifiers) {
  const byNamespace = new Map();
  for (const i of identifiers || []) {
    const ns = String(i?.namespace ?? '');
    byNamespace.set(ns, (byNamespace.get(ns) || 0) + 1);
  }
  return [...byNamespace.entries()].map(([namespace, count]) => ({ namespace, count }));
}

export async function main() {
  const argv = process.argv.slice(2);
  const argOf = (k) => (argv.includes(k) ? argv[argv.indexOf(k) + 1] : null);
  const dbPath = path.resolve(argOf('--db') || resolveDbPath());
  const n = Number(argOf('--n')) || 200;
  const rounds = Number(argOf('--rounds')) || 20;
  const db = open(dbPath);
  let res;
  try {
    const names = nameSamples(db, 4);
    console.log(`库：${dbPath}`);
    console.log(`样本：${names.map((s) => `${s.name}@${s.scope}`).join(' / ')}`);
    res = await bench(db, names, rounds);
    console.log(`冷加载索引：${res.cold.toFixed(2)}ms`);
    console.log(`热路径 resolve（${res.hot.n} 次）：p50=${res.hot.p50.toFixed(3)}ms p95=${res.hot.p95.toFixed(3)}ms max=${res.hot.max.toFixed(3)}ms avg=${res.hot.avg}ms`);
    console.log(`一批抽取 32 次 resolve（${res.batch.n} 批）：p50=${res.batch.p50.toFixed(3)}ms p95=${res.batch.p95.toFixed(3)}ms max=${res.batch.max.toFixed(3)}ms`);
  } finally {
    db.close();
  }
  const inv = await benchInvalidation(dbPath, rounds);
  console.log(`缓存失效（每次写一行名字后第一次 resolve）：p50=${inv.p50.toFixed(3)}ms p95=${inv.p95.toFixed(3)}ms max=${inv.max.toFixed(3)}ms`);
  console.log(`判定：热路径 p95 ${res.hot.p95 < 10 ? '<' : '>='} 10ms；一批 32 次 p95 ${res.batch.p95 < 10 ? '<' : '>='} 10ms`);
  if (argv.includes('--probe')) {
    for (const p of await probe(dbPath)) {
      console.log('---');
      console.log(`query=${p.query} path=${p.path} entityId=${p.entityId} display=${p.display}`);
      console.log(`  名字 ${p.names.length} 个：${p.names.join(' / ')}`);
      console.log(`  标识 ${p.identifiers.reduce((n, x) => n + x.count, 0)} 个：${p.identifiers.map((x) => `${x.namespace} ${x.count}`).join(' / ')}`);
      console.log(`  团 ${p.camps.length} 个 / 角色 ${p.roles.length} 个：${p.roles.slice(0, 20).join(' / ')}`);
      console.log(`  挂载记忆 ${p.memCount} 条；反查实体 ${p.reverseEntityIds.length} 个、记忆 ${p.reverseMemoryIds} 条`);
      if (p.candidates.length) console.log(`  候选：${p.candidates.join(' / ')}`);
    }
  }
  return { res, inv };
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
