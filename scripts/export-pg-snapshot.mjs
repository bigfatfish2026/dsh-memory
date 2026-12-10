#!/usr/bin/env node
/**
 * pg 事实源 → sqlite 快照文件（2026-12-10，t-mxhelkb9-vyb7 批次 2）。
 *
 * 副本类脚本（replay / bench / check-kysely）要一份 sqlite 副本才能跑；memory.db 已删，
 * 快照来源改成 pg。口径见 scripts/lib/snapshot.mjs。
 *
 * 用法：
 *   node scripts/export-pg-snapshot.mjs --out /tmp/memory-snapshot.db
 *   node scripts/export-pg-snapshot.mjs --out /tmp/memory-snapshot.db --no-vectors
 *   DSH_MEMORY_PG_SCHEMA=memory_v node scripts/export-pg-snapshot.mjs --out /tmp/v.db
 */
import { pathToFileURL } from 'node:url';
import fs from 'node:fs';
import path from 'node:path';
import { exportPgSnapshot } from './lib/snapshot.mjs';

const args = process.argv.slice(2);
function arg(name, fallback = '') {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith('--') ? args[i + 1] : fallback;
}

const OUT = arg('--out', '');
const VECTORS = !args.includes('--no-vectors');

async function main() {
  if (!OUT) {
    console.error('用法：node scripts/export-pg-snapshot.mjs --out <sqlite 路径> [--no-vectors]');
    process.exitCode = 2;
    return;
  }
  const started = Date.now();
  const info = exportPgSnapshot(OUT, { vectors: VECTORS, log: (line) => console.log(line) });
  const sizeMb = fs.statSync(info.path).size / 1024 / 1024;
  console.log(`[snapshot] 落盘 ${path.resolve(info.path)}（${sizeMb.toFixed(1)} MB，${Date.now() - started} ms）`);
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
