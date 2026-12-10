#!/usr/bin/env node
/**
 * 手动补跑 S5 周指标：只读库，追加一行到 memory_person_metrics.log。
 *
 * 夜间链里由 compact 池的 person_metrics task 自动跑（ISO 周一次）；这个脚本给「周中想看一眼」
 * 或补跑用。口径与 src/person-metrics.ts 完全一致，不另写一份 SQL。
 *
 * 用法：
 *   node scripts/person-metrics.mjs                       # 默认库：按 DSH_MEMORY_BACKEND / auto 选后端（事实源 pg）
 *   node scripts/person-metrics.mjs --db /path/to/sqlite-copy.db  # 显式库文件 → 按副本语义走 sqlite
 *   node scripts/person-metrics.mjs --file /tmp/x.log --json
 */
import { openDb } from './lib/db.mjs';
import { computePersonMetrics, formatPersonMetrics, personMetricsFile, writePersonMetrics } from '../lib/person-metrics.js';

const args = process.argv.slice(2);
const argOf = (name, dflt = '') => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith('--') ? args[i + 1] : dflt;
};
// 默认库交给 factory（事实源 pg）；显式 --db 是非默认路径，auto 会按副本语义走 sqlite。
const dbPath = argOf('db', '');
const file = argOf('file', personMetricsFile());

const db = openDb(dbPath || null, { readOnly: true });
const metrics = computePersonMetrics(db);
db.close();
const written = writePersonMetrics(metrics, file);
if (args.includes('--json')) {
  console.log(JSON.stringify({ ...metrics, file: written }, null, 2));
} else {
  console.log(formatPersonMetrics(metrics));
  console.log(`写到：${written || '（写失败，只打了屏幕）'}`);
}
process.exitCode = written ? 0 : 1;
