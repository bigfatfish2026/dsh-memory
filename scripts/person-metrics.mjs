#!/usr/bin/env node
/**
 * 手动补跑 S5 周指标：只读库，追加一行到 memory_person_metrics.log。
 *
 * 夜间链里由 compact 池的 person_metrics task 自动跑（ISO 周一次）；这个脚本给「周中想看一眼」
 * 或补跑用。口径与 src/person-metrics.ts 完全一致，不另写一份 SQL。
 *
 * 用法：
 *   node scripts/person-metrics.mjs                       # 默认库 memory/memory.db
 *   node scripts/person-metrics.mjs --db /path/memory.db
 *   node scripts/person-metrics.mjs --file /tmp/x.log --json
 */
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { computePersonMetrics, formatPersonMetrics, personMetricsFile, writePersonMetrics } from '../lib/person-metrics.js';

const args = process.argv.slice(2);
const argOf = (name, dflt = '') => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith('--') ? args[i + 1] : dflt;
};
const dbPath = argOf('db', path.resolve(import.meta.dirname, '../../../memory/memory.db'));
const file = argOf('file', personMetricsFile());

const db = new DatabaseSync(dbPath, { readOnly: true });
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
