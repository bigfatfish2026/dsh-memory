#!/usr/bin/env node
/**
 * 人物消歧样本评测（S5 验收 a）。
 *
 * 样本：memory/person-eval-2026-11.jsonl，每行一条，人工标注：
 *   {id, kind, input:{name,scope,hints?}, expect:{entityId,path}, source}
 * 期望值来自种子（members.json / pc_player.json / speaker 正则），不是 resolve 自己的输出；
 * 脚本只负责读库跑 resolve 再和标注比对，不改库。
 *
 * 判定：entityId 与 path 都对才算过；准确率 < 0.95 或「鱼鱼 ↔ Jellyfish」混淆 > 0 即退出码 1。
 *
 * 用法：
 *   node scripts/eval-person-resolve.mjs                      # 默认库：按 DSH_MEMORY_BACKEND / auto 选后端（事实源 pg）
 *   node scripts/eval-person-resolve.mjs --db ~/fatfish/memory/memory.db  # 显式库文件 → 副本语义走 sqlite
 *   node scripts/eval-person-resolve.mjs --samples <file> --json
 */
import fs from 'node:fs';
import path from 'node:path';
import { openDb } from './lib/db.mjs';
import { personResolverOf } from '../lib/person-resolve.js';

const args = process.argv.slice(2);
const argOf = (name, dflt = '') => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith('--') ? args[i + 1] : dflt;
};
const asJson = args.includes('--json');
// 默认库交给 factory（事实源 pg）；显式 --db 是非默认路径，auto 会按副本语义走 sqlite。
const dbPath = argOf('db', '');
const samplePath = argOf('samples', path.resolve(import.meta.dirname, '../../../memory/person-eval-2026-11.jsonl'));

const YUYU = 99;
const JELLY = 141;
const rows = fs.readFileSync(samplePath, 'utf8')
  .split('\n')
  .map((line) => line.trim())
  .filter((line) => line && !line.startsWith('#'))
  .map((line, i) => {
    try {
      return JSON.parse(line);
    } catch (error) {
      throw new Error(`样本第 ${i + 1} 行不是合法 JSON：${String(error.message || error)}`);
    }
  });

const db = openDb(dbPath || null, { readOnly: true });
const resolver = personResolverOf(db);
const results = [];
const byKind = new Map();
const confusions = { expectYuyuGotJelly: 0, expectJellyGotYuyu: 0 };
for (const row of rows) {
  const input = row.input || {};
  const expect = row.expect || {};
  const got = await resolver.resolve(input.name, input.scope, input.hints || {});
  const ok = got.entityId === expect.entityId && got.path === expect.path;
  const kind = String(row.kind || 'unknown');
  const slot = byKind.get(kind) || { total: 0, pass: 0 };
  slot.total += 1;
  if (ok) slot.pass += 1;
  byKind.set(kind, slot);
  if (Number(expect.entityId) === YUYU && got.entityId === JELLY) confusions.expectYuyuGotJelly += 1;
  if (Number(expect.entityId) === JELLY && got.entityId === YUYU) confusions.expectJellyGotYuyu += 1;
  results.push({
    id: row.id, kind, ok,
    expect: `${expect.entityId}/${expect.path}`,
    got: `${got.entityId}/${got.path}`,
    input: `${input.name}@${input.scope}${input.hints ? ` ${JSON.stringify(input.hints)}` : ''}`,
    reason: got.reason,
    source: row.source,
  });
}
db.close();

const pass = results.filter((r) => r.ok).length;
const total = results.length;
const rate = total ? pass / total : 0;
const confusion = confusions.expectYuyuGotJelly + confusions.expectJellyGotYuyu;
const summary = {
  sample: samplePath,
  db: dbPath,
  total,
  pass,
  fail: total - pass,
  accuracy: Number(rate.toFixed(4)),
  confusions,
  byKind: Object.fromEntries([...byKind.entries()].map(([k, v]) => [k, `${v.pass}/${v.total}`])),
  failures: results.filter((r) => !r.ok).slice(0, 20),
};

if (asJson) {
  console.log(JSON.stringify(summary, null, 2));
} else {
  console.log(`样本 ${total} 条：通过 ${pass} / 失败 ${total - pass}，准确率 ${rate.toFixed(4)}`);
  console.log(`鱼鱼↔Jellyfish 混淆：${confusion}（期望 99 实得 141：${confusions.expectYuyuGotJelly}；期望 141 实得 99：${confusions.expectJellyGotYuyu}）`);
  console.log(`分组：${Object.entries(summary.byKind).map(([k, v]) => `${k} ${v}`).join('、')}`);
  for (const f of summary.failures) {
    console.log(`  FAIL ${f.id} ${f.input} 期望 ${f.expect} 实得 ${f.got}（${f.reason}）`);
  }
}
process.exitCode = rate >= 0.95 && confusion === 0 ? 0 : 1;
