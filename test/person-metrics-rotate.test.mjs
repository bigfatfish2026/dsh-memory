/**
 * 人物指标日志自轮转（2026-12-17，票 t-mxrgadtn-l8l3）。
 *
 * 背景：memory_person_metrics.log 原来注释写「轮转交给 logrotate」，可日志目录跟着
 * DSH_MEMORY_LOG_DIR 走，root 的 /etc/logrotate.d 白名单管不到，文件只增不减。
 * 现在 writePersonMetrics 写前调 store/log.ts 的 rotateIfNeeded，阈值与份数跟检索日志
 * 同档：超 RECALL_LOG_MAX_BYTES（5MB）滚成 .1/.2/.3，只留 RECALL_LOG_KEEP（3）份。
 *
 * 钉四件事：
 *   1. 本体超 5MB 时写一行会滚成 .1，本体只剩新写的那一行（整行，不切半）；
 *   2. 已有 .1 会被挤到 .2（链式改名，不是覆盖）；
 *   3. 没超阈值不滚，.1 不出现；
 *   4. 滚完 appendFileSync 照常能写，第二次写落在重建的本体里。
 *
 * 全程 tmpdir，不碰真实日志目录、不联网。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { writePersonMetrics } from '../lib/person-metrics.js';
import { RECALL_LOG_KEEP, RECALL_LOG_MAX_BYTES } from '../lib/store/log.js';

const METRICS = {
  week: '2026-W51',
  ambiguous: 3,
  needs_confirm: 2,
  person_issue: 1,
  resolved: 40,
  unresolved_rate: 0.0244,
  pending_names: 0,
  persons: 12,
};

function tmpLog() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-person-metrics-rotate-'));
  return path.join(dir, 'memory_person_metrics.log');
}

/** 读一份日志的行；文件不存在返回 null。 */
function linesOf(file) {
  if (!fs.existsSync(file)) return null;
  const raw = fs.readFileSync(file, 'utf8');
  assert.ok(raw.endsWith('\n'), `${path.basename(file)} 每行都应该换行结尾，不能切半`);
  return raw.split('\n').filter((l) => l.trim());
}

test('本体超 5MB 时写一行滚成 .1，本体只剩新行且能继续追加', () => {
  const file = tmpLog();
  const padding = 'x'.repeat(RECALL_LOG_MAX_BYTES + 1);
  fs.writeFileSync(file, `${padding}\n`);

  const written = writePersonMetrics(METRICS, file, new Date('2026-12-17T11:00:00Z'));
  assert.equal(written, file, '写成功要返回路径');
  assert.equal(fs.existsSync(`${file}.1`), true, '超限应滚出 .1');
  assert.equal(fs.existsSync(`${file}.2`), false, '这次只滚一份');

  const body = linesOf(file);
  assert.equal(body.length, 1, '轮转后本体只留新写的一行');
  assert.match(body[0], /^\[2026-12-17T11:00:00\.000Z\] \[person-metrics\] week=2026-W51 ambiguous=3 /);
  assert.equal(fs.readFileSync(`${file}.1`, 'utf8'), `${padding}\n`, '.1 是滚走前的原文');

  // 滚完 append 仍能正常写新行
  writePersonMetrics({ ...METRICS, ambiguous: 4 }, file, new Date('2026-12-17T11:01:00Z'));
  const after = linesOf(file);
  assert.equal(after.length, 2, '轮转后第二次写要落在重建的本体里');
  assert.match(after[1], /ambiguous=4 /);
  assert.equal(RECALL_LOG_KEEP, 3);
  assert.equal(RECALL_LOG_MAX_BYTES, 5 * 1024 * 1024);
});

test('链式改名：已有 .1 被挤到 .2，最老的 .3 让位', () => {
  const file = tmpLog();
  fs.writeFileSync(file, `${'y'.repeat(RECALL_LOG_MAX_BYTES + 1)}\n`);
  fs.writeFileSync(`${file}.1`, 'old-1\n');
  fs.writeFileSync(`${file}.2`, 'old-2\n');

  writePersonMetrics(METRICS, file, new Date('2026-12-17T11:00:00Z'));
  assert.equal(fs.readFileSync(`${file}.2`, 'utf8'), 'old-1\n', '.1 应被挤到 .2');
  assert.equal(fs.readFileSync(`${file}.3`, 'utf8'), 'old-2\n', '.2 应被挤到 .3');
  assert.match(fs.readFileSync(`${file}.1`, 'utf8'), /^y+\n$/, '新滚进来的原文落在 .1');
});

test('没超阈值不轮转，文件不存在也不报错', () => {
  const file = tmpLog();
  const written = writePersonMetrics(METRICS, file);
  assert.equal(written, file);
  assert.equal(fs.existsSync(`${file}.1`), false, '首写不该产生 .1');
  assert.equal(linesOf(file).length, 1);
});
