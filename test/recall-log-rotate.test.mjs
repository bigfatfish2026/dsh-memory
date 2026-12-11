/**
 * 检索日志按大小轮转（2026-12-11，票 t-mxi8dwdu-2h46）。
 *
 * 背景：memory_recall.log 只按 8MB 滚一份 .1，5545 行 / 2.4MB 的现场一直不滚，
 * grep 要扫全量。现在改成「超 5MB 滚 .1/.2/.3，保留 3 份」，阈值与份数可配。
 *
 * 钉四件事：
 *   1. 轮转是链式的：本体→.1、.1→.2、.2→.3，最老的 .3 被丢；
 *   2. keep=1 时只留一份，行为跟旧版一致；
 *   3. 行不被切半：每份都是完整 JSONL，每行能 parse；
 *   4. 文件不存在 / 没超限时不 rename（rotateIfNeeded 返回 false）。
 *
 * 全程 tmpdir，不碰真实日志目录、不联网。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {
  logRecall,
  rotateIfNeeded,
  RECALL_LOG_KEEP,
  RECALL_LOG_MAX_BYTES,
} from '../lib/store/log.js';

function tmpLog() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-recall-rotate-'));
  return path.join(dir, 'memory_recall.log');
}

/** 读一份日志里的 q 序列；文件不存在返回 null。 */
function qsOf(file) {
  if (!fs.existsSync(file)) return null;
  const raw = fs.readFileSync(file, 'utf8');
  assert.ok(raw.endsWith('\n'), `${path.basename(file)} 每行都应该换行结尾，不能切半`);
  const lines = raw.split('\n').filter((l) => l.trim());
  return lines.map((l) => JSON.parse(l).q); // 半行 JSON 在这里就会抛
}

/** 写 n 条带序号的记录，每条 ~45 字节，10 字节阈值下每写一条都会触发轮转。 */
function writeMany(file, tags, cfg = {}) {
  for (const q of tags) logRecall({ recallLogFile: file, ...cfg }, { q });
}

test('链式轮转：本体→.1→.2→.3，只留 3 份', () => {
  const file = tmpLog();
  writeMany(file, ['e1', 'e2', 'e3', 'e4', 'e5'], { recallLogMaxBytes: 10, recallLogKeep: 3 });

  assert.deepEqual(qsOf(file), ['e5'], '本体只留最后写的那条');
  assert.deepEqual(qsOf(`${file}.1`), ['e4']);
  assert.deepEqual(qsOf(`${file}.2`), ['e3']);
  assert.deepEqual(qsOf(`${file}.3`), ['e2'], '.3 是最老的一份');
  assert.equal(fs.existsSync(`${file}.4`), false, '保留 3 份，不许出现 .4');
  assert.deepEqual(qsOf(`${file}.3`).includes('e1'), false, 'e1 已被挤掉');
});

test('keep=1 时只留一份，跟旧版行为一致', () => {
  const file = tmpLog();
  writeMany(file, ['e1', 'e2', 'e3'], { recallLogMaxBytes: 10, recallLogKeep: 1 });

  assert.deepEqual(qsOf(file), ['e3']);
  assert.deepEqual(qsOf(`${file}.1`), ['e2']);
  assert.equal(fs.existsSync(`${file}.2`), false);
});

test('未超阈值不轮转；文件不存在也不报错', () => {
  const file = tmpLog();
  assert.equal(rotateIfNeeded(file, 1024), false, '文件还不存在时返回 false');
  logRecall({ recallLogFile: file, recallLogMaxBytes: RECALL_LOG_MAX_BYTES }, { q: 'only' });
  assert.deepEqual(qsOf(file), ['only']);
  assert.equal(fs.existsSync(`${file}.1`), false, '刚过阈值以下不该滚');
  assert.equal(RECALL_LOG_MAX_BYTES, 5 * 1024 * 1024, '默认上限是 5MB');
  assert.equal(RECALL_LOG_KEEP, 3, '默认保留 3 份');
});

test('非法阈值/份数退回默认，不把日志写丢', () => {
  const file = tmpLog();
  writeMany(file, ['a', 'b'], { recallLogMaxBytes: -1, recallLogKeep: 0 });
  assert.deepEqual(qsOf(file), ['a', 'b'], '非法配置按默认 5MB 处理，不该轮转');
  assert.equal(fs.existsSync(`${file}.1`), false);
});

test('真超限时 rotateIfNeeded 返回 true，且本体被重建', () => {
  const file = tmpLog();
  fs.writeFileSync(file, 'x'.repeat(4096) + '\n');
  assert.equal(rotateIfNeeded(file, 1024, 3), true);
  assert.equal(fs.existsSync(file), false, '滚完本体只剩 .1，等下一次 append 重建');
  assert.equal(fs.existsSync(`${file}.1`), true);
  logRecall({ recallLogFile: file, recallLogMaxBytes: 1024, recallLogKeep: 3 }, { q: 'after' });
  assert.deepEqual(qsOf(file), ['after']);
});
