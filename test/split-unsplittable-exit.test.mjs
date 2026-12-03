/**
 * 不可拆出口（2026-12-01，t-mx445iwq-lonb F1）。
 *
 * 预检无切点 / 判定缓存命中以前只会回 pending（attempts 不涨，永远出不去）。
 * 开关 pipeline.unsplittableExit=on 时：
 *   - 有原条 → done keep_unsplittable，不写库；
 *   - 无原条 → 原文 store.save（tag=unsplit）→ done landed_unsplittable；
 *   - 写入闸判重 → done unsplittable_duplicate；
 *   - 正文 lint 拒 → dead unsplittable_lint_reject；
 *   - 闸未决 → 回 pending，attempts 不涨；
 *   - dry 模式只打日志、库零写、op 仍回队。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applySchema } from '../scripts/apply-pipeline-schema.mjs';
import { consumeSplitOps, splitBreakdownOf, splitClassificationSum } from '../lib/pipeline-split.js';
import { enqueue } from '../lib/ingest-index.js';

const NO_CUT_TEXT = '小李把机房三号机柜的进风口温度与磁盘占用逐项记进值班本又核对了三遍才走';
const QUEUE_KEY = 'split:0123456789abcdef';

function tmpDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-split-exit-'));
  const dbPath = path.join(dir, 'memory.db');
  new DatabaseSync(dbPath).close();
  applySchema(dbPath, { logger: () => {} });
  return { dir, db: new DatabaseSync(dbPath) };
}

/** 假 store：save 行为可编程（正常/判重/lint 拒/闸未决/重入）。 */
function fakeStore(rows = [], { saveImpl = null } = {}) {
  const metas = rows.map((r) => ({ tags: [], entities: [], status: 'active', type: 'world', ...r }));
  const saved = [];
  let seq = 0;
  const defaultSave = async (text, tags, source, extra) => {
    seq += 1;
    const rec = { id: `new_${seq}`, text, tags, source, status: 'active', entities: [], extra };
    saved.push(rec);
    metas.push(rec);
    return rec;
  };
  return {
    metas: () => metas,
    typeOf: () => 'world',
    save: saveImpl ? (text, tags, source, extra) => saveImpl({ text, tags, source, extra, metas, saved, nextId: `new_${seq + 1}` }) : defaultSave,
    async archive() {},
    report: () => ({ saved: [...saved] }),
  };
}

function noopLlm() {
  return { calls: [], stream() { this.calls.push(1); throw new Error('出口不该调模型'); } };
}

function opRow(db, key) {
  return db.prepare('SELECT status, attempts, last_error, payload_json FROM pending_ops WHERE dedupe_key = ?').get(key);
}

async function enqueueNoCut(db, key, payload) {
  await enqueue(db, 'split_item', key, { source_id: '', text: NO_CUT_TEXT, type: 'world', ...payload });
}

test('有原条：预检无切点 → done keep_unsplittable，原文不动、库零写', async () => {
  const { db } = tmpDb();
  const store = fakeStore([{ id: 'm_keep', text: NO_CUT_TEXT }]);
  await enqueue(db, 'split_item', 'm_keep', { source_id: 'm_keep', text: NO_CUT_TEXT, type: 'world' });
  const logs = [];
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: (line) => logs.push(line),
  });
  assert.equal(stats.unsplitKept, 1);
  assert.equal(stats.unsplitLanded, 0);
  assert.equal(store.report().saved.length, 0, '原条已在库里，不重复写');
  assert.equal(store.metas().find((m) => m.id === 'm_keep').status, 'active');
  const row = opRow(db, 'm_keep');
  assert.equal(row.status, 'done');
  assert.equal(row.last_error, 'keep_unsplittable');
  assert.match(logs.join('\n'), /\[split\] 不可拆出口 item=m_keep action=keep/);
  assert.equal(splitClassificationSum(splitBreakdownOf(stats)), stats.scanned, '分类合计仍等于 scanned');
  db.close();
});

test('无原条：预检无切点 → 原文落库 tag=unsplit，done landed，第二轮领 0', async () => {
  const { db } = tmpDb();
  const store = fakeStore();
  await enqueueNoCut(db, QUEUE_KEY, {});
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: () => {},
  });
  assert.equal(stats.unsplitLanded, 1);
  const saved = store.report().saved;
  assert.equal(saved.length, 1);
  assert.equal(saved[0].text, NO_CUT_TEXT);
  assert.ok(saved[0].tags.includes('unsplit'), `tag 应含 unsplit，实际 ${JSON.stringify(saved[0].tags)}`);
  assert.equal(saved[0].source, `sleep:split:queue:${QUEUE_KEY}`, '队列键来源不能再拼成 sleep:split:split:…');
  const row = opRow(db, QUEUE_KEY);
  assert.equal(row.status, 'done');
  assert.equal(row.last_error, 'landed_unsplittable');
  assert.equal(JSON.parse(row.payload_json).source_id, '', 'payload.source_id 仍是空串');

  const again = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: () => {},
  });
  assert.equal(again.scanned, 0, 'done 的 op 第二轮领不到');
  assert.equal(store.report().saved.length, 1, '也没有重复写');
  db.close();
});

test('判定缓存命中：无原条也走出口，不再每轮回队', async () => {
  const { db } = tmpDb();
  const store = fakeStore();
  await enqueueNoCut(db, QUEUE_KEY, {});
  // 有切点的正文才能走到缓存判定（预检只挡完全没切点的）
  const text = '小林去机房巡检时看了风扇的运转情况，顺手记下当天的温湿度与磁盘读数。小林把灰擦干净才走。';
  db.prepare("UPDATE pending_ops SET payload_json=json_set(payload_json,'$.text',?) WHERE dedupe_key=?").run(text, QUEUE_KEY);
  const verdictCache = {
    hit: () => ({ reason: '模型判过不可拆' }),
    remember: () => {},
    flush: () => 0, size: () => 0, added: () => 0, max: 10, ruleVersion: 't',
  };
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', verdictCache, log: () => {},
  });
  assert.equal(stats.cacheHits, 1);
  assert.equal(stats.tried, 0);
  assert.equal(stats.unsplitLanded, 1);
  assert.equal(opRow(db, QUEUE_KEY).last_error, 'landed_unsplittable');
  db.close();
});

test('判重：写入闸返回 discarded → done unsplittable_duplicate', async () => {
  const { db } = tmpDb();
  const store = fakeStore([], { saveImpl: async () => ({ discarded: true }) });
  await enqueueNoCut(db, QUEUE_KEY, {});
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: () => {},
  });
  assert.equal(stats.unsplitDup, 1);
  assert.equal(stats.unsplitLanded, 0);
  assert.equal(opRow(db, QUEUE_KEY).last_error, 'unsplittable_duplicate');
  db.close();
});

test('正文 lint 拒：done 前抛 LINT_REJECT → dead unsplittable_lint_reject', async () => {
  const { db } = tmpDb();
  const store = fakeStore([], {
    saveImpl: async () => {
      const error = new Error('bare reference');
      error.code = 'LINT_REJECT';
      throw error;
    },
  });
  await enqueueNoCut(db, QUEUE_KEY, {});
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: () => {},
  });
  assert.equal(stats.unsplitLintDead, 1);
  const row = opRow(db, QUEUE_KEY);
  assert.equal(row.status, 'dead');
  assert.equal(row.last_error, 'unsplittable_lint_reject');
  assert.match(JSON.parse(row.payload_json).text, /小李/, 'payload 原文留着给人看');
  db.close();
});

test('写入闸未决：回 pending，attempts 不涨', async () => {
  const { db } = tmpDb();
  const store = fakeStore([], {
    saveImpl: async () => {
      const error = new Error('闸未决');
      error.code = 'WRITE_GATE_PENDING';
      throw error;
    },
  });
  await enqueueNoCut(db, QUEUE_KEY, {});
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: () => {},
  });
  assert.equal(stats.pendingAfter, 1);
  const row = opRow(db, QUEUE_KEY);
  assert.equal(row.status, 'pending');
  assert.equal(row.attempts, 0, '闸未决不是模型的错，attempts 不涨');
  assert.equal(row.last_error, 'write_gate_pending');
  db.close();
});

test('重入幂等：同来源同正文已落库 → 直接 done，不再写一条', async () => {
  const { db } = tmpDb();
  const partSource = `sleep:split:queue:${QUEUE_KEY}`;
  const store = fakeStore([{ id: 'old_1', text: NO_CUT_TEXT, source: partSource }]);
  await enqueueNoCut(db, QUEUE_KEY, {});
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'on', log: () => {},
  });
  assert.equal(stats.unsplitLanded, 1);
  assert.equal(store.report().saved.length, 0, 'savedPartId 认出来就不再 save');
  assert.equal(opRow(db, QUEUE_KEY).status, 'done');
  db.close();
});

test("dry 模式：只打 dry=1 日志，库零写、op 仍回队", async () => {
  const { db } = tmpDb();
  const store = fakeStore();
  await enqueueNoCut(db, QUEUE_KEY, {});
  const logs = [];
  const stats = await consumeSplitOps({
    db, store, llm: noopLlm(), maxChars: 200, unsplittableExit: 'dry', log: (line) => logs.push(line),
  });
  assert.equal(store.report().saved.length, 0, 'dry 不写 memories');
  assert.equal(stats.pendingAfter, 1);
  assert.equal(stats.unsplitLanded, 0);
  assert.match(logs.join('\n'), /不可拆出口 item=split:0123456789abcdef action=dry .*dry=1/);
  assert.equal(opRow(db, QUEUE_KEY).status, 'pending');
  db.close();
});
