/**
 * auto-prefill 注入节必须带 order（2026-12-13）。
 *
 * 病灶：0.3.0 起 system/message 的 source.sections 把 order 写进事件，宿主用
 * snapshotJsonValue 严检；注入节只有 { name, text, interpolate }，order 是 undefined，
 * 于是每个注入到 prefill 的轮次都以
 * `session event "system/message" carries non-JSON-serializable data` 结束。
 *
 * 修法：插入和替换都写死 PREFILL_ORDER。这里锁住两个分支和插入位置。
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  PREFILL_ORDER,
  PREFILL_SECTION,
  insertPrefillSection,
} from '../lib/prefill.js';

test('新插入的 prefill 段带 order，字段全是 JSON 值', () => {
  const sections = [];
  assert.equal(insertPrefillSection(sections, '记忆正文'), true);
  const entry = sections.find((section) => section.name === PREFILL_SECTION);
  assert.ok(entry, '没插入注入节');
  assert.equal(entry.order, PREFILL_ORDER);
  assert.equal(Number.isFinite(entry.order), true, 'order 必须是有限数字');
  assert.deepEqual(
    Object.keys(entry).sort(),
    ['interpolate', 'name', 'order', 'text'],
    '字段集合变了：order 不许再缺，也不许多出 undefined 值的键',
  );
});

test('替换已有 prefill 段时补齐 order', () => {
  const sections = [{ name: PREFILL_SECTION, text: '旧正文', interpolate: false }];
  assert.equal(insertPrefillSection(sections, '新正文'), true);
  assert.equal(sections[0].order, PREFILL_ORDER);
  assert.equal(sections[0].text, '新正文');
});

test('插入位置仍在 persona-suffix 之前', () => {
  const sections = [
    { name: 'harness:identity', order: -1000, text: 'identity' },
    { name: 'deployment:persona-suffix', order: 10200, text: 'suffix' },
  ];
  insertPrefillSection(sections, '记忆正文');
  assert.deepEqual(sections.map((section) => section.name), [
    'harness:identity',
    PREFILL_SECTION,
    'deployment:persona-suffix',
  ]);
});
