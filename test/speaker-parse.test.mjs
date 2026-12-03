/**
 * 共享 speaker 解析器（审计 P1：seed/backfill/apply-memory-scope 三份正则分叉）。
 * 旧正则原文 `/...{1,12})[|](...{1,12}): /` 只认 ASCII 分隔符、12 字截断。
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import { MAX_SPEAKER_NAME, parseSpeakerLine, parseSpeakers } from '../scripts/lib/speaker.mjs';

test('半角：角色|玩家: 台词', async () => {
  assert.deepEqual(parseSpeakerLine('凯瑟琳|鱼鱼: 你来了。'), { role: '凯瑟琳', player: '鱼鱼' });
});

test('全角竖线+冒号：角色｜玩家：台词', async () => {
  assert.deepEqual(parseSpeakerLine('凯瑟琳｜鱼鱼：你来了。'), { role: '凯瑟琳', player: '鱼鱼' });
});

test('冒号后无空格也认', async () => {
  assert.deepEqual(parseSpeakerLine('凯瑟琳|鱼鱼:你来了。'), { role: '凯瑟琳', player: '鱼鱼' });
});

test('超过 12 字的角色名不截断', async () => {
  const role = '一二三四五六七八九十壹贰叁肆伍';
  assert.ok([...role].length > 12);
  assert.equal(parseSpeakerLine(`${role}|鱼鱼: 走。`)?.role, role);
});

test('超长名字整行不认，不截尾', async () => {
  const role = '名'.repeat(MAX_SPEAKER_NAME + 1);
  assert.equal(parseSpeakerLine(`${role}|鱼鱼: 走。`), null);
});

test('从名字中间起匹配的旧形态不再产生碎片', async () => {
  // 行首就是完整名字：只产出一条完整名，不会额外产出「尔薇娅」「娅」
  const hits = parseSpeakers('西尔薇娅|鱼鱼: 走。');
  assert.deepEqual(hits.map((h) => h.role), ['西尔薇娅']);
});

test('行内句末标点后仍能认 speaker', async () => {
  const hits = parseSpeakers('前情提要。\n角色A|玩家B: 走。');
  assert.deepEqual(hits.map((h) => [h.role, h.player]), [['角色A', '玩家B']]);
});

test('普通叙述不误判', async () => {
  assert.equal(parseSpeakerLine('今天没有台词。'), null);
  assert.equal(parseSpeakerLine('只有|一根竖线'), null);
});
