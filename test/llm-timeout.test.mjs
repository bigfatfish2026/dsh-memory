/**
 * LLM 流超时（2026-12-01，t-mx445iwq-lonb F2）。
 * 钉四件事：
 *   ① 先吐一块再挂住 → 空闲超时抛 code=LLM_TIMEOUT，并调过 return；
 *   ② 持续出字但超过总时长 → 总长兜底也抛；
 *   ③ 正常流能收全、不误杀；
 *   ④ 三个调用点（merge / split / dedupe）都接上了这层，超时记 llm_timeout。
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import { withStreamTimeout, LLM_TIMEOUT, DEFAULT_LLM_IDLE_TIMEOUT_MS, DEFAULT_LLM_CALL_TIMEOUT_MS } from '../lib/llm-timeout.js';
import { merge } from '../lib/agents/merge.js';
import { dedupe } from '../lib/agents/dedupe.js';

/** 先吐 n 块，然后永远挂住；returned 记录 return() 被调过。 */
function hangingStream(prefix = [{ type: 'text-delta', text: 'x' }]) {
  const state = { returned: false };
  const stream = {
    [Symbol.asyncIterator]() {
      let i = 0;
      return {
        async next() {
          if (i < prefix.length) return { done: false, value: prefix[i++] };
          return new Promise(() => {});
        },
        async return() {
          state.returned = true;
          return { done: true, value: undefined };
        },
      };
    },
  };
  return { stream, state };
}

async function collect(stream, opts) {
  const out = [];
  for await (const chunk of withStreamTimeout(stream, opts)) out.push(chunk);
  return out;
}

test('空闲超时：吐一块后挂住，抛 LLM_TIMEOUT(idle) 且关流', async () => {
  const { stream, state } = hangingStream();
  const started = Date.now();
  await assert.rejects(collect(stream, { idleMs: 40, label: 't' }), (error) => {
    assert.equal(error.code, LLM_TIMEOUT);
    assert.equal(error.timeout, 'idle');
    assert.match(error.message, /空闲超时：40ms/);
    return true;
  });
  assert.ok(Date.now() - started < 1000, '空闲超时按 idleMs 触发，不等总时长');
  assert.equal(state.returned, true, '超时后必须调 return?.() 放掉流');
});

test('总时长兜底：持续出字但超过 totalMs 也抛 LLM_TIMEOUT(total)', async () => {
  // 每 10ms 出一块，永远不停；idle 设大，只有总长能抓住
  const stream = {
    [Symbol.asyncIterator]() {
      return {
        async next() {
          await new Promise((r) => setTimeout(r, 10));
          return { done: false, value: { type: 'text-delta', text: 'y' } };
        },
        async return() { return { done: true, value: undefined }; },
      };
    },
  };
  const started = Date.now();
  await assert.rejects(collect(stream, { idleMs: 5000, totalMs: 70, label: 't' }), (error) => {
    assert.equal(error.code, LLM_TIMEOUT);
    assert.equal(error.timeout, 'total');
    assert.match(error.message, /总时长超时：70ms/);
    return true;
  });
  assert.ok(Date.now() - started < 1000, '总时长到点就停，不被持续出字拖住');
});

test('正常流：能收全，不给它加额外超时', async () => {
  const chunks = [{ type: 'text-delta', text: 'a' }, { type: 'text-delta', text: 'b' }];
  async function* gen() { yield* chunks; }
  const got = await collect(gen(), { idleMs: 1000, totalMs: 5000, label: 't' });
  assert.deepEqual(got, chunks);
});

test('默认阈值：空闲 300s、总长 1800s', async () => {
  assert.equal(DEFAULT_LLM_IDLE_TIMEOUT_MS, 300000);
  assert.equal(DEFAULT_LLM_CALL_TIMEOUT_MS, 1800000);
});

test('merge 调用点：流挂住 → 返回 undefined（kind=timeout），不原地重问', async () => {
  const { stream } = hangingStream([{ type: 'text-delta', text: '不是 JSON' }]);
  const llm = { stream: () => stream };
  const started = Date.now();
  const result = await merge({
    items: [{ id: 'm_1', text: '树莓派温度 45 度。' }, { id: 'm_2', text: '树莓派风扇 3000 转。' }],
    llm,
    textLint: false,
    lintReview: false,
    llmIdleTimeoutMs: 40,
    llmCallTimeoutMs: 5000,
    log: () => {},
  });
  assert.equal(result, undefined, '超时交上层回 pending，不在 merge 里抛');
  assert.ok(Date.now() - started < 1000, '按空闲超时收工');
});

test('dedupe 调用点：流挂住 → 未决，lastError 前缀 llm_timeout', async () => {
  const { stream } = hangingStream();
  const llm = { stream: () => stream };
  const metas = [{ id: 'm_1', text: '树莓派温度 45 度。', status: 'active' }];
  const target = {
    db: { prepare: () => ({ all: () => metas }) },
    all: () => metas,
  };
  const diagnostics = {};
  const started = Date.now();
  const result = await dedupe({
    target,
    candidate: { text: '树莓派温度 46 度。' },
    llm,
    knn: () => [{ id: 'm_1', similarity: 0.99 }],
    embed: async () => [1, 0, 0, 0],
    threshold: 0.98,
    diagnostics,
    llmIdleTimeoutMs: 40,
    llmCallTimeoutMs: 5000,
    log: () => {},
  });
  assert.equal(result, undefined, '两次都超时 → 未决交写入闸落 pending');
  assert.match(String(diagnostics.lastError), /^llm_timeout: /);
  assert.ok(Date.now() - started < 1500, '两次空闲超时后才放弃，不挂死');
});
