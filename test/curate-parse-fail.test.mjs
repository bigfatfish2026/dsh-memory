/**
 * curate 池的解析失败计数与重试（2026-11-24，t-mwuaarcz-ere0）。
 *
 * 背景：12:30 那轮 curate 报「59 成功」，实际有 2 批 8 条 parse_fail 留在 pending/attempts=1——
 *   ① 池收尾的「成功」数的是 commit 正常返回（pool.ts 的 landed），而 commitMergeBatchOp 的
 *      parse_fail 分支只把 op 放回 pending 就正常返回，失败批也算进了成功；
 *   ② merge() 的原地重试在 2026-11-14 被删掉了，失败日志也没有批次号 / 条数 / 模型返回原文。
 *
 * 钉四件事：
 *   1) 两轮都解析失败 → 池收尾「成功 0 / 失败(没落成) 1」，不再算成功；
 *   2) 首问坏、重问好 → 算「重试后成功」，不算失败；
 *   3) 失败批落 pending_ops（attempts+1），日志写清条数和「下轮会被重排段领到」；
 *   4) 下一轮同一批会被重新领出来跑（可达）。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { applySchema } from '../scripts/apply-pipeline-schema.mjs';
import { setupSleep } from '../lib/sleep.js';

const T0 = Date.now();
const VEC = [1, 0, 0, 0];

function makeStoreStub(db, memories) {
  const writes = [];
  return {
    writes,
    db: () => db,
    listAll: () => memories,
    metas: () => memories,
    vectorIndex: () => new Map(memories.map((m) => [m.id, m.__vec])),
    typeOf: (m) => m?.type || 'world',
    save: async (text) => {
      const rec = { id: `new_${writes.length + 1}`, text, tags: [], type: 'world', status: 'active', entities: [] };
      writes.push({ kind: 'save', text });
      memories.push({ ...rec, __vec: VEC });
      return rec;
    },
    merge: async (_ids, text) => {
      writes.push({ kind: 'merge', text });
      const rec = { id: `merged_${writes.length}`, text, tags: [], type: 'world', status: 'active', entities: [] };
      memories.push({ ...rec, __vec: VEC });
      return rec;
    },
    update: async (id, text) => {
      writes.push({ kind: 'update', text });
      return { id, text };
    },
    archive: async (id, reason) => {
      const rec = memories.find((m) => String(m.id) === String(id));
      if (rec) rec.status = 'archived';
      writes.push({ kind: 'archive', text: `${id} ${reason}` });
      return rec;
    },
  };
}

const toolChunks = (args) => [
  { type: 'tool-call-delta', index: 0, id: 'call_1', name: 'submit_ops', argumentsDelta: args },
  { type: 'finish', reason: { kind: 'stop' } },
];
const brokenChunks = () => [
  { type: 'text-delta', text: '不是 JSON' },
  { type: 'tool-call-delta', index: 0, name: 'submit_ops', argumentsDelta: '{oops' },
  { type: 'finish', reason: { kind: 'stop' } },
];

/** 一批两近条记忆 → curate 池正好领到一个 merge_batch。handlers 按调用轮次取。 */
function makeEnv(handlers) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-curate-fail-'));
  const dbPath = path.join(dir, 'memory.db');
  new DatabaseSync(dbPath).close();
  applySchema(dbPath, { logger: () => {} });
  const db = new DatabaseSync(dbPath);
  const memories = [
    { id: 'm_a', text: '树莓派温度 45 度，风扇正常。', ts: T0 - 2000, tags: [], type: 'world', entities: ['树莓派'], status: 'active', __vec: VEC },
    { id: 'm_b', text: '树莓派温度 46 度，风扇正常。', ts: T0 - 1000, tags: [], type: 'world', entities: ['树莓派'], status: 'active', __vec: VEC },
  ];
  const store = makeStoreStub(db, memories);
  const calls = [];
  const llm = {
    calls,
    stream(options) {
      // 记 options：F3 用例要看第二轮 prompt 有没有带 feedback；旧用例只数 length。
      calls.push(options || 1);
      const handler = handlers[Math.min(calls.length - 1, handlers.length - 1)];
      return (async function* gen() { yield* handler(); })();
    },
  };
  const cfg = {
    storePath: dir,
    sessionsRoot: path.join(dir, 'sessions'),
    stateFile: path.join(dir, 'sleep.state.json'),
    backupDir: path.join(dir, 'backup'),
    sleepLogFile: path.join(dir, 'memory_sleep.log'),
    splitStateFile: path.join(dir, 'split.state.json'),
    splitLogFile: path.join(dir, 'memory_split.log'),
    splitPreviewFile: path.join(dir, 'split-preview.md'),
    notifyScript: '/bin/true',
    notify: false,
    sleepSummaryNotify: false,
    provider: 'fake',
    model: 'fake',
    reasoningEffort: 'low',
    maxTranscriptChars: 120000,
    maxMessageChars: 1500,
    conflictCheckEnabled: false,
    organizeIngestConcurrency: 2,
    organizeIngestAdaptive: false,
    organizePipelineMode: 'pool',
    simulateSleep: false,
    sleepSplitEnabled: false,
    sleepTools: false,
    clusterMaxSize: 30,
    clusterNearDup: 0.9,
    clusterQuestionMin: 0.78,
    pipeline: { ingestAck: true, textLint: false, writeGate: false, agentPipeline: true },
  };
  const ctx = {
    logger: { info() {}, warn() {} },
    llm,
    tools: { get: () => null, register() {} },
    provide() {},
    effect: (fn) => fn(),
    get: () => null,
  };
  return { dir, db, dbPath, store, llm, cfg, sleep: setupSleep(ctx, store, cfg) };
}

const sleepLog = (cfg) => {
  try {
    return fs.readFileSync(cfg.sleepLogFile, 'utf8');
  } catch {
    return '';
  }
};

const mergeRows = (db) => db.prepare("SELECT * FROM pending_ops WHERE kind='merge_batch'").all();

test('两轮都解析失败：收尾不算成功，日志写清批号/条数/下轮会被捞到', async () => {
  const env = makeEnv([brokenChunks]);
  const out = await env.sleep.sleepPass({});
  assert.equal(out.mode, 'pool');

  // 首问 + 同批同输入重问 1 次 = 2 次调用
  assert.equal(env.llm.calls.length, 2, '解析失败原地重问 1 次');

  const log = sleepLog(env.cfg);
  // 「成功」不再把失败批算进去
  assert.match(log, /\[pool:curate\] 并发 \d+ 路 条 1 成功 0 失败\(没落成\) 1 失败 0/, '失败批不算成功');
  assert.match(log, /\[curate\] 计数 成功 0 重试后成功 0 失败 1 失败批已回队待下一轮重排 1/, '三项分开数');
  // 失败日志：批号 / 条数 / 下轮结论
  assert.match(log, /\[merge\] FAIL batch=\S+ n=2 kind=parse_fail calls=2 重试后仍失败，落 pending_ops\(kind='merge_batch'\) 下轮重排 raw200=/, 'merge 失败日志带批号与条数');
  assert.match(log, /raw200=\d+字:"/, '带模型返回前 200 字');
  assert.match(log, /\[curate\] FAIL batch=\S+ kind=parse_fail n=2 attempts=1 status=pending 下轮会被重排段领到/, '池侧写明这批下轮会被领到');

  const rows = mergeRows(env.db);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].status, 'pending', '失败批留在 pending 等下轮重排');
  assert.equal(Number(rows[0].attempts), 1, '每轮只记一次 attempts');
  assert.match(String(rows[0].last_error), /^parse_fail batch=\S+ n=2 calls=2 retried=1/, 'last_error 带批号/条数/重试次数');
});

test('首问解析失败、重问成功：算「重试后成功」，不落 pending', async () => {
  const MERGE_OP = {
    op: 'merge',
    ids: ['m_a', 'm_b'],
    text: '树莓派温度 45 度，风扇正常。',
    evidence: [
      { id: 'm_a', quote: '树莓派温度 45 度' },
      { id: 'm_b', quote: '风扇正常' },
    ],
    needsSplit: false,
    reason: '同一台机器的两条状态',
  };
  const env = makeEnv([brokenChunks, () => toolChunks(JSON.stringify({ ops: [MERGE_OP] }))]);
  await env.sleep.sleepPass({});

  assert.equal(env.llm.calls.length, 2, '首问坏 + 重问好 = 2 次');
  const log = sleepLog(env.cfg);
  assert.match(log, /\[pool:curate\] 并发 \d+ 路 条 1 成功 1 失败\(没落成\) 0 失败 0/, '重试后成功算落成');
  assert.match(log, /\[curate\] 计数 成功 0 重试后成功 1 失败 0 失败批已回队待下一轮重排 0/, '单列「重试后成功」');
  const rows = mergeRows(env.db);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].status, 'done', '拿到提案：账本 done，不留在 pending 等重排');
  assert.equal(Number(rows[0].attempts), 0, '成功了不耗 attempts');
  assert.equal(env.store.writes.filter((w) => w.kind === 'merge').length, 1, '提案照常落库');
});

test('失败批下一轮会被重新领出来（可重排，不是静默丢弃）', async () => {
  const env = makeEnv([brokenChunks]);
  await env.sleep.sleepPass({});
  const first = mergeRows(env.db);
  assert.equal(first.length, 1);
  assert.equal(Number(first[0].attempts), 1);
  assert.ok(Number(first[0].next_try_at) <= Date.now(), 'next_try_at 不排在将来（下一轮到期就能领）');

  // 第二轮：同一批被重新领到，再失败就 attempts=2
  await env.sleep.sleepPass({});
  const second = mergeRows(env.db);
  assert.equal(second.length, 1, '同一批不重复入队');
  assert.equal(Number(second[0].attempts), 2, '第二轮确实被捞起来重试过（attempts 递增）');
  const log = sleepLog(env.cfg);
  assert.match(log, /\[curate\] FAIL .* attempts=2 status=pending 下轮会被重排段领到/, '第二轮的日志照样写清下轮可捞');
});

/**
 * 2026-12-01 t-mx445iwq-lonb（F3）：all_ops_invalid 带因重试。
 * 被校验挡下的原因写进 last_error（计数），下一轮当 feedback 进 prompt；阈值不变，5 次 dead。
 */
test('all_ops_invalid：原因写 last_error，下一轮 prompt 带 feedback，5 次判死', async () => {
  const BAD_OP = {
    op: 'merge',
    ids: ['m_a', 'm_b'],
    text: '树莓派温度 45 度，风扇正常。',
    evidence: [{ id: 'm_a', quote: '原文里根本没有这句话' }],
    needsSplit: false,
    reason: '证据是编的',
  };
  const env = makeEnv([() => toolChunks(JSON.stringify({ ops: [BAD_OP] }))]);
  await env.sleep.sleepPass({});

  let [row] = mergeRows(env.db);
  assert.equal(row.status, 'pending', '被拒先回 pending');
  assert.equal(Number(row.attempts), 1);
  assert.match(String(row.last_error), /^all_ops_invalid: /, 'last_error 带 all_ops_invalid 前缀');
  assert.match(String(row.last_error), /×\d+/, '带原因计数');
  assert.equal(env.llm.calls.length, 1);

  // 第二轮：prepare 读 last_error，把原因当 feedback 拼进 prompt
  await env.sleep.sleepPass({});
  [row] = mergeRows(env.db);
  assert.equal(Number(row.attempts), 2);
  const prompt2 = String(env.llm.calls[1].messages[0].content[0].text || '');
  assert.match(prompt2, /上一轮提案全部被校验挡下：/, '下一轮 prompt 带上被拒原因');
  assert.match(prompt2, /事实必须逐字出自 evidence\.quote/, '附上正确写法提示');

  // 阈值不变：第 5 次 dead
  for (let round = 3; round <= 5; round += 1) await env.sleep.sleepPass({});
  [row] = mergeRows(env.db);
  assert.equal(Number(row.attempts), 5);
  assert.equal(row.status, 'dead');
  assert.match(String(row.last_error), /^all_ops_invalid: /, '判死也保留原因');
  assert.equal(env.llm.calls.length, 5, '每轮一次，不原地重问');
});

/**
 * 2026-12-01 t-mx445iwq-lonb（F2）：流挂住 → 空闲超时收工。
 * op 回 pending（attempts=1）、last_error 以 llm_timeout 开头；不原地重问。
 */
test('merge 流挂住：空闲超时 → 回 pending attempts=1，last_error=llm_timeout', async () => {
  const env = makeEnv([brokenChunks]);
  env.cfg.pipeline.llmIdleTimeoutMs = 40;
  env.cfg.pipeline.llmCallTimeoutMs = 5000;
  // 先吐一块再永远挂住：只有空闲超时能抓住，总长还没到。
  env.llm.stream = () => {
    env.llm.calls.push(1);
    return {
      [Symbol.asyncIterator]() {
        let first = true;
        return {
          async next() {
            if (first) { first = false; return { done: false, value: { type: 'text-delta', text: '不是 JSON' } }; }
            return new Promise(() => {});
          },
          async return() { return { done: true, value: undefined }; },
        };
      },
    };
  };
  const started = Date.now();
  await env.sleep.sleepPass({});
  const elapsed = Date.now() - started;
  assert.ok(elapsed < 2000, `空闲超时应尽快收工，实测 ${elapsed}ms`);
  assert.equal(env.llm.calls.length, 1, '超时不原地重问');
  const [row] = mergeRows(env.db);
  assert.equal(row.status, 'pending');
  assert.equal(Number(row.attempts), 1, '走原 attempts 账');
  assert.match(String(row.last_error), /^llm_timeout /, 'last_error 以 llm_timeout 开头');
  assert.match(sleepLog(env.cfg), /\[curate\] FAIL .*kind=llm_timeout/, '池日志认 llm_timeout');
});
