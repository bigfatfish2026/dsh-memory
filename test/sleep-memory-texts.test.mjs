/**
 * 睡觉链的「现有记忆」候选筛选（memoryTexts，2026-11-20）。
 *
 * 以前按 token 预算把整库等距铺满：sleep:askModel 单次输入 81.5 万 token，listing 占 74 万，
 * 一轮 47 个文件还各拼一份。现在先筛后装，本文件钉住四条口径：
 *   1. 只带实体字面命中的条目，不再整库铺满（窗口未知也一样）；
 *   2. 候选空/不足时，只补最近 7 天的条目兜底，不碰更老的；
 *   3. 向量邻域：命中条目质心的近邻进候选，正交的不进，命中的排前面；
 *   4. 上限：条数上限读配置 sleepCandidateCap（默认 120，读坏退 300），token 上限仍走真实窗口（预算 0 就交空表）。
 *
 * 2026-11-24（t-mwufb7x4-wj11）改成「打分 top K + 保底」之后补的口径：
 *   5. 候选满池时按上限截断，不再按实体命中先到先得；
 *   6. 保底三路（每实体最新一条 / 最近 3 天 / opinion|observation）合计不超过上限的 30%，
 *      且先占名额——分再低也不会被分数挤掉；
 *   7. 同一实体下的最新一条在收窄后仍然在候选里；
 *   8. 配置缺失/读坏退 300（MEMORY_CANDIDATE_CAP）。
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import assert from 'node:assert/strict';
import test from 'node:test';
import { createSleepEnv, MEMORY_CANDIDATE_CAP, DEFAULT_MEMORY_CANDIDATE_CAP } from '../lib/sleep/env.js';
import { estimateTokens, itemTokensOf } from '../lib/token-window.js';

const TMP = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-memtexts-'));
const OVERHEAD = 24;
const DAY = 86400000;

function daysAgo(n) {
  return new Date(Date.now() - n * DAY).toISOString();
}

function view(id, { text = `条目 ${id}`, entities = [], ts = daysAgo(30), status = 'active', type = 'world' } = {}) {
  return {
    id, text, tags: [], type, confidence: null, entities,
    validFrom: '', validTo: '', ts, status, reason: '',
  };
}

function makeStore(list, vecOf = new Map()) {
  return {
    snapshot: () => ({ list, byId: new Map(list.map((m) => [m.id, m])), vecOf, version: 1 }),
    listAll: () => list,
    vectorIndex: () => vecOf,
    db: () => { throw new Error('memoryTexts 不该碰 db'); },
    typeOf: () => 'world',
    save: async () => ({}), update: async () => ({}),
    archive: async () => ({}), merge: async () => ({}),
  };
}

function makeEnv(list, { vecOf = new Map(), contextWindowTokens = 0, ...rest } = {}) {
  const cfg = {
    storePath: '', notifyScript: '', sessionsRoot: '', archiveDir: '', backupDir: '',
    sleepLogFile: path.join(TMP, `sleep-${Math.random().toString(16).slice(2)}.log`),
    contextWindowTokens,
    ...rest,
  };
  return createSleepEnv({ get: () => null }, makeStore(list, vecOf), cfg);
}

test('不再整库铺满：窗口未知时也只带实体字面命中的条目', async () => {
  const old = daysAgo(30);
  const list = [
    view('m1', { entities: ['树莓派'], ts: old }),
    view('m2', { entities: ['dsh-memory'], ts: old }),
  ];
  for (let i = 0; i < 500; i += 1) list.push(view(`n${i}`, { entities: ['无关实体'], ts: old }));
  const env = makeEnv(list);
  const got = env.memoryTexts('今天在树莓派上改 dsh-memory 的 memoryTexts');
  assert.deepEqual(got.map((m) => m.id), ['m1', 'm2'], '500 条无关条目一条都不该带进来');
});

test('实体命中用折叠比较：全角/大小写不同的写法也算命中', async () => {
  const old = daysAgo(30);
  const list = [view('m1', { entities: ['ＤＳＨ-Ｍｅｍｏｒｙ'], ts: old })];
  const env = makeEnv(list);
  const got = env.memoryTexts('dsh-memory 的 memoryTexts 要改');
  assert.deepEqual(got.map((m) => m.id), ['m1']);
});

test('候选为空时补最近 1 天的条目兜底，1 天以前的不靠兜底进来', async () => {
  // 2026-11-24（backlog-bl-mwuf10gc-a948 推荐档）：兜底窗口 7 天 → 1 天。
  // 原 3 天保底（MEMORY_BACKSTOP_RECENT_DAYS）不动，所以 2 天前的条目仍会走保底二进来（锁位够）。
  const list = [
    view('recent', { ts: daysAgo(0.5) }),
    view('mid', { ts: daysAgo(2) }),
    view('edge', { ts: daysAgo(5) }),
    view('old', { ts: daysAgo(30) }),
  ];
  const env = makeEnv(list);
  const got = env.memoryTexts('跟库里完全没有关系的一句话').map((m) => m.id);
  assert.ok(got.includes('recent'), '1 天内的条目必须进（兜底路）');
  assert.ok(got.includes('mid'), '2 天前的靠原 3 天保底进（保底口径不变）');
  assert.ok(!got.includes('edge') && !got.includes('old'), '5 天 / 30 天前的不该进来（7 天窗时 edge 会进）');
});

test('向量邻域：命中条目的近邻进候选，正交条目不进，命中的排前面', async () => {
  const old = daysAgo(30);
  const list = [
    view('a', { entities: ['树莓派'], ts: old }),
    view('b', { ts: old }),
    view('c', { ts: old }),
  ];
  const vecOf = new Map([
    ['a', Float32Array.from([1, 0, 0])],
    ['b', Float32Array.from([0.9, 0.1, 0])],
    ['c', Float32Array.from([0, 1, 0])],
  ]);
  const env = makeEnv(list, { vecOf });
  const ids = env.memoryTexts('树莓派').map((m) => m.id);
  assert.equal(ids[0], 'a', '实体命中的排最前');
  assert.ok(ids.includes('b'), '余弦 0.99 的近邻要进候选');
  assert.ok(!ids.includes('c'), '正交条目（余弦 0）不算邻域');
});

test('条数上限读配置：默认 120，窗口未知时命中的 400 条也只带 120 条', async () => {
  const old = daysAgo(30);
  const list = [];
  for (let i = 0; i < 400; i += 1) list.push(view(`m${i}`, { entities: ['树莓派'], ts: old }));
  const env = makeEnv(list);
  const got = env.memoryTexts('树莓派');
  assert.equal(got.length, 120);
});

test('条数上限认配置值：sleepCandidateCap=200 就带 200，=300 就还是 300', async () => {
  const old = daysAgo(30);
  const list = [];
  for (let i = 0; i < 400; i += 1) list.push(view(`m${i}`, { entities: ['树莓派'], ts: old }));
  assert.equal(makeEnv(list, { sleepCandidateCap: 200 }).memoryTexts('树莓派').length, 200);
  assert.equal(makeEnv(list, { sleepCandidateCap: 300 }).memoryTexts('树莓派').length, 300);
});

test('配置读坏退 300：NaN / 0 / 空串 / 负数都不认，回 MEMORY_CANDIDATE_CAP', async () => {
  const old = daysAgo(30);
  const list = [];
  for (let i = 0; i < 400; i += 1) list.push(view(`m${i}`, { entities: ['树莓派'], ts: old }));
  // null 跟「键没写」同义（配置解析不出值），按默认 120；其余是配了但坏，退 300
  for (const bad of [Number.NaN, Infinity, -5, 0, '', {}, 'abc']) {
    const got = makeEnv(list, { sleepCandidateCap: bad }).memoryTexts('树莓派');
    assert.equal(got.length, MEMORY_CANDIDATE_CAP, `sleepCandidateCap=${String(bad)} 应退 ${MEMORY_CANDIDATE_CAP}`);
  }
  assert.equal(makeEnv(list, { sleepCandidateCap: null }).memoryTexts('树莓派').length, DEFAULT_MEMORY_CANDIDATE_CAP);
  // 配置项整个不写（undefined）也走兜底
  assert.equal(makeEnv(list).memoryTexts('树莓派').length, DEFAULT_MEMORY_CANDIDATE_CAP);
});

test('保底先占名额：分再低也不被分数挤掉，同实体最新一条收窄后仍在候选里', async () => {
  // 450 条老条目命中「树莓派」，最新一条在很久以前：按纯分数容易被最近 3 天的无关条目挤掉，
  // 保底一（每实体最新一条）必须把它锁进来。上限 120，保底名额 36。
  const list = [];
  for (let i = 0; i < 450; i += 1) list.push(view(`h${i}`, { entities: ['树莓派'], ts: daysAgo(200 + i) }));
  const newest = view('hit-newest', { entities: ['树莓派'], ts: daysAgo(118) });
  list.push(newest);
  // 最近 3 天塞满 500 条：分数最高，但保底名额只有 36，剩下的靠分数只能挤掉别的
  for (let i = 0; i < 500; i += 1) list.push(view(`r${i}`, { ts: daysAgo(0.01 * i) }));
  const got = makeEnv(list, { sleepCandidateCap: 120 }).memoryTexts('树莓派').map((m) => m.id);
  assert.equal(got.length, 120);
  assert.ok(got.includes('hit-newest'), '命中实体的最新一条必须被保底锁进来');
});

test('保底三路合计不超过上限的 30%：上限 120 时保底锁位正好 36', async () => {
  // 保底锁位只算「本批相关」的三路：每实体最新一条（有实体）、最近 3 天、池内 opinion/observation。
  // 池外的类型保底是补漏，只受上限约束、不占这 30%。
  // 这里：1 条实体最新 + 最近 3 天 400 条 → 锁位 36 用满；池内没有 opinion（那 300 条老 opinion/observation
  // 一条都没进池：不命中实体、无向量、不在兜底窗内），它们是补漏，照样锁进来但要排在第 37 位之后。
  // 2026-11-24：兜底窗 7→1 天后 r 条铺到 4 天（0.01*i），1 天窗外的只能靠 3 天保底与打分进来，
  // 所以总条数不再是 120——103 条 = 锁位 36 + 池外 opinion 1 + 打分 66（池只收到 1 天内的 r）。
  const list = [view('a-new', { entities: ['小众A'], ts: daysAgo(300) })];
  for (let i = 0; i < 400; i += 1) list.push(view(`r${i}`, { ts: daysAgo(0.01 * i) }));
  // 池外 opinion 只有 1 条：数量再多的话它会按 ts 倒序把上限塞满，把打分那条路挤成 0
  list.push(view('op-old', { ts: daysAgo(400), type: 'opinion' }));
  const got = makeEnv(list, { sleepCandidateCap: 120 }).memoryTexts('小众A');
  const ids = got.map((m) => m.id);
  assert.ok(ids.includes('a-new'), '每实体最新一条先锁');
  assert.ok(ids.includes('op-old'), '池外 opinion 是补漏，不占锁位也要进来');
  // 锁位区 = 实体最新 1 条 + 最近 3 天 35 条 = 36 条；之后才轮到打分
  assert.ok(ids.filter((id) => id.startsWith('r')).length >= 35, '最近 3 天至少占满锁位剩下的 35 个（120×30% − 实体 1 条）');
  // 1 天窗外的 r 不再靠兜底铺满：候选数是「锁位 36 + 池外 1 + 打分」的真数，不是硬顶 120
  assert.ok(got.length < 120, `1 天兜底后候选不再被铺满上限，实际 ${got.length}`);
});

test('保底三路都不需要时名额全给打分：全部老条目 + 无 opinion/observation 也不浪费名额', async () => {
  const list = [];
  for (let i = 0; i < 200; i += 1) list.push(view(`h${i}`, { entities: ['树莓派'], ts: daysAgo(60 + i) }));
  const got = makeEnv(list, { sleepCandidateCap: 120 }).memoryTexts('树莓派');
  // 每实体最新一条 = 1 条保底，最近 3 天 0 条，opinion/observation 0 条，其余 119 条走分数
  assert.equal(got.length, 120);
  assert.equal(got[0].id, 'h0', '实体最新一条排最前（保底先锁）');
});

test('opinion/observation 保底：池外很老的那条也要被锁进来', async () => {
  // 「本批点名」实体下 200 条老 world（hits=1 但比它更近的候选一大把）+ 40 条局限型 observation。
  // op-old 不命中实体、进不了分池，但类型保底要给它留位置（锁位 36 里有它）。
  const list = [];
  for (let i = 0; i < 200; i += 1) list.push(view(`h${i}`, { entities: ['本批点名'], ts: daysAgo(60 + i) }));
  for (let i = 0; i < 40; i += 1) list.push(view(`w${i}`, { ts: daysAgo(2 + i * 0.01), type: 'world' }));
  list.push(view('op-old', { ts: daysAgo(400), type: 'opinion' }));
  const got = makeEnv(list, { sleepCandidateCap: 120 }).memoryTexts('本批点名');
  const ids = got.map((m) => m.id);
  assert.ok(ids.includes('op-old'), '池外很老的 opinion 要锁进来');
});

// ── 2026-11-25（t-mwufux05-kykx）：K 只有 sleepCandidateCap 一个来源 ──

test('K 只认配置：给 7 就装 7（没有隐藏的 120/300 下限），保底名额随之按 30% 算', async () => {
  // 450 条同实体命中 + 400 条最近一天：任何「先到先得塞 300」的残留都会让条数 ≥ 120。
  // cap=7 → 保底名额 max(1, floor(7*0.3)) = 2，剩下 5 个名额给打分，总数不超过 7。
  const list = [];
  for (let i = 0; i < 450; i += 1) list.push(view(`h${i}`, { entities: ['树莓派'], ts: daysAgo(200 + i) }));
  for (let i = 0; i < 400; i += 1) list.push(view(`r${i}`, { ts: daysAgo(0.001 * i) }));
  const got = makeEnv(list, { sleepCandidateCap: 7 }).memoryTexts('树莓派');
  assert.equal(got.length, 7, `cap=7 就该只装 7 条，实际 ${got.length}`);
  // cap=1 也照办（保底 1 条），不会退回 120
  assert.equal(makeEnv(list, { sleepCandidateCap: 1 }).memoryTexts('树莓派').length, 1);
});

test('候选不满 cap 时不补凑：1 天兜底 + 3 天保底的条目加起来少于 cap 就照实交少', async () => {
  const list = [view('a', { entities: ['树莓派'], ts: daysAgo(300) }), view('b', { ts: daysAgo(0.5) })];
  const got = makeEnv(list, { sleepCandidateCap: 120 }).memoryTexts('树莓派');
  assert.ok(got.length < 120, `池子只有 2 条，不该补到 120，实际 ${got.length}`);
  assert.deepEqual(got.map((m) => m.id).sort(), ['a', 'b']);
});

test('token 上限仍走真实窗口：装不下就少带', async () => {
  const transcript = '树莓派'.repeat(100);
  const old = daysAgo(30);
  const list = [];
  for (let i = 0; i < 20; i += 1) {
    list.push(view(`m${i}`, { entities: ['树莓派'], ts: old, text: '记'.repeat(400) }));
  }
  const env = makeEnv(list, { contextWindowTokens: 4000 });
  const got = env.memoryTexts(transcript);
  // 窗口 4000 − 输出预留 1000 − 外壳（记录 400 + SLEEP_PROMPT_SHELL_TOKENS 800）= 1800
  const budget = 4000 - 1000 - (estimateTokens(transcript) + 800);
  const used = got.reduce((n, m) => n + itemTokensOf(m, (x) => x.text, OVERHEAD), 0);
  assert.ok(got.length > 0 && got.length < list.length, `应少于 ${list.length} 条，实际 ${got.length}`);
  assert.ok(used <= budget, `装进去的 ${used} token 不该超预算 ${budget}`);
});

test('窗口已知但一条都装不下时交空表（不无视预算硬塞）', async () => {
  const old = daysAgo(30);
  const list = [view('m1', { entities: ['树莓派'], ts: old })];
  const env = makeEnv(list, { contextWindowTokens: 1000 });
  assert.equal(env.memoryTexts('树莓派'.repeat(133)).length, 0);
});

// ── 2026-11-24（backlog-bl-mwuf10gc-a948 推荐档）：向量 top N + 1 天兜底 ──

test('向量 top N 真生效：非命中邻居只放余弦降序前 200 条进池（default 200）', async () => {
  // 1 条实体命中 + 400 条非命中邻居，余弦从 0.99 一路降到 0.001：只有前 200 条该进池。
  // 上限设 10000 让 K 不截断，直接看候选池规模；none 组做对照（读坏口径 = 不限）。
  const old = daysAgo(30);
  const list = [view('a', { entities: ['树莓派'], ts: old })];
  const vecOf = new Map([['a', Float32Array.from([1, 0, 0])]]);
  for (let i = 0; i < 400; i += 1) {
    list.push(view(`n${i}`, { ts: old }));
    const x = 0.99 - i * 0.002;
    vecOf.set(`n${i}`, Float32Array.from([x, Math.sqrt(Math.max(0, 1 - x * x)), 0]));
  }
  const capped = makeEnv(list, { vecOf, sleepCandidateCap: 10000 }).memoryTexts('树莓派').map((m) => m.id);
  // 命中 1 + 邻居 200
  assert.equal(capped.length, 201, '默认 top 200：1 条命中 + 200 条邻居');
  assert.ok(capped.includes('n0') && capped.includes('n199'), '余弦最高的前 200 条都要在');
  assert.ok(!capped.includes('n200') && !capped.includes('n399'), '第 201 名及以后不该进池');
  // 不限档（读坏 sleepVectorTopN → 不限，恢复 cos>0 全收）作对照：401 条
  assert.equal(makeEnv(list, { vecOf, sleepCandidateCap: 10000, sleepVectorTopN: 'abc' }).memoryTexts('树莓派').length, 401);
});

test('sleepVectorTopN 读坏退回不限：NaN / 负数 / 非数字 / Infinity 都按 cos>0 全收', async () => {
  const old = daysAgo(30);
  const list = [view('a', { entities: ['树莓派'], ts: old })];
  const vecOf = new Map([['a', Float32Array.from([1, 0, 0])]]);
  for (let i = 0; i < 300; i += 1) {
    list.push(view(`n${i}`, { ts: old }));
    const x = 0.9 - i * 0.002;
    vecOf.set(`n${i}`, Float32Array.from([x, Math.sqrt(1 - x * x), 0]));
  }
  for (const bad of [Number.NaN, -5, 'abc', {}, Infinity]) {
    const got = makeEnv(list, { vecOf, sleepCandidateCap: 10000, sleepVectorTopN: bad }).memoryTexts('树莓派');
    assert.equal(got.length, 301, `sleepVectorTopN=${String(bad)} 应退回不限（1 命中 + 300 邻居）`);
  }
  // 显式 0 也是「不限」
  assert.equal(makeEnv(list, { vecOf, sleepCandidateCap: 10000, sleepVectorTopN: 0 }).memoryTexts('树莓派').length, 301);
  // 配成一个具体的 N 就截到 N
  assert.equal(makeEnv(list, { vecOf, sleepCandidateCap: 10000, sleepVectorTopN: 50 }).memoryTexts('树莓派').length, 51);
});

test('实体直接命中者不受 top N 约束，余弦分照算（别把 411-419 的 continue 加回来）', async () => {
  // 命中实体的 3 条余弦都很低（0.04/0.03/0.02），邻居 300 条余弦都更高：top 20 会把邻居全放进来，
  // 命中者仍必须在池里，且分数里吃得到余弦——用 selectCandidates 直接看 vecOf 与打分。
  const old = daysAgo(30);
  const list = [];
  const vecOf = new Map();
  const mkVec = (x) => Float32Array.from([x, Math.sqrt(Math.max(0, 1 - x * x)), 0]);
  for (let i = 0; i < 3; i += 1) {
    list.push(view(`h${i}`, { entities: ['树莓派'], ts: old, text: `命中条目 ${i}` }));
    vecOf.set(`h${i}`, mkVec(0.04 - i * 0.01));
  }
  for (let i = 0; i < 300; i += 1) {
    list.push(view(`n${i}`, { ts: old }));
    vecOf.set(`n${i}`, mkVec(0.99 - i * 0.001));
  }
  // 用 makeEnv 的公开面走 memoryTexts：cap 10000 不截断，命中者必须在候选里
  const ids = makeEnv(list, { vecOf, sleepCandidateCap: 10000, sleepVectorTopN: 20 }).memoryTexts('树莓派').map((m) => m.id);
  for (const id of ['h0', 'h1', 'h2']) assert.ok(ids.includes(id), `${id} 是实体直接命中者，不受 top 20 约束`);
  // 余弦分：命中者 vecOf 里要有 ≥0 的余弦值。h0 余弦 0.04 的「命中集内排序」要看分数差，
  // 这里直接比对同一实体命中集内 h0/h2 的排序：h0 余弦更高，新鲜度/类型一致时就该排在 h2 前面。
  const order = ids.filter((id) => id.startsWith('h'));
  assert.deepEqual(order, ['h0', 'h1', 'h2'], '命中集内按余弦降序（余弦分没丢）');
});

test('兜底 1 天生效：半天的进来，2 天以前的不靠兜底进来', async () => {
  // 无实体、无向量：候选只剩兜底窗（1 天）与保底二（3 天，原值不动）。
  // 先钉兜底窗本身：0.5 天内的条目从兜底路进；再钉 4 天前的条目不进来（7 天窗时会进）。
  const list = [view('fresh', { ts: daysAgo(0.5) })];
  assert.deepEqual(makeEnv(list).memoryTexts('无关的一句话').map((m) => m.id), ['fresh'], '0.5 天内的条目靠兜底进来');

  const old = [view('four-days', { ts: daysAgo(4) }), view('old', { ts: daysAgo(30) })];
  assert.deepEqual(makeEnv(old).memoryTexts('无关的一句话').map((m) => m.id), [], '4 天前的既不进 1 天兜底、也不进 3 天保底');

  // 保底二仍是 3 天：2 天前的条目走保底二进来（这条钉住「原 3 天保底不动」）。
  const two = [view('two-days', { ts: daysAgo(2) })];
  assert.deepEqual(makeEnv(two).memoryTexts('无关的一句话').map((m) => m.id), ['two-days'], '2 天前的靠 3 天保底进来');
});
