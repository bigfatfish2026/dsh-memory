/**
 * pg 上 observe_task 收尾 CAS 的租约属主条件（2026-12-16，票 t-mxq1gmnv-924r）。
 *
 * 生产 pg 路径跑的是 sqlite 那份 SQL：state 的同步壳（createPgBackend().connect()）
 * 被 backendOf() 包成 sqlite 后端，语句里的 `?` 由同步壳换成 `$n` 发给 pg。
 * completeObserveTask / failObserveTask 的属主条件原来写成
 * `(? IS NULL OR lease_owner = ?)`，第一个参数落在 `$n IS NULL` 这种没有类型
 * 上下文的位置，PG 规划阶段推不出类型，整条 UPDATE 报
 * `could not determine data type of parameter $4`（fail 那条是 $5）。
 * 生产表现：每档 observe 收尾 processed=20 failed=20（~/logs/memory_sleep.log）。
 *
 * 修法是给该参数显式 `CAST(? AS text)`。本用例按生产同形（sqlite 后端 + pg 同步壳）
 * 跑 lease → complete 与 lease → fail；没有 pg 时跳过（与 test/pg-backend.test.mjs
 * 同口径，不打红测试）。写只用临时 entity_key，结束前删掉。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createPgBackend } from '../lib/store/pg-backend.js';
import { createSqliteBackend } from '../lib/store/sqlite-backend.js';

const PASSWORD_FILE = path.join(os.homedir(), 'pg.env');
const KEY = '__pgtest_observe_owner__';

function pgReady() {
  if (!fs.existsSync(PASSWORD_FILE)) return false;
  try {
    const backend = createPgBackend({ timeoutMs: 5000 });
    backend.memories.count();
    backend.close();
    return true;
  } catch {
    return false;
  }
}

const hasPg = pgReady();

/** 生产同形：pg 同步壳 + sqlite 后端（? → $n 由同步壳做）。 */
function fixture() {
  const backend = createPgBackend({ timeoutMs: 5000, dim: 1024 });
  const shim = backend.connect();
  const queues = createSqliteBackend({ connection: shim, pragmas: false }).queues;
  return {
    queues,
    /** 直接读一行：observe_task 里可能本来就有别的 pending 行，别靠待领列表判断。 */
    row: () => shim.prepare('SELECT status, tries, version, lease_owner FROM observe_task WHERE entity_key = ?').get(KEY),
    reset: () => shim.exec(`DELETE FROM observe_task WHERE entity_key = '${KEY}'`),
    close: () => backend.close(),
  };
}

test('pg：observe_task 带 owner 收尾不再报 $4（complete）', { skip: !hasPg }, () => {
  const { queues, row, reset, close } = fixture();
  reset();
  try {
    const now = Date.now();
    const owner = 'pgtest-owner';
    assert.equal(queues.enqueueObserveTask({ entityKey: KEY, entityId: '', reason: 'pgtest', now }).version, 1);
    assert.equal(queues.leaseObserveTask({ entityKey: KEY, version: 1, owner, leaseUntil: now + 60000, now }), 1);
    // 修之前这一句抛 could not determine data type of parameter $4，行原地卡在 leased
    assert.equal(queues.completeObserveTask(KEY, 1, now, owner), 1);
    const after = row();
    assert.equal(String(after.status), 'done', 'complete 之后状态应是 done');
    assert.equal(String(after.lease_owner), '', 'complete 之后要清掉 lease_owner');
  } finally {
    reset();
    close();
  }
});

test('pg：observe_task 带 owner 记失败不再报 $5（fail，tries+1）', { skip: !hasPg }, () => {
  const { queues, row, reset, close } = fixture();
  reset();
  try {
    const now = Date.now();
    const owner = 'pgtest-owner';
    queues.enqueueObserveTask({ entityKey: KEY, entityId: '', reason: 'pgtest', now });
    assert.equal(queues.leaseObserveTask({ entityKey: KEY, version: 1, owner, leaseUntil: now + 60000, now }), 1);
    // 修之前这一句抛 could not determine data type of parameter $5，tries 不推进
    assert.equal(queues.failObserveTask(KEY, 1, now, 'pgtest 故意失败一次', owner), 1);
    const after = row();
    assert.equal(String(after.status), 'pending', '失败后任务应回到 pending');
    assert.equal(Number(after.tries), 1, '失败必须推进 tries');
    assert.equal(String(after.lease_owner), '', '失败后要清掉 lease_owner');
  } finally {
    reset();
    close();
  }
});

test('pg：复核结论写库的 validTo / updatedAt 列名不再折成小写', { skip: !hasPg }, () => {
  const backend = createPgBackend({ timeoutMs: 5000, dim: 1024 });
  const memories = createSqliteBackend({ connection: backend.connect(), pragmas: false }).memories;
  try {
    // 不存在的 id：只想让这句话在 pg 上真正执行一次（0 行也算通过）。
    // 修之前报 column "validto" of relation "memories" does not exist，observe 的
    // applyReviewDecisions 就这样被 catch 掉，归档/恢复一条都落不下去。
    const changed = memories.reviewObservation('__pgtest_missing__', {
      status: 'active',
      reason: 'pgtest',
      validTo: null,
      updatedAt: new Date().toISOString(),
      extra: null,
    });
    assert.equal(Number(changed), 0);
  } finally {
    backend.close();
  }
});
