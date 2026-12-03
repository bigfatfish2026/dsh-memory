/**
 * entity-queue 调度挂载：判断必须走异步后端（2026-12-03，t-mx7hq2ro-hc0g）。
 *
 * 回归现场：pg 下 store.db() 是同步壳，壳里的 queues.hasCurateTables 是恒 false 的桩，
 * 启动检查拿它判表就误报「curate_queue 不在，调度不挂」。这里用假 StoreState 钉住两件事：
 *   1. 判表和僵尸回收都打异步 backend.queues，不碰 db() 同步壳；
 *   2. 表不在时依旧不挂调度，文案不变（可 grep）。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { setupEntityQueue } from '../lib/entity-worker.js';

function tmpLog() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'entity-mount-'));
  return { dir, file: path.join(dir, 'entity.log') };
}

function fakeStore({ hasTables, reapCount = 3 }) {
  const calls = { hasCurateTables: 0, reap: 0, db: 0 };
  const store = {
    backend: {
      transaction() {},
      memories: {},
      queues: {
        async hasCurateTables() {
          calls.hasCurateTables += 1;
          return hasTables;
        },
        async reapCurateRuns() {
          calls.reap += 1;
          return reapCount;
        },
      },
    },
    // 同步壳：修复前挂载判断会先走这里；再走它就是回归
    db() {
      calls.db += 1;
      throw new Error('不该走同步壳 db()');
    },
  };
  return { store, calls };
}

function cfgFor(file) {
  return { entityQueue: { logFile: file, tickMs: 600000 }, sleepLogFile: file };
}

async function waitFor(file, needle, timeoutMs = 3000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    let text = '';
    try { text = fs.readFileSync(file, 'utf8'); } catch { /* 还没写 */ }
    if (text.includes(needle)) return text;
    await new Promise((r) => setTimeout(r, 20));
  }
  return fs.readFileSync(file, 'utf8');
}

test('表在：走异步 backend 判表并挂调度，不碰同步壳', async () => {
  const { dir, file } = tmpLog();
  const { store, calls } = fakeStore({ hasTables: true });
  const handle = setupEntityQueue({}, store, cfgFor(file));
  try {
    const text = await waitFor(file, '调度已挂');
    assert.ok(text.includes('调度已挂'), `没挂上：${text}`);
    assert.ok(text.includes('curate_run 僵尸回收：3 条'), `僵尸回收没走异步 queues：${text}`);
    assert.equal(calls.hasCurateTables, 1, '挂载判断应只问一次异步 queues');
    assert.equal(calls.reap, 1, '僵尸回收应走异步 reapCurateRuns');
    assert.equal(calls.db, 0, '修复后不许再走同步壳 db()');
    assert.equal(handle.stats().disabled, false);
  } finally {
    handle.dispose();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('表不在：不挂调度，文案保持可 grep', async () => {
  const { dir, file } = tmpLog();
  const { store, calls } = fakeStore({ hasTables: false });
  const handle = setupEntityQueue({}, store, cfgFor(file));
  try {
    const text = await waitFor(file, 'curate_queue 不在');
    assert.ok(text.includes('curate_queue 不在，调度不挂（先跑 scripts/apply-curate-schema.mjs）'), text);
    assert.equal(calls.reap, 0, '表不在不该回收 run');
    assert.equal(calls.db, 0);
  } finally {
    handle.dispose();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
