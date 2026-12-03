/**
 * pg 同步桥单测（2026-12-03，t-mx6yige1-mj9f）。
 *
 * 不连真 pg：只用 worker 的 ping/sleep/crash 三条内建方法验证
 * 正常往返、超时自愈、worker 崩溃、大结果走临时文件、两个桥互不串音。
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import { createPgBridge } from '../lib/store/pg-bridge.js';

const cfg = {
  host: '127.0.0.1', port: 5433, database: 'dsh', user: 'postgres', password: 'unused-for-ping', schema: 'memory',
};

test('桥：正常往返（ping 原样带回）', async () => {
  const bridge = createPgBridge(cfg, { timeoutMs: 5000 });
  try {
    assert.deepEqual(bridge.call('ping', { a: 1, b: 'x' }), { a: 1, b: 'x' });
  } finally {
    bridge.close();
  }
});

test('桥：超时抛错并自愈（下次调用还能用）', async () => {
  const bridge = createPgBridge(cfg, { timeoutMs: 100 });
  try {
    assert.throws(() => bridge.call('sleep', { ms: 400 }), /超时/);
    // 超时后 worker 已重建，事务状态丢弃但通道恢复
    assert.deepEqual(bridge.call('ping', { ok: 1 }), { ok: 1 });
  } finally {
    bridge.close();
  }
});

test('桥：worker 崩溃后下一次调用报错，重建后恢复', async () => {
  const bridge = createPgBridge(cfg, { timeoutMs: 150 });
  try {
    assert.throws(() => bridge.call('crash'), /超时/);
    assert.deepEqual(bridge.call('ping', { back: true }), { back: true });
  } finally {
    bridge.close();
  }
});

test('桥：超过共享内存容量的结果走临时文件', async () => {
  const bridge = createPgBridge(cfg, { timeoutMs: 5000, capacity: 64 * 1024 });
  try {
    const big = 'x'.repeat(200_000);
    const out = bridge.call('ping', { big });
    assert.equal(out.big.length, 200_000);
    assert.equal(out.big, big);
  } finally {
    bridge.close();
  }
});

test('桥：两个实例各自一条 worker，调用不串音', async () => {
  const a = createPgBridge(cfg, { timeoutMs: 5000 });
  const b = createPgBridge(cfg, { timeoutMs: 5000 });
  try {
    for (let i = 0; i < 20; i += 1) {
      assert.equal(a.call('ping', { v: i }).v, i);
      assert.equal(b.call('ping', { v: i * 10 }).v, i * 10);
    }
  } finally {
    a.close();
    b.close();
  }
});

test('桥：未知方法抛错，错误文本带方法名', async () => {
  const bridge = createPgBridge(cfg, { timeoutMs: 5000 });
  try {
    assert.throws(() => bridge.call('nope'), /未知 worker 方法：nope/);
  } finally {
    bridge.close();
  }
});

test('桥：关闭后调用报「已关闭」', async () => {
  const bridge = createPgBridge(cfg, { timeoutMs: 5000 });
  bridge.close();
  assert.throws(() => bridge.call('ping'), /已关闭|已退出/);
});
