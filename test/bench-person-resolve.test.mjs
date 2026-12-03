/**
 * 探针输出脱敏（审计 P1：bench 把 namespace/key 原样送 stdout）。
 * 只打 namespace 聚合数，不回显 key。
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import { maskIdentifiers } from '../scripts/bench-person-resolve.mjs';

const KEYS = ['ABCDEF0123456789ABCDEF0123456789', 'FEDCBA9876543210FEDCBA9876543210'];

test('标识按 namespace 聚合，键值不进输出', async () => {
  const out = maskIdentifiers([
    { namespace: 'qq:group', key: KEYS[0] },
    { namespace: 'qq:group', key: KEYS[1] },
    { namespace: 'sbi:player', key: '鱼鱼' },
  ]);
  assert.deepEqual(out, [{ namespace: 'qq:group', count: 2 }, { namespace: 'sbi:player', count: 1 }]);
  const text = JSON.stringify(out);
  for (const key of KEYS) assert.equal(text.includes(key), false, key);
  assert.equal(text.includes('鱼鱼'), false);
});
