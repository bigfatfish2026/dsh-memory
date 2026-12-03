/**
 * 入参归一：业务模块既接受 StoreState / BackendAsync，也兼容测试与旧脚本手里的
 * DatabaseSync。生产路径应传 state.backend（或 state）；裸连接只留给还没迁移的
 * 调用方，内部用同步适配桥包成 BackendAsync，保证模块实现里只有 await backend.*。
 */
import type { DatabaseSync } from 'node:sqlite';
import type { BackendAsync } from './backend-async.js';
import type { StoreDb } from './sql/types.js';
import type { StoreState } from './types.js';
import { adaptSyncBackend } from './backend-async-bridge.js';
import { backendOf } from './sqlite-backend.js';

/** 本批模块统一接受的入参。 */
export type BackendTarget = StoreState | BackendAsync<StoreDb> | DatabaseSync;

const ADAPTED = new WeakMap<object, BackendAsync<StoreDb>>();

/** 判断是不是异步后端（而不是 StoreState / 裸连接）。 */
function isBackendAsync(value: object): value is BackendAsync<StoreDb> {
  const v = value as BackendAsync<StoreDb>;
  return typeof v.transaction === 'function' && Boolean(v.memories) && Boolean(v.queues);
}

/** 入参 → 异步后端；裸 DatabaseSync 用同步桥适配并按连接缓存。 */
export function backendTarget(target: BackendTarget): BackendAsync<StoreDb> {
  if (!target) throw new Error('backendTarget: 需要 StoreState / BackendAsync / DatabaseSync');
  const state = target as StoreState;
  if (state.backend && typeof state.backend.transaction === 'function') return state.backend;
  if (isBackendAsync(target)) return target;
  let backend = ADAPTED.get(target as object);
  if (!backend) {
    backend = adaptSyncBackend(backendOf(target as DatabaseSync));
    ADAPTED.set(target as object, backend);
  }
  return backend;
}

/** 零散地方还要拿物理连接（备份、事务逐条保存点）时用；生产路径尽量别用。 */
export function syncDbOf(target: BackendTarget): DatabaseSync | null {
  const state = target as StoreState;
  if (state.backend) {
    const connect = (state as unknown as { connect?: () => DatabaseSync }).connect;
    if (typeof connect === 'function') return connect.call(state);
    if (typeof state.backend.syncDb === 'function') return state.backend.syncDb();
  }
  const backend = target as BackendAsync<StoreDb>;
  if (typeof backend.syncDb === 'function') return backend.syncDb();
  const db = target as DatabaseSync;
  return typeof (db as { prepare?: unknown }).prepare === 'function' ? db : null;
}
