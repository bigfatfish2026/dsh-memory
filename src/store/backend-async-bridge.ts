/**
 * 同步后端 → 异步契约的桥（2026-12-03，t-mx7756g4-tfu8）。
 *
 * sqlite 走 `createKyselySqliteBackend`，pg 后端（pg-worker 同步门面）还没异步化，
 * 内核又只认 `BackendAsync`。这一层把同步后端的仓储方法逐个 Promise 化，
 * 连接/事务仍落在原实例上；pg 后端有异步实现的那天，删掉这个文件即可。
 *
 * 两个约定：
 *   - `mapClaimed` 是纯内存映射，保持同步（与 AsyncLedgerOps 契约一致）；
 *   - 事务用 `BEGIN/COMMIT/ROLLBACK` 包住 async 回调——pg 的同步门面只提供
 *     transaction(fn) 的同步形，拆不开「先等回调、再提交」，这里借它的 exec 原语。
 */
import type { DatabaseBackend } from './backend.js';
import type {
  AsyncLedgerOps, AsyncTransaction, BackendAsync, DiscardRepositoryAsync, EntityRepositoryAsync,
  LinkRepositoryAsync, MemoryRepositoryAsync, MetaRepositoryAsync, PersonRepositoryAsync, QueueRepositoryAsync,
  TidyRepositoryAsync, VectorRepositoryAsync,
} from './backend-async.js';
import type { LedgerOps } from '../ledger.js';
import type { StoreDb } from './sql/types.js';
import type { MemVectorsLike, Row, VectorHit } from './types.js';
import type { Kysely } from 'kysely';

/** 同步仓储 → 同名异步仓储：函数返回包 Promise，标量属性原样透传。 */
type Asyncify<T> = {
  [K in keyof T]: T[K] extends (...args: infer A) => infer R
    ? (...args: A) => Promise<Awaited<R>>
    : T[K];
};

function asyncRepo<T extends object>(repo: T): Asyncify<T> {
  return new Proxy(repo, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (typeof value === 'function') {
        return (...args: unknown[]) => Promise.resolve(value.apply(target, args));
      }
      return value;
    },
  }) as Asyncify<T>;
}

/** 队列适配器：只有 mapClaimed 保持同步，其余包 Promise。 */
function asyncLedgerOps(ops: LedgerOps): AsyncLedgerOps {
  return {
    ready: async () => ops.ready(),
    select: async (q) => ops.select(q) ?? [],
    markRunning: async (row, o) => ops.markRunning(row, o),
    mapClaimed: (row, attempts) => ops.mapClaimed(row, attempts),
    setDone: async (id, o) => ops.setDone(id, o),
    setBack: async (id, o) => ops.setBack(id, o),
    setDead: async (id, o) => ops.setDead(id, o),
    ...(ops.setSkipped
      ? { setSkipped: async (id: string | number, o: { message: string | null; now: number }) => ops.setSkipped!(id, o) }
      : {}),
    reap: async (q) => ops.reap(q),
    counts: async (q) => ops.counts(q),
    backState: ops.backState,
  };
}

/** 同步向量仓储 → 内核用的同步句柄（MemVectorsLike 本来就是同步面）。 */
function syncVectorsOf(repo: DatabaseBackend['vectors']): MemVectorsLike {
  return {
    get dim() { return repo.dim; },
    get rows() { return repo.rows; },
    insert: async (id, vec) => repo.insert(id, vec) as number,
    replace: async (id, vec) => repo.replace(id, vec) as number,
    remove: async (ids) => repo.remove(ids) as number,
    knn: async (query, k, opts) => repo.search(query, k, opts) as VectorHit[],
    viewAll: async () => repo.viewAll() as Map<string, Float32Array>,
    checkpoint: async () => { repo.checkpoint(); },
    backupTo: (dstPath) => repo.backupTo(dstPath),
    close: async () => { /* 连接归后端所有 */ },
  };
}

/**
 * 把同步后端包成内核认的异步面。`connect()` 返回的仍是原后端连接
 * （pg 是 DatabaseSync 形状的同步壳），内核里给同步模块用的 `state.db` 也拿它。
 */
export function adaptSyncBackend(sync: DatabaseBackend): BackendAsync<StoreDb> & { syncVectors: MemVectorsLike } {
  const queues = {
    ...asyncRepo(sync.queues),
    async curateOps(input: Parameters<DatabaseBackend['queues']['curateOps']>[0]): Promise<AsyncLedgerOps> {
      return asyncLedgerOps(sync.queues.curateOps(input));
    },
    async pendingOpsOps(input: Parameters<DatabaseBackend['queues']['pendingOpsOps']>[0]): Promise<AsyncLedgerOps> {
      return asyncLedgerOps(sync.queues.pendingOpsOps(input));
    },
  } as unknown as QueueRepositoryAsync;

  const backend: BackendAsync<StoreDb> & { syncVectors: MemVectorsLike } = {
    kind: sync.kind,
    location: sync.location,
    dbPath: sync.dbPath,
    syncDb: () => sync.connect(),
    async connect() {
      return sync.connect() as unknown as Kysely<StoreDb>;
    },
    async close() {
      sync.close();
    },
    async tableExists(name) {
      return sync.tableExists(name);
    },
    async tableSql(name) {
      return sync.tableSql(name);
    },
    async columnNames(table) {
      return sync.columnNames(table);
    },
    async exec(sql) {
      sync.exec(sql);
    },
    async transaction<T>(fn: (trx: AsyncTransaction<StoreDb>) => Promise<T>): Promise<T> {
      const handle = sync.connect();
      sync.exec('BEGIN');
      try {
        const out = await fn(handle as unknown as AsyncTransaction<StoreDb>);
        sync.exec('COMMIT');
        return out;
      } catch (error) {
        try { sync.exec('ROLLBACK'); } catch { /* 交给上层重建 */ }
        throw error;
      }
    },
    async readTransaction<T>(fn: (db: Kysely<StoreDb>) => Promise<T>): Promise<T> {
      const handle = sync.connect();
      sync.exec('BEGIN');
      try {
        const out = await fn(handle as unknown as Kysely<StoreDb>);
        sync.exec('COMMIT');
        return out;
      } catch (error) {
        try { sync.exec('ROLLBACK'); } catch { /* 同上 */ }
        throw error;
      }
    },
    async checkpoint() {
      sync.checkpoint();
    },
    async integrityCheck() {
      return sync.integrityCheck();
    },
    async backupTo(dstPath) {
      await sync.backupTo(dstPath);
    },
    meta: asyncRepo(sync.meta) as unknown as MetaRepositoryAsync,
    memories: asyncRepo(sync.memories) as unknown as MemoryRepositoryAsync,
    links: asyncRepo(sync.links) as unknown as LinkRepositoryAsync,
    entities: asyncRepo(sync.entities) as unknown as EntityRepositoryAsync,
    people: asyncRepo(sync.people) as unknown as PersonRepositoryAsync,
    queues,
    tidy: asyncRepo(sync.tidy) as unknown as TidyRepositoryAsync,
    discards: asyncRepo(sync.discards) as unknown as DiscardRepositoryAsync,
    vectors: asyncRepo(sync.vectors) as unknown as VectorRepositoryAsync,
    vectorSearch(query, k, opts) {
      return Promise.resolve(sync.vectorSearch(query, k, opts) as VectorHit[]);
    },
    syncVectors: syncVectorsOf(sync.vectors),
  };
  return backend;
}

export type { Row };
