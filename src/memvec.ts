/**
 * 记忆向量层：向量存 sqlite-vec，进程里不再有那份 11MB 的 Float32Array。
 *
 * 表结构
 *   vec_items(rowid, embedding float[1024] cosine)   ← vec0 虚拟表
 *   vec_map(rowid, id)                                ← rowid ↔ 记忆 id 的映射
 *
 * 2026-12-03（第 5 步第 2 批）：对外面全部改成 Promise。vec0 的 SQL 仍在
 * `store/sqlite-backend.ts` / `store/kysely-sqlite.ts` 的向量仓储里，同步 API 只收在
 * 后端实现内部；业务层不再拿 DatabaseSync 直接调 knn/insert。
 */
import fs from 'node:fs';
import { createSqliteBackend } from './store/sqlite-backend.js';
import { adaptSyncBackend } from './store/backend-async-bridge.js';
import { backendTarget } from './store/backend-target.js';
import type { BackendTarget } from './store/backend-target.js';
import type { BackendAsync } from './store/backend-async.js';
import type { StoreDb } from './store/sql/types.js';
import type { MemVectorsLike } from './store/types.js';

/** 向量层句柄：store 只认 MemVectorsLike 那几件事，这里给全量面。 */
export interface MemVectors extends MemVectorsLike {}

/** openMemVectors 的注入面。 */
export interface OpenMemVectorsOptions {
  dbPath?: string;
  dim?: number;
  logger?: { info?: (line: string) => void };
  /** 生产路径：store 的唯一后端；不再另开连接。 */
  target?: BackendTarget;
  /** 旧测试/脚本：裸连接，内部适配成异步后端。 */
  connection?: unknown;
}

/** 旧入口：拿到的是后端里的向量仓储，SQL 已不在本文件。 */
export function openMemVectors({ dbPath, dim = 1024, logger, target, connection }: OpenMemVectorsOptions = {}): MemVectors {
  if (!dbPath) throw new Error('dbPath 必填');
  let backend: BackendAsync<StoreDb> | null = target ? backendTarget(target) : null;
  let owned: { close(): Promise<void>; backend: BackendAsync<StoreDb> } | null = null;
  if (!backend) {
    if (connection) {
      backend = backendTarget(connection as BackendTarget);
    } else {
      if (!fs.existsSync(dbPath)) {
        throw new Error(`记忆向量库还没有：${dbPath}（跑 node scripts/rebuild_vectors.mjs 重建）`);
      }
      const created = adaptSyncBackend(createSqliteBackend({ dbPath, dim, allowExtension: true }));
      owned = { close: () => created.close(), backend: created as unknown as BackendAsync<StoreDb> };
      backend = owned.backend;
      logger?.info?.(`memory vectors opened: dim=${dim}`);
    }
  }
  const vectors = backend!.vectors;
  return {
    get dim() { return vectors.dim || dim; },
    get rows() { return vectors.rows; },
    insert: (id, vec) => vectors.insert(id, vec),
    replace: (id, vec) => vectors.replace(id, vec),
    remove: (ids) => vectors.remove(ids),
    knn: (query, k, opts = {}) => vectors.search(query, k, opts),
    viewAll: () => vectors.viewAll(),
    checkpoint: () => vectors.checkpoint(),
    backupTo: (dstPath) => vectors.backupTo(dstPath),
    close: () => owned ? owned.close() : Promise.resolve(),
  };
}
