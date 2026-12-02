/**
 * 记忆向量层：向量存 sqlite-vec，进程里不再有那份 11MB 的 Float32Array。
 *
 * 表结构
 *   vec_items(rowid, embedding float[1024] cosine)   ← vec0 虚拟表
 *   vec_map(rowid, id)                                ← rowid ↔ 记忆 id 的映射
 *
 * 2026-12-02：vec0 的 SQL 已收进 src/store/sqlite-backend.ts 的向量仓储，
 * 本文件只保留旧导出面（openMemVectors / MemVectors），调用方一行不改。
 * 传入 connection 时复用调用方的连接（store 用它把正文和向量放进同一个事务）。
 */
import fs from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import type { MemVectorsLike } from './store/types.js';
import { backendOf, createSqliteBackend } from './store/sqlite-backend.js';
import type { DatabaseBackend } from './store/backend.js';

/** 向量层句柄：store 只认 MemVectorsLike 那几件事，这里给全量面。 */
export interface MemVectors extends MemVectorsLike {
  readonly dim: number;
  readonly rows: number;
  insert(id: string, vec: Float32Array): number;
  replace(id: string, vec: Float32Array): number;
  remove(ids: string[] | null | undefined): number;
  close(): void;
}

/** openMemVectors 的注入面。 */
export interface OpenMemVectorsOptions {
  dbPath?: string;
  dim?: number;
  logger?: { info?: (line: string) => void };
  connection?: DatabaseSync | null;
}

/** 旧入口：拿到的是 sqlite 后端里的向量仓储，SQL 已不在本文件。 */
export function openMemVectors({ dbPath, dim = 1024, logger, connection }: OpenMemVectorsOptions = {}): MemVectors {
  if (!dbPath) throw new Error('dbPath 必填');
  let backend: DatabaseBackend;
  let owns = false;
  if (connection) {
    backend = backendOf(connection);
  } else {
    if (!fs.existsSync(dbPath)) {
      throw new Error(`记忆向量库还没有：${dbPath}（跑 node scripts/rebuild_vectors.mjs 重建）`);
    }
    backend = createSqliteBackend({ dbPath, dim, allowExtension: true });
    owns = true;
    logger?.info?.(`memory vectors opened: dim=${dim}`);
  }

  return {
    get dim() { return backend.vectors.dim || dim; },
    get rows() { return backend.vectors.rows; },
    insert: (id, vec) => backend.vectors.insert(id, vec),
    replace: (id, vec) => backend.vectors.replace(id, vec),
    remove: (ids) => backend.vectors.remove(ids),
    knn: (query, k, opts = {}) => backend.vectors.search(query, k, opts),
    viewAll: () => backend.vectors.viewAll(),
    checkpoint: () => backend.vectors.checkpoint(),
    backupTo: (dstPath) => backend.vectors.backupTo(dstPath),
    close: () => {
      if (owns) backend.close();
    },
  };
}
