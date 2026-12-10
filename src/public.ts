/**
 * dsh-memory 的只读公共接口。
 *
 * 别的插件/脚本要读记忆，一律走这里，不许再直接读 memories.jsonl / vectors.bin。
 * 默认跟事实源走（storage.backend=pg 就是 pg，sqlite 才打开 memory.db）；显式给了
 * 非默认库路径（--db /tmp/copy.db）仍按 sqlite 副本读。缺 memories 表时抛明确错误，
 * 不静默返回空数组。
 *
 * 用法：
 *   import { createMemoryReader } from '<plugin>/lib/public.js';
 *   const reader = createMemoryReader();               // 跟随事实源（pg / sqlite）
 *   const rows = reader.list({ status: 'active' });
 *   const one = reader.get('m_xxx');
 *   const vec = reader.allWithVectors({ includeMissing: false });
 *   reader.migrated();                                  // true/false
 *
 * 库默认路径可用 opts.dbPath / opts.db 或环境变量 DSH_MEMORY_DB 覆盖（测试指向副本）；
 * opts.backend 可显式钉 'sqlite' / 'pg'，不填 = auto（与 src/db/factory.ts 同口径）。
 */
import fs from 'node:fs';
import path from 'node:path';
import { isExplicitSqlitePath, pgOptionsOf } from './db/factory.js';
import type { PgConnectOptions } from './db/types.js';
import { createPgBackend } from './store/pg-backend.js';
import { createSqliteBackend } from './store/sqlite-backend.js';
import type { DatabaseBackend } from './store/backend.js';
import * as paths from './shared/paths.js';

export const DEFAULT_DB_PATH = paths.dbPath();

/** createMemoryReader 的入参：dbPath 优先，其次 db，再退环境变量。 */
export interface MemoryReaderOptions {
  dbPath?: string;
  db?: string;
  /** 存储后端：不填 auto（显式副本路径→sqlite；否则 pg 可用就走 pg）。 */
  backend?: 'sqlite' | 'pg' | 'auto';
  /** pg 连接覆盖（测试 / 临时 schema），缺省复用 DEFAULT_PG_MIRROR。 */
  pg?: PgConnectOptions;
}

/** list() 的过滤条件。 */
export interface MemoryListOptions {
  status?: string;
  type?: string;
  limit?: number | null;
}

/** count() 的过滤条件（同 list，不含 limit）。 */
export interface MemoryCountOptions {
  status?: string;
  type?: string;
}

/** allWithVectors() 的入参。 */
export interface MemoryVectorOptions {
  includeMissing?: boolean;
  limit?: number | null;
}

/** list()/get() 返回的一行：字段跟 memories 表列名一一对应。 */
export interface MemoryRowView {
  // 建表 DDL 里只有 text / rowSeq 是 NOT NULL；id（TEXT PRIMARY KEY）与 ts / type 都允许 NULL。
  id: string | null;
  text: string;
  tags: unknown[];
  source: string | null;
  ts: string | null;
  type: string | null;
  entities: unknown[];
  validFrom: string | null;
  supersedes: unknown[];
  updatedAt: string | null;
  status: string;
  statusRaw: string | null;
  reason: string | null;
  supersededBy: string | null;
  validTo: string | null;
  confidence: number | null;
  extra: Record<string, unknown>;
  rowSeq: number;
}

/** allWithVectors() 的一条：正文 + 向量，可能带 skipped 原因。 */
export interface MemoryVectorItem {
  id: string;
  text: string | null;
  tags: unknown[];
  type: string | null;
  ts: string | null;
  status: string;
  embedding: Float32Array | null;
  skipped?: 'no-vector' | 'missing-memory';
}

/** 只读句柄的对外面。 */
export interface MemoryReader {
  dbPath: string;
  migrated(): boolean;
  list(options?: MemoryListOptions): MemoryRowView[];
  count(options?: MemoryCountOptions): number;
  get(id: string): MemoryRowView | null;
  allWithVectors(options?: MemoryVectorOptions): MemoryVectorItem[];
  close(): void;
}

export class MemoryReaderError extends Error {
  declare code: string;

  constructor(message: string, code?: string) {
    super(message);
    this.name = 'MemoryReaderError';
    this.code = code ?? 'EMEMORY';
  }
}

export class MemoryNotMigratedError extends MemoryReaderError {
  declare dbPath: string;

  constructor(dbPath: string) {
    super(
      dbPath.startsWith('pg://')
        ? `库 ${dbPath} 里没有 memories 表：pg schema 还没建表或没迁移，先跑 `
          + 'plugins/dsh-memory/scripts/migrate-sqlite-to-pg.mjs。只读接口不读 jsonl。'
        : `库 ${dbPath} 里没有 memories 表：这个库还没迁移，先跑 `
          + 'plugins/dsh-memory/scripts/migrate-jsonl-to-sqlite.mjs。只读接口不读 jsonl。',
      'ENOTMIGRATED',
    );
    this.name = 'MemoryNotMigratedError';
    this.dbPath = dbPath;
  }
}

function parseJsonField(value: unknown, fallback: unknown): unknown {
  if (value === null || value === undefined || value === '') return fallback;
  if (typeof value !== 'string') return value;
  try {
    return JSON.parse(value);
  } catch {
    return fallback;
  }
}

function toFloat32(value: unknown): Float32Array | null {
  if (!value) return null;
  if (value instanceof Float32Array) return value;
  if (ArrayBuffer.isView(value)) {
    const bytes = new Uint8Array(value.byteLength);
    bytes.set(value as unknown as ArrayLike<number>);
    return new Float32Array(bytes.buffer, 0, Math.floor(bytes.byteLength / 4));
  }
  if (Array.isArray(value)) return Float32Array.from(value as number[]);
  return null;
}

function normalizeStatus(value: unknown): string {
  return value === null || value === undefined || value === '' ? 'active' : value as string;
}

/** TEXT 列可能为 NULL（DDL 如此），原样透传，不替空值编默认值。 */
function asNullableString(value: unknown): string | null {
  return value === null || value === undefined ? null : value as string;
}

/** REAL/INTEGER 列可能为 NULL，原样透传。 */
function asNullableNumber(value: unknown): number | null {
  return value === null || value === undefined ? null : value as number;
}

function mapRow(row: Record<string, unknown>): MemoryRowView {
  // 逐字段构造，让类型跟实际返回值对齐：可空列就写可空，不靠 as unknown as 蒙过去。
  return {
    id: asNullableString(row.id),
    text: row.text as string,
    tags: parseJsonField(row.tags, []) as unknown[],
    source: asNullableString(row.source),
    ts: asNullableString(row.ts),
    type: asNullableString(row.type),
    entities: parseJsonField(row.entities, []) as unknown[],
    validFrom: asNullableString(row.validFrom),
    supersedes: parseJsonField(row.supersedes, []) as unknown[],
    updatedAt: asNullableString(row.updatedAt),
    status: normalizeStatus(row.status),
    statusRaw: asNullableString(row.status),
    reason: asNullableString(row.reason),
    supersededBy: asNullableString(row.supersededBy),
    validTo: asNullableString(row.validTo),
    confidence: asNullableNumber(row.confidence),
    extra: parseJsonField(row.extra, {}) as Record<string, unknown>,
    rowSeq: row.rowSeq as number,
  };
}

const SELECT_FIELDS = 'id, text, tags, source, ts, type, entities, validFrom, supersedes, '
  + 'updatedAt, status, reason, supersededBy, validTo, confidence, extra, rowSeq';

export function createMemoryReader(options: MemoryReaderOptions = {}): MemoryReader {
  const explicitPath = options.dbPath || options.db || process.env.DSH_MEMORY_DB || '';
  const sqlitePath = path.resolve(explicitPath || DEFAULT_DB_PATH);
  let backend: DatabaseBackend | null = null;
  /** 实际打开的库位置：sqlite 是文件路径，pg 是 pg://host:port/db#schema。 */
  let location = sqlitePath;

  function openPg(): DatabaseBackend {
    const pg = createPgBackend(pgOptionsOf({ pg: options.pg }));
    pg.connect();
    return pg;
  }

  function open(): DatabaseBackend {
    if (backend) return backend;
    // 选路口径与 src/db/factory.ts 的 openDb 一致：
    //   显式给了非默认库路径 = 读那份 sqlite 副本（auto 不探 pg）；
    //   否则 auto 先探 pg（~/pg.env 有密码且连得上），探不到再回 sqlite。
    const wanted = options.backend ?? 'auto';
    const tryPg = wanted === 'pg' || (wanted === 'auto' && !isExplicitSqlitePath(explicitPath));
    if (tryPg) {
      try {
        backend = openPg();
        location = backend.location;
        return backend;
      } catch (error) {
        if (wanted === 'pg') {
          throw new MemoryReaderError(`打不开记忆库（pg）：${(error as Error).message}`, 'EOPEN');
        }
        // auto：pg 不可用就落回 sqlite；库文件不在时下面照旧抛 ENOENT
      }
    }
    if (!fs.existsSync(sqlitePath)) {
      throw new MemoryReaderError(`记忆库不存在：${sqlitePath}`, 'ENOENT');
    }
    try {
      backend = createSqliteBackend({ dbPath: sqlitePath, readOnly: true, allowExtension: true });
      backend.connect();
      location = sqlitePath;
    } catch (error) {
      throw new MemoryReaderError(`打不开记忆库 ${sqlitePath}（只读）：${(error as Error).message}`, 'EOPEN');
    }
    return backend;
  }

  function hasMemories(): boolean {
    try {
      return open().tableExists('memories');
    } catch (error) {
      if (error instanceof MemoryReaderError) throw error;
      return false;
    }
  }

  function ensureMigrated() {
    if (!hasMemories()) throw new MemoryNotMigratedError(location);
  }

  const COLUMNS = SELECT_FIELDS.split(',').map((c) => c.trim());

  return {
    /** 实际打开的库位置；open 之前是 sqlite 回退路径，open 之后是真实位置（pg://…）。 */
    get dbPath() { return location; },

    /** 表在不在、迁移没迁移。库文件不存在直接抛，缺表返回 false。 */
    migrated(): boolean {
      return hasMemories();
    },

    /** 按 status/type 过滤；默认不设上限，按原 jsonl 行序（rowSeq）返回。 */
    list({ status, type, limit = null }: MemoryListOptions = {}): MemoryRowView[] {
      ensureMigrated();
      return open().memories.listFiltered({ status, type, limit, columns: COLUMNS }).map(mapRow);
    },

    /** 计数（过滤条件同 list），不把整表拉出来。 */
    count({ status, type }: MemoryCountOptions = {}): number {
      ensureMigrated();
      return open().memories.countFiltered({ status, type });
    },

    /** 单条；没有返回 null。 */
    get(id: string): MemoryRowView | null {
      ensureMigrated();
      const row = open().memories.findById(id, COLUMNS);
      return row ? mapRow(row) : null;
    },

    /**
     * 正文 + 向量一起拿。默认只返回「正文和向量都在」的条目，embedding 是 Float32Array。
     * includeMissing=true 时补上没向量的记忆（skipped:'no-vector'）和
     * 找不到正文的孤儿向量（skipped:'missing-memory'，embedding 仍有值）。
     */
    allWithVectors({ includeMissing = false, limit = null }: MemoryVectorOptions = {}): MemoryVectorItem[] {
      ensureMigrated();
      const cap = Number.isFinite(limit) && (limit as number) >= 0 ? Math.trunc(limit as number) : null;
      const read = open();
      const mapped: MemoryVectorItem[] = [];
      const add = (row: Record<string, unknown>, skipped: 'no-vector' | 'missing-memory' | null, embedding: Float32Array | null) => {
        if (cap !== null && mapped.length >= cap) return;
        mapped.push({
          id: row.id as string,
          text: row.text as string,
          tags: parseJsonField(row.tags, []) as unknown[],
          type: row.type as string,
          ts: row.ts as string,
          status: normalizeStatus(row.status),
          embedding,
          ...(skipped ? { skipped } : {}),
        });
      };

      if (read.tableExists('vec_map')) {
        const vecRows = read.vectors.memoryRowsWithVectors(COLUMNS);
        for (const row of vecRows) add(row, null, toFloat32(row.embedding));
        if (includeMissing) {
          for (const row of read.vectors.memoryRowsWithoutVectors(COLUMNS)) add(row, 'no-vector', null);
          for (const row of read.vectors.orphanVectors()) {
            add({ id: row.id, text: null, tags: null, type: null, ts: null, status: null },
              'missing-memory', toFloat32(row.embedding));
          }
        }
        return mapped;
      }

      if (includeMissing) {
        for (const row of read.memories.listFiltered({ columns: COLUMNS })) add(row, 'no-vector', null);
        return mapped;
      }
      throw new MemoryReaderError(`库 ${location} 里没有 vec_map（没有向量表），拿不到向量`, 'ENOVEC');
    },

    close(): void {
      try { backend?.close(); } catch {}
      backend = null;
    },
  };
}
