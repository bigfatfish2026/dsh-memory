/**
 * Kysely + better-sqlite3 的异步后端实现（2026-12-03，t-mx75dbfs-rrbh；t-mx75skk3-2ijg 补齐）。
 *
 * 方言选型（本机实测）：
 *   - kysely 0.29.9 自带官方 `SqliteDialect`（dist/index.d.ts 重新导出），
 *     `database` 只要满足 `prepare/all/run/iterate` 的 better-sqlite3 子集；
 *   - better-sqlite3 13.2.0 已在 package.json，包内带 prebuilds/linux-arm64.node，
 *     node v26.12.1 直接 require 可用，无需编译、无需新增依赖；
 *   - 社区 `kysely-node-sqlite@1.1.0` 的 dependency 是 kysely ^0.28.3，与本仓 0.29.9 不同代，
 *     不采用。
 *
 * 覆盖范围（第二步：写路径）：
 *   - 原语：connect / close / tableExists / tableSql / columnNames / exec / transaction /
 *     readTransaction / checkpoint / integrityCheck / backupTo 全部实做；
 *   - meta / memories / links / entities / queues / people / discards 全部方法实做；
 *   - 查询只用 Kysely 查询构造（selectFrom / insertInto / updateTable / deleteFrom /
 *     onConflict / transaction / schema），本文件不再出现 `sql\`...\`` 裸 SQL 模板；
 *   - SQLite 的 PRAGMA 没有查询构造器，走 better-sqlite3 的 `.pragma()` 驱动 API；
 *     `exec(text)` 是契约里的 DDL 原语，字符串由调用方给，不在本文件拼方言。
 *
 * 维护路径（tidy.*）的语句面也是异步的：`TidyStmt.all/get/run` 全返回 Promise，
 * 与 sqlite-tidy / kysely-pg 同形；ensurePendingKinds 用 backend 原语做 12-step 重建。
 * 这些 Kysely 构造器不覆盖的路由在本文件内部直接 prepare 驱动语句，不外泄给业务层。
 */
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { backup as nodeSqliteBackup } from 'node:sqlite';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import { Kysely, SqliteDialect } from 'kysely';
import type { Generated, SqliteDatabase, Transaction } from 'kysely';
import type {
  AsyncLedgerOps, AsyncTransaction, BackendAsync, DiscardRepositoryAsync, EntityRepositoryAsync,
  LinkRepositoryAsync, MemoryRepositoryAsync, MetaRepositoryAsync, PersonRepositoryAsync, QueueRepositoryAsync,
  TidyRepositoryAsync, VectorRepositoryAsync,
} from './backend-async.js';
import type { Row, VectorHit } from './types.js';
import type { StoreDb } from './sql/types.js';
import type { SqlValue } from './backend.js';
import type { LedgerCounts, LedgerId, LedgerRow } from '../ledger.js';
import type { PersonRestoreStmts, TidyStmt, TidyStmts } from '../entity-tidy.js';

/** better-sqlite3 `Database` 在 Kysely 契约之外还要用的两三个方法。 */
interface SqliteHandle extends SqliteDatabase {
  exec(sql: string): void;
  pragma?(source: string, options?: { simple?: boolean }): unknown;
  backup?(dstPath: string): Promise<unknown>;
  loadExtension?(file: string): void;
}

/** 裸语句面：node:sqlite 与 better-sqlite3 都认「数组当绑定参数」这一种调用方式。 */
interface RawStatement {
  all(params?: unknown): unknown[];
  get(params?: unknown): unknown;
  run(params?: unknown): { changes?: unknown; lastInsertRowid?: unknown };
}

/** 驱动句柄上的 prepare；两种驱动都支持把参数数组整体传进去。 */
function rawStmt(handle: SqliteHandle, sql: string): RawStatement {
  return (handle as unknown as { prepare(text: string): RawStatement }).prepare(sql);
}

/**
 * node:sqlite 的 DatabaseSync 包成 Kysely SqliteDialect 认的驱动面。
 *
 * 为什么不用 better-sqlite3：store 的向量层（sqlite-vec 扩展）与 entity-graph /
 * person-resolve 这批同步模块手里仍是 DatabaseSync；让 Kysely 也跑在同一条
 * node:sqlite 连接上，正文与向量才能继续共用一笔事务，也不必为了换驱动多开一条连接。
 */
export function nodeSqliteDriver(db: DatabaseSync): SqliteHandle {
  return {
    prepare(sql: string) {
      const stmt = db.prepare(sql);
      // node:sqlite 的 StatementSync 没有 reader 属性；Kysely 靠它决定 all / run。
      const reader = /^\s*(select|pragma|with|explain)\b/i.test(sql);
      return {
        reader,
        all: (params?: readonly unknown[]) => stmt.all(...((params || []) as never[])),
        get: (params?: readonly unknown[]) => stmt.get(...((params || []) as never[])),
        run: (params?: readonly unknown[]) => stmt.run(...((params || []) as never[])),
        iterate: (params?: readonly unknown[]) => stmt.iterate(...((params || []) as never[])),
      } as never;
    },
    exec(sql: string): void { db.exec(sql); },
    loadExtension(file: string): void { db.loadExtension(file); },
    pragma(source: string, options: { simple?: boolean } = {}): unknown {
      const rows = db.prepare(`PRAGMA ${source}`).all();
      return options.simple ? (rows[0] ?? undefined) : rows;
    },
    backup(dstPath: string): Promise<unknown> {
      return nodeSqliteBackup(db, String(dstPath));
    },
    // 连接归调用方（store）所有：Kysely destroy 不能把它关掉。
    close(): void { /* 不关 */ },
  } as unknown as SqliteHandle;
}

const VEC_EXTENSIONS = [
  path.join(import.meta.dirname, '../../node_modules/sqlite-vec-linux-arm64/vec0.so'),
  path.join(process.cwd(), 'node_modules/sqlite-vec-linux-arm64/vec0.so'),
];

function findVecExtension(): string {
  for (const candidate of VEC_EXTENSIONS) if (fs.existsSync(candidate)) return candidate;
  throw new Error(`找不到 vec0 扩展：${VEC_EXTENSIONS.join(', ')}`);
}

type SqliteCtor = new (
  file: string,
  options?: { readonly?: boolean; fileMustExist?: boolean; timeout?: number },
) => SqliteHandle;

/** memories 表只列仓储真正读写的列；完整 28 表形状留给 sql/types.ts 后续补齐。 */
export interface MemoriesTable {
  id: string;
  text: string;
  tags: string | null;
  source: string | null;
  ts: string | null;
  type: string | null;
  entities: string | null;
  validFrom: string | null;
  supersedes: string | null;
  updatedAt: string | null;
  status: string | null;
  reason: string | null;
  supersededBy: string | null;
  validTo: string | null;
  confidence: number | null;
  rowSeq: number | null;
  extra: string | null;
}

interface MemoryLinkTable {
  src: string;
  dst: string;
  rel: string;
  origin: string | null;
  attr_key: string | null;
  ts: string | null;
  created_ts: number | null;
}

interface EntitiesTable {
  id: Generated<number>;
  norm: string;
  display: string;
  etype: string;
  attrs: string | null;
  first_seen: number | null;
  last_seen: number | null;
  mem_count: number | null;
  status: string | null;
}

interface MemoryEntityTable {
  memory_id: string;
  entity_id: number;
  role: string | null;
  ts: string | null;
  status: string | null;
  attrs: string | null;
  version: number | null;
  prev_memory_id: string | null;
  origin: string | null;
}

interface EntitySurfaceTable {
  surface: string;
  norm: string;
  entity_id: number;
  source: string | null;
  count: number | null;
  first_seen: string | null;
  last_seen: string | null;
  flag: string | null;
}

interface EntityIssueTable {
  memory_id: string;
  entity_norm: string;
  raw_name: string;
  reason: string;
  detail: string;
  created_at: string;
}

interface ObserveTaskTable {
  entity_key: string;
  entity_id: string;
  status: string;
  version: number;
  lease_owner: string;
  lease_until: number;
  enqueued_ts: number;
  updated_ts: number;
  tries: number;
  last_error: string;
  reason: string;
}

interface IngestFilesTable {
  path: string;
  mtime: number;
  size: number;
  last_acked_ts: number;
  status: string;
  attempts: number;
  last_error: string | null;
  updated_ts: number;
}

interface PendingOpsTable {
  id: Generated<number>;
  kind: string;
  channel: string | null;
  dedupe_key: string;
  payload_json: string;
  attempts: number;
  next_try_at: number;
  last_error: string | null;
  status: string;
  created_ts: number;
  updated_ts: number;
}

interface CurateRunTable {
  run_id: string;
  channel: string;
  state: string;
  stage: string;
  cursor_json: string;
  budget_json: string;
  owner: string;
  lease_expires: number;
  started_ts: number;
  heartbeat_ts: number;
  updated_ts: number;
  stop_reason: string | null;
}

interface CurateQueueTable {
  id: Generated<number>;
  channel: string;
  kind: string;
  dedupe_key: string;
  payload_json: string;
  priority: number;
  entity_id: number;
  state: string;
  attempts: number;
  next_try_at: number;
  created_ts: number;
  updated_ts: number;
  lease_owner: string;
  leased_ts: number;
  lease_expires: number;
  last_error: string | null;
}

interface PersonNamesTable {
  id: Generated<number>;
  entity_id: number | null;
  scope: string;
  norm: string;
  display: string;
  kind: string;
  evidence: string | null;
  confidence: number;
  first_seen: string;
  last_seen: string;
}

interface PersonIdentifiersTable {
  id: Generated<number>;
  entity_id: number | null;
  namespace: string;
  scope: string;
  key: string;
  source: string;
  confidence: number;
}

interface PersonPlaysTable {
  id: Generated<number>;
  entity_id: number;
  camp_id: string;
  role_norm: string;
  role_disp: string;
  source: string;
  confidence: number;
}

interface PersonRelationsTable {
  id: Generated<number>;
  src_entity_id: number;
  dst_entity_id: number | null;
  dst_label: string | null;
  kind: string;
  direction: string;
  scope: string;
  source: string;
  confidence: number;
  evidence: string | null;
  valid_from: string;
  valid_to: string;
  status: string;
  created_at: string;
  updated_at: string;
}

interface RelationKindsTable {
  kind: string;
  direction: string;
  label: string | null;
}

interface EntityMergeTable {
  id: Generated<number>;
  src_entity: number;
  dst_entity: number;
  undone_at: string;
  run_id: string | null;
}

interface PersonAffectTable {
  src_entity_id: number;
  dst_entity_id: number;
  valence: number;
  intensity: number;
  confidence: string;
  basis: string;
  evidence: string;
  algo_version: string;
  updated_at: string;
}

interface DiscardsTable {
  id: Generated<number>;
  text: string;
  source_file: string | null;
  verdict: string | null;
  reason: string | null;
  ts: string | null;
  candidate_hash: string | null;
  matched_id: string | null;
  created_ts: number | null;
}

interface SqliteMasterTable {
  type: string;
  name: string;
  tbl_name: string;
  sql: string | null;
}

/** 本实现用到的库形状（meta 来自 sql/types.ts，其余在本文件补齐）。 */
export interface SqliteDb extends StoreDb {
  memories: MemoriesTable;
  memory_link: MemoryLinkTable;
  entities: EntitiesTable;
  memory_entity: MemoryEntityTable;
  entity_surface: EntitySurfaceTable;
  entity_issue: EntityIssueTable;
  entity_merge: EntityMergeTable;
  observe_task: ObserveTaskTable;
  ingest_files: IngestFilesTable;
  pending_ops: PendingOpsTable;
  curate_run: CurateRunTable;
  curate_queue: CurateQueueTable;
  person_names: PersonNamesTable;
  person_identifiers: PersonIdentifiersTable;
  person_plays: PersonPlaysTable;
  person_relations: PersonRelationsTable;
  relation_kinds: RelationKindsTable;
  person_affect: PersonAffectTable;
  discards: DiscardsTable;
  sqlite_master: SqliteMasterTable;
}

/** createKyselySqliteBackend 的注入面。 */
export interface CreateKyselySqliteOptions {
  dbPath?: string;
  /** 外部已有 better-sqlite3 连接：后端不负责打开，也不改 PRAGMA。 */
  connection?: SqliteHandle | null;
  /** 外部驱动（node:sqlite 的包装）：后端不负责打开/关闭，也不改 PRAGMA。 */
  driver?: SqliteHandle | null;
  readOnly?: boolean;
  /** 打开连接时应用的 PRAGMA；外部连接传 false。 */
  pragmas?: boolean;
  /** 库文件不存在时的错误文案；函数可拿到路径自己拼。 */
  missingMessage?: (dbPath: string) => string;
  /** 向量维度；只用于 `vectors.dim` 的占位，本票不加载 vec0。 */
  dim?: number;
  log?: ((line: string) => void) | null;
}

const require = createRequire(import.meta.url);

/** 一个客户端：Kysely 实例或事务句柄，查询构造器两者同形。 */
type Client = Kysely<SqliteDb> | Transaction<SqliteDb>;

function countOf(value: unknown): number {
  const row = value as { n?: unknown; c?: unknown } | undefined;
  const n = Number(row?.n ?? row?.c ?? 0);
  return Number.isFinite(n) ? n : 0;
}

function numOf(value: unknown): number {
  const n = Number(value ?? 0);
  return Number.isFinite(n) ? n : 0;
}

/** 「空/缺失视为 active」的统一判定，供 where 表达式复用。 */
function activeWhere(eb: any, ref: string) {
  return eb.or([eb(ref, 'is', null), eb(ref, '=', ''), eb(ref, '=', 'active')]);
}

/** 一个异步后端实例：Kysely 负责编译/执行，连接由 better-sqlite3 持有。 */
export function createKyselySqliteBackend(options: CreateKyselySqliteOptions = {}): BackendAsync<SqliteDb> {
  const dbPath = String(options.dbPath || ':memory:');
  const readOnly = Boolean(options.readOnly);
  const ownsHandle = !options.connection && !options.driver;
  let handle: SqliteHandle | null = options.driver ?? options.connection ?? null;
  let db: Kysely<SqliteDb> | null = null;
  /** 事务期间让仓储方法落到同一个事务连接上，事务外的调用仍走主实例。 */
  let activeClient: Client | null = null;

  function openHandle(): SqliteHandle {
    // 外部驱动（node:sqlite 包装）永远由调用方持有：close() 也不能把它弄丢，
    // 否则下一次 openHandle 会拿 dbPath 再开一条 better-sqlite3 连接。
    if (options.driver) return options.driver;
    if (handle) return handle;
    if (!readOnly && dbPath !== ':memory:' && !fs.existsSync(dbPath)) {
      const message = options.missingMessage ? options.missingMessage(dbPath) : `记忆库不存在：${dbPath}`;
      throw new Error(message);
    }
    const Database = require('better-sqlite3') as SqliteCtor;
    handle = new Database(dbPath, { readonly: readOnly, fileMustExist: dbPath !== ':memory:' });
    if (options.pragmas !== false && ownsHandle) {
      if (!readOnly) {
        handle.exec('PRAGMA journal_mode = WAL;');
        handle.exec('PRAGMA busy_timeout = 5000;');
        handle.exec('PRAGMA synchronous = NORMAL;');
      } else {
        handle.exec('PRAGMA busy_timeout = 5000;');
      }
    }
    return handle;
  }

  function getDb(): Kysely<SqliteDb> {
    if (!db) db = new Kysely<SqliteDb>({ dialect: new SqliteDialect({ database: openHandle() }) });
    return db;
  }

  function client(): Client {
    return activeClient ?? getDb();
  }

  async function connect(): Promise<Kysely<SqliteDb>> {
    const instance = getDb();
    // 真正建连放在第一次查询：连接坏了在这一步暴露，而不是拖到业务读。
    await instance.selectFrom('sqlite_master').select('name').limit(1).execute();
    return instance;
  }

  async function close(): Promise<void> {
    if (options.driver) {
      db = null;
      activeClient = null;
      return;
    }
    if (db) {
      if (ownsHandle) {
        await db.destroy();
        handle = null;
      }
      db = null;
      activeClient = null;
      return;
    }
    if (handle && ownsHandle) {
      try { handle.close(); } catch { /* 已经关了 */ }
    }
    handle = null;
    activeClient = null;
  }

  async function tableExists(name: string): Promise<boolean> {
    try {
      // 事务里必须走 client()：单连接池上对主实例再发查询会等事务释放连接，直接死锁。
      const rows = await client()
        .selectFrom('sqlite_master')
        .select('name')
        .where('type', '=', 'table')
        .where('name', '=', String(name))
        .limit(1)
        .execute();
      return rows.length > 0;
    } catch {
      return false;
    }
  }

  async function tableSql(name: string): Promise<string | undefined> {
    try {
      const row = await client()
        .selectFrom('sqlite_master')
        .select('sql')
        .where('type', '=', 'table')
        .where('name', '=', String(name))
        .limit(1)
        .executeTakeFirst();
      return row?.sql === undefined || row.sql === null ? undefined : String(row.sql);
    } catch {
      return undefined;
    }
  }

  async function columnNames(table: string): Promise<string[]> {
    try {
      // 不能用 db.introspection.getTables()：它会对全库每张表跑 pragma_table_info，
      // 遇到 vec0 虚拟表（本后端未加载扩展）直接报 "no such module: vec0"。
      // PRAGMA 没有 Kysely 构造器，走 better-sqlite3 的 .pragma() 驱动 API。
      const h = openHandle();
      if (typeof h.pragma !== 'function') return [];
      const safe = String(table).replace(/'/g, "''");
      const rows = h.pragma(`table_info('${safe}')`) as Array<{ name?: unknown }>;
      return rows.map((row) => String(row.name));
    } catch {
      return [];
    }
  }

  async function exec(text: string): Promise<void> {
    // DDL 常带多条语句，better-sqlite3 的 exec 才是对的；Kysely prepare 只认单条。
    openHandle().exec(text);
  }

  /**
   * 写事务：BEGIN IMMEDIATE，与同步后端 withTransaction 的老口径一致。
   * Kysely 自带的 begin 是 DEFERRED：两个连接同时「先读后写」时升级写锁会直接
   * SQLITE_BUSY（busy_timeout 不救），并发取号测试就是这么挂的。
   */
  async function transaction<T>(fn: (trx: AsyncTransaction<SqliteDb>) => Promise<T>): Promise<T> {
    const instance = getDb();
    await exec('BEGIN IMMEDIATE');
    const previous = activeClient;
    activeClient = instance;
    try {
      const out = await fn(instance);
      await exec('COMMIT');
      return out;
    } catch (error) {
      try { await exec('ROLLBACK'); } catch { /* 事务可能已经结束 */ }
      throw error;
    } finally {
      activeClient = previous;
    }
  }

  /** 只读事务：BEGIN（不拿写锁），与 db-fingerprint 的老口径一致。 */
  async function readTransaction<T>(fn: (db: Kysely<SqliteDb>) => Promise<T>): Promise<T> {
    const instance = getDb();
    await exec('BEGIN');
    const previous = activeClient;
    activeClient = instance;
    try {
      const out = await fn(instance);
      await exec('COMMIT');
      return out;
    } catch (error) {
      try { await exec('ROLLBACK'); } catch { /* 同上 */ }
      throw error;
    } finally {
      activeClient = previous;
    }
  }

  async function checkpoint(): Promise<void> {
    try {
      const h = openHandle();
      if (typeof h.pragma === 'function') h.pragma('wal_checkpoint(TRUNCATE)');
    } catch { /* 忙就算了 */ }
  }

  async function integrityCheck(): Promise<string> {
    try {
      const h = openHandle();
      if (typeof h.pragma !== 'function') return 'unknown';
      const result = h.pragma('integrity_check') as unknown;
      const first = Array.isArray(result) ? result[0] : result;
      return String(Object.values((first || {}) as Record<string, unknown>)[0] || 'unknown');
    } catch (error) {
      return `check failed: ${(error as Error)?.message || String(error)}`;
    }
  }

  async function backupTo(dstPath: string): Promise<void> {
    const source = openHandle();
    if (typeof source.backup === 'function') {
      await source.backup(dstPath);
    } else {
      // 没有 .backup 的驱动：VACUUM INTO 写一致快照（SQLite 3.27+），路径里的单引号双写。
      rawStmt(source, `VACUUM INTO '${String(dstPath).replace(/'/g, "''")}'`).run([]);
    }
    try {
      const Database = require('better-sqlite3') as SqliteCtor;
      const target = new Database(dstPath);
      target.pragma?.('journal_mode = delete');
      target.close();
    } catch { /* 转不动也无所谓，能读就行 */ }
    for (const suffix of ['-wal', '-shm']) {
      try { if (fs.existsSync(`${dstPath}${suffix}`)) fs.rmSync(`${dstPath}${suffix}`); } catch { /* 忽略 */ }
    }
  }

  // ---------------------------------------------------------------- meta

  const meta: MetaRepositoryAsync = {
    async hasTable() {
      return tableExists('meta');
    },
    async get(key) {
      try {
        const row = await client()
          .selectFrom('meta')
          .selectAll()
          .where('key', '=', String(key))
          .limit(1)
          .executeTakeFirst();
        return row as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async value(key) {
      const row = await this.get(key);
      return row?.value;
    },
    async set(key, value) {
      const bound = value instanceof Uint8Array ? Buffer.from(value) : value;
      await client()
        .insertInto('meta')
        .values({ key: String(key), value: bound } as never)
        .onConflict((oc) => oc.column('key').doUpdateSet((eb) => ({
          value: eb.ref('excluded.value' as never),
        })))
        .execute();
    },
    async rowCount(table) {
      const row = await client()
        .selectFrom(table as never)
        .select((eb) => eb.fn.countAll().as('n'))
        .executeTakeFirst();
      return countOf(row);
    },
    async memoryCount() {
      return this.rowCount('memories');
    },
    async maxRowSeq() {
      const row = await client()
        .selectFrom('memories')
        .select((eb) => eb.fn.coalesce(eb.fn.max('rowSeq'), eb.lit(0)).as('n'))
        .executeTakeFirst();
      return numOf(row?.n);
    },
  };

  // ------------------------------------------------------------ memories

  const memories: MemoryRepositoryAsync = {
    async columns() {
      return columnNames('memories');
    },
    async hasColumn(name) {
      return (await this.columns()).includes(name);
    },
    async loadAll(columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const rows = await client()
        .selectFrom('memories')
        .select(columns as never)
        .orderBy('rowSeq', 'asc')
        .orderBy('id', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async upsert(row, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const values: Record<string, SqlValue> = {};
      for (const column of columns) values[column] = row[column] as SqlValue;
      const insert = client().insertInto('memories').values(values as never);
      if (columns.includes('id')) {
        await insert.onConflict((oc) => oc.column('id').doUpdateSet((eb) => {
          const update: Record<string, unknown> = {};
          for (const column of columns) {
            if (column !== 'id') update[column] = eb.ref(`excluded.${column}` as never);
          }
          return update as never;
        })).execute();
      } else {
        await insert.execute();
      }
    },
    async allocRowSeq() {
      const row = await client()
        .selectFrom('memories')
        .select((eb) => eb(eb.fn.coalesce(eb.fn.max('rowSeq'), eb.lit(0)), '+', 1).as('n'))
        .executeTakeFirst();
      return numOf(row?.n) || 1;
    },
    async rowSeqOf(id) {
      const row = await client()
        .selectFrom('memories')
        .select('rowSeq')
        .where('id', '=', String(id))
        .executeTakeFirst();
      return row ? numOf(row.rowSeq) : null;
    },
    async count() {
      return meta.memoryCount();
    },
    async countActive() {
      const row = await client()
        .selectFrom('memories')
        .select((eb) => eb.fn.countAll().as('n'))
        .where((eb) => activeWhere(eb, 'status'))
        .executeTakeFirst();
      return countOf(row);
    },
    async findById(id, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const row = await client()
        .selectFrom('memories')
        .select(columns as never)
        .where('id', '=', String(id))
        .executeTakeFirst();
      return row as unknown as Row | undefined;
    },
    async findByIds(ids, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const list = ids.map(String);
      if (!list.length) return [];
      const rows = await client()
        .selectFrom('memories')
        .select(columns as never)
        .where('id', 'in', list)
        .execute();
      return rows as unknown as Row[];
    },
    async rowsByIds(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      const rows = await client().selectFrom('memories').selectAll().where('id', 'in', list).execute();
      return rows as unknown as Row[];
    },
    async rowsBySource(source, columns) {
      if (!columns.length) throw new Error('columns 不能为空');
      const rows = await client()
        .selectFrom('memories')
        .select(columns as never)
        .where('source', '=', String(source))
        .orderBy('rowSeq', 'asc')
        .orderBy('id', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async gateRows() {
      const rows = await client()
        .selectFrom('memories')
        .select(['id', 'text', 'entities', 'ts', 'status'])
        .execute();
      return rows as unknown as Array<{
        id: string; text: string; entities: string | null; ts: string | null; status: string | null;
      }>;
    },
    async allIdText() {
      const rows = await client().selectFrom('memories').select(['id', 'text']).execute();
      return rows.map((row) => ({ id: String(row.id), text: String(row.text ?? '') }));
    },
    async allIdTextStatus() {
      const rows = await client().selectFrom('memories').select(['id', 'text', 'status']).execute();
      return rows.map((row) => ({
        id: String(row.id),
        text: String(row.text ?? ''),
        status: row.status === null || row.status === undefined ? null : String(row.status),
      }));
    },
    async textById(id) {
      const row = await client()
        .selectFrom('memories')
        .select('text')
        .where('id', '=', String(id))
        .executeTakeFirst();
      return row ? String(row.text ?? '') : null;
    },
    async statusById(id) {
      const row = await client()
        .selectFrom('memories')
        .select('status')
        .where('id', '=', String(id))
        .executeTakeFirst();
      return row ? String(row.status ?? '') : null;
    },
    async setStatus(id, status, reason, updatedAt) {
      const res = await client()
        .updateTable('memories')
        .set({ status, reason, updatedAt })
        .where('id', '=', String(id))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async setStatusIf(id, expected, status, reason, updatedAt) {
      const res = await client()
        .updateTable('memories')
        .set({ status, reason, updatedAt })
        .where('id', '=', String(id))
        .where('status', '=', expected)
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async writeReview(record) {
      const extra = record.extra && Object.keys(record.extra).length ? JSON.stringify(record.extra) : null;
      await client()
        .updateTable('memories')
        .set({
          status: String(record.status || 'active'),
          reason: String(record.reason || ''),
          updatedAt: String(record.updatedAt || ''),
          extra,
        })
        .where('id', '=', String(record.id))
        .execute();
    },
    async reviewObservation(id, input) {
      const extra = input.extra && Object.keys(input.extra).length ? JSON.stringify(input.extra) : null;
      const res = await client()
        .updateTable('memories')
        .set({
          status: input.status,
          reason: input.reason,
          validTo: input.validTo,
          updatedAt: input.updatedAt,
          extra,
        })
        .where('id', '=', String(id))
        .where((eb) => eb(eb.fn<string>('lower', [eb.ref('status')]), '=', 'pending_review'))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async rowsByTypeStatus(type, statuses) {
      const list = statuses.map((status) => status.toLowerCase());
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('memories')
          .selectAll()
          .where('type', '=', String(type))
          .where((eb) => eb(eb.fn<string>('lower', [eb.ref('status')]), 'in', list))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async activeIdsOf(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('memories')
          .select(['id', 'status'])
          .where('id', 'in', list)
          .execute();
        return rows
          .filter((row) => String(row.status || 'active').toLowerCase() === 'active')
          .map((row) => String(row.id));
      } catch {
        return [];
      }
    },
    async listFiltered({ status = null, type = null, limit = null, columns }) {
      if (!columns.length) throw new Error('columns 不能为空');
      if (status !== null && status !== undefined && status !== '') {
        const wanted = String(status);
        const query = client()
          .selectFrom('memories')
          .select(columns as never)
          .$if(wanted === 'active', (qb) => qb.where((eb) => activeWhere(eb, 'status')))
          .$if(wanted !== 'active', (qb) => qb.where('status', '=', wanted))
          .$if(Boolean(type), (qb) => qb.where('type', '=', String(type)))
          .orderBy('rowSeq', 'asc')
          .$if(Number.isFinite(limit) && (limit as number) >= 0, (qb) => qb.limit(Math.trunc(limit as number)));
        const rows = await query.execute();
        return rows as unknown as Row[];
      }
      const query = client()
        .selectFrom('memories')
        .select(columns as never)
        .$if(Boolean(type), (qb) => qb.where('type', '=', String(type)))
        .orderBy('rowSeq', 'asc')
        .$if(Number.isFinite(limit) && (limit as number) >= 0, (qb) => qb.limit(Math.trunc(limit as number)));
      const rows = await query.execute();
      return rows as unknown as Row[];
    },
    async countFiltered({ status = null, type = null }) {
      const wanted = status !== null && status !== undefined && status !== '' ? String(status) : null;
      const query = client()
        .selectFrom('memories')
        .select((eb) => eb.fn.countAll().as('c'))
        .$if(wanted === 'active', (qb) => qb.where((eb) => activeWhere(eb, 'status')))
        .$if(wanted !== null && wanted !== 'active', (qb) => qb.where('status', '=', wanted as string))
        .$if(Boolean(type), (qb) => qb.where('type', '=', String(type)));
      return countOf(await query.executeTakeFirst());
    },
    async valueOf(id, column) {
      if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(column)) return undefined;
      const row = await client()
        .selectFrom('memories')
        .select((eb) => eb.ref(column as never).as('v'))
        .where('id', '=', String(id))
        .executeTakeFirst();
      return row?.v;
    },
  };

  // --------------------------------------------------------------- links

  const links: LinkRepositoryAsync = {
    async hasTable() {
      return tableExists('memory_link');
    },
    async targetActive(id) {
      const row = await client()
        .selectFrom('memories')
        .select(['id', 'status'])
        .where('id', '=', String(id))
        .executeTakeFirst();
      if (!row) return false;
      return String(row.status || 'active').toLowerCase() === 'active';
    },
    async evidenceOf(observationId) {
      try {
        const rows = await client()
          .selectFrom('memory_link')
          .select('dst')
          .where('src', '=', String(observationId))
          .where('rel', '=', 'derived_from')
          .orderBy('created_ts', 'asc')
          .orderBy('dst', 'asc')
          .execute();
        return rows.map((row) => String(row.dst));
      } catch {
        return [];
      }
    },
    async insertEdge({ src, dst, rel, origin, attrKey = '', ts = '', createdTs = Date.now() }) {
      // 老库没 memory_link 表：边是派生数据，正文照写。表在时写失败要往上抛，事务该回滚。
      if (!(await this.hasTable())) return 0;
      const res = await client()
        .insertInto('memory_link')
        .values({
          src: String(src), dst: String(dst), rel: String(rel), origin: String(origin),
          attr_key: String(attrKey), ts: String(ts), created_ts: Number(createdTs),
        })
        .onConflict((oc) => oc.doNothing())
        .executeTakeFirst();
      return numOf(res?.numInsertedOrUpdatedRows);
    },
    async delete(observationId, evidenceId, rel) {
      if (!(await this.hasTable())) return 0;
      const res = await client()
        .deleteFrom('memory_link')
        .where('src', '=', String(observationId))
        .where('dst', '=', String(evidenceId))
        .where('rel', '=', String(rel))
        .executeTakeFirst();
      return numOf(res?.numDeletedRows);
    },
    async move(observationId, from, to, rel) {
      if (!(await this.hasTable())) return 0;
      const res = await client()
        .updateTable('memory_link')
        .set({ dst: String(to) })
        .where('src', '=', String(observationId))
        .where('dst', '=', String(from))
        .where('rel', '=', String(rel))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async deleteOf(observationId) {
      try {
        const res = await client()
          .deleteFrom('memory_link')
          .where('src', '=', String(observationId))
          .where('rel', '=', 'derived_from')
          .executeTakeFirst();
        return numOf(res?.numDeletedRows);
      } catch {
        return 0;
      }
    },
    async observationsOf(evidenceIds, rel) {
      const list = evidenceIds.map(String);
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('memory_link')
          .select('src')
          .distinct()
          .where('rel', '=', String(rel))
          .where('dst', 'in', list)
          .execute();
        return [...new Set(rows.map((row) => String(row.src)).filter(Boolean))];
      } catch {
        return [];
      }
    },
    async touching(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('memory_link')
          .select(['src', 'dst', 'rel'])
          .where((eb) => eb.or([eb('src', 'in', list), eb('dst', 'in', list)]))
          .execute();
        return rows.map((row) => ({ src: String(row.src), dst: String(row.dst), rel: String(row.rel) }));
      } catch {
        return [];
      }
    },
    async evidenceRows(observationIds) {
      const list = observationIds.map(String);
      if (!list.length) return [];
      const rows = await client()
        .selectFrom('memory_link')
        .selectAll()
        .where('rel', '=', 'derived_from')
        .where('src', 'in', list)
        .execute();
      return rows as unknown as Row[];
    },
    async edgesOf(src, rel) {
      try {
        const rows = await client()
          .selectFrom('memory_link')
          .select(['dst', 'origin'])
          .where('src', '=', String(src))
          .where('rel', '=', String(rel))
          .execute();
        return rows.map((row) => ({ dst: String(row.dst), origin: String(row.origin || '') }));
      } catch {
        return [];
      }
    },
    async deleteMatching(src, dst, rel, origin = '') {
      if (!(await this.hasTable())) return 0;
      const who = String(origin || '').trim();
      try {
        const query = client()
          .deleteFrom('memory_link')
          .where('src', '=', String(src))
          .where('dst', '=', String(dst))
          .where('rel', '=', String(rel))
          .$if(Boolean(who), (qb) => qb.where('origin', '=', who));
        const res = await query.executeTakeFirst();
        return numOf(res?.numDeletedRows);
      } catch {
        return 0;
      }
    },
  };

  // ------------------------------------------------------------ entities

  const entities: EntityRepositoryAsync = {
    async findByNorm(norm) {
      const row = await client()
        .selectFrom('entities')
        .select(['id', 'norm', 'display', 'etype', 'status', 'mem_count'])
        .where('norm', '=', String(norm))
        .executeTakeFirst();
      return row as unknown as Row | undefined;
    },
    async findByNorms(norms) {
      const list = norms.map(String);
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('entities')
          .select(['id', 'norm', 'display', 'etype'])
          .where('norm', 'in', list)
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async findById(id) {
      const row = await client()
        .selectFrom('entities')
        .select(['id', 'norm', 'display', 'etype', 'status', 'mem_count'])
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return row as unknown as Row | undefined;
    },
    async idByNorm(norm) {
      const row = await client()
        .selectFrom('entities')
        .select('id')
        .where('norm', '=', String(norm))
        .executeTakeFirst();
      return row ? Number(row.id) : null;
    },
    async etypeByNorm(norm) {
      const row = await client()
        .selectFrom('entities')
        .select('etype')
        .where('norm', '=', String(norm))
        .executeTakeFirst();
      return String(row?.etype ?? '');
    },
    async normById(id) {
      const row = await client()
        .selectFrom('entities')
        .select('norm')
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return String(row?.norm ?? '');
    },
    async upsert({ norm, display, etype, now, attrs = {} }) {
      await client()
        .insertInto('entities')
        .values({
          norm: String(norm), display: String(display), etype: String(etype),
          attrs: JSON.stringify(attrs), first_seen: Number(now), last_seen: Number(now),
          mem_count: 0, status: 'active',
        })
        .onConflict((oc) => oc.doNothing())
        .execute();
      const row = await client()
        .selectFrom('entities')
        .select('id')
        .where('norm', '=', String(norm))
        .executeTakeFirst();
      return row ? Number(row.id) : 0;
    },
    async touch(id, at) {
      await client().updateTable('entities').set({ last_seen: Number(at) }).where('id', '=', Number(id)).execute();
    },
    async setStatus(id, status, at) {
      const res = await client()
        .updateTable('entities')
        .set({ status: String(status), last_seen: Number(at) })
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async bumpMemCount(id, delta = 1) {
      const res = await client()
        .updateTable('entities')
        .set((eb) => ({
          mem_count: eb(eb.fn.coalesce(eb.ref('mem_count'), eb.lit(0)), '+', Number(delta)),
        }))
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async mountKeysOfMemory(memoryId) {
      try {
        const rows = await client()
          .selectFrom('memory_entity as me')
          .innerJoin('entities as e', 'e.id', 'me.entity_id')
          .select('e.norm as norm')
          .distinct()
          .where('me.memory_id', '=', String(memoryId))
          .execute();
        return [...new Set(rows.map((row) => String(row.norm)).filter(Boolean))];
      } catch {
        return [];
      }
    },
    async memoryIdsOfEntity(entityId) {
      try {
        const rows = await client()
          .selectFrom('memory_entity')
          .select('memory_id')
          .distinct()
          .where('entity_id', '=', Number(entityId))
          .execute();
        return rows.map((row) => String(row.memory_id));
      } catch {
        return [];
      }
    },
    async mountCount(entityId) {
      try {
        const row = await client()
          .selectFrom('memory_entity')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('entity_id', '=', Number(entityId))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
    async hasOriginColumn() {
      return (await columnNames('memory_entity')).includes('origin');
    },
    async insertMount({ memoryId, entityId, role, ts, attrs, origin }) {
      try {
        const exists = await client()
          .selectFrom('memory_entity')
          .select('memory_id')
          .where('memory_id', '=', String(memoryId))
          .where('entity_id', '=', Number(entityId))
          .limit(1)
          .executeTakeFirst();
        if (exists) return false;
      } catch { /* 表不在下面 INSERT 会自己炸 */ }
      const withOrigin = await this.hasOriginColumn();
      const values: Record<string, unknown> = {
        memory_id: String(memoryId), entity_id: Number(entityId), role,
        ts: String(ts || ''), status: 'active', attrs: JSON.stringify(attrs || {}),
        version: 0, prev_memory_id: '',
      };
      if (withOrigin) values.origin = String(origin || '');
      const res = await client()
        .insertInto('memory_entity')
        .values(values as never)
        .onConflict((oc) => oc.doNothing())
        .executeTakeFirst();
      return numOf(res?.numInsertedOrUpdatedRows) === 1;
    },
    async mountEntityIds(memoryId, origin = null) {
      try {
        const byOrigin = origin !== null && origin !== undefined;
        const query = client()
          .selectFrom('memory_entity')
          .select('entity_id')
          .distinct()
          .where('memory_id', '=', String(memoryId))
          .$if(byOrigin, (qb) => qb.where('origin', '=', String(origin)));
        const rows = await query.execute();
        return rows.map((row) => Number(row.entity_id)).filter(Number.isFinite);
      } catch {
        return [];
      }
    },
    async deleteMounts(memoryId, origin = null) {
      try {
        const byOrigin = origin !== null && origin !== undefined;
        const query = client()
          .deleteFrom('memory_entity')
          .where('memory_id', '=', String(memoryId))
          .$if(byOrigin, (qb) => qb.where('origin', '=', String(origin)));
        const res = await query.executeTakeFirst();
        return numOf(res?.numDeletedRows);
      } catch {
        return 0;
      }
    },
    async activeMemoryCount() {
      try {
        const row = await client()
          .selectFrom('memories')
          .select((eb) => eb.fn.countAll().as('n'))
          .where((eb) => activeWhere(eb, 'status'))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
    async df(entityId) {
      try {
        const row = await client()
          .selectFrom('memory_entity')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('entity_id', '=', Number(entityId))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
    async normDisplayOf(entityId) {
      const row = await client()
        .selectFrom('entities')
        .select(['norm', 'display'])
        .where('id', '=', Number(entityId))
        .executeTakeFirst();
      return row ? { norm: String(row.norm || ''), display: String(row.display || '') } : undefined;
    },
    async surfaceVersion() {
      try {
        const rows = await client()
          .selectFrom('meta')
          .select(['key', 'value'])
          .where('key', 'in', ['entity_schema_version', 'entity_surface_epoch'])
          .execute();
        const get = (key: string): string => {
          const row = rows.find((item) => String(item.key) === key);
          return row ? String(row.value ?? '') : '';
        };
        const schema = get('entity_schema_version');
        const epoch = get('entity_surface_epoch');
        return epoch ? `${schema}:${epoch}` : schema;
      } catch {
        return '';
      }
    },
    async surfaceRows() {
      const rows = await client()
        .selectFrom('entity_surface')
        .select(['surface', 'norm', 'entity_id'])
        .execute();
      return rows as unknown as Row[];
    },
    async touchSurface(surface, stamp) {
      await client()
        .updateTable('entity_surface')
        .set((eb) => ({
          count: eb('count', '+', 1),
          last_seen: String(stamp),
        }))
        .where('surface', '=', String(surface))
        .execute();
    },
    async insertSurface({ surface, norm, entityId, stamp, seedCount = 1 }) {
      const flag = String(norm).includes('/') && !String(norm).startsWith('@') ? 'path' : '';
      const res = await client()
        .insertInto('entity_surface')
        .values({
          surface: String(surface), norm: String(norm), entity_id: Number(entityId), source: 'gate',
          count: Number(seedCount) || 0, first_seen: String(stamp), last_seen: String(stamp), flag,
        })
        .onConflict((oc) => oc.doNothing())
        .executeTakeFirst();
      return numOf(res?.numInsertedOrUpdatedRows);
    },
    async bumpSurfaceCount(entityId, delta = -1) {
      const d = Number(delta) || 0;
      if (!d) return 0;
      try {
        const row = await this.normDisplayOf(entityId);
        if (!row) return 0;
        const surface = String(row.display || row.norm).trim() || row.norm;
        const res = await client()
          .updateTable('entity_surface')
          .set((eb) => ({
            count: eb.fn('max', [eb.lit(0), eb(eb.fn.coalesce(eb.ref('count'), eb.lit(0)), '+', d)] as never),
          }))
          .where('surface', '=', surface)
          .where('entity_id', '=', Number(entityId))
          .executeTakeFirst();
        return numOf(res?.numUpdatedRows);
      } catch {
        return 0;
      }
    },
    async linkCandidates(memoryId, limit) {
      const rows = await client()
        .selectFrom('memory_entity as me1')
        .innerJoin('memory_entity as me2', (join) => join
          .onRef('me2.entity_id', '=', 'me1.entity_id')
          .onRef('me2.memory_id', '<>', 'me1.memory_id'))
        .innerJoin('memories as m', 'm.id', 'me2.memory_id')
        .select(['m.id as id', 'm.text as text', 'm.ts as ts'])
        .select((eb) => eb.fn.count('me2.entity_id').distinct().as('shared'))
        .where('me1.memory_id', '=', String(memoryId))
        .where((eb) => activeWhere(eb, 'me2.status'))
        .where((eb) => activeWhere(eb, 'm.status'))
        .groupBy('m.id')
        .orderBy('shared', 'desc')
        .orderBy('m.ts', 'desc')
        .limit(Math.max(1, Number(limit) || 20))
        .execute();
      return rows as unknown as Row[];
    },
    async coarseWords() {
      const rows = await client()
        .selectFrom('entities as e')
        .select(['e.id as id', 'e.norm as norm', 'e.display as display', 'e.etype as etype'])
        .select((eb) => eb
          .selectFrom('memory_entity as me')
          .select((inner) => inner.fn.countAll().as('df'))
          .whereRef('me.entity_id', '=', 'e.id')
          .as('df'))
        .where('e.status', '=', 'active')
        .orderBy('df', 'desc')
        .orderBy('e.id', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async entityIssue({ memoryId, norm, raw, reason, detail, now = Date.now() }) {
      try {
        await client()
          .insertInto('entity_issue')
          .values({
            memory_id: String(memoryId), entity_norm: String(norm || ''), raw_name: String(raw || ''),
            reason: String(reason || ''), detail: String(detail || ''),
            created_at: new Date(now).toISOString(),
          })
          .onConflict((oc) => oc.doNothing())
          .execute();
      } catch {
        /* 没有 entity_issue 表就算了，别把队列搞死 */
      }
    },
  };

  // -------------------------------------------------------------- queues

  const queues: QueueRepositoryAsync = {
    async hasObserveTaskTable() {
      return tableExists('observe_task');
    },
    async observeTaskPending(now, limit) {
      try {
        const rows = await client()
          .selectFrom('observe_task')
          .select(['entity_key', 'entity_id', 'status', 'version', 'reason', 'tries'])
          .where((eb) => eb.or([
            eb('status', '=', 'pending'),
            eb.and([eb('status', '=', 'leased'), eb('lease_until', '<', Number(now))]),
          ]))
          .orderBy('enqueued_ts', 'asc')
          .orderBy('entity_key', 'asc')
          .limit(Number(limit))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async observeTaskVersion(entityKey) {
      const row = await client()
        .selectFrom('observe_task')
        .select('version')
        .where('entity_key', '=', String(entityKey))
        .executeTakeFirst();
      return numOf(row?.version);
    },
    async enqueueObserveTask({ entityKey, entityId, reason, now }) {
      const key = String(entityKey);
      const before = await client()
        .selectFrom('observe_task')
        .select('version')
        .where('entity_key', '=', key)
        .executeTakeFirst();
      await client()
        .insertInto('observe_task')
        .values({
          entity_key: key, entity_id: String(entityId), status: 'pending', version: 1,
          lease_owner: '', lease_until: 0, enqueued_ts: Number(now), updated_ts: Number(now),
          tries: 0, last_error: '', reason: String(reason),
        })
        .onConflict((oc) => oc.column('entity_key').doUpdateSet((eb) => ({
          version: eb('version', '+', 1),
          status: 'pending',
          lease_owner: '',
          lease_until: 0,
          updated_ts: eb.ref('excluded.updated_ts'),
          entity_id: eb.case()
            .when(eb.ref('excluded.entity_id'), '<>', '')
            .then(eb.ref('excluded.entity_id'))
            .else(eb.ref('entity_id'))
            .end(),
          reason: eb.ref('excluded.reason'),
        })))
        .execute();
      return { version: await this.observeTaskVersion(key), created: !before };
    },
    async markObserveSkipped(entityKey, version, now, message) {
      const res = await client()
        .updateTable('observe_task')
        .set({ status: 'done', lease_owner: '', lease_until: 0, updated_ts: Number(now), last_error: String(message) })
        .where('entity_key', '=', String(entityKey))
        .where('version', '=', Number(version))
        .where((eb) => eb.or([
          eb('status', '=', 'pending'),
          eb.and([eb('status', '=', 'leased'), eb('lease_until', '<', Number(now))]),
        ]))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async leaseObserveTask({ entityKey, version, owner, leaseUntil, now }) {
      const res = await client()
        .updateTable('observe_task')
        .set((eb) => ({
          status: 'leased',
          lease_owner: String(owner),
          lease_until: Number(leaseUntil),
          updated_ts: Number(now),
          version: eb('version', '+', eb.case().when('status', '=', 'leased').then(1).else(0).end()),
        }))
        .where('entity_key', '=', String(entityKey))
        .where('version', '=', Number(version))
        .where((eb) => eb.or([
          eb('status', '=', 'pending'),
          eb.and([eb('status', '=', 'leased'), eb('lease_until', '<', Number(now))]),
        ]))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async completeObserveTask(entityKey, version, now, owner = undefined) {
      const ownerText = owner === undefined || owner === null ? null : String(owner);
      const res = await client()
        .updateTable('observe_task')
        .set({ status: 'done', lease_owner: '', lease_until: 0, updated_ts: Number(now), last_error: '' })
        .where('entity_key', '=', String(entityKey))
        .where('status', '=', 'leased')
        .where('version', '=', Number(version))
        .$if(ownerText !== null, (qb) => qb.where('lease_owner', '=', ownerText as string))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async failObserveTask(entityKey, version, now, message, owner = undefined) {
      const ownerText = owner === undefined || owner === null ? null : String(owner);
      const res = await client()
        .updateTable('observe_task')
        .set((eb) => ({
          status: 'pending',
          tries: eb('tries', '+', 1),
          last_error: String(message),
          lease_owner: '',
          lease_until: 0,
          updated_ts: Number(now),
        }))
        .where('entity_key', '=', String(entityKey))
        .where('version', '=', Number(version))
        .$if(ownerText !== null, (qb) => qb.where('lease_owner', '=', ownerText as string))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async ingestFile(path) {
      try {
        const row = await client()
          .selectFrom('ingest_files')
          .selectAll()
          .where('path', '=', String(path))
          .executeTakeFirst();
        return (row as Row | undefined) ?? null;
      } catch {
        return null;
      }
    },
    async ingestFileLastAcked(path) {
      try {
        const row = await client()
          .selectFrom('ingest_files')
          .select('last_acked_ts')
          .where('path', '=', String(path))
          .executeTakeFirst();
        return numOf(row?.last_acked_ts);
      } catch {
        return 0;
      }
    },
    async ingestFileCount() {
      try {
        const row = await client()
          .selectFrom('ingest_files')
          .select((eb) => eb.fn.countAll().as('n'))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
    async pendingOp(id) {
      try {
        const row = await client()
          .selectFrom('pending_ops')
          .selectAll()
          .where('id', '=', Number(id))
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async pendingOpStatusAttempts(id) {
      try {
        const row = await client()
          .selectFrom('pending_ops')
          .select(['status', 'attempts'])
          .where('id', '=', Number(id))
          .executeTakeFirst();
        if (!row) return undefined;
        return { status: String(row.status ?? ''), attempts: numOf(row.attempts) };
      } catch {
        return undefined;
      }
    },
    async pendingOpLastError(id) {
      try {
        const row = await client()
          .selectFrom('pending_ops')
          .select('last_error')
          .where('id', '=', Number(id))
          .executeTakeFirst();
        return String(row?.last_error ?? '');
      } catch {
        return '';
      }
    },
    async pendingOpByKindKey(kind, dedupeKey) {
      try {
        const row = await client()
          .selectFrom('pending_ops')
          .selectAll()
          .where('kind', '=', String(kind))
          .where('dedupe_key', '=', String(dedupeKey))
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async updatePendingOp(id, input) {
      const set: Record<string, unknown> = { updated_ts: Number(input.updatedTs) };
      if (input.attempts !== undefined) set.attempts = Number(input.attempts);
      if (input.nextTryAt !== undefined) set.next_try_at = Number(input.nextTryAt);
      if (input.lastError !== undefined) set.last_error = input.lastError;
      if (input.status !== undefined) set.status = String(input.status);
      const res = await client()
        .updateTable('pending_ops')
        .set(set as never)
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async updatePendingOpByKindKey(kind, dedupeKey, input) {
      const res = await client()
        .updateTable('pending_ops')
        .set({
          attempts: Number(input.attempts), next_try_at: Number(input.nextTryAt),
          last_error: input.lastError, updated_ts: Number(input.updatedTs),
        })
        .where('kind', '=', String(kind))
        .where('dedupe_key', '=', String(dedupeKey))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async enqueueMergeOp({ dedupeKey, payload, nextTryAt, createdTs, updatedTs }) {
      await client()
        .insertInto('pending_ops')
        .values({
          kind: 'merge_op', dedupe_key: String(dedupeKey), payload_json: String(payload),
          attempts: 0, next_try_at: Number(nextTryAt), last_error: null, status: 'pending',
          created_ts: Number(createdTs), updated_ts: Number(updatedTs),
        })
        .onConflict((oc) => oc.columns(['kind', 'dedupe_key']).doUpdateSet((eb) => {
          const revived = () => eb.and([
            eb('status', '=', 'dead'),
            eb('payload_json', '<>', eb.ref('excluded.payload_json')),
          ]);
          return {
            payload_json: eb.ref('excluded.payload_json'),
            updated_ts: eb.ref('excluded.updated_ts'),
            attempts: eb.case().when(revived()).then(0).else(eb.ref('attempts')).end(),
            status: eb.case().when(revived()).then('pending').else(eb.ref('status')).end(),
            next_try_at: eb.case().when(revived()).then(eb.ref('excluded.updated_ts')).else(eb.ref('next_try_at')).end(),
          } as never;
        }))
        .execute();
    },
    async startCurateRun({ runId, channel, stage, owner, leaseExpires, now }) {
      await client()
        .insertInto('curate_run')
        .values({
          run_id: String(runId), channel: String(channel), state: 'executing', stage: String(stage),
          cursor_json: '{}', budget_json: '{}', owner: String(owner), lease_expires: Number(leaseExpires),
          started_ts: Number(now), heartbeat_ts: Number(now), updated_ts: Number(now),
        })
        .execute();
    },
    async finishCurateRun({ runId, state, cursor, budget, now, stopReason }) {
      await client()
        .updateTable('curate_run')
        .set({
          state: String(state), cursor_json: String(cursor), budget_json: String(budget),
          updated_ts: Number(now), heartbeat_ts: Number(now), lease_expires: 0,
          stop_reason: String(stopReason).slice(0, 300),
        })
        .where('run_id', '=', String(runId))
        .execute();
    },
    async reapCurateRuns(now, state) {
      try {
        const res = await client()
          .updateTable('curate_run')
          .set({ state: String(state), updated_ts: Number(now), stop_reason: 'lease_expired' })
          .where('state', '=', 'executing')
          .where('lease_expires', '>', 0)
          .where('lease_expires', '<', Number(now))
          .executeTakeFirst();
        return numOf(res?.numUpdatedRows);
      } catch {
        return 0;
      }
    },
    async insertCompactRun({ runId, budget, owner, now }) {
      await client()
        .insertInto('curate_run')
        .values({
          run_id: String(runId), channel: 'compact', state: 'done', stage: 'compact',
          cursor_json: '{}', budget_json: String(budget), owner: String(owner), lease_expires: 0,
          started_ts: Number(now), heartbeat_ts: Number(now), updated_ts: Number(now),
        })
        .execute();
    },
    async latestCompactBudget() {
      try {
        const row = await client()
          .selectFrom('curate_run')
          .select('budget_json')
          .where('channel', '=', 'compact')
          .orderBy('started_ts', 'desc')
          .limit(1)
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async upsertIngestFile({ path, mtime, size, lastAcked, status, attempts, lastError, updatedTs, mode }) {
      const base = {
        path: String(path), mtime: Number(mtime), size: Number(size), last_acked_ts: Number(lastAcked),
        status: String(status), attempts: 0, last_error: null as string | null, updated_ts: Number(updatedTs),
      };
      if (mode === 'insert') {
        await client()
          .insertInto('ingest_files')
          .values(base)
          .onConflict((oc) => oc.column('path').doNothing())
          .execute();
        return;
      }
      if (mode === 'ack') {
        await client()
          .insertInto('ingest_files')
          .values(base)
          .onConflict((oc) => oc.column('path').doUpdateSet((eb) => ({
            mtime: eb.ref('excluded.mtime'),
            size: eb.ref('excluded.size'),
            last_acked_ts: eb.ref('excluded.last_acked_ts'),
            status: eb.ref('excluded.status'),
            attempts: 0,
            last_error: null,
            updated_ts: eb.ref('excluded.updated_ts'),
          })))
          .execute();
        return;
      }
      await client()
        .insertInto('ingest_files')
        .values({ ...base, attempts: Number(attempts), last_error: lastError })
        .onConflict((oc) => oc.column('path').doUpdateSet((eb) => ({
          status: eb.ref('excluded.status'),
          attempts: eb.ref('excluded.attempts'),
          last_error: eb.ref('excluded.last_error'),
          updated_ts: eb.ref('excluded.updated_ts'),
        })))
        .execute();
    },
    async insertIngestFileIfMissing({ path, mtime, size, lastAcked, updatedTs }) {
      await client()
        .insertInto('ingest_files')
        .values({
          path: String(path), mtime: Number(mtime), size: Number(size), last_acked_ts: Number(lastAcked),
          status: 'pending', attempts: 0, last_error: null, updated_ts: Number(updatedTs),
        })
        .execute();
    },
    async updateIngestPending(path, lastAcked, updatedTs) {
      const res = await client()
        .updateTable('ingest_files')
        .set({ status: 'pending', last_acked_ts: Number(lastAcked), attempts: 0, last_error: null, updated_ts: Number(updatedTs) })
        .where('path', '=', String(path))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async insertPendingOp({ kind, dedupeKey, payload, nextTryAt, now, channel = null }) {
      const hasChannel = channel !== null && channel !== undefined;
      const values: Record<string, unknown> = {
        kind: String(kind), dedupe_key: String(dedupeKey), payload_json: String(payload),
        attempts: 0, next_try_at: Number(nextTryAt), last_error: null, status: 'pending',
        created_ts: Number(now), updated_ts: Number(now),
      };
      if (hasChannel) values.channel = String(channel);
      await client()
        .insertInto('pending_ops')
        .values(values as never)
        .onConflict((oc) => oc.columns(['kind', 'dedupe_key']).doUpdateSet((eb) => {
          const update: Record<string, unknown> = {
            payload_json: eb.ref('excluded.payload_json'),
            updated_ts: eb.ref('excluded.updated_ts'),
          };
          if (hasChannel) update.channel = eb.ref('excluded.channel');
          return update as never;
        }))
        .execute();
    },
    async revivePendingOp(kind, dedupeKey, nextTryAt, now) {
      await client()
        .updateTable('pending_ops')
        .set({ attempts: 0, status: 'pending', next_try_at: Number(nextTryAt), updated_ts: Number(now) })
        .where('kind', '=', String(kind))
        .where('dedupe_key', '=', String(dedupeKey))
        .execute();
    },
    async duePendingOps({ now, kind = null, exclude = [], limit }) {
      const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
      const query = client()
        .selectFrom('pending_ops')
        .selectAll()
        .where('status', '=', 'pending')
        .where('next_try_at', '<=', Number(now))
        .$if(Boolean(kind), (qb) => qb.where('kind', '=', String(kind)))
        .$if(skip.length > 0, (qb) => qb.where('id', 'not in', skip))
        .orderBy('attempts', 'asc')
        .orderBy('next_try_at', 'asc')
        .orderBy('id', 'asc')
        .$if(limit !== null, (qb) => qb.limit(Number(limit)));
      const rows = await query.execute();
      return rows as unknown as Row[];
    },
    async markRunningOp(id, now) {
      const res = await client()
        .updateTable('pending_ops')
        .set({ status: 'running', updated_ts: Number(now) })
        .where('id', '=', Number(id))
        .where('status', '=', 'pending')
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async hasCurateTables() {
      return (await tableExists('curate_queue')) && (await tableExists('curate_run'));
    },
    async curateOps({ channel, kind, leaseMs }) {
      const channelName = String(channel);
      const kindName = String(kind);
      const ops: AsyncLedgerOps = {
        ready: async () => this.hasCurateTables(),
        select: async ({ limit, exclude = [], now }) => {
          const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
          const rows = await client()
            .selectFrom('curate_queue')
            .select(['id', 'dedupe_key', 'payload_json', 'attempts', 'next_try_at'])
            .where('state', '=', 'ready')
            .where('channel', '=', channelName)
            .where('kind', '=', kindName)
            .where('next_try_at', '<=', Number(now))
            .$if(skip.length > 0, (qb) => qb.where('id', 'not in', skip))
            .orderBy('priority', 'asc')
            .orderBy('next_try_at', 'asc')
            .orderBy('id', 'asc')
            .limit(Math.max(1, Number(limit) || 1))
            .execute();
          return rows as unknown as LedgerRow[];
        },
        markRunning: async (row, { now, owner, leaseMs: lease }) => {
          const res = await client()
            .updateTable('curate_queue')
            .set((eb) => ({
              state: 'leased',
              lease_owner: String(owner || ''),
              leased_ts: Number(now),
              lease_expires: Number(now) + Math.max(1000, Number(lease) || Number(leaseMs) || 180000),
              updated_ts: Number(now),
              attempts: eb('attempts', '+', 1),
            }))
            .where('id', '=', Number(row.id as LedgerId))
            .where('state', '=', 'ready')
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        mapClaimed: (row, attempts) => ({ ...row, attempts } as never),
        backState: 'ready',
        setDone: async (id, { now }) => {
          const res = await client()
            .updateTable('curate_queue')
            .set({ state: 'done', lease_owner: '', lease_expires: 0, updated_ts: Number(now), last_error: '' })
            .where('id', '=', Number(id as LedgerId))
            .where('state', '=', 'leased')
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        setBack: async (id, { message, attempts, nextTryAt, now }) => {
          const set: Record<string, unknown> = {
            state: 'ready', lease_owner: '', lease_expires: 0,
            next_try_at: Number(nextTryAt), updated_ts: Number(now), last_error: message,
          };
          if (attempts !== null) set.attempts = Number(attempts);
          const res = await client()
            .updateTable('curate_queue')
            .set(set as never)
            .where('id', '=', Number(id as LedgerId))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        setDead: async (id, { message, attempts, now }) => {
          const set: Record<string, unknown> = {
            state: 'dead', lease_owner: '', lease_expires: 0,
            updated_ts: Number(now), last_error: message || 'attempts exhausted',
          };
          if (attempts !== null) set.attempts = Number(attempts);
          const res = await client()
            .updateTable('curate_queue')
            .set(set as never)
            .where('id', '=', Number(id as LedgerId))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        setSkipped: async (id, { message, now }) => {
          const res = await client()
            .updateTable('curate_queue')
            .set({ state: 'skipped', lease_owner: '', lease_expires: 0, updated_ts: Number(now), last_error: String(message ?? '').slice(0, 500) })
            .where('id', '=', Number(id as LedgerId))
            .where('state', '=', 'leased')
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        reap: async ({ now }) => {
          const res = await client()
            .updateTable('curate_queue')
            .set({ state: 'ready', lease_owner: '', leased_ts: 0, lease_expires: 0, updated_ts: Number(now) })
            .where('state', '=', 'leased')
            .where('channel', '=', channelName)
            .where('kind', '=', kindName)
            .where('lease_expires', '>', 0)
            .where('lease_expires', '<', Number(now))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        counts: async () => {
          const out: Record<string, number> = { total: 0 };
          const rows = await client()
            .selectFrom('curate_queue')
            .select('state')
            .select((eb) => eb.fn.countAll().as('n'))
            .where('channel', '=', channelName)
            .where('kind', '=', kindName)
            .groupBy('state')
            .execute();
          for (const row of rows) {
            out[String(row.state)] = numOf(row.n);
            out.total += numOf(row.n);
          }
          for (const state of ['ready', 'leased', 'done', 'dead', 'skipped']) if (!(state in out)) out[state] = 0;
          out.pending = out.ready;
          out.running = out.leased;
          return out as unknown as LedgerCounts;
        },
      };
      return ops;
    },
    async curateQueueRow(channel, kind, dedupeKey) {
      const row = await client()
        .selectFrom('curate_queue')
        .select(['id', 'state'])
        .where('channel', '=', String(channel))
        .where('kind', '=', String(kind))
        .where('dedupe_key', '=', String(dedupeKey))
        .executeTakeFirst();
      return row ? { id: Number(row.id), state: String(row.state) } : undefined;
    },
    async enqueueCurate({ channel, kind, dedupeKey, payload, priority, now }) {
      await client()
        .insertInto('curate_queue')
        .values({
          channel: String(channel), kind: String(kind), dedupe_key: String(dedupeKey),
          payload_json: String(payload), priority: Number(priority), entity_id: 0,
          state: 'ready', attempts: 0, next_try_at: Number(now), created_ts: Number(now), updated_ts: Number(now),
          lease_owner: '', leased_ts: 0, lease_expires: 0, last_error: '',
        })
        .onConflict((oc) => oc.columns(['channel', 'kind', 'dedupe_key']).doUpdateSet((eb) => ({
          payload_json: eb.ref('excluded.payload_json'),
          priority: eb.ref('excluded.priority'),
          updated_ts: eb.ref('excluded.updated_ts'),
        })))
        .execute();
      const row = await client()
        .selectFrom('curate_queue')
        .select('id')
        .where('channel', '=', String(channel))
        .where('kind', '=', String(kind))
        .where('dedupe_key', '=', String(dedupeKey))
        .executeTakeFirst();
      return row ? Number(row.id) : 0;
    },
    async updateChannel(kind, channel) {
      try {
        const res = await client()
          .updateTable('pending_ops')
          .set({ channel: String(channel) })
          .where('kind', '=', String(kind))
          .where('channel', '<>', String(channel))
          .executeTakeFirst();
        return numOf(res?.numUpdatedRows);
      } catch {
        return 0;
      }
    },
    async hasIngestTables() {
      return (await tableExists('ingest_files')) && (await tableExists('pending_ops'));
    },
    async ensureChannelColumn() {
      if (!(await this.hasIngestTables())) return false;
      if ((await columnNames('pending_ops')).includes('channel')) return true;
      try {
        await client().schema
          .alterTable('pending_ops')
          .addColumn('channel', 'text', (col) => col.notNull().defaultTo(''))
          .execute();
        await client().schema
          .createIndex('idx_pending_channel')
          .on('pending_ops')
          .columns(['channel', 'status', 'next_try_at', 'attempts'])
          .ifNotExists()
          .execute();
        return true;
      } catch {
        return false;
      }
    },
    async ensurePendingKinds(wanted) {
      // 改 kind 的 CHECK 约束必须 12-step 重建；Kysely schema builder 没有改 CHECK 的能力，
      // 但 backend 的 tableSql / columnNames / exec / transaction 原语足够，SQL 与 sqlite-backend 同形。
      let sql = '';
      try { sql = String(await tableSql('pending_ops') || ''); } catch { return false; }
      const missing = wanted.map(String).filter((k) => !sql.includes(`'${k}'`));
      if (!sql || !missing.length) return true;
      let nextSql = sql.replace('CHECK (kind IN (', `CHECK (kind IN (${missing.map((k) => `'${k}'`).join(',')},`);
      if (nextSql === sql) return false;
      const cols = await columnNames('pending_ops');
      const hasChannel = cols.includes('channel');
      if (!hasChannel) {
        nextSql = nextSql.replace(/(\bkind\s+TEXT\s+NOT NULL)/i, "$1,\n  channel TEXT NOT NULL DEFAULT ''");
        if (!nextSql.includes('channel TEXT')) return false;
      }
      try {
        await transaction(async () => {
          await exec('ALTER TABLE pending_ops RENAME TO pending_ops_old');
          await exec(nextSql);
          const target = 'id, kind, channel, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts';
          const source = hasChannel
            ? target
            : "id, kind, '', dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts";
          await exec(`INSERT INTO pending_ops(${target}) SELECT ${source} FROM pending_ops_old`);
          await exec('DROP TABLE pending_ops_old');
          await exec('CREATE INDEX IF NOT EXISTS idx_pending_due ON pending_ops(status, next_try_at, attempts)');
          await exec('CREATE INDEX IF NOT EXISTS idx_pending_channel ON pending_ops(channel, status, next_try_at, attempts)');
        });
        return true;
      } catch {
        return false;
      }
    },
    async pendingOpsOps({ channel = '', kinds = [], leaseMs = 600000, ensure = null }) {
      const chan = String(channel || '');
      const list = (): string[] => (Array.isArray(kinds) && kinds.length ? kinds : []);
      const ready = async (): Promise<boolean> => (typeof ensure === 'function' ? Boolean(ensure()) : this.ensureChannelColumn());
      const ops: AsyncLedgerOps = {
        ready: async () => this.hasIngestTables(),
        select: async ({ limit, exclude = [], now, kinds: only }) => {
          const ks = Array.isArray(only) && only.length ? only : list();
          if (!ks.length) return [];
          await ready();
          const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
          const rows = await client()
            .selectFrom('pending_ops')
            .selectAll()
            .where('status', '=', 'pending')
            .where('next_try_at', '<=', Number(now))
            .where('kind', 'in', ks)
            .where((eb) => eb.or([eb('channel', '=', chan), eb('channel', '=', '')]))
            .$if(skip.length > 0, (qb) => qb.where('id', 'not in', skip))
            .orderBy('attempts', 'asc')
            .orderBy('next_try_at', 'asc')
            .orderBy('id', 'asc')
            .limit(Math.max(1, Number(limit) || 1))
            .execute();
          return rows as unknown as LedgerRow[];
        },
        markRunning: async (row, { now }) => {
          const res = await client()
            .updateTable('pending_ops')
            .set({ status: 'running', channel: chan, updated_ts: Number(now) })
            .where('id', '=', Number(row.id as LedgerId))
            .where('status', '=', 'pending')
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        mapClaimed: (row, attempts) => {
          let payload = null;
          try { payload = JSON.parse(String(row.payload_json)); } catch { payload = null; }
          return {
            id: row.id as LedgerId,
            kind: String(row.kind),
            channel: chan,
            dedupeKey: String(row.dedupe_key),
            payload,
            payloadJson: String(row.payload_json),
            attempts,
            nextTryAt: numOf(row.next_try_at),
            lastError: String(row.last_error || ''),
          };
        },
        setDone: async (id, { now, message }) => {
          const res = await client()
            .updateTable('pending_ops')
            .set({ status: 'done', last_error: message, updated_ts: Number(now) })
            .where('id', '=', Number(id as LedgerId))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        setBack: async (id, { message, attempts, nextTryAt, now }) => {
          const set: Record<string, unknown> = {
            status: 'pending', last_error: message, updated_ts: Number(now),
          };
          if (attempts !== null) {
            set.attempts = Number(attempts);
            set.next_try_at = Number(nextTryAt);
          }
          const res = await client()
            .updateTable('pending_ops')
            .set(set as never)
            .where('id', '=', Number(id as LedgerId))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        setDead: async (id, { message, attempts, now }) => {
          const set: Record<string, unknown> = {
            status: 'dead', last_error: message || 'dead', updated_ts: Number(now),
          };
          if (attempts !== null) set.attempts = Number(attempts);
          const res = await client()
            .updateTable('pending_ops')
            .set(set as never)
            .where('id', '=', Number(id as LedgerId))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        reap: async ({ now, maxAttempts }) => {
          const lease = Math.max(1000, Number(leaseMs) || 600000);
          const cap = Math.max(1, Math.floor(Number(maxAttempts) || 5));
          const res = await client()
            .updateTable('pending_ops')
            .set((eb) => ({
              attempts: eb('attempts', '+', 1),
              status: eb.case().when(eb('attempts', '+', 1), '>=', cap).then('dead').else('pending').end(),
              last_error: eb.case()
                .when(eb('attempts', '+', 1), '>=', cap)
                .then(eb.fn('concat', [
                  eb.val('lease_expired: '),
                  eb.fn.coalesce(
                    eb.fn('nullif', [eb.ref('last_error'), eb.val('')]),
                    eb.val('租约过期，没留原因'),
                  ),
                ]))
                .else('lease_expired')
                .end() as never,
              updated_ts: Number(now),
            }))
            .where('status', '=', 'running')
            .where('updated_ts', '<', Number(now) - lease)
            .$if(Boolean(chan), (qb) => qb.where('channel', '=', chan))
            .executeTakeFirst();
          return numOf(res?.numUpdatedRows);
        },
        counts: async ({ kinds: only }) => {
          const ks = Array.isArray(only) && only.length ? only : list();
          const out: Record<string, number> & { total: number } = { total: 0 };
          if (!ks.length) return out as unknown as LedgerCounts;
          await ready();
          try {
            const state = client()
              .selectFrom('pending_ops')
              .select((eb) => eb.case().when('status', '=', 'running').then('running').else(eb.ref('status')).end().as('state'))
              .where('kind', 'in', ks)
              .where((eb) => eb.or([eb('channel', '=', chan), eb('channel', '=', '')]));
            const rows = await client()
              .selectFrom(state.as('t'))
              .select('t.state')
              .select((eb) => eb.fn.countAll().as('n'))
              .groupBy('t.state')
              .execute();
            for (const row of rows) {
              out[String(row.state)] = numOf(row.n);
              out.total += numOf(row.n);
            }
            for (const stateName of ['pending', 'running', 'done', 'dead']) if (!(stateName in out)) out[stateName] = 0;
          } catch { /* 表不在/列没加：按空队列报 */ }
          return out as unknown as LedgerCounts;
        },
      };
      return ops;
    },
  };

  // -------------------------------------------------------------- people

  const people: PersonRepositoryAsync = {
    async indexVersion() {
      try {
        const metaRows = await client()
          .selectFrom('meta')
          .select(['key', 'value'])
          .where('key', 'in', ['person_schema_version', 'entity_surface_epoch'])
          .execute();
        const get = (key: string): string => {
          const row = metaRows.find((item) => String(item.key) === key);
          return row ? String(row.value ?? '') : '';
        };
        const count = async (table: 'person_identifiers' | 'person_names' | 'person_plays'): Promise<number> => {
          const row = await client()
            .selectFrom(table)
            .select((eb) => eb.fn.countAll().as('n'))
            .executeTakeFirst();
          return countOf(row);
        };
        const maxId = async (table: 'person_identifiers' | 'person_names' | 'person_plays'): Promise<number> => {
          const row = await client()
            .selectFrom(table)
            .select((eb) => eb.fn.coalesce(eb.fn.max('id'), eb.lit(0)).as('m'))
            .executeTakeFirst();
          return numOf(row?.m);
        };
        return [
          get('person_schema_version'), get('entity_surface_epoch'),
          await count('person_identifiers'), await maxId('person_identifiers'),
          await count('person_names'), await maxId('person_names'),
          await count('person_plays'), await maxId('person_plays'),
        ].join('|');
      } catch {
        return null;
      }
    },
    async mergePairs() {
      try {
        const rows = await client()
          .selectFrom('entity_merge')
          .select(['src_entity', 'dst_entity'])
          .where('undone_at', '=', '')
          .execute();
        return rows.map((row) => ({ src: Number(row.src_entity), dst: Number(row.dst_entity) }));
      } catch {
        return [];
      }
    },
    async entityStatus(id) {
      try {
        const row = await client()
          .selectFrom('entities')
          .select('status')
          .where('id', '=', Number(id))
          .executeTakeFirst();
        return row ? String(row.status ?? '') : null;
      } catch {
        return null;
      }
    },
    async entityBrief(id) {
      const row = await client()
        .selectFrom('entities')
        .select(['id', 'norm', 'display', 'etype', 'status'])
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return row as unknown as Row | undefined;
    },
    async nameRows() {
      const rows = await client()
        .selectFrom('person_names as pn')
        .leftJoin('entities as e', 'e.id', 'pn.entity_id')
        .select([
          'pn.id as id', 'pn.entity_id as entity_id', 'pn.scope as scope', 'pn.norm as norm',
          'pn.display as display', 'pn.kind as kind', 'pn.evidence as evidence', 'pn.confidence as confidence',
          'e.display as entity_display', 'e.status as entity_status',
        ])
        .execute();
      return rows as unknown as Row[];
    },
    async identifierRows() {
      const rows = await client()
        .selectFrom('person_identifiers as pi')
        .leftJoin('entities as e', 'e.id', 'pi.entity_id')
        .select([
          'pi.entity_id as entity_id', 'pi.namespace as namespace', 'pi.scope as scope', 'pi.key as key',
          'pi.source as source', 'pi.confidence as confidence', 'e.status as entity_status',
        ])
        .execute();
      return rows as unknown as Row[];
    },
    async playRows() {
      const rows = await client()
        .selectFrom('person_plays as p')
        .leftJoin('entities as e', 'e.id', 'p.entity_id')
        .select([
          'p.entity_id as entity_id', 'p.camp_id as camp_id', 'p.role_norm as role_norm',
          'p.role_disp as role_disp', 'p.source as source', 'p.confidence as confidence',
          'e.status as entity_status',
        ])
        .orderBy('p.id', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async surfaceRowsWithStatus() {
      try {
        const rows = await client()
          .selectFrom('entity_surface as s')
          .leftJoin('entities as e', 'e.id', 's.entity_id')
          .select(['s.surface as surface', 's.norm as norm', 's.entity_id as entity_id', 'e.status as entity_status'])
          .where('s.entity_id', '<>', 0)
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async memoryIdsOfEntities(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('memory_entity')
          .select('memory_id')
          .distinct()
          .where('entity_id', 'in', list)
          .execute();
        return rows.map((row) => String(row.memory_id ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    async memCounts(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      const out = new Map<number, number>();
      if (!list.length) return out;
      try {
        const rows = await client()
          .selectFrom('memory_entity')
          .select('entity_id')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('entity_id', 'in', list)
          .groupBy('entity_id')
          .execute();
        for (const row of rows) out.set(Number(row.entity_id), numOf(row.n));
      } catch { /* 没 memory_entity 表就是 0 */ }
      return out;
    },
    async recordName({ entityId, scope, norm, display, kind, evidence = '', confidence = 0.5 }) {
      const key = String(norm || '');
      try {
        const entity = entityId === null ? null : Number(entityId);
        const dup = await client()
          .selectFrom('person_names')
          .select('id')
          .where('entity_id', 'is', entity)
          .where('scope', '=', String(scope))
          .where('norm', '=', key)
          .limit(1)
          .executeTakeFirst();
        if (dup) {
          await client()
            .updateTable('person_names')
            .set({ last_seen: new Date().toISOString() })
            .where('entity_id', 'is', entity)
            .where('scope', '=', String(scope))
            .where('norm', '=', key)
            .execute();
          return 'exists';
        }
        await client()
          .insertInto('person_names')
          .values({
            entity_id: entity, scope: String(scope), norm: key, display: String(display), kind: String(kind),
            evidence: String(evidence).slice(0, 400), confidence: Number(confidence),
            first_seen: new Date().toISOString(), last_seen: new Date().toISOString(),
          })
          .execute();
        return 'inserted';
      } catch {
        return 'skipped';
      }
    },
    async pendingNameRows() {
      try {
        const rows = await client()
          .selectFrom('person_names')
          .select(['id', 'scope', 'display'])
          .where('entity_id', 'is', null)
          .orderBy('id', 'asc')
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async resolveName(id, entityId, confidence, evidence, lastSeen, display, scope) {
      const res = await client()
        .updateTable('person_names')
        .set({
          entity_id: Number(entityId), confidence: Number(confidence), evidence: String(evidence), last_seen: String(lastSeen),
        })
        .where('id', '=', Number(id))
        .where('entity_id', 'is', null)
        .where('display', '=', String(display))
        .where('scope', '=', String(scope))
        .where((eb) => eb.exists(
          eb.selectFrom('entities as e')
            .select('e.id')
            .where('e.id', '=', Number(entityId))
            .where('e.status', '=', 'active'),
        ))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async nameStats() {
      const one = async (run: () => Promise<{ n?: unknown } | undefined>): Promise<number> => {
        try { return countOf(await run()); } catch { return 0; }
      };
      const conflictGroup = client()
        .selectFrom('person_names')
        .select(['scope', 'norm'])
        .where('entity_id', 'is not', null)
        .groupBy(['scope', 'norm'])
        .having((eb) => eb.fn.count('entity_id').distinct(), '>', 1);
      const multiGroup = client()
        .selectFrom('person_names')
        .select('entity_id')
        .where('entity_id', 'is not', null)
        .where('scope', '=', 'global')
        .groupBy('entity_id')
        .having((eb) => eb.fn.count('norm').distinct(), '>', 1);
      return {
        pending: await one(() => client().selectFrom('person_names')
          .select((eb) => eb.fn.countAll().as('n')).where('entity_id', 'is', null).executeTakeFirst()),
        low: await one(() => client().selectFrom('person_names')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('entity_id', 'is', null).where('confidence', '<', 0.5).executeTakeFirst()),
        conflict: await one(() => client().selectFrom(conflictGroup.as('g'))
          .select((eb) => eb.fn.countAll().as('n')).executeTakeFirst()),
        multi: await one(() => client().selectFrom(multiGroup.as('g'))
          .select((eb) => eb.fn.countAll().as('n')).executeTakeFirst()),
        merged: await one(() => client().selectFrom('person_names as pn')
          .innerJoin('entities as e', 'e.id', 'pn.entity_id')
          .select((eb) => eb.fn.countAll().as('n')).where('e.status', '=', 'merged').executeTakeFirst()),
      };
    },
    async pendingLowRows(limit) {
      const rows = await client()
        .selectFrom('person_names')
        .select(['id', 'scope', 'norm', 'display', 'confidence'])
        .where('entity_id', 'is', null)
        .where('confidence', '<', 0.5)
        .orderBy('confidence', 'asc')
        .orderBy('id', 'asc')
        .limit(Number(limit))
        .execute();
      return rows as unknown as Row[];
    },
    async scopeConflictRows() {
      const rows = await client()
        .selectFrom('person_names')
        .select(['scope', 'norm'])
        .select((eb) => eb.fn.count('entity_id').distinct().as('n'))
        .select((eb) => eb.fn.agg('group_concat', ['entity_id']).distinct().as('ids'))
        .where('entity_id', 'is not', null)
        .groupBy(['scope', 'norm'])
        .having((eb) => eb.fn.count('entity_id').distinct(), '>', 1)
        .orderBy('n', 'desc')
        .orderBy('scope', 'asc')
        .orderBy('norm', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async multiGlobalRows() {
      const rows = await client()
        .selectFrom('person_names')
        .select('entity_id')
        .select((eb) => eb.fn.count('norm').distinct().as('n'))
        .select((eb) => eb.fn.agg('group_concat', ['norm']).distinct().as('norms'))
        .where('entity_id', 'is not', null)
        .where('scope', '=', 'global')
        .groupBy('entity_id')
        .having((eb) => eb.fn.count('norm').distinct(), '>', 1)
        .orderBy('n', 'desc')
        .orderBy('entity_id', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async mergedNameRows() {
      const rows = await client()
        .selectFrom('person_names as pn')
        .innerJoin('entities as e', 'e.id', 'pn.entity_id')
        .select(['pn.id as id', 'pn.entity_id as entity_id', 'pn.scope as scope', 'pn.norm as norm'])
        .where('e.status', '=', 'merged')
        .orderBy('pn.id', 'asc')
        .execute();
      return rows as unknown as Row[];
    },
    async metrics() {
      const one = async (run: () => Promise<{ n?: unknown } | undefined>): Promise<number> => {
        try { return countOf(await run()); } catch { return 0; }
      };
      const resolveOf = (eb: any, payload = '$.resolve') => eb.fn('json_extract', [eb.ref('attrs'), eb.lit(payload)]);
      return {
        ambiguous: await one(() => client().selectFrom('memory_entity')
          .select((eb) => eb.fn.countAll().as('n'))
          .where((eb) => eb(resolveOf(eb), '=', 'ambiguous')).executeTakeFirst()),
        needsConfirm: await one(() => client().selectFrom('memory_entity')
          .select((eb) => eb.fn.countAll().as('n'))
          .where((eb) => eb(resolveOf(eb), '=', 'hit_name'))
          .where((eb) => eb(eb.cast(resolveOf(eb, '$.resolve_confidence'), 'real'), '<=', 0.5))
          .executeTakeFirst()),
        personIssue: await one(() => client().selectFrom('entity_issue')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('reason', 'in', ['person_unresolved', 'person_ambiguous']).executeTakeFirst()),
        resolved: await one(() => client().selectFrom('memory_entity as me')
          .innerJoin('entities as e', 'e.id', 'me.entity_id')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('e.etype', '=', 'person')
          .where((eb) => eb(eb.fn('json_valid', [eb.ref('me.attrs')]), '=', 1))
          .where((eb) => eb(eb.fn('json_extract', [eb.ref('me.attrs'), eb.val('$.resolve')]), 'is not', null))
          .executeTakeFirst()),
        pendingNames: await one(() => client().selectFrom('person_names')
          .select((eb) => eb.fn.countAll().as('n')).where('entity_id', 'is', null).executeTakeFirst()),
        persons: await one(() => client().selectFrom('entities')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('etype', '=', 'person').where('status', '=', 'active').executeTakeFirst()),
      };
    },
    async liveRelations(entityId, limit) {
      try {
        const rows = await client()
          .selectFrom('person_relations as r')
          .leftJoin('relation_kinds as k', 'k.kind', 'r.kind')
          .selectAll('r')
          .select((eb) => eb.fn.coalesce('k.label', eb.ref('r.kind')).as('kind_label'))
          .where((eb) => eb.or([eb('r.src_entity_id', '=', Number(entityId)), eb('r.dst_entity_id', '=', Number(entityId))]))
          .where('r.valid_to', '=', '')
          .where('r.status', 'in', ['active', 'pending'])
          .orderBy('r.updated_at', 'desc')
          .limit(Math.max(0, Number(limit) || 20))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async playRoleVersion() {
      const one = async (table: 'person_plays' | 'person_relations'): Promise<string> => {
        try {
          const query = client()
            .selectFrom(table)
            .select((eb) => eb.fn.countAll().as('n'))
            .select((eb) => eb.fn.coalesce(eb.fn.max('id'), eb.lit(0)).as('m'));
          const rows = table === 'person_relations'
            ? await query.where('kind', '=', 'plays').executeTakeFirst()
            : await query.executeTakeFirst();
          return `${countOf(rows)}:${numOf(rows?.m)}`;
        } catch {
          return 'na';
        }
      };
      return [await one('person_plays'), await one('person_relations')].join('|');
    },
    async playRoleNorms() {
      try {
        const rows = await client()
          .selectFrom('person_plays')
          .select('role_norm')
          .distinct()
          .execute();
        return rows.map((row) => String(row.role_norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    async relationPlayNorms() {
      try {
        const rows = await client()
          .selectFrom('person_relations as r')
          .innerJoin('entities as e', 'e.id', 'r.dst_entity_id')
          .select('e.norm as norm')
          .distinct()
          .where('r.kind', '=', 'plays')
          .where('r.dst_entity_id', 'is not', null)
          .execute();
        return rows.map((row) => String(row.norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    async identifierExists(entityId) {
      try {
        const row = await client()
          .selectFrom('person_identifiers')
          .select('entity_id')
          .where('entity_id', '=', Number(entityId))
          .limit(1)
          .executeTakeFirst();
        return Boolean(row);
      } catch {
        return false;
      }
    },
    async findLiveRelation({ src, dst, dstLabel, kind, scope }) {
      try {
        const row = await client()
          .selectFrom('person_relations')
          .selectAll()
          .where('src_entity_id', '=', Number(src))
          .where((eb) => eb.fn.coalesce('dst_entity_id', eb.lit(-1)), '=', dst === null ? -1 : Number(dst))
          .where((eb) => eb.fn.coalesce('dst_label', eb.val('')), '=', String(dstLabel))
          .where('kind', '=', String(kind))
          .where('scope', '=', String(scope))
          .where('valid_to', '=', '')
          .where('status', 'in', ['active', 'pending'])
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async relationKind(kind) {
      try {
        const row = await client()
          .selectFrom('relation_kinds')
          .select(['kind', 'direction'])
          .where('kind', '=', String(kind))
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async insertRelation(input) {
      const res = await client()
        .insertInto('person_relations')
        .values({
          src_entity_id: Number(input.src),
          dst_entity_id: input.dst === null ? null : Number(input.dst),
          dst_label: input.dst === null ? String(input.dstLabel) : (String(input.dstLabel) || null),
          kind: String(input.kind),
          direction: String(input.direction),
          scope: String(input.scope),
          source: String(input.source),
          confidence: Number(input.confidence),
          evidence: JSON.stringify(input.evidence),
          valid_from: String(input.validFrom),
          valid_to: '',
          status: String(input.status),
          created_at: String(input.now),
          updated_at: String(input.now),
        })
        .executeTakeFirst();
      return numOf(res?.insertId);
    },
    async supersedeRelation(id, validTo, now) {
      const res = await client()
        .updateTable('person_relations')
        .set({ valid_to: String(validTo), status: 'superseded', updated_at: String(now) })
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return numOf(res?.numUpdatedRows);
    },
    async relationEdges(entityId = null) {
      try {
        if (entityId === null || entityId === undefined) {
          const rows = await client()
            .selectFrom('person_relations')
            .select(['id', 'kind', 'src_entity_id', 'dst_entity_id'])
            .where('valid_to', '=', '')
            .where('status', '=', 'active')
            .where('kind', '<>', 'plays')
            .execute();
          return rows as unknown as Row[];
        }
        const rows = await client()
          .selectFrom('person_relations')
          .selectAll()
          .where((eb) => eb.or([eb('src_entity_id', '=', Number(entityId)), eb('dst_entity_id', '=', Number(entityId))]))
          .where('valid_to', '=', '')
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async activePersons() {
      try {
        const rows = await client()
          .selectFrom('entities')
          .select(['id', 'norm'])
          .where('etype', '=', 'person')
          .where('status', '=', 'active')
          .execute();
        return rows.map((row) => ({ id: Number(row.id), norm: String(row.norm ?? '') }));
      } catch {
        return [];
      }
    },
    async nameRowsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('person_names')
          .selectAll()
          .where('entity_id', 'in', list)
          .orderBy('id', 'asc')
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async playRoleNormsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('person_plays')
          .select('role_norm')
          .distinct()
          .where('entity_id', 'in', list)
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async identifierRowsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('person_identifiers')
          .selectAll()
          .where('entity_id', 'in', list)
          .orderBy('id', 'asc')
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async relationCountByKind() {
      const out = new Map<string, number>();
      try {
        const rows = await client()
          .selectFrom('person_relations')
          .select('kind')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('valid_to', '=', '')
          .groupBy('kind')
          .execute();
        for (const row of rows) out.set(String(row.kind), countOf(row));
      } catch { /* 表不在就是空 */ }
      return out;
    },
    async identifierCountByKind() {
      const out = new Map<string, number>();
      try {
        const rows = await client()
          .selectFrom('person_identifiers')
          .select('source')
          .select((eb) => eb.fn.countAll().as('n'))
          .groupBy('source')
          .execute();
        for (const row of rows) out.set(String(row.source), countOf(row));
      } catch { /* 表不在就是空 */ }
      return out;
    },
    async entityRowsLike(etype, status, limit = 50) {
      try {
        const rows = await client()
          .selectFrom('entities')
          .select(['id', 'norm', 'display'])
          .where('etype', '=', String(etype))
          .where('status', '=', String(status))
          .orderBy('mem_count', 'desc')
          .orderBy('id', 'asc')
          .limit(Number(limit))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async nameDisplaysOf(entityId) {
      try {
        const rows = await client()
          .selectFrom('person_names')
          .select('display')
          .where('entity_id', '=', Number(entityId))
          .orderBy('id', 'asc')
          .execute();
        return rows.map((row) => String(row.display ?? ''));
      } catch {
        return [];
      }
    },
    async surfacesOfEntity(entityId, limit = 50) {
      try {
        const rows = await client()
          .selectFrom('entity_surface')
          .select('surface')
          .where('entity_id', '=', Number(entityId))
          .limit(Number(limit))
          .execute();
        return rows.map((row) => String(row.surface ?? ''));
      } catch {
        return [];
      }
    },
    async relationRowsTouching(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const rows = await client()
          .selectFrom('person_relations as r')
          .selectAll('r')
          .where('r.valid_to', '=', '')
          .where('r.status', 'in', ['active', 'pending'])
          .where((eb) => eb.or([eb('r.src_entity_id', 'in', list), eb('r.dst_entity_id', 'in', list)]))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async playActorsOfRole(roleNorm) {
      try {
        const rows = await client()
          .selectFrom('person_plays')
          .select(['entity_id', 'camp_id'])
          .where('role_norm', '=', String(roleNorm))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async playCamps() {
      const rows = await client()
        .selectFrom('person_plays as pp')
        .innerJoin('entities as e', 'e.id', 'pp.entity_id')
        .select(['pp.entity_id as entity_id', 'pp.camp_id as camp_id'])
        .distinct()
        .where('pp.camp_id', '<>', '')
        .where('e.status', '=', 'active')
        .where('e.etype', 'in', ['person', 'account'])
        .execute();
      return rows as unknown as Row[];
    },
    async entityTypeStatus(id) {
      const row = await client()
        .selectFrom('entities')
        .select(['etype', 'status'])
        .where('id', '=', Number(id))
        .executeTakeFirst();
      return row ? { etype: String(row.etype ?? ''), status: String(row.status ?? '') } : undefined;
    },
    async deleteDerivedRelations(kind, source) {
      const res = await client()
        .deleteFrom('person_relations')
        .where('kind', '=', String(kind))
        .where('source', '=', String(source))
        .executeTakeFirst();
      return numOf(res?.numDeletedRows);
    },
    async countDerivedRelations(kind, source, liveOnly) {
      try {
        const row = await client()
          .selectFrom('person_relations')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('kind', '=', String(kind))
          .where('source', '=', String(source))
          .$if(liveOnly, (qb) => qb.where('valid_to', '=', '').where('status', '=', 'active'))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
    async entityIdsByNameNorm(norm) {
      try {
        const rows = await client()
          .selectFrom('person_names')
          .select('entity_id')
          .distinct()
          .where('norm', '=', String(norm))
          .where('entity_id', 'is not', null)
          .execute();
        return rows.map((row) => Number(row.entity_id));
      } catch {
        return [];
      }
    },
    async identifierByNamespaceKey(namespace, key) {
      try {
        const row = await client()
          .selectFrom('person_identifiers')
          .select('entity_id')
          .where('namespace', '=', String(namespace))
          .where('key', '=', String(key))
          .limit(1)
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async hasActiveRelation(src, kind) {
      try {
        const row = await client()
          .selectFrom('person_relations')
          .select('id')
          .where('src_entity_id', '=', Number(src))
          .where('kind', '=', String(kind))
          .where('status', '=', 'active')
          .limit(1)
          .executeTakeFirst();
        return Boolean(row);
      } catch {
        return false;
      }
    },
    async candidateCount(personId, fishId, surfaces) {
      try {
        const row = await client()
          .selectFrom('memory_entity as me')
          .innerJoin('memories as m', 'm.id', 'me.memory_id')
          .select((eb) => eb.fn.count('m.id').distinct().as('n'))
          .where('me.entity_id', '=', Number(personId))
          .where((eb) => activeWhere(eb, 'm.status'))
          .where((eb) => eb.or([
            eb.exists(eb.selectFrom('memory_entity as f')
              .select('f.memory_id')
              .whereRef('f.memory_id', '=', 'm.id')
              .where('f.entity_id', '=', Number(fishId))),
            ...surfaces.map((surface) => eb('m.text', 'like', `%${surface}%`)),
          ]))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
    async candidateMemories(personId, fishId, surfaces, cap) {
      const hasMeTs = (await columnNames('memory_entity')).includes('ts');
      const at = (eb: any) => (hasMeTs
        ? eb.fn.coalesce(
          eb.fn('nullif', [eb.ref('me.ts'), eb.val('')]),
          eb.fn('nullif', [eb.ref('m.ts'), eb.val('')]),
          eb.fn('nullif', [eb.ref('m.validFrom'), eb.val('')]),
          eb.val(''),
        )
        : eb.fn.coalesce(
          eb.fn('nullif', [eb.ref('m.ts'), eb.val('')]),
          eb.fn('nullif', [eb.ref('m.validFrom'), eb.val('')]),
          eb.val(''),
        ));
      const rows = await client()
        .selectFrom('memory_entity as me')
        .innerJoin('memories as m', 'm.id', 'me.memory_id')
        .select(['m.id as id', 'm.text as text'])
        .select((eb) => at(eb).as('at'))
        .distinct()
        .where('me.entity_id', '=', Number(personId))
        .where((eb) => activeWhere(eb, 'm.status'))
        .where((eb) => eb.or([
          eb.exists(eb.selectFrom('memory_entity as f')
            .select('f.memory_id')
            .whereRef('f.memory_id', '=', 'm.id')
            .where('f.entity_id', '=', Number(fishId))),
          ...surfaces.map((surface) => eb('m.text', 'like', `%${surface}%`)),
        ]))
        .orderBy('at' as never, 'desc')
        .orderBy('m.id', 'desc')
        .limit(Number(cap))
        .execute();
      return rows as unknown as Row[];
    },
    async upsertAffect({ srcEntityId, dstEntityId, valence, intensity, confidence, basis, evidence, algoVersion, updatedAt }) {
      await client()
        .insertInto('person_affect')
        .values({
          src_entity_id: Number(srcEntityId), dst_entity_id: Number(dstEntityId),
          valence: Number(valence), intensity: Number(intensity), confidence: String(confidence),
          basis: String(basis), evidence: JSON.stringify(evidence), algo_version: String(algoVersion),
          updated_at: String(updatedAt),
        })
        .onConflict((oc) => oc.columns(['src_entity_id', 'dst_entity_id', 'algo_version']).doUpdateSet((eb) => ({
          valence: eb.ref('excluded.valence'),
          intensity: eb.ref('excluded.intensity'),
          confidence: eb.ref('excluded.confidence'),
          basis: eb.ref('excluded.basis'),
          evidence: eb.ref('excluded.evidence'),
          updated_at: eb.ref('excluded.updated_at'),
        })))
        .execute();
    },
    async readAffect(personId, fishId, algoVersion) {
      try {
        const row = await client()
          .selectFrom('person_affect as a')
          .leftJoin('entities as e', 'e.id', 'a.src_entity_id')
          .selectAll('a')
          .select('e.display as src_display')
          .where('a.src_entity_id', '=', Number(personId))
          .where('a.dst_entity_id', '=', Number(fishId))
          .where('a.algo_version', '=', String(algoVersion))
          .executeTakeFirst();
        return row as unknown as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async staleAttitudeEdges(fishId) {
      try {
        const rows = await client()
          .selectFrom('person_relations')
          .select(['id', 'src_entity_id', 'evidence'])
          .where('kind', '=', 'attitude')
          .where('dst_entity_id', '=', Number(fishId))
          .where('scope', '=', 'global')
          .where('source', '=', 'derived')
          .where('valid_to', '=', '')
          .where('status', '=', 'active')
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async affectTableExists() {
      return tableExists('person_affect');
    },
    async affectRows(dstEntityId, algoVersion) {
      try {
        const rows = await client()
          .selectFrom('person_affect')
          .select('src_entity_id')
          .where('dst_entity_id', '=', Number(dstEntityId))
          .where('algo_version', '=', String(algoVersion))
          .execute();
        return rows as unknown as Row[];
      } catch {
        return [];
      }
    },
    async deleteAffect(srcEntityId, dstEntityId, algoVersion) {
      const res = await client()
        .deleteFrom('person_affect')
        .where('src_entity_id', '=', Number(srcEntityId))
        .where('dst_entity_id', '=', Number(dstEntityId))
        .where('algo_version', '=', String(algoVersion))
        .executeTakeFirst();
      return numOf(res?.numDeletedRows);
    },
    async affectCount(dstEntityId, algoVersion) {
      try {
        const row = await client()
          .selectFrom('person_affect')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('dst_entity_id', '=', Number(dstEntityId))
          .where('algo_version', '=', String(algoVersion))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
  };

  // ------------------------------------------------------------ discards

  const discards: DiscardRepositoryAsync = {
    async insert({ text, sourceFile, verdict, reason }) {
      await client()
        .insertInto('discards')
        .values({
          text: String(text), source_file: String(sourceFile), verdict: String(verdict),
          reason: String(reason), ts: new Date().toISOString(),
        })
        .execute();
    },
    async record({ hash, text, matchedId, verdict, reason, sourceFile }) {
      const res = await client()
        .insertInto('discards')
        .values({
          candidate_hash: String(hash), text: String(text), matched_id: matchedId,
          verdict, reason, source_file: sourceFile, created_ts: Date.now(),
        })
        .executeTakeFirst();
      return numOf(res?.insertId);
    },
    async count() {
      try {
        const row = await client()
          .selectFrom('discards')
          .select((eb) => eb.fn.countAll().as('n'))
          .executeTakeFirst();
        return countOf(row);
      } catch {
        return 0;
      }
    },
  };

  // ------------------------------------------------------------ vectors（sqlite-vec 直接走驱动）

  /**
   * vec0 是虚拟表，`embedding MATCH ? AND k = ?` 装不进 Kysely 查询构造器，
   * 这一组用驱动层 prepare 直接查；连接仍是同一条，事务边界不变。
   * 向量票接手时把这里换成正经的查询构造即可，接口不用再动。
   */
  let vecReady = false;
  let vecDim = Number(options.dim) || 0;

  function ensureVec(): SqliteHandle {
    const h = openHandle();
    if (vecReady) return h;
    try {
      h.loadExtension?.(findVecExtension());
    } catch (error) {
      if (!/already loaded/i.test(String((error as Error)?.message || error))) throw error;
    }
    try {
      const row = rawStmt(h, "SELECT value FROM meta WHERE key = 'dim'").get() as Row | undefined;
      if (row?.value) vecDim = Number(row.value) || vecDim;
    } catch { /* 老库没有 meta 表也无所谓 */ }
    vecReady = true;
    return h;
  }

  function vecRowCount(): number {
    try { return countOf(rawStmt(openHandle(), 'SELECT count(*) AS n FROM vec_map').get()); } catch { return 0; }
  }

  function vecInsert(id: string, vec: Float32Array): number {
    const h = ensureVec();
    const next = Number((rawStmt(h, 'SELECT coalesce(max(rowid), 0) + 1 AS n FROM vec_map').get() as Row | undefined)?.n ?? 1);
    const u8 = new Uint8Array(vec.buffer, vec.byteOffset, vec.byteLength);
    rawStmt(h, 'INSERT INTO vec_items(rowid, embedding) VALUES (?, ?)').run([BigInt(next), u8]);
    rawStmt(h, 'INSERT INTO vec_map(rowid, id) VALUES (?, ?)').run([next, String(id)]);
    return next;
  }

  function vecRemove(ids: string[] | null | undefined): number {
    const list = (ids || []).map(String);
    if (!list.length) return 0;
    const h = ensureVec();
    let n = 0;
    const sel = rawStmt(h, 'SELECT rowid FROM vec_map WHERE id = ?');
    for (const id of list) {
      const row = sel.get([id]) as Row | undefined;
      if (!row) continue;
      rawStmt(h, 'DELETE FROM vec_items WHERE rowid = ?').run([row.rowid]);
      rawStmt(h, 'DELETE FROM vec_map WHERE rowid = ?').run([row.rowid]);
      n += 1;
    }
    return n;
  }

  function vecViewAll(): Map<string, Float32Array> {
    const out = new Map<string, Float32Array>();
    ensureVec();
    const rows = rawStmt(
      openHandle(),
      'SELECT m.id AS id, v.embedding AS emb FROM vec_items v JOIN vec_map m ON m.rowid = v.rowid',
    ).all() as Array<{ id: unknown; emb: Uint8Array }>;
    for (const r of rows) {
      const u8 = new Uint8Array(r.emb.buffer, r.emb.byteOffset, r.emb.byteLength);
      if (vecDim > 0 && u8.byteLength === vecDim * 4) out.set(String(r.id), new Float32Array(u8.buffer, u8.byteOffset, vecDim));
    }
    return out;
  }

  function vecSearch(query: Float32Array | number[], k: number, { allow = null }: { allow?: Iterable<string> | Set<string> | null } = {}): VectorHit[] {
    const h = ensureVec();
    const q = query instanceof Float32Array ? query : Float32Array.from(query);
    const allowSet = allow === null || allow === undefined ? null : new Set([...allow].map(String));
    if (allowSet && allowSet.size === 0) return [];
    const total = countOf(rawStmt(h, 'SELECT count(*) AS c FROM vec_map').get());
    const ceiling = allowSet ? allowSet.size : (total || 1);
    const want = Math.max(1, Math.min(Math.trunc(k) || 1, ceiling));
    const pageSize = 4096;
    const u8 = new Uint8Array(q.buffer, q.byteOffset, q.byteLength);
    const base = 'SELECT v.distance AS distance, m.id AS id FROM vec_items v JOIN vec_map m ON m.rowid = v.rowid '
      + 'WHERE v.embedding MATCH ? AND k = ?';
    const first = rawStmt(h, `${base} ORDER BY v.distance`);
    const next = rawStmt(h, `${base} AND v.distance >= ? ORDER BY v.distance`);
    const out = new Map<string, number>();
    const seen = new Set<string>();
    let threshold: number | null = null;
    for (let page = 0; page < 16 && out.size < want; page += 1) {
      const ratio = allowSet ? Math.max(allowSet.size / Math.max(total, 1), 0.02) : 1;
      const pageK = threshold === null
        ? Math.min(pageSize, Math.max(want, Math.ceil(want / ratio) + want))
        : pageSize;
      const rows: Array<{ id: unknown; distance: unknown }> = threshold === null
        ? first.all([u8, BigInt(pageK)]) as Array<{ id: unknown; distance: unknown }>
        : next.all([u8, BigInt(pageK), threshold]) as Array<{ id: unknown; distance: unknown }>;
      if (rows.length === 0) break;
      let added = 0;
      let fresh = 0;
      for (const r of rows) {
        const id = String(r.id);
        if (seen.has(id)) continue;
        seen.add(id);
        fresh += 1;
        if (allowSet && !allowSet.has(id)) continue;
        out.set(id, 1 - Number(r.distance));
        added += 1;
        if (out.size >= want) break;
      }
      threshold = Number(rows[rows.length - 1].distance);
      if (fresh === 0) break;
      if (out.size >= want) break;
      if (!allowSet && added === 0) break;
    }
    return [...out.entries()].map(([id, similarity]) => ({ id, similarity }));
  }


  // ---------------------------------------------------------------- tidy

  /** 维护路径：一条预编译语句包成 TidyStmt；SQL 与 sqlite-tidy.ts 保持同形。 */
  function tidyStmt(sql: string): TidyStmt {
    const stmt = rawStmt(openHandle(), sql);
    return {
      async all(...params) {
        return stmt.all(params) as Array<Record<string, SQLInputValue>>;
      },
      async get(...params) {
        return stmt.get(params) as Record<string, SQLInputValue> | undefined;
      },
      async run(...params) {
        const out = stmt.run(params);
        return { changes: Number(out.changes) || 0, lastInsertRowid: Number(out.lastInsertRowid) || 0 };
      },
    };
  }

  async function tidyHasPersonTables(): Promise<boolean> {
    return (await tableExists('person_identifiers'))
      && (await tableExists('person_names'))
      && (await tableExists('person_plays'));
  }

  async function applyTidyStatements(hasOrigin: boolean): Promise<{ stmts: TidyStmts | null; error: string }> {
    const hasPerson = await tidyHasPersonTables();
    const stmts: TidyStmts = { hasOrigin, hasPerson } as TidyStmts;
    try {
      stmts.selectMounts = tidyStmt(`SELECT memory_id, role, ts,
          COALESCE(NULLIF(status, ''), 'active') AS status,
          attrs, version, prev_memory_id${hasOrigin ? ", COALESCE(origin, '') AS origin" : ''}
        FROM memory_entity WHERE entity_id=?`);
      stmts.mountRow = tidyStmt('SELECT * FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
      stmts.insertMount = tidyStmt(hasOrigin
        ? `INSERT OR IGNORE INTO memory_entity(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id, origin)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`
        : `INSERT OR IGNORE INTO memory_entity(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)`);
      stmts.moveSurfaces = tidyStmt('UPDATE entity_surface SET entity_id=? WHERE surface=? AND entity_id=?');
      stmts.surfacesOf = tidyStmt('SELECT surface, norm FROM entity_surface WHERE entity_id=?');
      stmts.deleteMount = tidyStmt('DELETE FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
      stmts.mountOf = tidyStmt('SELECT 1 AS ok FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
      stmts.entityOf = tidyStmt('SELECT id, display, status FROM entities WHERE id=?');
      stmts.setStatus = tidyStmt('UPDATE entities SET status=?, last_seen=? WHERE id=?');
      stmts.recalc = tidyStmt('UPDATE entities SET mem_count=(SELECT count(*) FROM memory_entity WHERE entity_id=?) WHERE id=?');
      stmts.recordMerge = tidyStmt(`INSERT INTO entity_merge(src_entity, dst_entity, reason, evidence, run_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?)`);
      stmts.restoreSurface = tidyStmt('UPDATE entity_surface SET entity_id=? WHERE surface=? AND entity_id=?');
      stmts.dropMount = tidyStmt('DELETE FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
      stmts.earlierMount = tidyStmt(`SELECT 1 AS ok FROM entity_merge e, json_each(e.evidence, '$.mounts') j
        WHERE e.id < ? AND e.undone_at = '' AND e.dst_entity = ?
          AND j.value ->> '$.memory_id' = ? AND j.value ->> '$.role' = ? LIMIT 1`);
    } catch (error) {
      return { stmts: null, error: `memory_entity 读不了（${String((error as { message?: unknown })?.message || error)}）` };
    }
    try {
      if (hasPerson) {
        stmts.personNamesOf = tidyStmt('SELECT * FROM person_names WHERE entity_id=?');
        stmts.personPlaysOf = tidyStmt('SELECT * FROM person_plays WHERE entity_id=?');
        stmts.personIdentifiersOf = tidyStmt('SELECT * FROM person_identifiers WHERE entity_id=?');
        stmts.movePersonNames = tidyStmt('UPDATE person_names SET entity_id=? WHERE entity_id=?');
        stmts.movePersonIdentifier = tidyStmt('UPDATE person_identifiers SET entity_id=? WHERE id=?');
        stmts.mergePersonIdentifier = tidyStmt('UPDATE person_identifiers SET source=?, confidence=? WHERE id=?');
        stmts.dropPersonIdentifier = tidyStmt('DELETE FROM person_identifiers WHERE id=?');
        stmts.movePersonPlay = tidyStmt('UPDATE person_plays SET entity_id=? WHERE id=?');
        stmts.mergePersonPlay = tidyStmt('UPDATE person_plays SET source=?, confidence=? WHERE id=?');
        stmts.dropPersonPlay = tidyStmt('DELETE FROM person_plays WHERE id=?');
        stmts.personLeft = tidyStmt(`SELECT
            (SELECT count(*) FROM person_names WHERE entity_id=?)
          + (SELECT count(*) FROM person_plays WHERE entity_id=?)
          + (SELECT count(*) FROM person_identifiers WHERE entity_id=?) AS n`);
        const hasRel = await tableExists('person_relations');
        const restore: PersonRestoreStmts = {
          byId: {
            names: tidyStmt('SELECT * FROM person_names WHERE id=?'),
            plays: tidyStmt('SELECT * FROM person_plays WHERE id=?'),
            identifiers: tidyStmt('SELECT * FROM person_identifiers WHERE id=?'),
          },
          setEntity: {
            names: tidyStmt('UPDATE person_names SET entity_id=? WHERE id=? AND entity_id=?'),
            plays: tidyStmt('UPDATE person_plays SET entity_id=? WHERE id=? AND entity_id=?'),
            identifiers: tidyStmt('UPDATE person_identifiers SET entity_id=? WHERE id=? AND entity_id=?'),
          },
          setMerged: {
            plays: tidyStmt('UPDATE person_plays SET source=?, confidence=? WHERE id=?'),
            identifiers: tidyStmt('UPDATE person_identifiers SET source=?, confidence=? WHERE id=?'),
          },
          insert: {
            names: tidyStmt(`INSERT INTO person_names
              (id, entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
            plays: tidyStmt(`INSERT INTO person_plays
              (id, entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES (?, ?, ?, ?, ?, ?, ?)`),
            identifiers: tidyStmt(`INSERT INTO person_identifiers
              (id, entity_id, namespace, scope, key, source, confidence, valid_from, valid_to)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
          },
          relation: hasRel ? {
            byId: tidyStmt('SELECT * FROM person_relations WHERE id=?'),
            setSrc: tidyStmt('UPDATE person_relations SET src_entity_id=? WHERE id=? AND src_entity_id=?'),
            setDst: tidyStmt('UPDATE person_relations SET dst_entity_id=? WHERE id=? AND dst_entity_id=?'),
            insert: tidyStmt(`INSERT INTO person_relations
              (id, src_entity_id, dst_entity_id, dst_label, kind, direction, scope, source, confidence, evidence,
               valid_from, valid_to, status, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
          } : null,
        };
        stmts.restorePerson = restore;
        if (hasRel) {
          stmts.personRelationsOf = tidyStmt('SELECT * FROM person_relations WHERE src_entity_id=? OR dst_entity_id=?');
          stmts.updateRelEnds = tidyStmt('UPDATE person_relations SET src_entity_id=?, dst_entity_id=? WHERE id=?');
          stmts.findLiveRel = tidyStmt(`SELECT * FROM person_relations
            WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=coalesce(?,-1)
              AND coalesce(dst_label,'')=coalesce(?,'') AND kind=? AND scope=?
              AND valid_to='' AND status IN ('active','pending')`);
          stmts.mergeRel = tidyStmt('UPDATE person_relations SET evidence=?, confidence=?, valid_from=?, source=?, updated_at=? WHERE id=?');
          stmts.dropRel = tidyStmt('DELETE FROM person_relations WHERE id=?');
          stmts.relLeft = tidyStmt('SELECT count(*) AS n FROM person_relations WHERE src_entity_id=? OR dst_entity_id=?');
        }
      }
    } catch (error) {
      return { stmts: null, error: `账本表不全（${String((error as { message?: unknown })?.message || error)}）` };
    }
    return { stmts, error: '' };
  }

  const tidy: TidyRepositoryAsync = {
    async hasPersonTables() {
      return tidyHasPersonTables();
    },
    async bumpSurfaceEpoch() {
      try {
        const row = rawStmt(openHandle(), "SELECT value FROM meta WHERE key='entity_surface_epoch'").get([]) as Row | undefined;
        const epoch = Number(row?.value || 0) + 1;
        rawStmt(openHandle(), "INSERT INTO meta(key,value) VALUES ('entity_surface_epoch',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value")
          .run([String(epoch)]);
      } catch { /* 老库没有 meta 表：跳过 */ }
    },
    async surfaceRowsFull() {
      try {
        return rawStmt(openHandle(), 'SELECT surface, norm, entity_id, count, flag FROM entity_surface').all([]) as Row[];
      } catch {
        return [];
      }
    },
    async personDomainRows() {
      const all = (sql: string): Row[] => {
        try { return rawStmt(openHandle(), sql).all([]) as Row[]; } catch { return []; }
      };
      return {
        names: all('SELECT entity_id, scope FROM person_names WHERE entity_id IS NOT NULL'),
        plays: all('SELECT entity_id, camp_id FROM person_plays'),
        identifiers: all('SELECT entity_id, namespace, scope, key FROM person_identifiers'),
      };
    },
    async personDomainOfEntity(id) {
      try {
        const scopes = new Set<string>();
        const camps = new Set<string>();
        const keys = new Set<string>();
        for (const r of rawStmt(openHandle(), 'SELECT scope FROM person_names WHERE entity_id=?').all([Number(id)]) as Row[]) {
          const scope = String(r.scope ?? '');
          if (scope && scope !== 'global') scopes.add(scope);
        }
        for (const r of rawStmt(openHandle(), 'SELECT camp_id FROM person_plays WHERE entity_id=?').all([Number(id)]) as Row[]) {
          const camp = String(r.camp_id ?? '');
          if (camp) camps.add(camp);
        }
        for (const r of rawStmt(openHandle(), 'SELECT namespace, scope, key FROM person_identifiers WHERE entity_id=?').all([Number(id)]) as Row[]) {
          keys.add(`${String(r.namespace)}|${String(r.scope)}|${String(r.key)}`);
        }
        return { scopes: [...scopes], camps: [...camps], keys: [...keys] };
      } catch {
        return null;
      }
    },
    async activeEntityRows() {
      return rawStmt(openHandle(), "SELECT id, norm, display, etype, mem_count FROM entities WHERE status='active' ORDER BY id").all([]) as Row[];
    },
    applyStatements(hasOrigin) {
      return applyTidyStatements(hasOrigin);
    },
    async mergePairsAll() {
      try {
        return (rawStmt(openHandle(), 'SELECT src_entity, dst_entity FROM entity_merge').all([]) as Row[])
          .map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    async entityMergeRows() {
      try {
        return (rawStmt(openHandle(), 'SELECT src_entity, dst_entity FROM entity_merge').all([]) as Row[])
          .map((r) => ({ src_entity: Number(r.src_entity), dst_entity: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    async recalcMemCount(id) {
      try {
        rawStmt(openHandle(), 'UPDATE entities SET mem_count=(SELECT count(*) FROM memory_entity WHERE entity_id=?) WHERE id=?')
          .run([Number(id), Number(id)]);
      } catch { /* 表不在就算了 */ }
    },
    async mergeRowById(id = null) {
      try {
        return (id !== null && id !== undefined
          ? rawStmt(openHandle(), "SELECT * FROM entity_merge WHERE id=? AND undone_at=''").get([Number(id)])
          : rawStmt(openHandle(), "SELECT * FROM entity_merge WHERE undone_at='' ORDER BY id DESC LIMIT 1").get([])) as Row | undefined;
      } catch {
        return undefined;
      }
    },
    async newerMerge(id, src, dst) {
      try {
        const row = rawStmt(openHandle(), `SELECT id FROM entity_merge
            WHERE undone_at='' AND id>? AND (src_entity IN (?,?) OR dst_entity IN (?,?))
            ORDER BY id DESC LIMIT 1`).get([Number(id), Number(src), Number(dst), Number(src), Number(dst)]) as Row | undefined;
        return row ? { id: Number(row.id) } : undefined;
      } catch {
        return undefined;
      }
    },
    async mergeRowsByRun(runId) {
      try {
        return (rawStmt(openHandle(), "SELECT id FROM entity_merge WHERE run_id=? AND undone_at='' ORDER BY id DESC")
          .all([String(runId)]) as Row[]).map((r) => ({ id: Number(r.id) }));
      } catch {
        return [];
      }
    },
    async setEntityStatus(id, status, lastSeen) {
      rawStmt(openHandle(), 'UPDATE entities SET status=?, last_seen=? WHERE id=?').run([String(status), String(lastSeen), Number(id)]);
    },
    async markMergeUndone(id, at) {
      try {
        return Number(rawStmt(openHandle(), "UPDATE entity_merge SET undone_at=? WHERE id=? AND undone_at=''")
          .run([String(at), Number(id)]).changes) || 0;
      } catch {
        return 0;
      }
    },
  };

  const vectors: VectorRepositoryAsync = {
    get dim() {
      try { ensureVec(); } catch { /* 扩展没装就按配置值报 */ }
      return vecDim;
    },
    get rows() {
      return vecRowCount();
    },
    async insert(id, vec) {
      return vecInsert(id, vec);
    },
    async replace(id, vec) {
      vecRemove([id]);
      return vecInsert(id, vec);
    },
    async remove(ids) {
      return vecRemove(ids);
    },
    async search(query, k, opts) {
      return vecSearch(query, k, opts);
    },
    async viewAll() {
      return vecViewAll();
    },
    async gaps() {
      const h = openHandle();
      if (!(await tableExists('vec_map'))) return { orphans: 0, missing: 0 };
      return {
        orphans: countOf(rawStmt(h, 'SELECT count(*) AS c FROM vec_map v LEFT JOIN memories m ON m.id = v.id WHERE m.id IS NULL').get()),
        missing: countOf(rawStmt(h, 'SELECT count(*) AS c FROM memories m LEFT JOIN vec_map v ON v.id = m.id WHERE v.id IS NULL').get()),
      };
    },
    async memoryRowsWithVectors(columns) {
      if (!(await tableExists('vec_map'))) return [];
      ensureVec();
      return rawStmt(
        openHandle(),
        `SELECT ${columns.map((c) => `m.${c}`).join(', ')}, i.embedding
           FROM memories m JOIN vec_map v ON v.id = m.id JOIN vec_items i ON i.rowid = v.rowid
          ORDER BY m.rowSeq ASC`,
      ).all() as Row[];
    },
    async memoryRowsWithoutVectors(columns) {
      if (!(await tableExists('vec_map'))) return [];
      ensureVec();
      return rawStmt(
        openHandle(),
        `SELECT ${columns.map((c) => `m.${c}`).join(', ')}
           FROM memories m LEFT JOIN vec_map v ON v.id = m.id
          WHERE v.id IS NULL ORDER BY m.rowSeq ASC`,
      ).all() as Row[];
    },
    async orphanVectors() {
      if (!(await tableExists('vec_map'))) return [];
      ensureVec();
      return rawStmt(
        openHandle(),
        `SELECT v.id, i.embedding, v.rowid AS vecRowid
           FROM vec_map v JOIN vec_items i ON i.rowid = v.rowid
           LEFT JOIN memories m ON m.id = v.id
          WHERE m.id IS NULL ORDER BY v.rowid ASC`,
      ).all() as Row[];
    },
    checkpoint,
    backupTo,
    async close() { /* 连接归后端所有 */ },
  };

  // ------------------------------------------------------------ backend

  const backend: BackendAsync<SqliteDb> = {
    kind: 'sqlite',
    location: dbPath,
    dbPath,
    connect,
    close,
    tableExists,
    tableSql,
    columnNames,
    exec,
    transaction,
    readTransaction,
    checkpoint,
    integrityCheck,
    backupTo,
    meta,
    memories,
    links,
    entities,
    people,
    queues,
    tidy,
    discards,
    vectors,
    vectorSearch(query, k, opts) {
      return vectors.search(query, k, opts);
    },
  };

  return backend;
}
