/**
 * Kysely + pg 的纯异步后端（2026-12-03，t-mx7cwj5x-7zwy，重构第 6 步第 3 批）。
 *
 * 与 `kysely-sqlite.ts` 一一对齐：BackendAsync 的 11 个原语 + meta / memories / links /
 * entities / people / queues / discards / vectors / tidy 的全部方法；tidy 的语句面与
 * sqlite 版同形（异步 TidyStmt），由本文件的 SQL 模板实现。
 *
 * 与旧 pg 方案的关系：`pg-backend.ts` / `pg-bridge.ts` / `pg-worker.ts` 是
 * DatabaseBackend（同步契约）的 worker 门面；本文件不引用、也不改它们，是同一台 pg 上
 * 另一条纯异步实现路径。`pg-mirror.ts` 的 A 路线（sqlite → pg 镜像）同样不动，
 * 这里只复用它的连接默认值 `DEFAULT_PG_MIRROR` 与密码文件读取。
 *
 * 方言差异清单（全部收在本文件；能用 Kysely 查询构造就不写裸 SQL，
 * 必须写裸 SQL 的只有：连接/元数据/事务原语 + 向量检索 + 少量 SQLite 函数改写）：
 *
 *   1. 驱动：PostgresDialect + pg.Pool。连接参数默认取 `pg-mirror.ts` 的
 *      DEFAULT_PG_MIRROR（127.0.0.1:5433 / dsh / schema=memory），密码只从
 *      passwordFile 的 POSTGRES_PASSWORD 键读，值不进日志、不进错误文案。
 *   2. int8：pg 的 bigint 默认读成字符串；与 pg-worker.ts 同口径，装模块时把
 *      OID 20 (int8) 解析成 number，count / bigint 主键 / 毫秒时间戳才和 sqlite 侧同形。
 *      28 张表 2026-12-03 实测：没有 numeric / boolean 列；时间一律 text(ISO) 或
 *      bigint(ms)，沿用 sqlite 口径，不做 Date 转换（唯一 timestamptz 是
 *      mirror_state.updated_at，不在 BackendAsync 范围）。以后加列类型要在这里补解析。
 *   3. 主键：pg 侧 28 表都是裸 bigint 主键，没有 sequence / identity（迁移脚本建的），
 *      所以需要自增 id 的 INSERT 一律先 `COALESCE(MAX(id),0)+1`（nextId 小节）。
 *      pg 也没有 SQLite 的 insertId 回填，需要新 id 的插入用 RETURNING "id"。
 *      MAX+1 不是并发安全的：多写者靠外层写事务串行；与旧 pg-backend 口径一致，
 *      等迁移层补 identity 后再拆。
 *   4. schema：Kysely 查询里的表名是短名，pg 侧落在 settings.schema（默认 memory）；
 *      连接用 `-c search_path=<schema>,public` 定位，末尾的 public 供 pgvector
 *      的 vector 类型与 <=> 运算符解析。用外部注入池时由调用方自己保证 search_path。
 *      标识符大小写：表名小写，列名有 camelCase（rowSeq / validFrom / updatedAt …）。
 *      Kysely 的 PostgresAdapter 给标识符加双引号，和迁移脚本建表时的引号一致；
 *      动态列名一律走 sql.id()/sql.ref()，不拼未加引号的字符串（pg 会折成小写）。
 *   5. ON CONFLICT：语法与 sqlite 相同；无目标 DO NOTHING 也支持。冲突目标必须落在
 *      pg 侧已有唯一约束上（entities.norm、pending_ops(kind,dedupe_key)、
 *      curate_queue(channel,kind,dedupe_key)、memory_link(src,dst,rel)、vec_map.id、
 *      person_affect(src,dst,algo_version)、entity_surface(norm,surface)），
 *      这些 2026-12-03 用 pg_constraint 核过。
 *   6. 向量：vec_items.embedding 是 pgvector 的 vector 列。写入按 `$n::vector` 文本，
 *      检索用 `<=>`（cosine 距离，similarity = 1 - distance）。sqlite-vec 的
 *      `MATCH ... k = ?` + 手工翻页在 pg 不需要：allow 集合直接进 WHERE，
 *      ORDER BY 距离 + LIMIT 一次出结果（见 VECTOR SQL 小节）。
 *   7. 元数据 / DDL：pg 没有 sqlite_master，tableExists / columnNames 走
 *      information_schema；exec() 事务外走 pool.query 的简单协议（多语句 DDL 只有简单协议收），
 *      事务内逐条落到 trx 连接（SAVEPOINT/RELEASE 只在事务块里有效）。
 *      backupTo 没有等价物：导一份 sqlite 快照（src/store/pg-snapshot.ts，批次 3b）。
 *   8. LIMIT/OFFSET：Kysely 的 .limit() 在 pg 编成 `limit $n`，语义与 sqlite 一致；
 *      各方法里已经做过 Number / 下限处理，这里不再另包。
 *   9. SQLite 专有函数：group_concat→string_agg、max(a,b)→GREATEST、
 *      json_extract/json_valid→jsonb 运算符 + pg_input_is_valid（pg17 有）。
 *      这些都是方言分支，集中写在 `tbl/jsonText/jsonNumber/jsonValid/groupConcatDistinct/
 *      greatestZero` 这组 helper 里，仓储方法只调用它们。
 *  10. 事务：pg 没有 BEGIN IMMEDIATE，写事务/只读事务都走 Kysely transaction
 *      （READ COMMITTED）；事务期间仓储方法按异步调用链落到同一个 trx 连接（AsyncLocalStorage），
 *      并发批互不干扰；事务里再开 transaction 走 SAVEPOINT，不另借连接。
 *
 * 已知限制：
 *   - vectors.dim / vectors.rows 是同步 getter，只能给缓存值：connect() 时从 meta 读 dim、
 *     从 vec_map 数 rows，之后每次写向量顺手更新；未 connect 前给 options.dim / 0。
 *   - tidy.* 与 sqlite 版同形（异步 TidyStmt），ensurePendingKinds 按 pg 口径只确认表在
 *     （pg 侧 pending_ops 没有 sqlite 的 CHECK(kind IN ...)，新 kind 直接可写）。
 */
import { AsyncLocalStorage } from 'node:async_hooks';
import pg from 'pg';
import { Kysely, PostgresDialect, sql } from 'kysely';
import type { Generated, Transaction } from 'kysely';
import type {
  AsyncLedgerOps, AsyncTransaction, BackendAsync, DiscardRepositoryAsync, EntityRepositoryAsync,
  LinkRepositoryAsync, MemoryRepositoryAsync, MetaRepositoryAsync, PersonRepositoryAsync, QueueRepositoryAsync,
  TidyRepositoryAsync, VectorRepositoryAsync,
} from './backend-async.js';
import type { Row, VectorHit } from './types.js';
import type { StoreDb } from './sql/types.js';
import type { PersonRestoreStmts, TidyStmt, TidyStmts } from '../entity-tidy.js';
import type { SqlValue } from './backend.js';
import type { LedgerCounts, LedgerId, LedgerRow } from '../ledger.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from './pg-mirror.js';
import { writePgSnapshot } from './pg-snapshot.js';

// pg 的 int8（OID 20）默认读成字符串；与 pg-worker.ts 同口径，统一转 number。
// 这是 pg 模块的全局类型解析表：镜像链（pg-mirror）本来也靠 Number() 收敛，不受影响。
pg.types.setTypeParser(20, (value: string) => Number(value));

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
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
  id: Generated<number>;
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

/** 本实现用到的库形状：与 kysely-sqlite.ts 同一份（2026-12-03 实测 pg 侧同名同列）。 */
export interface PgDb extends StoreDb {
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
}

/** createKyselyPgBackend 的注入面。 */
export interface CreateKyselyPgOptions {
  host?: string;
  port?: number;
  database?: string;
  user?: string;
  schema?: string;
  passwordFile?: string;
  /** 测试/诊断用：直接给密码，优先于 passwordFile。值不进日志。 */
  password?: string | null;
  /** 连接池上限；默认 4（与 PgSink 同口径）。 */
  max?: number;
  connectionTimeoutMs?: number;
  queryTimeoutMs?: number;
  /** 向量维度占位；connect() 后以 meta.dim 为准。 */
  dim?: number;
  /** 往 pg 镜像链同一个池里挤时用；默认自建并接管生命周期。 */
  pool?: pg.Pool | null;
}

/** 一个客户端：Kysely 实例或事务句柄，查询构造器两者同形。 */
type Client = Kysely<PgDb> | Transaction<PgDb>;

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

/** pg 读回的 bytea 是 Buffer；契约里二进制是 Uint8Array，读路径统一收口。 */
function normalizeValue(value: unknown): unknown {
  if (Buffer.isBuffer(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  return value;
}

function normalizeRow(row: Row): Row {
  const out: Row = {};
  for (const [k, v] of Object.entries(row)) out[k] = normalizeValue(v);
  return out;
}

/** number[]/Float32Array → pgvector 文本；不给驱动猜类型（写入时显式 `::vector`）。 */
function vectorText(vec: Float32Array | number[]): string {
  const arr = vec instanceof Float32Array ? vec : Float32Array.from(vec);
  return `[${Array.from(arr).join(',')}]`;
}

function parseVector(text: unknown): Float32Array {
  const raw = String(text ?? '').trim();
  const body = raw.startsWith('[') ? raw.slice(1, -1) : raw;
  const parts = body ? body.split(',') : [];
  return Float32Array.from(parts.map((n) => Number(n)));
}

/** 一个异步后端实例：Kysely 负责编译/执行，连接池由 pg.Pool 持有。 */
export function createKyselyPgBackend(options: CreateKyselyPgOptions = {}): BackendAsync<PgDb> {
  const settings = {
    host: options.host ?? DEFAULT_PG_MIRROR.host,
    port: Number(options.port ?? DEFAULT_PG_MIRROR.port),
    database: options.database ?? DEFAULT_PG_MIRROR.database,
    user: options.user ?? DEFAULT_PG_MIRROR.user,
    schema: options.schema ?? DEFAULT_PG_MIRROR.schema,
    passwordFile: options.passwordFile ?? DEFAULT_PG_MIRROR.passwordFile,
  };
  if (!IDENT_RE.test(settings.schema)) throw new Error(`非法 schema：${settings.schema}`);
  const location = `pg://${settings.host}:${settings.port}/${settings.database}#${settings.schema}`;

  const ownsPool = !options.pool;
  let pool: pg.Pool | null = options.pool ?? null;
  let db: Kysely<PgDb> | null = null;
  /**
   * 事务期间让仓储方法落到同一个事务连接上，事务外的调用仍走主实例。
   * 必须按异步调用链隔离：实体队列并发 4~8 批，各自开 transaction，
   * 共用一个模块级变量会互相顶掉（A 的 SAVEPOINT 落到 B 的连接上，
   * 2026-12-03 报 savepoint "entity_row" does not exist / current transaction is aborted）。
   */
  const txStore = new AsyncLocalStorage<Transaction<PgDb>>();
  /** 嵌套事务的 savepoint 名要唯一，避免与外层/并发批的 savepoint 撞名。 */
  let nestedTxSeq = 0;
  let vecDim = Number(options.dim) || 0;
  let vecRows = 0;

  function password(): string {
    if (options.password) return options.password;
    const value = readPasswordFile(settings.passwordFile);
    if (!value) throw new Error(`pg 密码文件读不到 POSTGRES_PASSWORD：${settings.passwordFile}`);
    return value;
  }

  function getPool(): pg.Pool {
    if (!pool) {
      pool = new pg.Pool({
        host: settings.host,
        port: settings.port,
        database: settings.database,
        user: settings.user,
        password: password(),
        max: Math.max(1, Number(options.max) || 4),
        connectionTimeoutMillis: Math.max(100, Number(options.connectionTimeoutMs) || 5000),
        query_timeout: Math.max(1000, Number(options.queryTimeoutMs) || 60000),
        idleTimeoutMillis: 30000,
        // 表名在 Kysely 里都是不带 schema 的短名（memories / memory_link …），
        // pg 侧实际落在 settings.schema 下；用连接级 search_path 定位，
        // 末尾保留 public，pgvector 的 vector 类型与 <=> 运算符在 public 里。
        options: `-c search_path=${settings.schema},public`,
      });
    }
    return pool;
  }

  function getDb(): Kysely<PgDb> {
    if (!db) db = new Kysely<PgDb>({ dialect: new PostgresDialect({ pool: getPool() }) });
    return db;
  }

  function client(): Client {
    return txStore.getStore() ?? getDb();
  }

  function tableRef(name: string) {
    return sql`${sql.id(settings.schema)}.${sql.id(name)}`;
  }

  /* ───────────────────── 方言 helper（本文件唯一的 pg 专有 SQL 落点） ───────────────────── */

  /**
   * SQLite `json_extract(x, '$.k')` → pg `(x::jsonb ->> 'k')`。
   * attrs 在库里是 TEXT（默认 '{}'）；空串/坏 JSON 给 NULL，和 SQLite json_extract 一致，
   * 不让整条统计查询因为一行坏数据炸掉。
   */
  function jsonText(ref: string, key: string) {
    return sql`(case when pg_input_is_valid(${sql.ref(ref)}, 'jsonb') then ${sql.ref(ref)}::jsonb ->> ${sql.val(key)} end)`;
  }

  /** `cast(json_extract(x, '$.k') as real)` → pg 的 double precision 形态。 */
  function jsonNumber(ref: string, key: string) {
    return sql`(case when pg_input_is_valid(${sql.ref(ref)}, 'jsonb') then (${sql.ref(ref)}::jsonb ->> ${sql.val(key)})::double precision end)`;
  }

  /** SQLite `json_valid(x)` 的谓词形态。 */
  function jsonValid(ref: string) {
    return sql`pg_input_is_valid(${sql.ref(ref)}, 'jsonb') = true`;
  }

  /** SQLite `group_concat(DISTINCT x)` → pg `string_agg(DISTINCT x::text, ',')`。 */
  function groupConcatDistinct(ref: string) {
    return sql`string_agg(distinct ${sql.ref(ref)}::text, ',')`;
  }

  /** SQLite 两参 `max(0, coalesce(x,0)+d)` → pg `GREATEST`。 */
  function greatestZero(ref: string, delta: number) {
    return sql`GREATEST(0, COALESCE(${sql.ref(ref)}, 0) + ${sql.val(delta)})`;
  }

  /**
   * 自增主键：pg 侧 28 表没有 sequence，插入前自己算（与 pg-runtime.ts 的 nextId 同口径）。
   * 走 client()，事务内能看见同事务刚插的行。
   *
   * 并发写事务（实体队列 4~8 批）各自 SELECT MAX+1 会算出同一个 id：第二笔 INSERT
   * 撞主键、ON CONFLICT DO NOTHING 把整行吞掉，调用方 findByNorm 拿不到行就炸
   * （2026-12-03 20 条并写实测 6 条 “Cannot read properties of undefined (reading 'id')”）。
   * 事务内先用事务级 advisory lock 把同一张表的「MAX+1 + INSERT」串起来，
   * 锁随 COMMIT/ROLLBACK 自动释放；事务外保持原口径（单条语句之间本来也没有原子性保证）。
   */
  async function nextId(table: string): Promise<number> {
    const tx = txStore.getStore();
    if (tx) {
      await sql`select pg_advisory_xact_lock(hashtextextended(${`dsh-memory:nextId:${table}`}, 0))`.execute(tx);
    }
    const out = await sql<{ n: unknown }>`select coalesce(max("id"), 0) + 1 as n from ${tableRef(table)}`.execute(client());
    return Number(out.rows[0]?.n ?? 1) || 1;
  }

  /* ────────────────────────────── 原语 ────────────────────────────── */

  async function connect(): Promise<Kysely<PgDb>> {
    const instance = getDb();
    // 真正建连放在第一次查询：连接坏了在这一步暴露，而不是拖到业务读。
    await sql`select 1`.execute(instance);
    // 同步 getter 只能给缓存：这里把 dim / 向量行数读一次。
    try {
      const out = await sql<{ value: unknown }>`select "value" from ${tableRef('meta')} where "key" = 'dim'`.execute(instance);
      const value = out.rows[0]?.value;
      if (value !== undefined && value !== null && value !== '') vecDim = Number(value) || vecDim;
    } catch { /* 老库没有 meta 表也无所谓 */ }
    try {
      vecRows = await countVecRows();
    } catch { /* vec_map 不在就按 0 */ }
    return instance;
  }

  async function close(): Promise<void> {
    if (db) {
      // Kysely 的 PostgresDriver.destroy() 会 end 池（含外部注入的池）。
      try { await db.destroy(); } catch { /* 已经关了 */ }
      db = null;
    }
    if (pool && ownsPool) {
      // db 从没建过（只调过 exec/checkpoint）时池还开着；二次 end 会抛，吞掉即可。
      try { await pool.end(); } catch { /* 已经 end 过 */ }
      pool = null;
    }
  }

  async function tableExists(name: string): Promise<boolean> {
    try {
      const out = await sql<{ ok: number }>`select 1 as ok from information_schema.tables
        where table_schema = ${sql.val(settings.schema)} and table_name = ${sql.val(String(name))} limit 1`.execute(client());
      return out.rows.length > 0;
    } catch {
      return false;
    }
  }

  /**
   * pg 没有 sqlite_master 里的建表原文；契约允许返回 undefined。
   * 只有 queues.ensurePendingKinds 用它判「要不要重建表」，pg 侧 CHECK 由迁移时建好。
   */
  async function tableSql(_name: string): Promise<string | undefined> {
    return undefined;
  }

  async function columnNames(table: string): Promise<string[]> {
    try {
      const out = await sql<{ column_name: string }>`select column_name from information_schema.columns
        where table_schema = ${sql.val(settings.schema)} and table_name = ${sql.val(String(table))}
        order by ordinal_position`.execute(client());
      return out.rows.map((row) => String(row.column_name));
    } catch {
      return [];
    }
  }

  async function exec(text: string): Promise<void> {
    const raw = String(text);
    const tx = txStore.getStore();
    // 事务外：DDL 常带多条语句；Kysely 的扩展协议一次只认一条，多语句要走 pool.query 的简单协议。
    if (!tx) {
      await getPool().query(raw);
      return;
    }
    // 事务内：exec 也是 BackendAsync 的原语，withAsyncSavepoint 靠它发 SAVEPOINT/RELEASE/
    // ROLLBACK TO。这些语句只在事务块里有效，必须落在本异步调用链的 trx 连接上；走 pool.query
    // 会借用另一条连接，pg 报 “SAVEPOINT can only be used in transaction blocks”
    // （2026-12-03 实体队列 13 行全失败）。逐条执行，多语句也收。
    for (const part of raw.split(';').map((s) => s.trim()).filter(Boolean)) {
      await sql.raw(part).execute(tx);
    }
  }

  /**
   * 事务里再开一层：同一连接上用 SAVEPOINT，内层失败只回滚到保存点，外层连接不留在 aborted。
   * 名字带自增序号，嵌套/并发批都不会撞名。
   */
  async function nestedTransaction<T>(trx: Transaction<PgDb>, fn: (trx: AsyncTransaction<PgDb>) => Promise<T>): Promise<T> {
    const sp = `nested_tx_${++nestedTxSeq}`;
    await sql.raw(`SAVEPOINT ${sp}`).execute(trx);
    try {
      const out = await fn(trx as unknown as AsyncTransaction<PgDb>);
      await sql.raw(`RELEASE SAVEPOINT ${sp}`).execute(trx);
      return out;
    } catch (error) {
      // ROLLBACK TO 之后连接恢复可用；RELEASE 把保存点自己收掉，不留给外层。
      try { await sql.raw(`ROLLBACK TO SAVEPOINT ${sp}`).execute(trx); } catch { /* 保存点自己没了由外层兜底 */ }
      try { await sql.raw(`RELEASE SAVEPOINT ${sp}`).execute(trx); } catch { /* 同上 */ }
      throw error;
    }
  }

  /**
   * 写事务：Kysely 的 transaction()（pg 的 READ COMMITTED）。
   * pg 没有 BEGIN IMMEDIATE；写冲突由行锁 + 唯一约束兜底，重试留给上层。
   * 已在事务里（同一异步调用链）就改开 SAVEPOINT，不再从池里借第二条连接。
   */
  async function transaction<T>(fn: (trx: AsyncTransaction<PgDb>) => Promise<T>): Promise<T> {
    const outer = txStore.getStore();
    if (outer) return nestedTransaction(outer, fn);
    const instance = getDb();
    return instance.transaction().execute((trx) => txStore.run(trx, () => fn(trx)));
  }

  /** 只读事务：pg 侧与写事务同一条路（READ COMMITTED），语义差异见文件头。 */
  async function readTransaction<T>(fn: (db: Kysely<PgDb>) => Promise<T>): Promise<T> {
    return transaction(fn as (trx: AsyncTransaction<PgDb>) => Promise<T>);
  }

  async function checkpoint(): Promise<void> {
    try { await getPool().query('CHECKPOINT'); } catch { /* 非超级用户 / 事务里会失败，忽略 */ }
  }

  async function integrityCheck(): Promise<string> {
    try {
      const out = await sql`select 1 as ok`.execute(client());
      return out.rows.length ? 'ok' : 'unknown';
    } catch (error) {
      return `check failed: ${(error as Error)?.message || String(error)}`;
    }
  }

  async function backupTo(dstPath: string): Promise<void> {
    // pg 没有 sqlite 在线备份 API：导一份 sqlite 快照（含正文 + vec0 向量），
    // 产物与切 pg 前的 -memory.db 同口径，能直接拿 sqlite 打开恢复。
    // 2026-12-10 批次 3b：原来写 {backend:'pg'} JSON 占位，产物不可恢复。
    await writePgSnapshot(dstPath);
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
      // pg 的绑定参数不接受 undefined；缺列一律落 NULL。
      for (const column of columns) values[column] = (row[column] ?? null) as SqlValue;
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
          // pg 侧 entities.id 是裸 bigint（无 sequence），自增靠 MAX+1。
          id: await nextId('entities'),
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
          .set({ count: greatestZero('count', d) as never })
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
        // pg 的 DO UPDATE 里同时能看到目标表和 excluded；引用旧行必须带表名，
        // 否则 `version = version + 1` 会报 column reference "version" is ambiguous。
        .onConflict((oc) => oc.column('entity_key').doUpdateSet((eb) => ({
          version: eb('observe_task.version', '+', 1),
          status: 'pending',
          lease_owner: '',
          lease_until: 0,
          updated_ts: eb.ref('excluded.updated_ts'),
          entity_id: eb.case()
            .when(eb.ref('excluded.entity_id'), '<>', '')
            .then(eb.ref('excluded.entity_id'))
            .else(eb.ref('observe_task.entity_id'))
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
          id: await nextId('pending_ops'),
          kind: 'merge_op', dedupe_key: String(dedupeKey), payload_json: String(payload),
          attempts: 0, next_try_at: Number(nextTryAt), last_error: null, status: 'pending',
          created_ts: Number(createdTs), updated_ts: Number(updatedTs),
        })
        .onConflict((oc) => oc.columns(['kind', 'dedupe_key']).doUpdateSet((eb) => {
          // 条件里的旧行列名同样要带表名（DO UPDATE 的 WHERE/WHEN 里目标表与 excluded 都在作用域）。
          const revived = () => eb.and([
            eb('pending_ops.status', '=', 'dead'),
            eb('pending_ops.payload_json', '<>', eb.ref('excluded.payload_json')),
          ]);
          // 同上：DO UPDATE 里引用旧行要带表名，否则 attempts/status/next_try_at 都歧义。
          return {
            payload_json: eb.ref('excluded.payload_json'),
            updated_ts: eb.ref('excluded.updated_ts'),
            attempts: eb.case().when(revived()).then(0).else(eb.ref('pending_ops.attempts')).end(),
            status: eb.case().when(revived()).then('pending').else(eb.ref('pending_ops.status')).end(),
            next_try_at: eb.case().when(revived()).then(eb.ref('excluded.updated_ts')).else(eb.ref('pending_ops.next_try_at')).end(),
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
        id: await nextId('pending_ops'),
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
          id: await nextId('curate_queue'),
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
    async ensurePendingKinds() {
      // pg 侧 pending_ops 没有 sqlite 的 CHECK(kind IN ...)：表结构由迁移脚本一次性建好，
      // 新 kind 直接可写，这里只需确认表在（与 pg-queues.ts 同口径）。
      return this.hasIngestTables();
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
        // SQLite 的 `x IS ?` 合法（IS 可当等号用），pg 只认 `x IS NULL`；
        // 非空 id 必须用 `=`，否则编译出 `"entity_id" is $1` 直接语法错。
        const matchEntity = <T extends { where: (...args: any[]) => T }>(query: T): T =>
          entity === null ? query.where('entity_id', 'is', null) : query.where('entity_id', '=', entity);
        const dup = await matchEntity(
          client()
            .selectFrom('person_names')
            .select('id')
            .where('scope', '=', String(scope))
            .where('norm', '=', key)
            .limit(1),
        ).executeTakeFirst();
        if (dup) {
          await matchEntity(
            client()
              .updateTable('person_names')
              .set({ last_seen: new Date().toISOString() })
              .where('scope', '=', String(scope))
              .where('norm', '=', key),
          ).execute();
          return 'exists';
        }
        await client()
          .insertInto('person_names')
          .values({
            id: await nextId('person_names'),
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
        .select(() => groupConcatDistinct('entity_id').as('ids'))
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
        .select(() => groupConcatDistinct('norm').as('norms'))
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
      return {
        ambiguous: await one(() => client().selectFrom('memory_entity')
          .select((eb) => eb.fn.countAll().as('n'))
          .where((eb) => eb(jsonText('attrs', 'resolve'), '=', 'ambiguous')).executeTakeFirst()),
        needsConfirm: await one(() => client().selectFrom('memory_entity')
          .select((eb) => eb.fn.countAll().as('n'))
          .where((eb) => eb(jsonText('attrs', 'resolve'), '=', 'hit_name'))
          .where((eb) => eb(jsonNumber('attrs', 'resolve_confidence'), '<=', 0.5))
          .executeTakeFirst()),
        personIssue: await one(() => client().selectFrom('entity_issue')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('reason', 'in', ['person_unresolved', 'person_ambiguous']).executeTakeFirst()),
        resolved: await one(() => client().selectFrom('memory_entity as me')
          .innerJoin('entities as e', 'e.id', 'me.entity_id')
          .select((eb) => eb.fn.countAll().as('n'))
          .where('e.etype', '=', 'person')
          // jsonValid 自己带 `= true` 谓词；再包一层 eb(...,'=',true) 会编成
          // `pg_input_is_valid(...) = true = $1`（pg 语法错），直接当布尔表达式用。
          .where(jsonValid('me.attrs') as never)
          .where((eb) => eb(jsonText('me.attrs', 'resolve'), 'is not', null))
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
          id: await nextId('person_relations'),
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
        .returning('id')
        .executeTakeFirst();
      return numOf((res as { id?: unknown } | undefined)?.id);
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
          id: await nextId('person_affect'),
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
        // pg 侧 discards 没有 ts 列（2026-12-03 实测），candidate_hash / created_ts 是
        // NOT NULL；SQLite 版靠列默认值，这里显式补齐。
        .insertInto('discards')
        .values({
          id: await nextId('discards'),
          candidate_hash: '',
          text: String(text), source_file: String(sourceFile), verdict: String(verdict),
          reason: String(reason), created_ts: Date.now(),
        })
        .execute();
    },
    async record({ hash, text, matchedId, verdict, reason, sourceFile }) {
      const res = await client()
        .insertInto('discards')
        .values({
          id: await nextId('discards'),
          candidate_hash: String(hash), text: String(text), matched_id: matchedId,
          verdict, reason, source_file: sourceFile, created_ts: Date.now(),
        })
        .returning('id')
        .executeTakeFirst();
      return numOf((res as { id?: unknown } | undefined)?.id);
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

  // ------------------------------------------------------------ vectors（pgvector）

  /**
   * 向量 SQL 集中在这一段：
   *   - vec_items.embedding 是 pgvector 的 vector 列，写入按 `$n::vector` 文本；
   *   - 检索用 `<=>`（cosine 距离），similarity = 1 - distance；
   *   - sqlite-vec 的 `MATCH ... k = ?` + 距离翻页在 pg 不需要：allow 集合直接进
   *     WHERE，ORDER BY 距离 + LIMIT 一次出结果（2026-12-03 pgvector/pg17 实测）。
   */
  async function countVecRows(): Promise<number> {
    const out = await sql<{ n: unknown }>`select count(*) as n from ${tableRef('vec_map')}`.execute(client());
    vecRows = Number(out.rows[0]?.n ?? 0) || 0;
    return vecRows;
  }

  async function vecInsert(id: string, vec: Float32Array): Promise<number> {
    const out = await sql<{ next: unknown }>`select coalesce(max("rowid"), 0) + 1 as next from ${tableRef('vec_map')}`.execute(client());
    const next = Number(out.rows[0]?.next ?? 1) || 1;
    await sql`insert into ${tableRef('vec_items')} ("rowid", "embedding") values (${next}, ${vectorText(vec)}::vector)`.execute(client());
    await sql`insert into ${tableRef('vec_map')} ("rowid", "id") values (${next}, ${String(id)})`.execute(client());
    vecRows += 1;
    return next;
  }

  async function vecRemove(ids: string[] | null | undefined): Promise<number> {
    const list = (ids || []).map(String);
    if (!list.length) return 0;
    const out = await sql<{ rowid: unknown }>`select "rowid" from ${tableRef('vec_map')}
      where "id" = any(${sql.val(list)}::text[])`.execute(client());
    let n = 0;
    for (const row of out.rows) {
      const rowid = Number(row.rowid);
      await sql`delete from ${tableRef('vec_items')} where "rowid" = ${sql.val(rowid)}`.execute(client());
      await sql`delete from ${tableRef('vec_map')} where "rowid" = ${sql.val(rowid)}`.execute(client());
      n += 1;
    }
    vecRows = Math.max(0, vecRows - n);
    return n;
  }

  async function vecSearch(
    query: Float32Array | number[],
    k: number,
    { allow = null }: { allow?: Iterable<string> | Set<string> | null } = {},
  ): Promise<VectorHit[]> {
    const q = vectorText(query);
    const allowSet = allow === null || allow === undefined ? null : new Set([...allow].map(String));
    if (allowSet && allowSet.size === 0) return [];
    const total = allowSet ? allowSet.size : (vecRows || 1);
    const want = Math.max(1, Math.min(Math.trunc(k) || 1, total));
    const allowWhere = allowSet ? sql`where m."id" = any(${sql.val([...allowSet])}::text[])` : sql``;
    const rows = await sql<{ id: unknown; distance: unknown }>`
      select m."id" as "id", v."embedding" <=> ${q}::vector as "distance"
        from ${tableRef('vec_items')} v join ${tableRef('vec_map')} m on m."rowid" = v."rowid"
        ${allowWhere}
       order by v."embedding" <=> ${q}::vector
       limit ${want}`.execute(client());
    return rows.rows.map((row) => ({ id: String(row.id), similarity: 1 - Number(row.distance) }));
  }


  // ---------------------------------------------------------------- tidy

  /** schema 内表名；tidy 的 SQL 直接写文本，必须显式带 schema（外部注入池未必设 search_path）。 */
  const tidyTable = (name: string): string => `"${settings.schema}"."${name}"`;

  /** 把带 `?` 占位的 SQL 文本拆成 Kysely 参数化查询。 */
  function bindQuery(text: string, params: unknown[]) {
    const parts = text.split('?');
    if (parts.length - 1 !== params.length) throw new Error(`tidy SQL 占位数 ${parts.length - 1} ≠ 参数 ${params.length}`);
    let out = sql`${sql.raw(parts[0])}`;
    for (let i = 0; i < params.length; i += 1) out = sql`${out}${params[i]}${sql.raw(parts[i + 1])}`;
    return out;
  }

  /** 维护路径：一条参数化 SQL 包成 TidyStmt；与 sqlite 版同形的 all/get/run。 */
  function tidyStmt(text: string): TidyStmt {
    return {
      async all(...params) {
        const res = await bindQuery(text, params).execute(client());
        return res.rows.map((row) => normalizeRow(row as Row)) as Array<Record<string, never>>;
      },
      async get(...params) {
        const res = await bindQuery(text, params).execute(client());
        return res.rows[0] ? normalizeRow(res.rows[0] as Row) as Record<string, never> : undefined;
      },
      async run(...params) {
        const res = await bindQuery(text, params).execute(client());
        const id = (res.rows[0] as { id?: unknown } | undefined)?.id as unknown;
        return { changes: Number(res.numAffectedRows ?? 0) || 0, lastInsertRowid: Number(id) || 0 };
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
        FROM ${tidyTable('memory_entity')} WHERE entity_id=?`);
      stmts.mountRow = tidyStmt(`SELECT * FROM ${tidyTable('memory_entity')} WHERE entity_id=? AND memory_id=? AND role=?`);
      stmts.insertMount = tidyStmt(hasOrigin
        ? `INSERT INTO ${tidyTable('memory_entity')}(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id, origin)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`
        : `INSERT INTO ${tidyTable('memory_entity')}(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`);
      stmts.moveSurfaces = tidyStmt(`UPDATE ${tidyTable('entity_surface')} SET entity_id=? WHERE surface=? AND entity_id=?`);
      stmts.surfacesOf = tidyStmt(`SELECT surface, norm FROM ${tidyTable('entity_surface')} WHERE entity_id=?`);
      stmts.deleteMount = tidyStmt(`DELETE FROM ${tidyTable('memory_entity')} WHERE entity_id=? AND memory_id=? AND role=?`);
      stmts.mountOf = tidyStmt(`SELECT 1 AS ok FROM ${tidyTable('memory_entity')} WHERE entity_id=? AND memory_id=? AND role=?`);
      stmts.entityOf = tidyStmt(`SELECT id, display, status FROM ${tidyTable('entities')} WHERE id=?`);
      stmts.setStatus = tidyStmt(`UPDATE ${tidyTable('entities')} SET status=?, last_seen=? WHERE id=?`);
      stmts.recalc = tidyStmt(`UPDATE ${tidyTable('entities')} SET mem_count=(SELECT count(*) FROM ${tidyTable('memory_entity')} WHERE entity_id=?) WHERE id=?`);
      // pg 侧 entity_merge 的 sequence 与镜像写入的显式 id 不同步（pg-runtime 一直用 max(id)+1），
      // 这里沿用同一口径，别吃 sequence 的 duplicate key。
      stmts.recordMerge = tidyStmt(`INSERT INTO ${tidyTable('entity_merge')}(id, src_entity, dst_entity, reason, evidence, run_id, created_at)
        VALUES ((SELECT coalesce(max(id),0)+1 FROM ${tidyTable('entity_merge')}), ?, ?, ?, ?, ?, ?) RETURNING id`);
      stmts.restoreSurface = tidyStmt(`UPDATE ${tidyTable('entity_surface')} SET entity_id=? WHERE surface=? AND entity_id=?`);
      stmts.dropMount = tidyStmt(`DELETE FROM ${tidyTable('memory_entity')} WHERE entity_id=? AND memory_id=? AND role=?`);
      stmts.earlierMount = tidyStmt(`SELECT 1 AS ok FROM ${tidyTable('entity_merge')} e,
          jsonb_array_elements(CASE WHEN pg_input_is_valid(e.evidence, 'jsonb')
            THEN e.evidence::jsonb ELSE '[]'::jsonb END) AS j(value)
        WHERE e.id < ? AND e.undone_at = '' AND e.dst_entity = ?
          AND (j.value ->> 'memory_id') = ? AND (j.value ->> 'role') = ? LIMIT 1`);
    } catch (error) {
      return { stmts: null, error: `memory_entity 读不了（${String((error as { message?: unknown })?.message || error)}）` };
    }
    try {
      if (hasPerson) {
        stmts.personNamesOf = tidyStmt(`SELECT * FROM ${tidyTable('person_names')} WHERE entity_id=?`);
        stmts.personPlaysOf = tidyStmt(`SELECT * FROM ${tidyTable('person_plays')} WHERE entity_id=?`);
        stmts.personIdentifiersOf = tidyStmt(`SELECT * FROM ${tidyTable('person_identifiers')} WHERE entity_id=?`);
        stmts.movePersonNames = tidyStmt(`UPDATE ${tidyTable('person_names')} SET entity_id=? WHERE entity_id=?`);
        stmts.movePersonIdentifier = tidyStmt(`UPDATE ${tidyTable('person_identifiers')} SET entity_id=? WHERE id=?`);
        stmts.mergePersonIdentifier = tidyStmt(`UPDATE ${tidyTable('person_identifiers')} SET source=?, confidence=? WHERE id=?`);
        stmts.dropPersonIdentifier = tidyStmt(`DELETE FROM ${tidyTable('person_identifiers')} WHERE id=?`);
        stmts.movePersonPlay = tidyStmt(`UPDATE ${tidyTable('person_plays')} SET entity_id=? WHERE id=?`);
        stmts.mergePersonPlay = tidyStmt(`UPDATE ${tidyTable('person_plays')} SET source=?, confidence=? WHERE id=?`);
        stmts.dropPersonPlay = tidyStmt(`DELETE FROM ${tidyTable('person_plays')} WHERE id=?`);
        stmts.personLeft = tidyStmt(`SELECT
            (SELECT count(*) FROM ${tidyTable('person_names')} WHERE entity_id=?)
          + (SELECT count(*) FROM ${tidyTable('person_plays')} WHERE entity_id=?)
          + (SELECT count(*) FROM ${tidyTable('person_identifiers')} WHERE entity_id=?) AS n`);
        const hasRel = await tableExists('person_relations');
        const restore: PersonRestoreStmts = {
          byId: {
            names: tidyStmt(`SELECT * FROM ${tidyTable('person_names')} WHERE id=?`),
            plays: tidyStmt(`SELECT * FROM ${tidyTable('person_plays')} WHERE id=?`),
            identifiers: tidyStmt(`SELECT * FROM ${tidyTable('person_identifiers')} WHERE id=?`),
          },
          setEntity: {
            names: tidyStmt(`UPDATE ${tidyTable('person_names')} SET entity_id=? WHERE id=? AND entity_id=?`),
            plays: tidyStmt(`UPDATE ${tidyTable('person_plays')} SET entity_id=? WHERE id=? AND entity_id=?`),
            identifiers: tidyStmt(`UPDATE ${tidyTable('person_identifiers')} SET entity_id=? WHERE id=? AND entity_id=?`),
          },
          setMerged: {
            plays: tidyStmt(`UPDATE ${tidyTable('person_plays')} SET source=?, confidence=? WHERE id=?`),
            identifiers: tidyStmt(`UPDATE ${tidyTable('person_identifiers')} SET source=?, confidence=? WHERE id=?`),
          },
          insert: {
            names: tidyStmt(`INSERT INTO ${tidyTable('person_names')}
              (id, entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
            plays: tidyStmt(`INSERT INTO ${tidyTable('person_plays')}
              (id, entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES (?, ?, ?, ?, ?, ?, ?)`),
            identifiers: tidyStmt(`INSERT INTO ${tidyTable('person_identifiers')}
              (id, entity_id, namespace, scope, key, source, confidence, valid_from, valid_to)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
          },
          relation: hasRel ? {
            byId: tidyStmt(`SELECT * FROM ${tidyTable('person_relations')} WHERE id=?`),
            setSrc: tidyStmt(`UPDATE ${tidyTable('person_relations')} SET src_entity_id=? WHERE id=? AND src_entity_id=?`),
            setDst: tidyStmt(`UPDATE ${tidyTable('person_relations')} SET dst_entity_id=? WHERE id=? AND dst_entity_id=?`),
            insert: tidyStmt(`INSERT INTO ${tidyTable('person_relations')}
              (id, src_entity_id, dst_entity_id, dst_label, kind, direction, scope, source, confidence, evidence,
               valid_from, valid_to, status, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
          } : null,
        };
        stmts.restorePerson = restore;
        if (hasRel) {
          stmts.personRelationsOf = tidyStmt(`SELECT * FROM ${tidyTable('person_relations')} WHERE src_entity_id=? OR dst_entity_id=?`);
          stmts.updateRelEnds = tidyStmt(`UPDATE ${tidyTable('person_relations')} SET src_entity_id=?, dst_entity_id=? WHERE id=?`);
          stmts.findLiveRel = tidyStmt(`SELECT * FROM ${tidyTable('person_relations')}
            WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=coalesce(?::int,-1)
              AND coalesce(dst_label,'')=coalesce(?::text,'') AND kind=? AND scope=?
              AND valid_to='' AND status IN ('active','pending')`);
          stmts.mergeRel = tidyStmt(`UPDATE ${tidyTable('person_relations')} SET evidence=?, confidence=?, valid_from=?, source=?, updated_at=? WHERE id=?`);
          stmts.dropRel = tidyStmt(`DELETE FROM ${tidyTable('person_relations')} WHERE id=?`);
          stmts.relLeft = tidyStmt(`SELECT count(*) AS n FROM ${tidyTable('person_relations')} WHERE src_entity_id=? OR dst_entity_id=?`);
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
        const row = await sql<{ value: unknown }>`SELECT "value" FROM ${tableRef('meta')} WHERE "key" = 'entity_surface_epoch'`.execute(client());
        const epoch = Number(row.rows[0]?.value || 0) + 1;
        await sql`INSERT INTO ${tableRef('meta')}("key","value") VALUES ('entity_surface_epoch', ${String(epoch)})
          ON CONFLICT("key") DO UPDATE SET "value" = excluded."value"`.execute(client());
      } catch { /* 老库没有 meta 表：跳过 */ }
    },
    async surfaceRowsFull() {
      try {
        const res = await sql<Row>`SELECT surface, norm, entity_id, count, flag FROM ${tableRef('entity_surface')}`.execute(client());
        return res.rows.map(normalizeRow);
      } catch {
        return [];
      }
    },
    async personDomainRows() {
      const all = async (text: string): Promise<Row[]> => {
        try {
          return (await bindQuery(text, []).execute(client())).rows.map((row) => normalizeRow(row as Row));
        } catch { return []; }
      };
      return {
        names: await all(`SELECT entity_id, scope FROM ${tidyTable('person_names')} WHERE entity_id IS NOT NULL`),
        plays: await all(`SELECT entity_id, camp_id FROM ${tidyTable('person_plays')}`),
        identifiers: await all(`SELECT entity_id, namespace, scope, key FROM ${tidyTable('person_identifiers')}`),
      };
    },
    async personDomainOfEntity(id) {
      try {
        const scopes = new Set<string>();
        const camps = new Set<string>();
        const keys = new Set<string>();
        for (const r of (await bindQuery(`SELECT scope FROM ${tidyTable('person_names')} WHERE entity_id=?`, [Number(id)]).execute(client())).rows as Row[]) {
          const scope = String(r.scope ?? '');
          if (scope && scope !== 'global') scopes.add(scope);
        }
        for (const r of (await bindQuery(`SELECT camp_id FROM ${tidyTable('person_plays')} WHERE entity_id=?`, [Number(id)]).execute(client())).rows as Row[]) {
          const camp = String(r.camp_id ?? '');
          if (camp) camps.add(camp);
        }
        for (const r of (await bindQuery(`SELECT namespace, scope, key FROM ${tidyTable('person_identifiers')} WHERE entity_id=?`, [Number(id)]).execute(client())).rows as Row[]) {
          keys.add(`${String(r.namespace)}|${String(r.scope)}|${String(r.key)}`);
        }
        return { scopes: [...scopes], camps: [...camps], keys: [...keys] };
      } catch {
        return null;
      }
    },
    async activeEntityRows() {
      const res = await sql<Row>`SELECT id, norm, display, etype, mem_count FROM ${tableRef('entities')}
        WHERE status = 'active' ORDER BY id`.execute(client());
      return res.rows.map(normalizeRow);
    },
    applyStatements(hasOrigin) {
      return applyTidyStatements(hasOrigin);
    },
    async mergePairsAll() {
      try {
        const res = await sql<Row>`SELECT src_entity, dst_entity FROM ${tableRef('entity_merge')}`.execute(client());
        return res.rows.map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    async entityMergeRows() {
      try {
        const res = await sql<Row>`SELECT src_entity, dst_entity FROM ${tableRef('entity_merge')}`.execute(client());
        return res.rows.map((r) => ({ src_entity: Number(r.src_entity), dst_entity: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    async recalcMemCount(id) {
      try {
        await bindQuery(`UPDATE ${tidyTable('entities')}
          SET mem_count=(SELECT count(*) FROM ${tidyTable('memory_entity')} WHERE entity_id=?) WHERE id=?`,
        [Number(id), Number(id)]).execute(client());
      } catch { /* 表不在就算了 */ }
    },
    async mergeRowById(id = null) {
      try {
        const res = await bindQuery(id !== null && id !== undefined
          ? `SELECT * FROM ${tidyTable('entity_merge')} WHERE id=? AND undone_at=''`
          : `SELECT * FROM ${tidyTable('entity_merge')} WHERE undone_at='' ORDER BY id DESC LIMIT 1`,
        id !== null && id !== undefined ? [Number(id)] : []).execute(client());
        return res.rows[0] ? normalizeRow(res.rows[0] as Row) : undefined;
      } catch {
        return undefined;
      }
    },
    async newerMerge(id, src, dst) {
      try {
        const res = await bindQuery(`SELECT id FROM ${tidyTable('entity_merge')}
            WHERE undone_at='' AND id>? AND (src_entity IN (?,?) OR dst_entity IN (?,?))
            ORDER BY id DESC LIMIT 1`,
        [Number(id), Number(src), Number(dst), Number(src), Number(dst)]).execute(client());
        const row = res.rows[0] as Row | undefined;
        return row ? { id: Number(row.id) } : undefined;
      } catch {
        return undefined;
      }
    },
    async mergeRowsByRun(runId) {
      try {
        const res = await bindQuery(`SELECT id FROM ${tidyTable('entity_merge')}
          WHERE run_id=? AND undone_at='' ORDER BY id DESC`, [String(runId)]).execute(client());
        return (res.rows as Row[]).map((r) => ({ id: Number(r.id) }));
      } catch {
        return [];
      }
    },
    async setEntityStatus(id, status, lastSeen) {
      await bindQuery(`UPDATE ${tidyTable('entities')} SET status=?, last_seen=? WHERE id=?`,
        [String(status), String(lastSeen), Number(id)]).execute(client());
    },
    async markMergeUndone(id, at) {
      try {
        const res = await bindQuery(`UPDATE ${tidyTable('entity_merge')} SET undone_at=? WHERE id=? AND undone_at=''`,
          [String(at), Number(id)]).execute(client());
        return Number(res.numAffectedRows ?? 0) || 0;
      } catch {
        return 0;
      }
    },
  };

  const vectors: VectorRepositoryAsync = {
    // 同步 getter 只能给缓存：connect() 读一次，写向量时顺手更新（见文件头「已知限制」）。
    get dim() { return vecDim; },
    get rows() { return vecRows; },
    async insert(id, vec) { return vecInsert(id, vec); },
    async replace(id, vec) {
      await vecRemove([id]);
      return vecInsert(id, vec);
    },
    async remove(ids) { return vecRemove(ids); },
    async search(q, k, opts) { return vecSearch(q, k, opts); },
    async viewAll() {
      const out = new Map<string, Float32Array>();
      const rows = await sql<{ id: unknown; emb: unknown }>`
        select m."id" as "id", v."embedding"::text as "emb"
          from ${tableRef('vec_items')} v join ${tableRef('vec_map')} m on m."rowid" = v."rowid"`.execute(client());
      for (const row of rows.rows) {
        const vec = parseVector(row.emb);
        if (!vecDim || vec.length === vecDim) out.set(String(row.id), vec);
      }
      return out;
    },
    async gaps() {
      const orphans = await sql<{ n: unknown }>`select count(*) as n from ${tableRef('vec_map')} v
        left join ${tableRef('memories')} m on m."id" = v."id" where m."id" is null`.execute(client());
      const missing = await sql<{ n: unknown }>`select count(*) as n from ${tableRef('memories')} m
        left join ${tableRef('vec_map')} v on v."id" = m."id" where v."id" is null`.execute(client());
      return { orphans: countOf(orphans.rows[0]), missing: countOf(missing.rows[0]) };
    },
    async memoryRowsWithVectors(columns) {
      if (!columns.length) return [];
      const cols = sql.join(columns.map((column) => sql`m.${sql.id(column)}`), sql`, `);
      const rows = await sql<Row>`select ${cols}, v."embedding"::text as "embedding"
          from ${tableRef('memories')} m join ${tableRef('vec_map')} vm on vm."id" = m."id"
          join ${tableRef('vec_items')} v on v."rowid" = vm."rowid"
         order by m."rowSeq" asc`.execute(client());
      return rows.rows.map((row) => ({ ...normalizeRow(row), embedding: parseVector(row.embedding) }));
    },
    async memoryRowsWithoutVectors(columns) {
      if (!columns.length) return [];
      const cols = sql.join(columns.map((column) => sql`m.${sql.id(column)}`), sql`, `);
      const rows = await sql<Row>`select ${cols}
          from ${tableRef('memories')} m left join ${tableRef('vec_map')} vm on vm."id" = m."id"
         where vm."id" is null order by m."rowSeq" asc`.execute(client());
      return rows.rows.map(normalizeRow);
    },
    async orphanVectors() {
      const rows = await sql<Row>`select v."id" as "id", i."embedding"::text as "embedding", v."rowid" as "vecRowid"
          from ${tableRef('vec_map')} v join ${tableRef('vec_items')} i on i."rowid" = v."rowid"
          left join ${tableRef('memories')} m on m."id" = v."id"
         where m."id" is null order by v."rowid" asc`.execute(client());
      return rows.rows.map((row) => ({ ...normalizeRow(row), embedding: parseVector(row.embedding) }));
    },
    checkpoint,
    backupTo,
    async close() { /* 连接池归后端所有 */ },
  };

  // ------------------------------------------------------------ backend

  const backend: BackendAsync<PgDb> = {
    kind: 'pg',
    location,
    dbPath: location,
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
