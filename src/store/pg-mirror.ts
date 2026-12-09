/**
 * pg 镜像同步链（2026-12-03，t-mx6dl50b-nosu）。
 *
 * 路线 A：sqlite 仍是唯一事实源与读路径，本模块只在后台把增量异步搬到 pg。
 * 默认关闭（cfg.pg.enabled），关着时这里一个连接、一个定时器都不建。
 *
 * 三条硬约束：
 *   1. 只读 sqlite：所有 SELECT 都走调用方给的连接，不写、不开事务；
 *   2. 任何失败只记日志 + 退避，不 throw 到 store / 写路径；
 *   3. 单批单事务：每 tick 只推进一步，写完一批（数据 + 水位）一起提交。
 *
 * 三类表（28 张，见 MIRROR_TABLES）：
 *   cursor    单调数值游标（13 张 id/rowid 表，含 memories.rowSeq）：
 *             WHERE cursor > 水位 ORDER BY cursor LIMIT batchSize
 *   timestamp 时间戳游标（5 张）：WHERE ts > w OR (ts = w AND pk > lastKey)，
 *             同毫秒多条靠主键元组推进
 *   diff      整表对齐（4 张 WITHOUT ROWID + 6 张小表）：按主键游标分页扫，
 *             与 pg 逐行比，补缺失/变化行；扫完再做一次主键集合对齐删多余
 *
 * 删除感知：diff 类每轮自带；cursor/timestamp 类靠低频对账（reconcileMinutes，
 * 默认 60 分钟）按整表主键集合比对，缺的补、多的删。
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import pg from 'pg';
import type { Pool, PoolClient } from 'pg';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';

/* ────────────────────────────── 配置默认值 ────────────────────────────── */

export interface PgMirrorSettings {
  host: string;
  port: number;
  database: string;
  /** 用户的库/账号名；默认 postgres（这台机器的 pg.env 只放密码）。 */
  user: string;
  schema: string;
  /** 每行一个 KEY=VALUE；只读 POSTGRES_PASSWORD，值不进日志。 */
  passwordFile: string;
}

export const DEFAULT_PG_MIRROR = {
  host: '127.0.0.1',
  port: 5433,
  database: 'dsh',
  user: 'postgres',
  schema: 'memory',
  passwordFile: path.join(os.homedir(), 'pg.env'),
  intervalMs: 10000,
  batchSize: 2000,
  reconcileMinutes: 60,
  /** pg 写入失败后的最大退避（ms）。 */
  maxBackoffMs: 300000,
} as const;

/* ────────────────────────────── 表清单 ────────────────────────────── */

export type MirrorTableKind = 'cursor' | 'timestamp' | 'diff';

export interface MirrorTableSpec {
  name: string;
  kind: MirrorTableKind;
  /** pg 唯一键列（ON CONFLICT 目标）；diff 类用来排序与对齐。 */
  pk: string[];
  /** cursor 类：游标列名（rowid 表直接写 rowid）。 */
  cursor?: string;
  /** timestamp 类：时间戳列（整数毫秒）。 */
  ts?: string;
  /**
   * 写批前先按这些列删掉 pg 侧已存在的行，再插入（同一事务）。
   * 用于 rowid 会漂移的唯一键表：vec_map 按 id 对齐，vec_items 按 rowid 覆盖。
   * 不配则沿用 ON CONFLICT(pk) 增量 upsert。
   */
  replaceBy?: string[];
}

/**
 * 28 张表的分类与游标映射。来源：sqlite PRAGMA table_info + pg
 * information_schema（2026-12-03 实测两边 28 表同名同列）。
 * 新增表要在这里补一条，否则不会镜像；启动时会校验缺表并记日志。
 */
export const MIRROR_TABLES: readonly MirrorTableSpec[] = [
  // ── cursor：13 张 ──
  { name: 'curate_queue', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'discards', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'entities', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'entity_merge', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'memories', kind: 'cursor', pk: ['id'], cursor: 'rowSeq' },
  { name: 'pending_ops', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'person_affect', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'person_identifiers', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'person_names', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'person_plays', kind: 'cursor', pk: ['id'], cursor: 'id' },
  { name: 'person_relations', kind: 'cursor', pk: ['id'], cursor: 'id' },
  // 重建向量时同一 id 会拿到新 rowid：pg 侧 id 有唯一索引，必须按 id 先删旧行再插；
  // vec_items 跟着 rowid 覆盖，vec_map 删掉的旧 rowid 会级联清掉（见 PgSink.writeBatch）。
  { name: 'vec_map', kind: 'cursor', pk: ['rowid'], cursor: 'rowid', replaceBy: ['id'] },
  { name: 'vec_items', kind: 'cursor', pk: ['rowid'], cursor: 'rowid', replaceBy: ['rowid'] },
  // ── timestamp：5 张 ──
  { name: 'curate_run', kind: 'timestamp', pk: ['run_id'], ts: 'updated_ts' },
  { name: 'entity_dedup_candidate', kind: 'timestamp', pk: ['pair_key'], ts: 'updated_ts' },
  { name: 'ingest_files', kind: 'timestamp', pk: ['path'], ts: 'updated_ts' },
  { name: 'memory_link', kind: 'timestamp', pk: ['src', 'dst', 'rel'], ts: 'created_ts' },
  { name: 'observe_task', kind: 'timestamp', pk: ['entity_key'], ts: 'updated_ts' },
  // ── diff：4 张 WITHOUT ROWID + 6 张小表 ──
  { name: 'entity_excluded', kind: 'diff', pk: ['memory_id', 'scope'] },
  { name: 'entity_issue', kind: 'diff', pk: ['memory_id', 'entity_norm', 'reason'] },
  { name: 'entity_surface', kind: 'diff', pk: ['surface'] },
  { name: 'memory_entity', kind: 'diff', pk: ['memory_id', 'entity_id', 'role'] },
  { name: 'meta', kind: 'diff', pk: ['key'] },
  { name: 'relation_kinds', kind: 'diff', pk: ['kind'] },
  { name: 'vec_items_chunks', kind: 'diff', pk: ['chunk_id'] },
  { name: 'vec_items_info', kind: 'diff', pk: ['key'] },
  { name: 'vec_items_rowids', kind: 'diff', pk: ['rowid'] },
  { name: 'vec_items_vector_chunks00', kind: 'diff', pk: ['rowid'] },
];

/**
 * 父表按 replaceBy 删行后，同 rowid 的子表行要一并删（vec_map → vec_items）。
 * 目前只有这一对；加新对时在这里补，别在 SQL 里散写表名。
 */
const VECTOR_CHILD: Record<string, string> = { vec_map: 'vec_items' };

/* ────────────────────────────── 类型 ────────────────────────────── */

export type MirrorRow = Record<string, unknown>;

export type MirrorLog = (level: string, message: string, detail?: unknown) => void;

/** 状态行（pg 的 memory.mirror_state）。 */
export interface MirrorStateRow {
  cursor: string;
  cursorTs: number;
}

/**
 * 数据面：PgMirror 只认这组语义方法，不拼 SQL。
 * 生产实现是 PgSink（pg 驱动）；测试注入内存假 sink。
 */
export interface MirrorSink {
  ensure(): Promise<void>;
  /** 表在 pg 侧是否可用；不可用（缺表/缺列）时该表跳过。 */
  isReady(table: MirrorTableSpec): boolean;
  readState(table: string): Promise<MirrorStateRow | null>;
  /** cursor 类 bootstrap：pg 侧当前最大游标；空表返回 null。 */
  maxCursor(table: MirrorTableSpec, column: string): Promise<number | null>;
  /** timestamp 类 bootstrap：pg 侧当前最大时间戳；空表返回 null。 */
  maxTimestamp(table: MirrorTableSpec, column: string): Promise<number | null>;
  /** 全表主键（对账/diff 对齐用）。 */
  readKeys(table: MirrorTableSpec): Promise<unknown[][]>;
  /** 按主键取整行。 */
  readRows(table: MirrorTableSpec, keys: unknown[][]): Promise<MirrorRow[]>;
  /** 单事务：upsert 行 + 删主键 + 推水位，一次提交。 */
  writeBatch(table: MirrorTableSpec, input: {
    rows?: MirrorRow[];
    deletes?: unknown[][];
    /**
     * 写前删除（同一事务）：按 columns 匹配 keys 的行先删再插。
     * exceptPk 里的 pk 值不删（同一 rowid 的行保留，避免误删已同步的伴生行）。
     */
    replaceBy?: { columns: string[]; keys: unknown[][]; exceptPk?: unknown[][] };
    state?: MirrorStateRow;
  }): Promise<void>;
  close(): Promise<void>;
}

export interface PgMirrorOptions {
  /** sqlite 只读连接（store 同一条连接）。 */
  db: () => DatabaseSync;
  pg?: Partial<PgMirrorSettings>;
  intervalMs?: number;
  batchSize?: number;
  reconcileMinutes?: number;
  maxBackoffMs?: number;
  log?: MirrorLog;
  /** 测试注入；给了就不建 pg 连接。 */
  sink?: MirrorSink;
  /** 测试注入时钟。 */
  now?: () => number;
}

export interface MirrorTickResult {
  table: string | null;
  action: 'batch' | 'reconcile' | 'idle';
  /** 真正写进 pg 的行数。 */
  rows: number;
  /** 扫描/处理的行数（diff 类即使内容没变也算推进）。 */
  scanned: number;
  deletes: number;
  /** 这一拍该表写入失败、已跳过（水位不动，下一圈重试；其它表继续）。 */
  failed?: boolean;
}

export interface MirrorStats {
  started: boolean;
  connected: boolean;
  batches: number;
  rows: number;
  deletes: number;
  errors: number;
  failStreak: number;
  lastError: string;
  reconciles: number;
}

/* ────────────────────────────── 工具 ────────────────────────────── */

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

function quoteIdent(name: string): string {
  if (!IDENT_RE.test(name)) throw new Error(`非法标识符：${name}`);
  return `"${name}"`;
}

/** 主键签名：统一 number/string 的形态，避免 int8 读回字符串导致误判。 */
export function keySig(keys: readonly unknown[]): string {
  return keys.map((k) => {
    if (k === null || k === undefined) return '\u0000null';
    if (typeof k === 'bigint') return `n:${k.toString()}`;
    if (typeof k === 'number') return `n:${Number.isFinite(k) ? k : String(k)}`;
    if (typeof k === 'string') {
      // pg int8 读回字符串：纯数字串按数值归一，和 sqlite 的 number 对齐
      if (/^-?\d+$/.test(k) && Number.isSafeInteger(Number(k))) return `n:${Number(k)}`;
      return `s:${k}`;
    }
    if (k instanceof Uint8Array) return `b:${Buffer.from(k).toString('hex')}`;
    return `o:${String(k)}`;
  }).join('\u0001');
}

/** node:sqlite 的绑定值只认标量/二进制；镜像行里的值都来自 SELECT *，转一层类型即可。 */
function sqlValues(values: readonly unknown[]): SQLInputValue[] {
  return values as SQLInputValue[];
}

/** replaceBy 表：从本批行里提列值；其余表返回 undefined（沿用 ON CONFLICT）。 */
function replaceInput(spec: MirrorTableSpec, rows: readonly MirrorRow[]): { columns: string[]; keys: unknown[][]; exceptPk?: unknown[][] } | undefined {
  const columns = spec.replaceBy;
  if (!columns?.length || !rows.length) return undefined;
  const input: { columns: string[]; keys: unknown[][]; exceptPk?: unknown[][] } = {
    columns,
    keys: rows.map((row) => columns.map((c) => row[c])),
  };
  // 按非主键列对齐时（vec_map 按 id），本批的新 rowid 不参与删除，避免误删同 rowid 的伴生行。
  if (!columns.includes(spec.pk[0]) && spec.pk.length === 1) {
    input.exceptPk = rows.map((row) => [row[spec.pk[0]]]);
  }
  return input;
}

function num(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

/** 逐列比较：覆盖 pg 读回的类型差异（int8→string、bytea→Buffer）。 */
export function sameValue(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || a === undefined) return b === null || b === undefined;
  if (b === null || b === undefined) return false;
  const aBuf = a instanceof Uint8Array ? Buffer.from(a.buffer, a.byteOffset, a.byteLength) : null;
  const bBuf = b instanceof Uint8Array ? Buffer.from(b.buffer, b.byteOffset, b.byteLength) : null;
  if (aBuf && bBuf) return aBuf.equals(bBuf);
  if (aBuf || bBuf) return false;
  if (typeof a === 'object' || typeof b === 'object') return false;
  const aNum = typeof a === 'number' || typeof a === 'bigint' ? Number(a) : null;
  const bNum = typeof b === 'number' || typeof b === 'bigint' ? Number(b) : null;
  if (aNum !== null && bNum !== null) return aNum === bNum;
  if (aNum !== null && typeof b === 'string') return String(aNum) === b;
  if (bNum !== null && typeof a === 'string') return String(bNum) === a;
  return false;
}

export function sameRow(local: MirrorRow, mirror: MirrorRow): boolean {
  const cols = Object.keys(local);
  for (const col of cols) {
    if (!(col in mirror)) continue;
    if (!sameValue(local[col], mirror[col])) return false;
  }
  return true;
}

/** sqlite 的 float32 BLOB → pgvector 文本。 */
function blobToVectorText(value: Uint8Array): string {
  const view = new DataView(value.buffer, value.byteOffset, value.byteLength);
  const n = Math.floor(value.byteLength / 4);
  const parts: number[] = new Array(n);
  for (let i = 0; i < n; i += 1) parts[i] = view.getFloat32(i * 4, true);
  return `[${parts.join(',')}]`;
}

/**
 * 读 pg.env 里的 POSTGRES_PASSWORD。只返回值；调用方不许把它写进日志。
 * 文件不在/没有键都返回 null（不抛，重试时文件补上就恢复）。
 */
export function readPasswordFile(file: string): string | null {
  try {
    const text = fs.readFileSync(file, 'utf8');
    for (const line of text.split(/\r?\n/)) {
      const m = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/.exec(line);
      if (!m || m[1] !== 'POSTGRES_PASSWORD') continue;
      let value = m[2].trim();
      if (value.length >= 2) {
        const first = value[0];
        if ((first === '"' && value.endsWith('"')) || (first === "'" && value.endsWith("'"))) {
          value = value.slice(1, -1);
        }
      }
      return value;
    }
  } catch {
    /* 文件不在：交给调用方报一次日志并退避重试 */
  }
  return null;
}

/* ────────────────────────────── PgSink ────────────────────────────── */

interface PgSinkOptions extends PgMirrorSettings {
  password: string;
  log: MirrorLog;
}

export class PgSink implements MirrorSink {
  #pool: Pool;
  #schema: string;
  #log: MirrorLog;
  #ensured = false;
  /** 每张表的列集合（pg 侧实际存在）；缺表记在这里。 */
  #columns = new Map<string, Set<string>>();
  #vectorCols = new Map<string, Set<string>>();

  constructor(opts: PgSinkOptions) {
    this.#schema = opts.schema;
    this.#log = opts.log;
    quoteIdent(opts.schema);
    this.#pool = new pg.Pool({
      host: opts.host,
      port: opts.port,
      database: opts.database,
      user: opts.user,
      password: opts.password,
      max: 4,
      connectionTimeoutMillis: 5000,
      query_timeout: 60000,
      idleTimeoutMillis: 30000,
    });
  }

  async ensure(): Promise<void> {
    if (this.#ensured) return;
    const schema = quoteIdent(this.#schema);
    await this.#pool.query(`CREATE SCHEMA IF NOT EXISTS ${schema}`);
    await this.#pool.query(
      `CREATE TABLE IF NOT EXISTS ${schema}.mirror_state (` +
        'table_name text PRIMARY KEY, cursor text NOT NULL DEFAULT \'\', ' +
        'cursor_ts bigint NOT NULL DEFAULT 0, updated_at timestamptz NOT NULL DEFAULT now())',
    );
    const cols = await this.#pool.query(
      "select table_name, column_name, udt_name from information_schema.columns where table_schema = $1",
      [this.#schema],
    );
    for (const row of cols.rows as Array<{ table_name: string; column_name: string; udt_name: string }>) {
      let set = this.#columns.get(row.table_name);
      if (!set) {
        set = new Set<string>();
        this.#columns.set(row.table_name, set);
      }
      set.add(row.column_name);
      if (row.udt_name === 'vector') {
        let vec = this.#vectorCols.get(row.table_name);
        if (!vec) {
          vec = new Set<string>();
          this.#vectorCols.set(row.table_name, vec);
        }
        vec.add(row.column_name);
      }
    }
    this.#ensured = true;
  }

  isReady(table: MirrorTableSpec): boolean {
    const cols = this.#columns.get(table.name);
    if (!cols || cols.size === 0) return false;
    for (const pk of table.pk) if (!cols.has(pk)) return false;
    if (table.kind === 'cursor' && table.cursor && !cols.has(table.cursor)) return false;
    if (table.kind === 'timestamp' && table.ts && !cols.has(table.ts)) return false;
    return true;
  }

  async readState(table: string): Promise<MirrorStateRow | null> {
    const r = await this.#pool.query(
      `select cursor, cursor_ts from ${quoteIdent(this.#schema)}.mirror_state where table_name = $1`,
      [table],
    );
    const row = r.rows[0] as { cursor?: unknown; cursor_ts?: unknown } | undefined;
    if (!row) return null;
    return { cursor: String(row.cursor ?? ''), cursorTs: num(row.cursor_ts) ?? 0 };
  }

  async maxCursor(table: MirrorTableSpec, column: string): Promise<number | null> {
    const r = await this.#pool.query(
      `select max(${quoteIdent(column)}) as m from ${quoteIdent(this.#schema)}.${quoteIdent(table.name)}`,
    );
    return num((r.rows[0] as { m?: unknown } | undefined)?.m);
  }

  async maxTimestamp(table: MirrorTableSpec, column: string): Promise<number | null> {
    return this.maxCursor(table, column);
  }

  async readKeys(table: MirrorTableSpec): Promise<unknown[][]> {
    const cols = table.pk.map(quoteIdent).join(', ');
    const r = await this.#pool.query(
      `select ${cols} from ${quoteIdent(this.#schema)}.${quoteIdent(table.name)}`,
    );
    return (r.rows as Array<Record<string, unknown>>).map((row) => table.pk.map((c) => row[c]));
  }

  async readRows(table: MirrorTableSpec, keys: unknown[][]): Promise<MirrorRow[]> {
    if (!keys.length) return [];
    const out: MirrorRow[] = [];
    const pk = table.pk;
    const CHUNK = 500;
    for (let i = 0; i < keys.length; i += CHUNK) {
      const slice = keys.slice(i, i + CHUNK);
      const params: unknown[] = [];
      let where: string;
      if (pk.length === 1) {
        where = `${quoteIdent(pk[0])} in (${slice.map((key) => {
          params.push(key[0]);
          return `$${params.length}`;
        }).join(',')})`;
      } else {
        const pkSql = pk.map(quoteIdent).join(', ');
        const tuples = slice.map((key) => {
          const marks = key.map((value) => {
            params.push(value);
            return `$${params.length}`;
          });
          return `(${marks.join(',')})`;
        });
        where = `(${pkSql}) in (${tuples.join(',')})`;
      }
      const r = await this.#pool.query(
        `select * from ${quoteIdent(this.#schema)}.${quoteIdent(table.name)} where ${where}`,
        params,
      );
      for (const row of r.rows as MirrorRow[]) out.push(row);
    }
    return out;
  }

  async writeBatch(table: MirrorTableSpec, input: {
    rows?: MirrorRow[];
    deletes?: unknown[][];
    replaceBy?: { columns: string[]; keys: unknown[][]; exceptPk?: unknown[][] };
    state?: MirrorStateRow;
  }): Promise<void> {
    const rows = input.rows ?? [];
    const deletes = input.deletes ?? [];
    if (!rows.length && !deletes.length && !input.replaceBy?.keys.length && !input.state) return;
    const client = await this.#pool.connect();
    try {
      await client.query('BEGIN');
      if (input.replaceBy?.keys.length) {
        const removed = await this.#deleteByColumns(client, table, input.replaceBy);
        // vec_map 的 rowid 变了，旧 rowid 的向量行也要一起删，否则 vec_items 留孤儿。
        const child = VECTOR_CHILD[table.name];
        if (child && removed.length) {
          await client.query(
            `delete from ${quoteIdent(this.#schema)}.${quoteIdent(child)} where "rowid" = ANY($1)`,
            [removed.map((key) => key[0])],
          );
        }
      }
      if (rows.length) await this.#insertRows(client, table, rows);
      if (deletes.length) await this.#deleteKeys(client, table, deletes);
      if (input.state) {
        await client.query(
          `insert into ${quoteIdent(this.#schema)}.mirror_state (table_name, cursor, cursor_ts, updated_at) ` +
            'values ($1, $2, $3, now()) on conflict (table_name) do update set ' +
            'cursor = excluded.cursor, cursor_ts = excluded.cursor_ts, updated_at = now()',
          [table.name, input.state.cursor, Math.trunc(input.state.cursorTs)],
        );
      }
      await client.query('COMMIT');
    } catch (error) {
      try {
        await client.query('ROLLBACK');
      } catch {
        /* 回滚失败不遮住原始错误 */
      }
      throw error;
    } finally {
      client.release();
    }
  }

  async #insertRows(client: PoolClient, table: MirrorTableSpec, rows: MirrorRow[]): Promise<void> {
    const known = this.#columns.get(table.name);
    if (!known) throw new Error(`pg 表不存在：${table.name}`);
    const cols: string[] = [];
    for (const col of Object.keys(rows[0])) {
      if (!known.has(col)) {
        this.#log('WARN', `表 ${table.name} 有 sqlite 列在 pg 不存在，已跳过`, col);
        continue;
      }
      cols.push(col);
    }
    if (!cols.length) return;
    const colSql = cols.map(quoteIdent).join(', ');
    const pkSql = table.pk.map(quoteIdent).join(', ');
    const updates = cols.filter((c) => !table.pk.includes(c));
    const conflict = updates.length
      ? `do update set ${updates.map((c) => `${quoteIdent(c)} = excluded.${quoteIdent(c)}`).join(', ')}`
      : 'do nothing';
    const vec = this.#vectorCols.get(table.name);
    const CHUNK = 200;
    for (let i = 0; i < rows.length; i += CHUNK) {
      const slice = rows.slice(i, i + CHUNK);
      const params: unknown[] = [];
      const tuples: string[] = [];
      for (const row of slice) {
        const marks: string[] = [];
        for (const col of cols) {
          const value = row[col];
          params.push(vec?.has(col) && value instanceof Uint8Array ? blobToVectorText(value) : value ?? null);
          marks.push(`$${params.length}`);
        }
        tuples.push(`(${marks.join(',')})`);
      }
      await client.query(
        `insert into ${quoteIdent(this.#schema)}.${quoteIdent(table.name)} (${colSql}) ` +
          `values ${tuples.join(',')} on conflict (${pkSql}) ${conflict}`,
        params,
      );
    }
  }

  /**
   * 按 replaceBy 的列删行（同事务），返回被删行的主键元组。
   * exceptPk 是本批的新主键：pg 里 rowid 没变的行不删，避免把已同步的向量行当旧行清掉。
   */
  async #deleteByColumns(
    client: PoolClient,
    table: MirrorTableSpec,
    input: { columns: string[]; keys: unknown[][]; exceptPk?: unknown[][] },
  ): Promise<unknown[][]> {
    const { columns, keys, exceptPk } = input;
    if (!columns.length || !keys.length) return [];
    const pkCols = table.pk.map(quoteIdent).join(', ');
    const CHUNK = 500;
    const removed: unknown[][] = [];
    for (let i = 0; i < keys.length; i += CHUNK) {
      const slice = keys.slice(i, i + CHUNK);
      const params: unknown[] = [];
      let where: string;
      if (columns.length === 1) {
        params.push(slice.map((key) => key[0]));
        where = `${quoteIdent(columns[0])} = ANY($1)`;
      } else {
        const columnSql = columns.map(quoteIdent).join(', ');
        const tuples = slice.map((key) => {
          const marks = key.map((value) => {
            params.push(value);
            return `$${params.length}`;
          });
          return `(${marks.join(',')})`;
        });
        where = `(${columnSql}) in (${tuples.join(',')})`;
      }
      if (exceptPk?.length && table.pk.length === 1) {
        params.push(exceptPk.slice(i, i + CHUNK).map((key) => key[0]));
        where += ` and ${quoteIdent(table.pk[0])} <> ALL($${params.length})`;
      }
      const r = await client.query(
        `delete from ${quoteIdent(this.#schema)}.${quoteIdent(table.name)} where ${where} returning ${pkCols}`,
        params,
      );
      for (const row of r.rows as MirrorRow[]) removed.push(table.pk.map((c) => row[c]));
    }
    return removed;
  }

  async #deleteKeys(client: PoolClient, table: MirrorTableSpec, keys: unknown[][]): Promise<void> {
    const pk = table.pk;
    const CHUNK = 500;
    for (let i = 0; i < keys.length; i += CHUNK) {
      const slice = keys.slice(i, i + CHUNK);
      const params: unknown[] = [];
      let where: string;
      if (pk.length === 1) {
        where = `${quoteIdent(pk[0])} in (${slice.map((key) => {
          params.push(key[0]);
          return `$${params.length}`;
        }).join(',')})`;
      } else {
        const pkSql = pk.map(quoteIdent).join(', ');
        const tuples = slice.map((key) => {
          const marks = key.map((value) => {
            params.push(value);
            return `$${params.length}`;
          });
          return `(${marks.join(',')})`;
        });
        where = `(${pkSql}) in (${tuples.join(',')})`;
      }
      await client.query(
        `delete from ${quoteIdent(this.#schema)}.${quoteIdent(table.name)} where ${where}`,
        params,
      );
    }
  }

  async close(): Promise<void> {
    await this.#pool.end();
  }
}

/* ────────────────────────────── PgMirror ────────────────────────────── */

interface CursorRuntime {
  cursor: string;
  cursorTs: number;
  /** timestamp 类：主键元组游标。 */
  lastKey: unknown[] | null;
  /** false = 还没写出过水位（bootstrap 那一批允许 >=）。 */
  strict: boolean;
}

export class PgMirror {
  #db: () => DatabaseSync;
  #pg: PgMirrorSettings;
  #intervalMs: number;
  #batchSize: number;
  #reconcileMinutes: number;
  #maxBackoffMs: number;
  #log: MirrorLog;
  #now: () => number;
  #injectedSink: MirrorSink | null;

  #sink: MirrorSink | null = null;
  #started = false;
  #stopped = true;
  #timer: ReturnType<typeof setTimeout> | null = null;

  #tableIndex = 0;
  #cursors = new Map<string, CursorRuntime>();
  #diffCursor = new Map<string, unknown[] | null>();
  #missingTables = new Set<string>();

  #lastReconcileAt = 0;
  #reconcileIndex = 0;
  #reconcileDue = false;

  #failStreak = 0;
  #stats: MirrorStats = {
    started: false,
    connected: false,
    batches: 0,
    rows: 0,
    deletes: 0,
    errors: 0,
    failStreak: 0,
    lastError: '',
    reconciles: 0,
  };

  constructor(opts: PgMirrorOptions) {
    this.#db = opts.db;
    this.#pg = {
      host: opts.pg?.host ?? DEFAULT_PG_MIRROR.host,
      port: opts.pg?.port ?? DEFAULT_PG_MIRROR.port,
      database: opts.pg?.database ?? DEFAULT_PG_MIRROR.database,
      user: opts.pg?.user ?? DEFAULT_PG_MIRROR.user,
      schema: opts.pg?.schema ?? DEFAULT_PG_MIRROR.schema,
      passwordFile: opts.pg?.passwordFile ?? DEFAULT_PG_MIRROR.passwordFile,
    };
    this.#intervalMs = Math.max(100, Math.trunc(num(opts.intervalMs) ?? DEFAULT_PG_MIRROR.intervalMs));
    this.#batchSize = Math.max(1, Math.trunc(num(opts.batchSize) ?? DEFAULT_PG_MIRROR.batchSize));
    this.#reconcileMinutes = Math.max(0, num(opts.reconcileMinutes) ?? DEFAULT_PG_MIRROR.reconcileMinutes);
    this.#maxBackoffMs = Math.max(this.#intervalMs, Math.trunc(num(opts.maxBackoffMs) ?? DEFAULT_PG_MIRROR.maxBackoffMs));
    this.#log = opts.log ?? ((level, message, detail) => console.log(`[pg-mirror] ${level} ${message}${detail === undefined ? '' : ` | ${String(detail)}`}`));
    this.#now = opts.now ?? (() => Date.now());
    this.#injectedSink = opts.sink ?? null;
    this.#lastReconcileAt = this.#now();
  }

  stats(): MirrorStats {
    return { ...this.#stats, started: this.#started, failStreak: this.#failStreak };
  }

  /** 起定时器（driving）。不 await：首次连接失败也只退避，不挡启动。 */
  start(): void {
    if (this.#started) return;
    this.#started = true;
    this.#stopped = false;
    this.#stats.started = true;
    this.#log('INFO', `启动 host=${this.#pg.host}:${this.#pg.port}/${this.#pg.database} schema=${this.#pg.schema} 表=${MIRROR_TABLES.length} 间隔=${this.#intervalMs}ms 批=${this.#batchSize} 对账=${this.#reconcileMinutes}min`);
    this.#schedule(0);
  }

  async stop(): Promise<void> {
    this.#started = false;
    this.#stopped = true;
    this.#stats.started = false;
    if (this.#timer) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
    const sink = this.#sink;
    this.#sink = null;
    this.#stats.connected = false;
    if (sink && !this.#injectedSink) {
      try {
        await sink.close();
      } catch {
        /* 关池失败不影响退出 */
      }
    }
  }

  /**
   * 单步：处理一批并返回。调用方保证 sink 已就绪（内部会 ensure）。
   * 测试与真跑脚本用它驱动，不依赖定时器。
   */
  async tickOnce(): Promise<MirrorTickResult> {
    if (this.#stopped) return { table: null, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    return this.#runOnce();
  }

  /**
   * 跑一拍并按结果算下一拍间隔（正常由定时器调用；测试/脚本也可手动驱动）。
   * 失败只记日志、返回退避值，不 throw——这是「pg 出问题不影响主流程」的落点。
   */
  async poll(): Promise<number> {
    let next = this.#intervalMs;
    try {
      const r = await this.#runOnce();
      if (r.failed) {
        // 单表写失败已在 #runOnce 记日志/统计并跳过，不拖整条链退避。
        return next;
      }
      this.#failStreak = 0;
      this.#stats.failStreak = 0;
      if (r.action === 'batch' && (r.rows > 0 || r.deletes > 0)) {
        this.#log('INFO', `同步 ${r.table} 写=${r.rows} 扫=${r.scanned} 删=${r.deletes} 下一游标=${this.#cursorText(r.table)}`);
      } else if (r.action === 'reconcile' && (r.rows > 0 || r.deletes > 0)) {
        this.#log('INFO', `对账 ${r.table} 补=${r.rows} 删=${r.deletes}`);
      }
    } catch (error) {
      this.#failStreak += 1;
      this.#stats.failStreak = this.#failStreak;
      this.#stats.errors += 1;
      const message = String((error && (error as { message?: unknown }).message) || error);
      this.#stats.lastError = message;
      const backoff = Math.min(this.#intervalMs * 2 ** Math.min(this.#failStreak, 6), this.#maxBackoffMs);
      next = backoff;
      this.#log('WARN', `同步失败（连续 ${this.#failStreak} 次，${backoff}ms 后重试）`, message);
    }
    return next;
  }

  /** 单表失败：记一次错误、跳过本表，其它表照常推进。 */
  #skipTable(table: string, error: unknown): MirrorTickResult {
    const message = String((error && (error as { message?: unknown }).message) || error);
    this.#stats.errors += 1;
    this.#stats.lastError = message;
    this.#log('WARN', `跳过表 ${table}（本拍写入失败，下一圈重试）`, message);
    this.#advanceTable();
    return { table, action: 'idle', rows: 0, scanned: 0, deletes: 0, failed: true };
  }

  async #runOnce(): Promise<MirrorTickResult> {
    await this.#ensureReady();
    const sink = this.#sink;
    if (!sink) return { table: null, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    this.#checkReconcileDue();

    if (this.#reconcileDue && this.#reconcileMinutes > 0) {
      try {
        const result = await this.#reconcileStep(sink);
        if (result) return result;
      } catch (error) {
        return this.#skipTable('对账', error);
      }
    }

    const spec = MIRROR_TABLES[this.#tableIndex];
    if (!spec) return { table: null, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    if (this.#missingTables.has(spec.name) || !sink.isReady(spec)) {
      this.#advanceTable();
      return { table: spec.name, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    }

    try {
      return spec.kind === 'cursor'
        ? await this.#cursorStep(sink, spec)
        : spec.kind === 'timestamp'
          ? await this.#timestampStep(sink, spec)
          : await this.#diffStep(sink, spec);
    } catch (error) {
      return this.#skipTable(spec.name, error);
    }
  }

  /** 循环推进到空闲（脚本/验收用；正常运行时用定时器）。 */
  async runUntilIdle(maxTicks = 10000): Promise<{ ticks: number; rows: number; deletes: number; done: boolean }> {
    let ticks = 0;
    let rows = 0;
    let deletes = 0;
    let idleStreak = 0;
    while (ticks < maxTicks) {
      const r = await this.#runOnce();
      ticks += 1;
      rows += r.rows;
      deletes += r.deletes;
      // 「追平」口径只看写入量：diff 类即使无变化也会持续扫描，不算推进
      if (r.rows === 0 && r.deletes === 0) {
        idleStreak += 1;
        if (idleStreak >= MIRROR_TABLES.length + 2) return { ticks, rows, deletes, done: true };
      } else {
        idleStreak = 0;
      }
    }
    return { ticks, rows, deletes, done: false };
  }

  /* ── 调度 ── */

  #schedule(delay: number): void {
    if (this.#stopped || this.#timer) return;
    const timer = setTimeout(() => {
      this.#timer = null;
      void this.#safeTick();
    }, delay);
    timer.unref?.();
    this.#timer = timer;
  }

  async #safeTick(): Promise<void> {
    if (this.#stopped) return;
    const next = await this.poll();
    this.#schedule(next);
  }

  async #ensureReady(): Promise<void> {
    if (this.#sink) return;
    let sink = this.#injectedSink;
    if (!sink) {
      const password = readPasswordFile(this.#pg.passwordFile);
      if (password === null) {
        throw new Error(`pg 密码文件读不到 POSTGRES_PASSWORD 键：${this.#pg.passwordFile}`);
      }
      sink = new PgSink({ ...this.#pg, password, log: this.#log });
    }
    await sink.ensure();
    this.#sink = sink;
    this.#stats.connected = true;
    await this.#loadStates(sink);
    const missing = MIRROR_TABLES.filter((t) => !sink!.isReady(t)).map((t) => t.name);
    if (missing.length) {
      for (const name of missing) this.#missingTables.add(name);
      this.#log('WARN', `pg 缺表或缺列，已跳过 ${missing.length} 张`, missing.join(','));
    }
    this.#log('INFO', `pg 镜像通道就绪 ${this.#pg.host}:${this.#pg.port}/${this.#pg.database} schema=${this.#pg.schema}`);
  }

  async #loadStates(sink: MirrorSink): Promise<void> {
    for (const spec of MIRROR_TABLES) {
      if (spec.kind === 'diff') continue;
      let state: MirrorStateRow | null = null;
      try {
        state = await sink.readState(spec.name);
      } catch {
        state = null;
      }
      const rt: CursorRuntime = { cursor: '0', cursorTs: 0, lastKey: null, strict: true };
      if (state) {
        rt.cursor = state.cursor;
        rt.cursorTs = state.cursorTs;
        try {
          const parsed = JSON.parse(state.cursor) as unknown;
          rt.lastKey = Array.isArray(parsed) ? parsed : null;
        } catch {
          rt.lastKey = null;
        }
      } else if (spec.kind === 'cursor' && spec.cursor) {
        const max = await sink.maxCursor(spec, spec.cursor);
        rt.cursor = String(max ?? 0);
        rt.strict = true;
      } else if (spec.kind === 'timestamp' && spec.ts) {
        const max = await sink.maxTimestamp(spec, spec.ts);
        rt.cursorTs = max ?? 0;
        rt.strict = false; // 无水位：先按 >= 把同一毫秒的行拉一遍
      }
      this.#cursors.set(spec.name, rt);
    }
  }

  #cursorText(table: string | null): string {
    if (!table) return '-';
    const rt = this.#cursors.get(table);
    if (!rt) return '-';
    if (rt.lastKey) return `${rt.cursorTs}:${keySig(rt.lastKey)}`;
    return String(rt.cursorTs || rt.cursor);
  }

  #advanceTable(): void {
    this.#tableIndex = (this.#tableIndex + 1) % MIRROR_TABLES.length;
  }

  /* ── 三类表的一批 ── */

  async #cursorStep(sink: MirrorSink, spec: MirrorTableSpec): Promise<MirrorTickResult> {
    const rt = this.#cursors.get(spec.name)!;
    const cursor = spec.cursor as string;
    const expr = quoteIdent(cursor);
    const db = this.#db();
    // 游标列都是数值（id / rowSeq / rowid）。sqlite-vec 的 vec0 虚拟表 rowid
    // 不做 TEXT→INTEGER 亲和转换，绑定字符串会得到 `rowid > '24319'` 恒假，必须按数字绑。
    const from = Number(rt.cursor);
    const bound = Number.isFinite(from) ? from : rt.cursor;
    let rows: MirrorRow[];
    try {
      rows = db.prepare(
        `select ${expr} as ${quoteIdent(cursor)}, * from ${quoteIdent(spec.name)} where ${expr} > ? order by ${expr} limit ?`,
      ).all(bound, this.#batchSize) as MirrorRow[];
    } catch (error) {
      this.#missingTables.add(spec.name);
      this.#log('WARN', `sqlite 表读取失败，跳过 ${spec.name}`, String((error as { message?: unknown }).message || error));
      this.#advanceTable();
      return { table: spec.name, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    }
    if (!rows.length) {
      this.#advanceTable();
      return { table: spec.name, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    }
    const last = rows[rows.length - 1];
    const nextCursor = String(last[cursor] ?? rt.cursor);
    await sink.writeBatch(spec, {
      rows,
      replaceBy: replaceInput(spec, rows),
      state: { cursor: nextCursor, cursorTs: 0 },
    });
    rt.cursor = nextCursor;
    rt.strict = true;
    this.#stats.batches += 1;
    this.#stats.rows += rows.length;
    if (rows.length < this.#batchSize) this.#advanceTable();
    return { table: spec.name, action: 'batch', rows: rows.length, scanned: rows.length, deletes: 0 };
  }

  async #timestampStep(sink: MirrorSink, spec: MirrorTableSpec): Promise<MirrorTickResult> {
    const rt = this.#cursors.get(spec.name)!;
    const ts = quoteIdent(spec.ts as string);
    const pkCols = spec.pk.map(quoteIdent).join(', ');
    const db = this.#db();
    let rows: MirrorRow[];
    try {
      if (rt.strict) {
        const params: unknown[] = [rt.cursorTs, rt.cursorTs];
        let where = `(${ts} > ? or (${ts} = ?`;
        if (rt.lastKey && rt.lastKey.length) {
          where += ` and (${pkCols}) > (${rt.lastKey.map(() => '?').join(',')})`;
          params.push(...rt.lastKey);
        } else {
          where += ' and 1 = 0';
        }
        where += '))';
        rows = db.prepare(
          `select * from ${quoteIdent(spec.name)} where ${where} order by ${ts}, ${pkCols} limit ?`,
        ).all(...sqlValues(params), this.#batchSize) as MirrorRow[];
      } else {
        rows = db.prepare(
          `select * from ${quoteIdent(spec.name)} where ${ts} >= ? order by ${ts}, ${pkCols} limit ?`,
        ).all(rt.cursorTs, this.#batchSize) as MirrorRow[];
      }
    } catch (error) {
      this.#missingTables.add(spec.name);
      this.#log('WARN', `sqlite 表读取失败，跳过 ${spec.name}`, String((error as { message?: unknown }).message || error));
      this.#advanceTable();
      return { table: spec.name, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    }
    if (!rows.length) {
      rt.strict = true;
      this.#advanceTable();
      return { table: spec.name, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    }
    const last = rows[rows.length - 1];
    const nextTs = num(last[spec.ts as string]) ?? rt.cursorTs;
    const nextKey = spec.pk.map((c) => last[c]);
    const tick = rows.length;
    await sink.writeBatch(spec, {
      rows,
      state: { cursor: JSON.stringify(nextKey), cursorTs: nextTs },
    });
    rt.cursorTs = nextTs;
    rt.lastKey = nextKey;
    rt.cursor = JSON.stringify(nextKey);
    rt.strict = true;
    this.#stats.batches += 1;
    this.#stats.rows += tick;
    if (tick < this.#batchSize) this.#advanceTable();
    return { table: spec.name, action: 'batch', rows: tick, scanned: tick, deletes: 0 };
  }

  async #diffStep(sink: MirrorSink, spec: MirrorTableSpec): Promise<MirrorTickResult> {
    const lastKey = this.#diffCursor.get(spec.name) ?? null;
    const pkCols = spec.pk.map(quoteIdent).join(', ');
    const db = this.#db();
    let page: MirrorRow[];
    try {
      if (lastKey && lastKey.length) {
        page = db.prepare(
          `select * from ${quoteIdent(spec.name)} where (${pkCols}) > (${lastKey.map(() => '?').join(',')}) order by ${pkCols} limit ?`,
        ).all(...sqlValues(lastKey), this.#batchSize) as MirrorRow[];
      } else {
        page = db.prepare(
          `select * from ${quoteIdent(spec.name)} order by ${pkCols} limit ?`,
        ).all(this.#batchSize) as MirrorRow[];
      }
    } catch (error) {
      this.#missingTables.add(spec.name);
      this.#log('WARN', `sqlite 表读取失败，跳过 ${spec.name}`, String((error as { message?: unknown }).message || error));
      this.#advanceTable();
      return { table: spec.name, action: 'idle', rows: 0, scanned: 0, deletes: 0 };
    }
    if (!page.length) {
      // 扫到底：按主键集合对齐一次（删 pg 多余行），然后从头再来
      const deletes = await this.#alignKeys(sink, spec);
      this.#diffCursor.set(spec.name, null);
      this.#advanceTable();
      return { table: spec.name, action: 'batch', rows: 0, scanned: 0, deletes };
    }
    const keys = page.map((row) => spec.pk.map((c) => row[c]));
    const mirrorRows = await sink.readRows(spec, keys);
    const byKey = new Map<string, MirrorRow>();
    for (const row of mirrorRows) byKey.set(keySig(spec.pk.map((c) => row[c])), row);
    const upserts = page.filter((row) => {
      const hit = byKey.get(keySig(spec.pk.map((c) => row[c])));
      return !hit || !sameRow(row, hit);
    });
    if (upserts.length) await sink.writeBatch(spec, { rows: upserts });
    this.#diffCursor.set(spec.name, spec.pk.map((c) => page[page.length - 1][c]));
    this.#stats.batches += 1;
    this.#stats.rows += upserts.length;
    return { table: spec.name, action: 'batch', rows: upserts.length, scanned: page.length, deletes: 0 };
  }

  async #alignKeys(sink: MirrorSink, spec: MirrorTableSpec): Promise<number> {
    let localKeys: unknown[][];
    try {
      const pkCols = spec.pk.map(quoteIdent).join(', ');
      localKeys = (this.#db().prepare(`select ${pkCols} from ${quoteIdent(spec.name)}`).all() as MirrorRow[])
        .map((row) => spec.pk.map((c) => row[c]));
    } catch {
      return 0;
    }
    const mirrorKeys = await sink.readKeys(spec);
    const localSet = new Set(localKeys.map(keySig));
    const extra = mirrorKeys.filter((key) => !localSet.has(keySig(key)));
    if (!extra.length) return 0;
    await sink.writeBatch(spec, { deletes: extra });
    this.#stats.deletes += extra.length;
    return extra.length;
  }

  /* ── 低频对账（cursor / timestamp 类） ── */

  async #reconcileStep(sink: MirrorSink): Promise<MirrorTickResult | null> {
    const candidates = MIRROR_TABLES.filter((t) => t.kind !== 'diff' && !this.#missingTables.has(t.name) && sink.isReady(t));
    if (!candidates.length) {
      this.#reconcileDue = false;
      return null;
    }
    const spec = candidates[this.#reconcileIndex % candidates.length];
    this.#reconcileIndex = (this.#reconcileIndex + 1) % candidates.length;
    if (this.#reconcileIndex === 0) {
      this.#lastReconcileAt = this.#now();
      this.#reconcileDue = false;
      this.#stats.reconciles += 1;
    }
    const pkCols = spec.pk.map(quoteIdent).join(', ');
    let localKeys: unknown[][];
    try {
      localKeys = (this.#db().prepare(`select ${pkCols} from ${quoteIdent(spec.name)}`).all() as MirrorRow[])
        .map((row) => spec.pk.map((c) => row[c]));
    } catch {
      return { table: spec.name, action: 'reconcile', rows: 0, scanned: 0, deletes: 0 };
    }
    const mirrorKeys = await sink.readKeys(spec);
    const localSet = new Set(localKeys.map(keySig));
    const mirrorSet = new Set(mirrorKeys.map(keySig));
    const extra = mirrorKeys.filter((key) => !localSet.has(keySig(key))).slice(0, this.#batchSize);
    const missing = localKeys.filter((key) => !mirrorSet.has(keySig(key))).slice(0, this.#batchSize);
    let rows: MirrorRow[] = [];
    if (missing.length) {
      const db = this.#db();
      const CHUNK = 500;
      for (let i = 0; i < missing.length; i += CHUNK) {
        const slice = missing.slice(i, i + CHUNK);
        const params: unknown[] = [];
        const ors = slice.map((key) => {
          const cond = spec.pk.map((_c, j) => `${quoteIdent(spec.pk[j])} = ?`);
          params.push(...key);
          return `(${cond.join(' and ')})`;
        });
        rows.push(...(db.prepare(
          `select * from ${quoteIdent(spec.name)} where ${ors.join(' or ')}`,
        ).all(...sqlValues(params)) as MirrorRow[]));
      }
    }
    await sink.writeBatch(spec, { rows, deletes: extra });
    this.#stats.batches += 1;
    this.#stats.rows += rows.length;
    this.#stats.deletes += extra.length;
    return { table: spec.name, action: 'reconcile', rows: rows.length, scanned: rows.length + extra.length + localKeys.length, deletes: extra.length };
  }

  /** 立刻安排一轮对账（验收用）。 */
  requestReconcile(): void {
    this.#reconcileIndex = 0;
    this.#lastReconcileAt = this.#now() - this.#reconcileMinutes * 60000 - 1;
    this.#reconcileDue = true;
  }

  /** 内部检查：对账是否到点。定时器与 tickOnce 共用。 */
  #checkReconcileDue(): void {
    if (this.#reconcileMinutes <= 0) {
      this.#reconcileDue = false;
      return;
    }
    if (this.#now() - this.#lastReconcileAt >= this.#reconcileMinutes * 60000) {
      this.#reconcileDue = true;
      this.#lastReconcileAt = this.#now();
    }
  }

  /** 暴露给测试：当前游标水位（只读快照）。 */
  cursorOf(table: string): { cursor: string; cursorTs: number; lastKey: unknown[] | null } | null {
    const rt = this.#cursors.get(table);
    if (!rt) return null;
    return { cursor: rt.cursor, cursorTs: rt.cursorTs, lastKey: rt.lastKey };
  }
}

/** 工厂：state.ts 建完后端后挂一份，enabled 才返回实例。 */
export function createPgMirror(opts: PgMirrorOptions): PgMirror {
  return new PgMirror(opts);
}
