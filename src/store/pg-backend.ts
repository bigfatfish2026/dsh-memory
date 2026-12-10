/**
 * pg 后端（2026-12-03，t-mx6yige1-mj9f）：按 src/store/backend.ts 的契约实现。
 *
 * 结构：
 *   - 原语与仓储 SQL 都写在这一层，业务模块一行不改；
 *   - 真正的 pg 连接在 worker 里（见 pg-bridge.ts / pg-worker.ts），这里是同步门面；
 *   - `connect()` 返回一个 DatabaseSync 形状的同步壳（prepare/exec/isTransaction），
 *     现有 192 处 backendOf(db) 与少量直接 prepare 的代码照旧能跑。
 *
 * 进度（2026-12-03 第一版）：meta / memories / vectors / entities / links 已搬；
 * people / queues / tidy 只给了守卫与桩，discards 已搬。未实现的方法统一抛
 * `pg 后端未实现：<repo>.<method>`，守卫类（hasXxx）按 false 处理，让对应功能显式关闭
 * 而不是半跑。
 */
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';
import { createPgBridge, PgBridge } from './pg-bridge.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from './pg-mirror.js';
import { writePgSnapshot } from './pg-snapshot.js';
import type {
  DatabaseBackend, DiscardRepository, EntityRepository, LinkRepository, MemoryRepository, MetaRepository,
  PersonRepository, QueueRepository, TidyRepository, VectorRepository,
} from './backend.js';
import type { Row, VectorHit } from './types.js';

export interface CreatePgBackendOptions {
  host?: string;
  port?: number;
  database?: string;
  user?: string;
  schema?: string;
  passwordFile?: string;
  /** 测试/诊断用：直接给密码，优先于 passwordFile。值不进日志。 */
  password?: string | null;
  timeoutMs?: number;
  dim?: number;
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

function ident(name: string): string {
  if (!IDENT_RE.test(name)) throw new Error(`非法标识符：${name}`);
  return `"${name}"`;
}

function cols(list: string[]): string {
  return list.map(ident).join(', ');
}

function countOf(value: unknown): number {
  const row = value as { n?: unknown; c?: unknown } | undefined;
  const n = Number(row?.n ?? row?.c ?? 0);
  return Number.isFinite(n) ? n : 0;
}

/** pg 读回的 bytea 是 Buffer；sqlite 是 Uint8Array。统一成 Uint8Array。 */
function normalizeValue(value: unknown): unknown {
  if (Buffer.isBuffer(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  return value;
}

function normalizeRow(row: Row): Row {
  const out: Row = {};
  for (const [k, v] of Object.entries(row)) out[k] = normalizeValue(v);
  return out;
}

function normalizeRows(rows: unknown): Row[] {
  return (Array.isArray(rows) ? rows : []).map((r) => normalizeRow(r as Row));
}

/** number[]/Float32Array → pgvector 文本；不给 pg 驱动猜类型。 */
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

/** 桩：没搬的方法统一抛错；守卫方法在 overrides 里显式给。 */
function stubRepo<T extends object>(name: string, overrides: Partial<T>): T {
  return new Proxy(overrides as T, {
    get(target, prop) {
      if (prop in target) return (target as Record<PropertyKey, unknown>)[prop];
      if (typeof prop !== 'string' || prop === 'then') return undefined;
      return () => { throw new Error(`pg 后端未实现：${name}.${prop}`); };
    },
  });
}

/** sqlite 的 ? 换成 pg 的 $n（现有直接 prepare 的 SQL 全是简单占位符）。 */
function dollarSql(sql: string): string {
  let n = 0;
  return sql.replace(/\?/g, () => `$${++n}`);
}

class PgSyncDb {
  readonly #bridge: PgBridge;
  #txDepth = 0;

  constructor(bridge: PgBridge) {
    this.#bridge = bridge;
  }

  get isTransaction(): boolean { return this.#txDepth > 0; }

  prepare(sql: string) {
    const text = dollarSql(String(sql));
    const bridge = this.#bridge;
    return {
      get: (...params: unknown[]) => bridge.query(text, params, 'get').rows ?? undefined,
      all: (...params: unknown[]) => normalizeRows(bridge.query(text, params, 'all').rows),
      run: (...params: unknown[]) => {
        const result = bridge.query(text, params, 'run');
        return { changes: Number(result.changes) || 0, lastInsertRowid: result.lastInsertRowid ?? 0 };
      },
    };
  }

  exec(sql: string): void {
    for (const part of String(sql).split(';').map((s) => s.trim()).filter(Boolean)) {
      if (/^PRAGMA\b/i.test(part)) continue;
      const stmt = part.replace(/^BEGIN\s+IMMEDIATE$/i, 'BEGIN');
      if (/^BEGIN$/i.test(stmt)) { this.#bridge.tx('begin'); this.#txDepth += 1; continue; }
      if (/^COMMIT$/i.test(stmt)) { this.#bridge.tx('commit'); this.#txDepth = Math.max(0, this.#txDepth - 1); continue; }
      if (/^ROLLBACK$/i.test(stmt)) { this.#bridge.tx('rollback'); this.#txDepth = Math.max(0, this.#txDepth - 1); continue; }
      const sp = /^SAVEPOINT\s+([A-Za-z_][A-Za-z0-9_]*)$/i.exec(stmt);
      if (sp) { this.#bridge.tx('savepoint', sp[1]); continue; }
      const rel = /^RELEASE(?:\s+SAVEPOINT)?\s+([A-Za-z_][A-Za-z0-9_]*)$/i.exec(stmt);
      if (rel) { this.#bridge.tx('release', rel[1]); continue; }
      const rto = /^ROLLBACK\s+TO(?:\s+SAVEPOINT)?\s+([A-Za-z_][A-Za-z0-9_]*)$/i.exec(stmt);
      if (rto) { this.#bridge.tx('rollbackTo', rto[1]); continue; }
      this.#bridge.exec(stmt);
    }
  }

  close(): void { /* 连接归后端所有 */ }

  /** 给后端用：事务开合走同一个计数。 */
  tx(delta: number): void { this.#txDepth = Math.max(0, this.#txDepth + delta); }
}

export function createPgBackend(options: CreatePgBackendOptions = {}): DatabaseBackend {
  const settings = {
    host: options.host ?? DEFAULT_PG_MIRROR.host,
    port: Number(options.port ?? DEFAULT_PG_MIRROR.port),
    database: options.database ?? DEFAULT_PG_MIRROR.database,
    user: options.user ?? DEFAULT_PG_MIRROR.user,
    schema: options.schema ?? DEFAULT_PG_MIRROR.schema,
    passwordFile: options.passwordFile ?? DEFAULT_PG_MIRROR.passwordFile,
  };
  const location = `pg://${settings.host}:${settings.port}/${settings.database}#${settings.schema}`;
  const tbl = (name: string) => `${ident(settings.schema)}.${ident(name)}`;

  let bridge: PgBridge | null = null;
  let shim: PgSyncDb | null = null;
  let dim = Number(options.dim) || 0;
  let vecDimLoaded = 0;

  function password(): string {
    if (options.password) return options.password;
    const value = readPasswordFile(settings.passwordFile);
    if (!value) throw new Error(`pg 密码文件读不到 POSTGRES_PASSWORD：${settings.passwordFile}`);
    return value;
  }

  function getBridge(): PgBridge {
    if (!bridge) {
      bridge = createPgBridge({ ...settings, password: password() }, { timeoutMs: options.timeoutMs });
    }
    return bridge;
  }

  function getShim(): PgSyncDb {
    getBridge();
    if (!shim) shim = new PgSyncDb(bridge!);
    return shim;
  }

  function open(): DatabaseSync {
    getBridge().call('connect');
    return getShim() as unknown as DatabaseSync;
  }

  function query(sql: string, params: unknown[] = [], mode: 'all' | 'get' | 'run' = 'all') {
    return getBridge().query(sql, params, mode);
  }

  function all(sql: string, params: unknown[] = []): Row[] {
    return normalizeRows(query(sql, params, 'all').rows);
  }

  function one(sql: string, params: unknown[] = []): Row | undefined {
    const row = query(sql, params, 'get').rows as Row | null | undefined;
    return row ? normalizeRow(row) : undefined;
  }

  function run(sql: string, params: unknown[] = []): number {
    return Number(query(sql, params, 'run').changes) || 0;
  }

  function tableExists(name: string): boolean {
    const out = getBridge().call<{ ok: boolean }>('introspect', { kind: 'table', name });
    return Boolean(out?.ok);
  }

  function tableSql(): string | undefined {
    // pg 没有 sqlite_master；只有 queues.ensurePendingKinds 用它，pg 侧 CHECK 由迁移时建好
    return undefined;
  }

  function columnNames(table: string): string[] {
    const out = getBridge().call<{ rows: Array<{ name: string }> }>('introspect', { kind: 'columns', name: table });
    return (out?.rows ?? []).map((r) => String(r.name));
  }

  function transaction<T>(fn: (db: DatabaseSync) => T): T {
    const d = open();
    getBridge().tx('begin');
    (d as unknown as PgSyncDb).tx(1);
    try {
      const out = fn(d);
      getBridge().tx('commit');
      (d as unknown as PgSyncDb).tx(-1);
      return out;
    } catch (error) {
      try { getBridge().tx('rollback'); } catch { /* worker 没了交给重建 */ }
      (d as unknown as PgSyncDb).tx(-1);
      throw error;
    }
  }

  function readTransaction<T>(fn: () => T): T {
    open();
    getBridge().tx('begin');
    try {
      const out = fn();
      getBridge().tx('commit');
      return out;
    } catch (error) {
      try { getBridge().tx('rollback'); } catch { /* 同上 */ }
      throw error;
    }
  }

  function checkpoint(): void {
    try { getBridge().exec('CHECKPOINT'); } catch { /* pg 权限/事务里都可能失败，忽略 */ }
  }

  function integrityCheck(): string {
    try {
      const row = one('SELECT 1 AS ok');
      return row ? 'ok' : 'unknown';
    } catch (error) {
      return `check failed: ${(error as { message?: string })?.message || String(error)}`;
    }
  }

  async function backupTo(dstPath: string): Promise<void> {
    // pg 没有 sqlite 在线备份 API：导一份 sqlite 快照（含正文 + vec0 向量），
    // 产物与切 pg 前的 -memory.db 同口径，能直接拿 sqlite 打开恢复。
    // 2026-12-10 批次 3b：原来写 {backend:'pg'} JSON 占位，产物不可恢复。
    await writePgSnapshot(dstPath);
  }

  /* ────────────────────────────── meta ────────────────────────────── */

  const meta: MetaRepository = {
    hasTable: () => tableExists('meta'),
    get(key) {
      return one(`SELECT "value" FROM ${tbl('meta')} WHERE "key" = $1`, [String(key)]);
    },
    value(key) {
      return this.get(key)?.value;
    },
    set(key, value) {
      run(`INSERT INTO ${tbl('meta')}("key","value") VALUES ($1,$2)
           ON CONFLICT ("key") DO UPDATE SET "value" = excluded."value"`, [String(key), value as SQLInputValue]);
    },
    rowCount(table) {
      if (!IDENT_RE.test(table)) return 0;
      return countOf(one(`SELECT count(*) AS n FROM ${tbl(table)}`));
    },
    memoryCount() {
      return this.rowCount('memories');
    },
    maxRowSeq() {
      return Number(one(`SELECT COALESCE(MAX("rowSeq"),0) AS n FROM ${tbl('memories')}`)?.n) || 0;
    },
  };

  /* ────────────────────────────── memories ────────────────────────────── */

  const memories: MemoryRepository = {
    columns() { return columnNames('memories'); },
    hasColumn(name) { return this.columns().includes(name); },
    loadAll(columns) {
      return all(`SELECT ${cols(columns)} FROM ${tbl('memories')} ORDER BY "rowSeq", "id"`);
    },
    upsert(row, columns) {
      const updates = columns.filter((c) => c !== 'id').map((c) => `${ident(c)} = excluded.${ident(c)}`).join(', ');
      run(`INSERT INTO ${tbl('memories')} (${cols(columns)})
           VALUES (${columns.map((_, i) => `$${i + 1}`).join(', ')})
           ON CONFLICT ("id") DO UPDATE SET ${updates || '"id" = excluded."id"'}`, columns.map((c) => row[c] ?? null));
    },
    allocRowSeq() {
      return Number(one(`SELECT COALESCE(MAX("rowSeq"),0) + 1 AS n FROM ${tbl('memories')}`)?.n) || 1;
    },
    rowSeqOf(id) {
      const row = one(`SELECT "rowSeq" FROM ${tbl('memories')} WHERE "id" = $1`, [String(id)]);
      return row ? Number(row.rowSeq) : null;
    },
    count() { return meta.memoryCount(); },
    countActive() {
      return countOf(one(`SELECT count(*) AS n FROM ${tbl('memories')} WHERE coalesce("status",'') IN ('','active')`));
    },
    findById(id, columns) {
      return one(`SELECT ${cols(columns)} FROM ${tbl('memories')} WHERE "id" = $1`, [String(id)]);
    },
    findByIds(ids, columns) {
      const list = ids.map(String);
      if (!list.length) return [];
      return all(`SELECT ${cols(columns)} FROM ${tbl('memories')} WHERE "id" = ANY($1::text[])`, [list]);
    },
    rowsByIds(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      return all(`SELECT * FROM ${tbl('memories')} WHERE "id" = ANY($1::text[])`, [list]);
    },
    rowsBySource(source, columns) {
      return all(`SELECT ${cols(columns)} FROM ${tbl('memories')} WHERE "source" = $1 ORDER BY "rowSeq"`, [String(source)]);
    },
    gateRows() {
      return all(`SELECT "id","text","entities","ts","status" FROM ${tbl('memories')}`) as unknown as Array<{
        id: string; text: string; entities: string | null; ts: string | null; status: string | null;
      }>;
    },
    allIdText() {
      return all(`SELECT "id","text" FROM ${tbl('memories')}`) as unknown as Array<{ id: string; text: string }>;
    },
    allIdTextStatus() {
      return all(`SELECT "id","text","status" FROM ${tbl('memories')}`) as unknown as Array<{ id: string; text: string; status: string | null }>;
    },
    textById(id) {
      const row = one(`SELECT "text" FROM ${tbl('memories')} WHERE "id" = $1`, [String(id)]);
      return row ? String(row.text ?? '') : null;
    },
    statusById(id) {
      const row = one(`SELECT "status" FROM ${tbl('memories')} WHERE "id" = $1`, [String(id)]);
      return row ? String(row.status ?? '') : null;
    },
    setStatus(id, status, reason, updatedAt) {
      return run(`UPDATE ${tbl('memories')} SET "status"=$1, "reason"=$2, "updatedAt"=$3 WHERE "id"=$4`,
        [status, reason, updatedAt, String(id)]);
    },
    setStatusIf(id, expected, status, reason, updatedAt) {
      return run(`UPDATE ${tbl('memories')} SET "status"=$1, "reason"=$2, "updatedAt"=$3 WHERE "id"=$4 AND "status"=$5`,
        [status, reason, updatedAt, String(id), expected]);
    },
    writeReview(record) {
      const extra = record.extra && Object.keys(record.extra).length ? JSON.stringify(record.extra) : null;
      run(`UPDATE ${tbl('memories')} SET "status"=$1, "reason"=$2, "updatedAt"=$3, "extra"=$4 WHERE "id"=$5`,
        [String(record.status || 'active'), String(record.reason || ''), String(record.updatedAt || ''), extra, String(record.id)]);
    },
    reviewObservation(id, input) {
      return run(`UPDATE ${tbl('memories')} SET "status"=$1, "reason"=$2, "validTo"=$3, "updatedAt"=$4, "extra"=$5
                  WHERE "id"=$6 AND lower("status") = 'pending_review'`,
      [input.status, input.reason, input.validTo, input.updatedAt,
        input.extra && Object.keys(input.extra).length ? JSON.stringify(input.extra) : null, String(id)]);
    },
    rowsByTypeStatus(type, statuses) {
      const list = statuses.map((s) => s.toLowerCase());
      if (!list.length) return [];
      return all(`SELECT * FROM ${tbl('memories')} WHERE "type" = $1 AND lower("status") = ANY($2::text[])`, [String(type), list]);
    },
    activeIdsOf(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      return all(`SELECT "id","status" FROM ${tbl('memories')} WHERE "id" = ANY($1::text[])`, [list])
        .filter((row) => String(row.status || 'active').toLowerCase() === 'active')
        .map((row) => String(row.id));
    },
    listFiltered({ status = null, type = null, limit = null, columns }) {
      const where: string[] = [];
      const args: unknown[] = [];
      if (status !== null && status !== undefined && status !== '') {
        where.push(`COALESCE(NULLIF("status", ''), 'active') = $${args.length + 1}`);
        args.push(String(status));
      }
      if (type !== null && type !== undefined && type !== '') {
        where.push(`"type" = $${args.length + 1}`);
        args.push(String(type));
      }
      let sql = `SELECT ${cols(columns)} FROM ${tbl('memories')}`;
      if (where.length) sql += ` WHERE ${where.join(' AND ')}`;
      sql += ' ORDER BY "rowSeq" ASC';
      if (Number.isFinite(limit) && (limit as number) >= 0) {
        sql += ` LIMIT $${args.length + 1}`;
        args.push(Math.trunc(limit as number));
      }
      return all(sql, args);
    },
    countFiltered({ status = null, type = null }) {
      const where: string[] = [];
      const args: unknown[] = [];
      if (status !== null && status !== undefined && status !== '') {
        where.push(`COALESCE(NULLIF("status", ''), 'active') = $${args.length + 1}`);
        args.push(String(status));
      }
      if (type !== null && type !== undefined && type !== '') {
        where.push(`"type" = $${args.length + 1}`);
        args.push(String(type));
      }
      let sql = `SELECT count(*) AS c FROM ${tbl('memories')}`;
      if (where.length) sql += ` WHERE ${where.join(' AND ')}`;
      return countOf(one(sql, args));
    },
    valueOf(id, column) {
      if (!IDENT_RE.test(column)) return undefined;
      const row = one(`SELECT ${ident(column)} AS v FROM ${tbl('memories')} WHERE "id" = $1`, [String(id)]);
      return row?.v;
    },
  };

  /* ────────────────────────────── links ────────────────────────────── */

  const links: LinkRepository = {
    hasTable: () => tableExists('memory_link'),
    targetActive(id) {
      const row = one(`SELECT "status" FROM ${tbl('memories')} WHERE "id" = $1`, [String(id)]);
      return row ? String(row.status || 'active').toLowerCase() === 'active' : false;
    },
    evidenceOf(observationId) {
      return all(`SELECT "dst" FROM ${tbl('memory_link')} WHERE "src"=$1 AND "rel"='derived_from'`, [String(observationId)])
        .map((r) => String(r.dst));
    },
    insertEdge(input) {
      try {
        return run(`INSERT INTO ${tbl('memory_link')}("src","dst","rel","origin","attr_key","ts","created_ts")
                    VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
        [input.src, input.dst, input.rel, input.origin, input.attrKey ?? '', input.ts ?? '', Number(input.createdTs) || 0]);
      } catch {
        return 0;
      }
    },
    delete(observationId, evidenceId, rel) {
      return run(`DELETE FROM ${tbl('memory_link')} WHERE "src"=$1 AND "dst"=$2 AND "rel"=$3`,
        [observationId, evidenceId, rel]);
    },
    move(observationId, from, to, rel) {
      return run(`UPDATE ${tbl('memory_link')} SET "dst"=$1 WHERE "src"=$2 AND "dst"=$3 AND "rel"=$4`,
        [to, observationId, from, rel]);
    },
    deleteOf(observationId) {
      return run(`DELETE FROM ${tbl('memory_link')} WHERE "src"=$1 AND "rel"='derived_from'`, [observationId]);
    },
    observationsOf(evidenceIds, rel) {
      const list = evidenceIds.map(String);
      if (!list.length) return [];
      return all(`SELECT DISTINCT "src" FROM ${tbl('memory_link')} WHERE "dst" = ANY($1::text[]) AND "rel"=$2`, [list, rel])
        .map((r) => String(r.src));
    },
    touching(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      return all(`SELECT "src","dst","rel" FROM ${tbl('memory_link')} WHERE "src" = ANY($1::text[]) OR "dst" = ANY($1::text[])`, [list]) as unknown as Array<{
        src: string; dst: string; rel: string;
      }>;
    },
    edgesOf(src, rel) {
      return all(`SELECT "dst","origin" FROM ${tbl('memory_link')} WHERE "src"=$1 AND "rel"=$2`, [src, rel]) as unknown as Array<{
        dst: string; origin: string;
      }>;
    },
    deleteMatching(src, dst, rel, origin) {
      if (origin === undefined || origin === null) {
        return run(`DELETE FROM ${tbl('memory_link')} WHERE "src"=$1 AND "dst"=$2 AND "rel"=$3`, [src, dst, rel]);
      }
      return run(`DELETE FROM ${tbl('memory_link')} WHERE "src"=$1 AND "dst"=$2 AND "rel"=$3 AND "origin"=$4`, [src, dst, rel, origin]);
    },
    evidenceRows(observationIds) {
      const list = observationIds.map(String);
      if (!list.length) return [];
      return all(`SELECT * FROM ${tbl('memory_link')} WHERE "src" = ANY($1::text[]) AND "rel"='derived_from'`, [list]);
    },
  };

  /* ────────────────────────────── entities ────────────────────────────── */

  const entities: EntityRepository = {
    findByNorm(norm) {
      return one(`SELECT "id","norm","display","etype","status","mem_count" FROM ${tbl('entities')} WHERE "norm"=$1`, [String(norm)]);
    },
    findByNorms(norms) {
      const list = norms.map(String);
      if (!list.length) return [];
      return all(`SELECT "id","norm","display","etype" FROM ${tbl('entities')} WHERE "norm" = ANY($1::text[])`, [list]);
    },
    findById(id) {
      return one(`SELECT "id","norm","display","etype","status","mem_count" FROM ${tbl('entities')} WHERE "id"=$1`, [Number(id)]);
    },
    idByNorm(norm) {
      const row = one(`SELECT "id" FROM ${tbl('entities')} WHERE "norm"=$1`, [String(norm)]);
      return row ? Number(row.id) : null;
    },
    etypeByNorm(norm) {
      return String(one(`SELECT "etype" FROM ${tbl('entities')} WHERE "norm"=$1`, [String(norm)])?.etype ?? '');
    },
    normById(id) {
      return String(one(`SELECT "norm" FROM ${tbl('entities')} WHERE "id"=$1`, [Number(id)])?.norm ?? '');
    },
    upsert({ norm, display, etype, now, attrs = {} }) {
      run(`INSERT INTO ${tbl('entities')}("norm","display","etype","attrs","first_seen","last_seen","mem_count","status")
           VALUES ($1,$2,$3,$4,$5,$6,0,'active') ON CONFLICT ("norm") DO NOTHING`,
      [String(norm), String(display), String(etype), JSON.stringify(attrs), Number(now), Number(now)]);
      return this.idByNorm(norm) ?? 0;
    },
    touch(id, at) {
      run(`UPDATE ${tbl('entities')} SET "last_seen"=$1 WHERE "id"=$2`, [Number(at), Number(id)]);
    },
    setStatus(id, status, at) {
      return run(`UPDATE ${tbl('entities')} SET "status"=$1, "last_seen"=$2 WHERE "id"=$3`, [String(status), Number(at), Number(id)]);
    },
    bumpMemCount(id, delta = 1) {
      return run(`UPDATE ${tbl('entities')} SET "mem_count" = GREATEST(0, COALESCE("mem_count", 0) + $1) WHERE "id"=$2`,
        [Number(delta), Number(id)]);
    },
    mountKeysOfMemory(memoryId) {
      try {
        const rows = all(`SELECT DISTINCT e."norm" AS "norm" FROM ${tbl('memory_entity')} me
                            JOIN ${tbl('entities')} e ON e."id" = me."entity_id"
                           WHERE me."memory_id"=$1`, [String(memoryId)]);
        return [...new Set(rows.map((r) => String(r.norm)).filter(Boolean))];
      } catch { return []; }
    },
    memoryIdsOfEntity(entityId) {
      try {
        return all(`SELECT DISTINCT "memory_id" FROM ${tbl('memory_entity')} WHERE "entity_id"=$1`, [Number(entityId)])
          .map((r) => String(r.memory_id));
      } catch { return []; }
    },
    mountCount(entityId) {
      try { return countOf(one(`SELECT count(*) AS "n" FROM ${tbl('memory_entity')} WHERE "entity_id"=$1`, [Number(entityId)])); } catch { return 0; }
    },
    hasOriginColumn() {
      return columnNames('memory_entity').includes('origin');
    },
    insertMount({ memoryId, entityId, role, ts, attrs, origin }) {
      try {
        if (one(`SELECT 1 AS ok FROM ${tbl('memory_entity')} WHERE "memory_id"=$1 AND "entity_id"=$2`, [String(memoryId), Number(entityId)])) return false;
      } catch { /* 表不在下面 INSERT 会自己炸 */ }
      const withOrigin = this.hasOriginColumn();
      const sql = withOrigin
        ? `INSERT INTO ${tbl('memory_entity')}("memory_id","entity_id","role","ts","status","attrs","version","prev_memory_id","origin")
           VALUES ($1,$2,$3,$4,'active',$5,0,'',$6) ON CONFLICT DO NOTHING`
        : `INSERT INTO ${tbl('memory_entity')}("memory_id","entity_id","role","ts","status","attrs","version","prev_memory_id")
           VALUES ($1,$2,$3,$4,'active',$5,0,'') ON CONFLICT DO NOTHING`;
      const args = withOrigin
        ? [String(memoryId), Number(entityId), role, String(ts || ''), JSON.stringify(attrs || {}), String(origin || '')]
        : [String(memoryId), Number(entityId), role, String(ts || ''), JSON.stringify(attrs || {})];
      return run(sql, args) === 1;
    },
    mountEntityIds(memoryId, origin = null) {
      try {
        const byOrigin = origin !== null && origin !== undefined;
        const rows = byOrigin
          ? all(`SELECT DISTINCT "entity_id" FROM ${tbl('memory_entity')} WHERE "memory_id"=$1 AND "origin"=$2`, [String(memoryId), String(origin)])
          : all(`SELECT DISTINCT "entity_id" FROM ${tbl('memory_entity')} WHERE "memory_id"=$1`, [String(memoryId)]);
        return rows.map((r) => Number(r.entity_id)).filter(Number.isFinite);
      } catch { return []; }
    },
    deleteMounts(memoryId, origin = null) {
      try {
        const byOrigin = origin !== null && origin !== undefined;
        return byOrigin
          ? run(`DELETE FROM ${tbl('memory_entity')} WHERE "memory_id"=$1 AND "origin"=$2`, [String(memoryId), String(origin)])
          : run(`DELETE FROM ${tbl('memory_entity')} WHERE "memory_id"=$1`, [String(memoryId)]);
      } catch { return 0; }
    },
    activeMemoryCount() {
      try { return countOf(one(`SELECT count(*) AS "n" FROM ${tbl('memories')} WHERE coalesce("status",'') IN ('','active')`)); } catch { return 0; }
    },
    df(entityId) {
      try { return countOf(one(`SELECT count(*) AS "n" FROM ${tbl('memory_entity')} WHERE "entity_id"=$1`, [Number(entityId)])); } catch { return 0; }
    },
    normDisplayOf(entityId) {
      const row = one(`SELECT "norm","display" FROM ${tbl('entities')} WHERE "id"=$1`, [Number(entityId)]);
      return row ? { norm: String(row.norm || ''), display: String(row.display || '') } : undefined;
    },
    surfaceVersion() {
      try {
        const rows = all(`SELECT "key","value" FROM ${tbl('meta')} WHERE "key" IN ('entity_schema_version','entity_surface_epoch')`);
        const get = (k: string) => String(rows.find((r) => String(r.key) === k)?.value ?? '');
        const schema = get('entity_schema_version');
        const epoch = get('entity_surface_epoch');
        return epoch ? `${schema}:${epoch}` : schema;
      } catch { return ''; }
    },
    surfaceRows() {
      return all(`SELECT "surface","norm","entity_id" FROM ${tbl('entity_surface')}`);
    },
    touchSurface(surface, stamp) {
      run(`UPDATE ${tbl('entity_surface')} SET "count" = "count" + 1, "last_seen"=$1 WHERE "surface"=$2`, [String(stamp), String(surface)]);
    },
    insertSurface({ surface, norm, entityId, stamp, seedCount = 1 }) {
      const flag = String(norm).includes('/') && !String(norm).startsWith('@') ? 'path' : '';
      return run(`INSERT INTO ${tbl('entity_surface')}("surface","norm","entity_id","source","count","first_seen","last_seen","flag")
                  VALUES ($1,$2,$3,'gate',$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
      [String(surface), String(norm), Number(entityId), Number(seedCount) || 0, String(stamp), String(stamp), flag]);
    },
    bumpSurfaceCount(entityId, delta = -1) {
      const d = Number(delta) || 0;
      if (!d) return 0;
      try {
        const row = this.normDisplayOf(entityId);
        if (!row) return 0;
        const surface = String(row.display || row.norm).trim() || row.norm;
        return run(`UPDATE ${tbl('entity_surface')} SET "count" = GREATEST(0, COALESCE("count",0) + $1)
                     WHERE "surface"=$2 AND "entity_id"=$3`, [d, surface, Number(entityId)]);
      } catch { return 0; }
    },
    entityIssue({ memoryId, norm, raw, reason, detail, now = Date.now() }) {
      try {
        run(`INSERT INTO ${tbl('entity_issue')}("memory_id","entity_norm","raw_name","reason","detail","created_at")
             VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`,
        [String(memoryId), String(norm || ''), String(raw || ''), String(reason || ''), String(detail || ''), new Date(now).toISOString()]);
      } catch { /* 没有 entity_issue 表就算了 */ }
    },
    coarseWords() {
      return all(`SELECT e."id", e."norm", e."display", e."etype",
                         (SELECT count(*) FROM ${tbl('memory_entity')} me WHERE me."entity_id" = e."id") AS "df"
                    FROM ${tbl('entities')} e WHERE e."status" = 'active' ORDER BY "df" DESC, e."id"`);
    },
    linkCandidates(memoryId, limit) {
      return all(`SELECT m."id", m."text", m."ts", COUNT(DISTINCT me2."entity_id") AS "shared"
                    FROM ${tbl('memory_entity')} me1
                    JOIN ${tbl('memory_entity')} me2 ON me2."entity_id" = me1."entity_id" AND me2."memory_id" <> me1."memory_id"
                    JOIN ${tbl('memories')} m ON m."id" = me2."memory_id"
                   WHERE me1."memory_id" = $1
                     AND COALESCE(NULLIF(me2."status", ''), 'active') = 'active'
                     AND COALESCE(NULLIF(m."status", ''), 'active') = 'active'
                   GROUP BY m."id", m."text", m."ts" ORDER BY "shared" DESC, m."ts" DESC LIMIT $2`,
      [String(memoryId), Math.max(1, Number(limit) || 20)]);
    },
  };

  /* ────────────────────────────── vectors ────────────────────────────── */

  function ensureDim(): number {
    if (vecDimLoaded) return dim;
    vecDimLoaded = 1;
    try {
      const row = one(`SELECT "value" FROM ${tbl('meta')} WHERE "key"='dim'`);
      if (row?.value) dim = Number(row.value) || dim;
    } catch { /* 老库没 meta 也无所谓 */ }
    return dim;
  }

  const vectors: VectorRepository = {
    get dim() { return ensureDim(); },
    get rows() {
      try { return countOf(one(`SELECT count(*) AS "n" FROM ${tbl('vec_map')}`)); } catch { return 0; }
    },
    insert(id, vec) {
      const next = Number(one(`SELECT COALESCE(MAX("rowid"),0) + 1 AS "n" FROM ${tbl('vec_map')}`)?.n) || 1;
      run(`INSERT INTO ${tbl('vec_items')}("rowid","embedding") VALUES ($1,$2::vector)`, [next, vectorText(vec)]);
      run(`INSERT INTO ${tbl('vec_map')}("rowid","id") VALUES ($1,$2)`, [next, String(id)]);
      return next;
    },
    replace(id, vec) {
      this.remove([id]);
      return this.insert(id, vec);
    },
    remove(ids) {
      const list = (ids || []).map(String);
      if (!list.length) return 0;
      let n = 0;
      for (const id of list) {
        const row = one(`SELECT "rowid" FROM ${tbl('vec_map')} WHERE "id"=$1`, [id]);
        if (!row) continue;
        const rowid = Number(row.rowid);
        run(`DELETE FROM ${tbl('vec_items')} WHERE "rowid"=$1`, [rowid]);
        run(`DELETE FROM ${tbl('vec_map')} WHERE "rowid"=$1`, [rowid]);
        n += 1;
      }
      return n;
    },
    search(q, k, { allow = null } = {}): VectorHit[] {
      const query = q instanceof Float32Array ? q : Float32Array.from(q);
      const allowSet = allow === null || allow === undefined ? null : new Set([...allow].map(String));
      if (allowSet && allowSet.size === 0) return [];
      const total = this.rows;
      const ceiling = allowSet ? allowSet.size : (total || 1);
      const want = Math.max(1, Math.min(Math.trunc(k) || 1, ceiling));
      const params: unknown[] = [vectorText(query)];
      let where = '';
      if (allowSet) {
        params.push([...allowSet]);
        where = 'WHERE m."id" = ANY($2::text[])';
      }
      params.push(want);
      const limitRef = `$${params.length}`;
      const rows = all(`SELECT m."id" AS "id", 1 - (v."embedding" <=> $1::vector) AS "similarity"
                          FROM ${tbl('vec_items')} v JOIN ${tbl('vec_map')} m ON m."rowid" = v."rowid"
                          ${where}
                         ORDER BY v."embedding" <=> $1::vector LIMIT ${limitRef}`, params);
      return rows.map((r) => ({ id: String(r.id), similarity: Number(r.similarity) }));
    },
    viewAll() {
      const out = new Map<string, Float32Array>();
      const d = this.dim;
      for (const r of all(`SELECT m."id" AS "id", v."embedding"::text AS "emb"
                             FROM ${tbl('vec_items')} v JOIN ${tbl('vec_map')} m ON m."rowid" = v."rowid"`)) {
        const vec = parseVector(r.emb);
        if (!d || vec.length === d) out.set(String(r.id), vec);
      }
      return out;
    },
    gaps() {
      return {
        orphans: countOf(one(`SELECT count(*) AS "c" FROM ${tbl('vec_map')} v
                                LEFT JOIN ${tbl('memories')} m ON m."id" = v."id" WHERE m."id" IS NULL`)),
        missing: countOf(one(`SELECT count(*) AS "c" FROM ${tbl('memories')} m
                                LEFT JOIN ${tbl('vec_map')} v ON v."id" = m."id" WHERE v."id" IS NULL`)),
      };
    },
    memoryRowsWithVectors(columns) {
      return all(`SELECT ${columns.map((c) => `m.${ident(c)}`).join(', ')}, v."embedding"::text AS "embedding"
                    FROM ${tbl('memories')} m JOIN ${tbl('vec_map')} vm ON vm."id" = m."id"
                    JOIN ${tbl('vec_items')} v ON v."rowid" = vm."rowid"
                   ORDER BY m."rowSeq" ASC`).map((row) => ({ ...row, embedding: parseVector(row.embedding) }));
    },
    memoryRowsWithoutVectors(columns) {
      return all(`SELECT ${columns.map((c) => `m.${ident(c)}`).join(', ')}
                    FROM ${tbl('memories')} m LEFT JOIN ${tbl('vec_map')} vm ON vm."id" = m."id"
                   WHERE vm."id" IS NULL ORDER BY m."rowSeq" ASC`);
    },
    orphanVectors() {
      return all(`SELECT v."id" AS "id", i."embedding"::text AS "embedding", v."rowid" AS "vecRowid"
                    FROM ${tbl('vec_map')} v JOIN ${tbl('vec_items')} i ON i."rowid" = v."rowid"
                    LEFT JOIN ${tbl('memories')} m ON m."id" = v."id"
                   WHERE m."id" IS NULL ORDER BY v."rowid" ASC`)
        .map((row) => ({ ...row, embedding: parseVector(row.embedding) }));
    },
    checkpoint() { checkpoint(); },
    backupTo,
    close() {
      if (bridge) { try { bridge.close(); } catch { /* 忽略 */ } }
      bridge = null;
      shim = null;
    },
  };

  /* ────────────────────────────── 其余仓储：第一版桩 ────────────────────────────── */

  // 人物读侧（2026-12-10，批 1）：person-metrics / eval-person-resolve 走 openDb 切到 pg 后
  // 要读 person_* 三表 + entity_surface，原来这里只有三个守卫方法，跑起来报
  // 「pg 后端未实现：people.metrics / people.nameRows」。SQL 照 sqlite-backend.ts 的同名方法
  // 镜像，只把 json_extract 换成 pg 的 jsonb 运算符；写侧（recordName 等）还没搬，保持桩。
  const people = stubRepo<PersonRepository>('people', {
    indexVersion() {
      try {
        const row = one(
          `SELECT
             (SELECT value FROM ${tbl('meta')} WHERE key='person_schema_version') AS schema_version,
             (SELECT value FROM ${tbl('meta')} WHERE key='entity_surface_epoch') AS epoch,
             (SELECT count(*) FROM ${tbl('person_identifiers')}) AS ni,
             (SELECT coalesce(max(id), 0) FROM ${tbl('person_identifiers')}) AS mi,
             (SELECT count(*) FROM ${tbl('person_names')}) AS nn,
             (SELECT coalesce(max(id), 0) FROM ${tbl('person_names')}) AS mn,
             (SELECT count(*) FROM ${tbl('person_plays')}) AS np,
             (SELECT coalesce(max(id), 0) FROM ${tbl('person_plays')}) AS mp`,
        );
        if (!row) return null;
        return [
          String(row.schema_version ?? ''), String(row.epoch ?? ''),
          Number(row.ni), Number(row.mi), Number(row.nn), Number(row.mn), Number(row.np), Number(row.mp),
        ].join('|');
      } catch {
        return null;
      }
    },
    mergePairs() {
      try {
        return all(`SELECT src_entity, dst_entity FROM ${tbl('entity_merge')} WHERE undone_at=''`)
          .map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    entityStatus(id) {
      try {
        const row = one(`SELECT status FROM ${tbl('entities')} WHERE id=$1`, [Number(id)]);
        return row ? String(row.status ?? '') : null;
      } catch {
        return null;
      }
    },
    entityBrief(id) {
      return one(`SELECT id, norm, display, etype, status FROM ${tbl('entities')} WHERE id=$1`, [Number(id)]);
    },
    nameRows() {
      return all(
        `SELECT pn.id, pn.entity_id, pn.scope, pn.norm, pn.display, pn.kind, pn.evidence, pn.confidence,
                e.display AS entity_display, e.status AS entity_status
           FROM ${tbl('person_names')} pn
           LEFT JOIN ${tbl('entities')} e ON e.id = pn.entity_id`,
      );
    },
    identifierRows() {
      return all(
        `SELECT pi.entity_id, pi.namespace, pi.scope, pi.key, pi.source, pi.confidence, e.status AS entity_status
           FROM ${tbl('person_identifiers')} pi
           LEFT JOIN ${tbl('entities')} e ON e.id = pi.entity_id`,
      );
    },
    playRows() {
      return all(
        `SELECT p.entity_id, p.camp_id, p.role_norm, p.role_disp, p.source, p.confidence, e.status AS entity_status
           FROM ${tbl('person_plays')} p LEFT JOIN ${tbl('entities')} e ON e.id = p.entity_id ORDER BY p.id`,
      );
    },
    surfaceRowsWithStatus() {
      try {
        return all(
          `SELECT s.surface, s.norm, s.entity_id, e.status AS entity_status
             FROM ${tbl('entity_surface')} s LEFT JOIN ${tbl('entities')} e ON e.id = s.entity_id
            WHERE s.entity_id <> 0`,
        );
      } catch {
        return [];
      }
    },
    memoryIdsOfEntities(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const marks = list.map((_, i) => `$${i + 1}`).join(',');
        return all(`SELECT DISTINCT memory_id FROM ${tbl('memory_entity')} WHERE entity_id IN (${marks})`, list)
          .map((r) => String(r.memory_id ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    memCounts(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      const out = new Map<number, number>();
      if (!list.length) return out;
      try {
        const marks = list.map((_, i) => `$${i + 1}`).join(',');
        const rows = all(
          `SELECT entity_id, count(*) AS n FROM ${tbl('memory_entity')}
            WHERE entity_id IN (${marks}) GROUP BY entity_id`, list);
        for (const r of rows) out.set(Number(r.entity_id), Number(r.n ?? 0));
      } catch { /* 没 memory_entity 表就是 0 */ }
      return out;
    },
    metrics() {
      const count = (sql: string): number => { try { return countOf(one(sql)); } catch { return 0; } };
      return {
        ambiguous: count(`SELECT count(*) AS n FROM ${tbl('memory_entity')} WHERE attrs::jsonb ->> 'resolve' = 'ambiguous'`),
        needsConfirm: count(`SELECT count(*) AS n FROM ${tbl('memory_entity')}
                              WHERE attrs::jsonb ->> 'resolve' = 'hit_name'
                                AND (attrs::jsonb ->> 'resolve_confidence')::double precision <= 0.5`),
        personIssue: count(`SELECT count(*) AS n FROM ${tbl('entity_issue')} WHERE reason IN ('person_unresolved', 'person_ambiguous')`),
        resolved: count(`SELECT count(*) AS n FROM ${tbl('memory_entity')} me JOIN ${tbl('entities')} e ON e.id = me.entity_id
                          WHERE e.etype = 'person' AND me.attrs IS JSON AND me.attrs::jsonb ->> 'resolve' IS NOT NULL`),
        pendingNames: count(`SELECT count(*) AS n FROM ${tbl('person_names')} WHERE entity_id IS NULL`),
        persons: count(`SELECT count(*) AS n FROM ${tbl('entities')} WHERE etype = 'person' AND status = 'active'`),
      };
    },
    affectTableExists: () => tableExists('person_affect'),
  });

  const queues = stubRepo<QueueRepository>('queues', {
    hasObserveTaskTable: () => tableExists('observe_task'),
    // 守卫是真值，不是恒 false：与 kysely-pg / pg-queues 的异步实现同口径。
    // 恒 false 会让走同步壳的启动检查把已建好的表误判成「不在」（entity-queue 不挂就是这个）。
    hasCurateTables: () => tableExists('curate_queue') && tableExists('curate_run'),
    hasIngestTables: () => tableExists('ingest_files') && tableExists('pending_ops'),
  });

  const tidy = stubRepo<TidyRepository>('tidy', {
    hasPersonTables: () => false,
    applyStatements: () => ({ stmts: null, error: 'pg 后端未实现 tidy.applyStatements' }),
  });

  const discards: DiscardRepository = {
    insert({ text, sourceFile, verdict, reason }) {
      run(`INSERT INTO ${tbl('discards')}("text","source_file","verdict","reason","ts") VALUES ($1,$2,$3,$4,$5)`,
        [text, sourceFile, verdict, reason, new Date().toISOString()]);
    },
    record({ hash, text, matchedId, verdict, reason, sourceFile }) {
      const row = one(`INSERT INTO ${tbl('discards')}("candidate_hash","text","matched_id","verdict","reason","source_file","created_ts")
                       VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING "id"`,
      [String(hash), String(text), matchedId, verdict, reason, sourceFile, Date.now()]);
      return Number(row?.id) || 0;
    },
    count() {
      try { return countOf(one(`SELECT count(*) AS "n" FROM ${tbl('discards')}`)); } catch { return 0; }
    },
  };

  return {
    kind: 'pg',
    location,
    dbPath: location,
    connect: open,
    close() {
      if (bridge) { try { bridge.close(); } catch { /* 忽略 */ } }
      bridge = null;
      shim = null;
    },
    tableExists,
    tableSql,
    columnNames,
    exec(sql) {
      open();
      // 统一走同步壳：BEGIN/COMMIT/SAVEPOINT 才会推进 #txDepth，外层事务里再套
      // withNestedTransaction 才能正确判 isTransaction（走 bridge.exec 直发会让壳里
      // 以为不在事务里，内层 BEGIN 把外层 COMMIT 掉，之后 SAVEPOINT 落在事务外）。
      getShim().exec(sql);
    },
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
}
