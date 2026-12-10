/**
 * sqlite 后端实现：node:sqlite 的同步访问只在这里出现。
 *
 * 连接、PRAGMA、事务、备份、各表仓储都从这一份实现里出；业务模块通过
 * `backendOf(db)` 或 `createSqliteBackend()` 拿契约，不再自己 prepare/exec。
 *
 * `backendOf` 的兼容面：测试和旧代码手里还是裸 DatabaseSync，这里按连接做缓存，
 * 同一连接永远拿到同一个后端，不会多开库、也不会多一份事务边界。
 */
import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync, backup } from 'node:sqlite';
import type { SQLInputValue, StatementSync } from 'node:sqlite';
import { withTransaction } from '../shared/tx.js';
import { createTidyRepository } from './sqlite-tidy.js';
import type {
  DatabaseBackend, DiscardRepository, EntityRepository, LinkRepository, MemoryRepository, MetaRepository, PersonRepository, QueueRepository,
  VectorRepository,
} from './backend.js';
import type { Row } from './types.js';
import type { LedgerCounts, LedgerId, LedgerRow } from '../ledger.js';

/** createSqliteBackend 的注入面。 */
export interface CreateSqliteBackendOptions {
  dbPath?: string;
  /** 外部已有连接（store / 测试）：后端不负责打开，也不改 PRAGMA。 */
  connection?: DatabaseSync | null;
  readOnly?: boolean;
  allowExtension?: boolean;
  /** 打开连接时应用的 PRAGMA；外部连接传 false。 */
  pragmas?: boolean;
  /** 库文件不存在时的错误文案；函数可拿到路径自己拼。 */
  missingMessage?: (dbPath: string) => string;
  dim?: number;
  log?: ((line: string) => void) | null;
}

const BACKENDS = new WeakMap<DatabaseSync, DatabaseBackend>();

/** src/db 适配器壳上挂真后端的键；Symbol.for 免得 src/db 与这里互相 import。 */
export const BACKEND_KEY = Symbol.for('dsh.memory.backend');

function findVecExtension(): string {
  const candidates = [
    path.join(import.meta.dirname, '../../node_modules/sqlite-vec-linux-arm64/vec0.so'),
    path.join(process.cwd(), 'node_modules/sqlite-vec-linux-arm64/vec0.so'),
  ];
  for (const candidate of candidates) if (fs.existsSync(candidate)) return candidate;
  throw new Error(`找不到 vec0 扩展：${candidates.join(', ')}`);
}

function countOf(value: unknown): number {
  const row = value as { n?: unknown; c?: unknown } | undefined;
  const n = Number(row?.n ?? row?.c ?? 0);
  return Number.isFinite(n) ? n : 0;
}

/** 一个后端实例：连接按需打开，语句按 SQL 文本缓存（同一连接上可复用）。 */
export function createSqliteBackend(options: CreateSqliteBackendOptions = {}): DatabaseBackend {
  const dbPath = String(options.dbPath || ':memory:');
  const readOnly = Boolean(options.readOnly);
  let db: DatabaseSync | null = options.connection ?? null;
  const ownsDb = !options.connection;
  const statements = new Map<string, StatementSync>();

  function open(): DatabaseSync {
    if (db) return db;
    if (!readOnly && dbPath !== ':memory:' && !fs.existsSync(dbPath)) {
      const message = options.missingMessage
        ? options.missingMessage(dbPath)
        : `记忆库不存在：${dbPath}`;
      throw new Error(message);
    }
    db = new DatabaseSync(dbPath, {
      readOnly,
      allowExtension: Boolean(options.allowExtension),
    });
    if (options.pragmas !== false) {
      if (!readOnly) {
        db.exec('PRAGMA journal_mode = WAL;');
        db.exec('PRAGMA busy_timeout = 5000;');
        db.exec('PRAGMA synchronous = NORMAL;');
      } else {
        db.exec('PRAGMA busy_timeout = 5000;');
      }
    }
    return db;
  }

  function stmt(sql: string): StatementSync {
    let cached = statements.get(sql);
    if (!cached) {
      cached = open().prepare(sql);
      statements.set(sql, cached);
    }
    return cached;
  }

  function tableExists(name: string): boolean {
    try {
      return Boolean(stmt("SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name=?").get(name));
    } catch {
      return false;
    }
  }

  function tableSql(name: string): string | undefined {
    try {
      const row = stmt("SELECT sql FROM sqlite_master WHERE type='table' AND name=?").get(name) as { sql?: unknown } | undefined;
      return row?.sql === undefined || row.sql === null ? undefined : String(row.sql);
    } catch {
      return undefined;
    }
  }

  function columnNames(table: string): string[] {
    try {
      return (stmt(`PRAGMA table_info('${table.replace(/'/g, "''")}')`).all() as Row[])
        .map((r) => String(r.name));
    } catch {
      return [];
    }
  }

  function transaction<T>(fn: (d: DatabaseSync) => T): T {
    return withTransaction(open(), fn);
  }

  function readTransaction<T>(fn: () => T): T {
    const d = open();
    d.exec('BEGIN');
    try {
      const out = fn();
      d.exec('COMMIT');
      return out;
    } catch (error) {
      try { d.exec('ROLLBACK'); } catch { /* 连接坏了由 sqlite 自己回滚 */ }
      throw error;
    }
  }

  function checkpoint(): void {
    try { open().exec('PRAGMA wal_checkpoint(TRUNCATE);'); } catch { /* 忙就算了 */ }
  }

  function integrityCheck(): string {
    try {
      const row = stmt('PRAGMA integrity_check').get() as Row | undefined;
      return String(Object.values(row || {})[0] || 'unknown');
    } catch (error) {
      return `check failed: ${(error as Error)?.message || String(error)}`;
    }
  }

  async function backupTo(dstPath: string): Promise<void> {
    await backup(open(), dstPath);
    try {
      const target = new DatabaseSync(dstPath);
      target.exec('PRAGMA journal_mode = delete;');
      target.close();
    } catch { /* 转不动也无所谓，能读就行 */ }
    for (const suffix of ['-wal', '-shm']) {
      try { if (fs.existsSync(`${dstPath}${suffix}`)) fs.rmSync(`${dstPath}${suffix}`); } catch { /* 忽略 */ }
    }
  }

  const meta: MetaRepository = {
    hasTable: () => tableExists('meta'),
    get(key) {
      return stmt('SELECT value FROM meta WHERE key = ?').get(key) as Row | undefined;
    },
    value(key) {
      const row = this.get(key);
      return row?.value;
    },
    set(key, value) {
      stmt('INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value')
        .run(key, value as SQLInputValue);
    },
    rowCount(table) {
      return countOf(stmt(`SELECT count(*) AS n FROM ${table}`).get());
    },
    memoryCount() {
      return this.rowCount('memories');
    },
    maxRowSeq() {
      return Number((stmt('SELECT COALESCE(MAX(rowSeq), 0) AS n FROM memories').get() as Row | undefined)?.n) || 0;
    },
  };

  const memories: MemoryRepository = {
    columns() {
      return columnNames('memories');
    },
    hasColumn(name) {
      return this.columns().includes(name);
    },
    loadAll(columns) {
      return stmt(`SELECT ${columns.join(', ')} FROM memories ORDER BY rowSeq, id`).all() as Row[];
    },
    upsert(row, columns) {
      const sql = `INSERT INTO memories (${columns.join(', ')})
VALUES (${columns.map(() => '?').join(', ')})
ON CONFLICT(id) DO UPDATE SET ${columns.filter((c) => c !== 'id').map((c) => `${c}=excluded.${c}`).join(', ')}`;
      stmt(sql).run(...columns.map((c) => row[c] as SQLInputValue));
    },
    allocRowSeq() {
      return Number((stmt('SELECT COALESCE(MAX(rowSeq), 0) + 1 AS n FROM memories').get() as Row | undefined)?.n) || 1;
    },
    rowSeqOf(id) {
      const row = stmt('SELECT rowSeq FROM memories WHERE id = ?').get(String(id)) as Row | undefined;
      return row ? Number(row.rowSeq) : null;
    },
    count() {
      return meta.memoryCount();
    },
    countActive() {
      return countOf(stmt("SELECT count(*) AS n FROM memories WHERE coalesce(status,'') IN ('','active')").get());
    },
    findById(id, columns) {
      return stmt(`SELECT ${columns.join(', ')} FROM memories WHERE id = ?`).get(String(id)) as Row | undefined;
    },
    findByIds(ids, columns) {
      const list = ids.map(String);
      if (!list.length) return [];
      return stmt(`SELECT ${columns.join(', ')} FROM memories WHERE id IN (${list.map(() => '?').join(',')})`)
        .all(...list) as Row[];
    },
    rowsByIds(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      return stmt(`SELECT * FROM memories WHERE id IN (${list.map(() => '?').join(',')})`)
        .all(...list) as Row[];
    },
    rowsBySource(source, columns) {
      return stmt(`SELECT ${columns.join(', ')} FROM memories WHERE source = ? ORDER BY rowSeq, id`)
        .all(String(source)) as Row[];
    },
    allIdText() {
      return (stmt('SELECT id, text FROM memories').all() as Row[])
        .map((r) => ({ id: String(r.id), text: String(r.text ?? '') }));
    },
    allIdTextStatus() {
      return (stmt('SELECT id, text, status FROM memories').all() as Row[])
        .map((r) => ({ id: String(r.id), text: String(r.text ?? ''), status: r.status === null || r.status === undefined ? null : String(r.status) }));
    },
    gateRows() {
      return stmt('SELECT id, text, entities, ts, status FROM memories').all() as Array<{
        id: string; text: string; entities: string | null; ts: string | null; status: string | null;
      }>;
    },
    textById(id) {
      const row = stmt('SELECT text FROM memories WHERE id = ?').get(String(id)) as Row | undefined;
      return row ? String(row.text ?? '') : null;
    },
    statusById(id) {
      const row = stmt('SELECT status FROM memories WHERE id = ?').get(String(id)) as Row | undefined;
      return row ? String(row.status ?? '') : null;
    },
    setStatus(id, status, reason, updatedAt) {
      return Number(stmt('UPDATE memories SET status = ?, reason = ?, updatedAt = ? WHERE id = ?')
        .run(status, reason, updatedAt, String(id)).changes) || 0;
    },
    setStatusIf(id, expected, status, reason, updatedAt) {
      return Number(stmt('UPDATE memories SET status = ?, reason = ?, updatedAt = ? WHERE id = ? AND status = ?')
        .run(status, reason, updatedAt, String(id), expected).changes) || 0;
    },
    reviewObservation(id, input) {
      return Number(stmt(`UPDATE memories SET status = ?, reason = ?, validTo = ?, updatedAt = ?, extra = ?
                            WHERE id = ? AND lower(status) = 'pending_review'`)
        .run(input.status, input.reason, input.validTo, input.updatedAt,
          input.extra && Object.keys(input.extra).length ? JSON.stringify(input.extra) : null, String(id)).changes) || 0;
    },
    rowsByTypeStatus(type, statuses) {
      const list = statuses.map((s) => s.toLowerCase());
      if (!list.length) return [];
      try {
        return stmt(`SELECT * FROM memories WHERE type = ? AND lower(status) IN (${list.map(() => '?').join(',')})`)
          .all(String(type), ...list) as Row[];
      } catch {
        return [];
      }
    },
    listFiltered({ status = null, type = null, limit = null, columns }) {
      const where: string[] = [];
      const args: SQLInputValue[] = [];
      if (status !== null && status !== undefined && status !== '') {
        where.push("COALESCE(NULLIF(status, ''), 'active') = ?");
        args.push(String(status));
      }
      if (type !== null && type !== undefined && type !== '') {
        where.push('type = ?');
        args.push(String(type));
      }
      let sql = `SELECT ${columns.join(', ')} FROM memories`;
      if (where.length) sql += ` WHERE ${where.join(' AND ')}`;
      sql += ' ORDER BY rowSeq ASC';
      if (Number.isFinite(limit) && (limit as number) >= 0) {
        sql += ' LIMIT ?';
        args.push(Math.trunc(limit as number));
      }
      return stmt(sql).all(...args) as Row[];
    },
    countFiltered({ status = null, type = null }) {
      const where: string[] = [];
      const args: SQLInputValue[] = [];
      if (status !== null && status !== undefined && status !== '') {
        where.push("COALESCE(NULLIF(status, ''), 'active') = ?");
        args.push(String(status));
      }
      if (type !== null && type !== undefined && type !== '') {
        where.push('type = ?');
        args.push(String(type));
      }
      let sql = 'SELECT count(*) AS c FROM memories';
      if (where.length) sql += ` WHERE ${where.join(' AND ')}`;
      return countOf(stmt(sql).get(...args));
    },
    activeIdsOf(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      try {
        const rows = stmt(`SELECT id, status FROM memories WHERE id IN (${list.map(() => '?').join(',')})`)
          .all(...list) as Row[];
        return rows.filter((row) => String(row.status || 'active').toLowerCase() === 'active')
          .map((row) => String(row.id));
      } catch {
        return [];
      }
    },
    writeReview(record) {
      const extra = record.extra && Object.keys(record.extra).length ? JSON.stringify(record.extra) : null;
      stmt('UPDATE memories SET status = ?, reason = ?, updatedAt = ?, extra = ? WHERE id = ?')
        .run(String(record.status || 'active'), String(record.reason || ''),
          String(record.updatedAt || ''), extra, String(record.id));
    },
    valueOf(id, column) {
      if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(column)) return undefined;
      const row = stmt(`SELECT ${column} AS v FROM memories WHERE id = ?`).get(String(id)) as Row | undefined;
      return row?.v;
    },
  };

  const links: LinkRepository = {
    hasTable: () => tableExists('memory_link'),
    targetActive(id) {
      const row = stmt('SELECT id, status FROM memories WHERE id=?').get(String(id)) as Row | undefined;
      if (!row) return false;
      return String(row.status || 'active').toLowerCase() === 'active';
    },
    evidenceOf(observationId) {
      try {
        return (stmt("SELECT dst FROM memory_link WHERE src=? AND rel='derived_from' ORDER BY created_ts, dst").all(String(observationId)) as Row[])
          .map((r) => String(r.dst));
      } catch {
        return [];
      }
    },
    insertEdge({ src, dst, rel, origin, attrKey = '', ts = '', createdTs = Date.now() }) {
      // 老库没 memory_link 表：边是派生数据，正文照写。表在时写失败要往上抛，事务该回滚。
      if (!tableExists('memory_link')) return 0;
      const res = stmt(
        `INSERT OR IGNORE INTO memory_link(src, dst, rel, origin, attr_key, ts, created_ts)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
      ).run(String(src), String(dst), String(rel), String(origin), String(attrKey), String(ts), Number(createdTs));
      return Number(res.changes) || 0;
    },
    delete(observationId, evidenceId, rel) {
      if (!tableExists('memory_link')) return 0;
      return Number(stmt('DELETE FROM memory_link WHERE src = ? AND dst = ? AND rel = ?')
        .run(String(observationId), String(evidenceId), String(rel)).changes) || 0;
    },
    move(observationId, from, to, rel) {
      if (!tableExists('memory_link')) return 0;
      return Number(stmt('UPDATE memory_link SET dst = ? WHERE src = ? AND dst = ? AND rel = ?')
        .run(String(to), String(observationId), String(from), String(rel)).changes) || 0;
    },
    deleteOf(observationId) {
      try {
        return Number(stmt("DELETE FROM memory_link WHERE src=? AND rel='derived_from'").run(String(observationId)).changes) || 0;
      } catch {
        return 0;
      }
    },
    observationsOf(evidenceIds, rel) {
      const list = evidenceIds.map(String);
      if (!list.length) return [];
      try {
        const rows = stmt(`SELECT DISTINCT src FROM memory_link WHERE rel = ? AND dst IN (${list.map(() => '?').join(',')})`)
          .all(String(rel), ...list) as Row[];
        return [...new Set(rows.map((row) => String(row.src)).filter(Boolean))];
      } catch {
        return [];
      }
    },
    touching(ids) {
      const list = ids.map(String);
      if (!list.length) return [];
      try {
        const marks = list.map(() => '?').join(',');
        const rows = stmt(`SELECT src, dst, rel FROM memory_link WHERE src IN (${marks}) OR dst IN (${marks})`)
          .all(...list, ...list) as Row[];
        return rows.map((row) => ({ src: String(row.src), dst: String(row.dst), rel: String(row.rel) }));
      } catch {
        return [];
      }
    },
    evidenceRows(observationIds) {
      const list = observationIds.map(String);
      if (!list.length) return [];
      return stmt(`SELECT * FROM memory_link WHERE rel='derived_from' AND src IN (${list.map(() => '?').join(',')})`)
        .all(...list) as Row[];
    },
    edgesOf(src, rel) {
      try {
        return (stmt('SELECT dst, origin FROM memory_link WHERE src=? AND rel=?').all(String(src), String(rel)) as Row[])
          .map((row) => ({ dst: String(row.dst), origin: String(row.origin || '') }));
      } catch {
        return [];
      }
    },
    deleteMatching(src, dst, rel, origin = '') {
      if (!tableExists('memory_link')) return 0;
      const who = String(origin || '').trim();
      try {
        const res = who
          ? stmt('DELETE FROM memory_link WHERE src=? AND dst=? AND rel=? AND origin=?').run(String(src), String(dst), String(rel), who)
          : stmt('DELETE FROM memory_link WHERE src=? AND dst=? AND rel=?').run(String(src), String(dst), String(rel));
        return Number(res.changes) || 0;
      } catch {
        return 0;
      }
    },
  };

  const entities: EntityRepository = {
    findByNorm(norm) {
      return stmt('SELECT id, norm, display, etype, status, mem_count FROM entities WHERE norm = ?')
        .get(String(norm)) as Row | undefined;
    },
    findByNorms(norms) {
      const list = norms.map(String);
      if (!list.length) return [];
      try {
        return stmt(`SELECT id, norm, display, etype FROM entities WHERE norm IN (${list.map(() => '?').join(',')})`)
          .all(...list) as Row[];
      } catch {
        return [];
      }
    },
    findById(id) {
      return stmt('SELECT id, norm, display, etype, status, mem_count FROM entities WHERE id = ?')
        .get(Number(id)) as Row | undefined;
    },
    idByNorm(norm) {
      const row = stmt('SELECT id FROM entities WHERE norm = ?').get(String(norm)) as Row | undefined;
      return row ? Number(row.id) : null;
    },
    etypeByNorm(norm) {
      const row = stmt('SELECT etype FROM entities WHERE norm = ?').get(String(norm)) as Row | undefined;
      return String(row?.etype ?? '');
    },
    normById(id) {
      const row = stmt('SELECT norm FROM entities WHERE id = ?').get(Number(id)) as Row | undefined;
      return String(row?.norm ?? '');
    },
    upsert({ norm, display, etype, now, attrs = {} }) {
      stmt(`INSERT OR IGNORE INTO entities(norm, display, etype, attrs, first_seen, last_seen, mem_count, status)
            VALUES (?, ?, ?, ?, ?, ?, 0, 'active')`)
        .run(String(norm), String(display), String(etype), JSON.stringify(attrs), Number(now), Number(now));
      const row = stmt('SELECT id FROM entities WHERE norm = ?').get(String(norm)) as Row | undefined;
      return row ? Number(row.id) : 0;
    },
    touch(id, at) {
      stmt('UPDATE entities SET last_seen=? WHERE id=?').run(Number(at), Number(id));
    },
    setStatus(id, status, at) {
      return Number(stmt('UPDATE entities SET status=?, last_seen=? WHERE id=?')
        .run(String(status), Number(at), Number(id)).changes) || 0;
    },
    bumpMemCount(id, delta = 1) {
      return Number(stmt('UPDATE entities SET mem_count = max(0, coalesce(mem_count, 0) + ?) WHERE id = ?')
        .run(Number(delta), Number(id)).changes) || 0;
    },
    mountKeysOfMemory(memoryId) {
      try {
        const rows = stmt(`SELECT DISTINCT e.norm AS norm FROM memory_entity me JOIN entities e ON e.id = me.entity_id
                           WHERE me.memory_id = ?`).all(String(memoryId)) as Row[];
        return [...new Set(rows.map((r) => String(r.norm)).filter(Boolean))];
      } catch {
        return [];
      }
    },
    memoryIdsOfEntity(entityId) {
      try {
        return (stmt('SELECT DISTINCT memory_id FROM memory_entity WHERE entity_id=?').all(Number(entityId)) as Row[])
          .map((r) => String(r.memory_id));
      } catch {
        return [];
      }
    },
    mountCount(entityId) {
      try { return countOf(stmt('SELECT count(*) AS n FROM memory_entity WHERE entity_id=?').get(Number(entityId))); } catch { return 0; }
    },
    hasOriginColumn() {
      return columnNames('memory_entity').includes('origin');
    },
    insertMount({ memoryId, entityId, role, ts, attrs, origin }) {
      try {
        if (stmt('SELECT 1 AS ok FROM memory_entity WHERE memory_id=? AND entity_id=?')
          .get(String(memoryId), Number(entityId))) return false;
      } catch { /* 表不在下面 INSERT 会自己炸 */ }
      const withOrigin = this.hasOriginColumn();
      const sql = withOrigin
        ? `INSERT OR IGNORE INTO memory_entity(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id, origin)
           VALUES (?, ?, ?, ?, 'active', ?, 0, '', ?)`
        : `INSERT OR IGNORE INTO memory_entity(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id)
           VALUES (?, ?, ?, ?, 'active', ?, 0, '')`;
      const args = withOrigin
        ? [String(memoryId), Number(entityId), role, String(ts || ''), JSON.stringify(attrs || {}), String(origin || '')]
        : [String(memoryId), Number(entityId), role, String(ts || ''), JSON.stringify(attrs || {})];
      return Number(stmt(sql).run(...args).changes) === 1;
    },
    mountEntityIds(memoryId, origin = null) {
      try {
        const byOrigin = origin !== null && origin !== undefined;
        const rows = byOrigin
          ? stmt('SELECT DISTINCT entity_id FROM memory_entity WHERE memory_id=? AND origin=?').all(String(memoryId), String(origin)) as Row[]
          : stmt('SELECT DISTINCT entity_id FROM memory_entity WHERE memory_id=?').all(String(memoryId)) as Row[];
        return rows.map((r) => Number(r.entity_id)).filter(Number.isFinite);
      } catch {
        return [];
      }
    },
    deleteMounts(memoryId, origin = null) {
      try {
        const byOrigin = origin !== null && origin !== undefined;
        const res = byOrigin
          ? stmt('DELETE FROM memory_entity WHERE memory_id=? AND origin=?').run(String(memoryId), String(origin))
          : stmt('DELETE FROM memory_entity WHERE memory_id=?').run(String(memoryId));
        return Number(res.changes) || 0;
      } catch {
        return 0;
      }
    },
    activeMemoryCount() {
      try { return countOf(stmt("SELECT count(*) AS n FROM memories WHERE coalesce(status,'') IN ('','active')").get()); } catch { return 0; }
    },
    df(entityId) {
      try { return countOf(stmt('SELECT count(*) AS n FROM memory_entity WHERE entity_id=?').get(Number(entityId))); } catch { return 0; }
    },
    normDisplayOf(entityId) {
      const row = stmt('SELECT norm, display FROM entities WHERE id=?').get(Number(entityId)) as Row | undefined;
      return row ? { norm: String(row.norm || ''), display: String(row.display || '') } : undefined;
    },
    surfaceVersion() {
      try {
        const rows = stmt("SELECT key, value FROM meta WHERE key IN ('entity_schema_version','entity_surface_epoch')").all() as Row[];
        const get = (k: string): string => {
          const row = rows.find((r) => String(r.key) === k);
          return row ? String(row.value ?? '') : '';
        };
        const schema = get('entity_schema_version');
        const epoch = get('entity_surface_epoch');
        return epoch ? `${schema}:${epoch}` : schema;
      } catch {
        return '';
      }
    },
    surfaceRows() {
      return stmt('SELECT surface, norm, entity_id FROM entity_surface').all() as Row[];
    },
    touchSurface(surface, stamp) {
      stmt('UPDATE entity_surface SET count = count + 1, last_seen = ? WHERE surface = ?').run(String(stamp), String(surface));
    },
    insertSurface({ surface, norm, entityId, stamp, seedCount = 1 }) {
      const flag = String(norm).includes('/') && !String(norm).startsWith('@') ? 'path' : '';
      return Number(stmt(
        `INSERT OR IGNORE INTO entity_surface(surface, norm, entity_id, source, count, first_seen, last_seen, flag)
         VALUES (?, ?, ?, 'gate', ?, ?, ?, ?)`,
      ).run(String(surface), String(norm), Number(entityId), Number(seedCount) || 0, String(stamp), String(stamp), flag).changes) || 0;
    },
    bumpSurfaceCount(entityId, delta = -1) {
      const d = Number(delta) || 0;
      if (!d) return 0;
      try {
        const row = this.normDisplayOf(entityId);
        if (!row) return 0;
        const surface = String(row.display || row.norm).trim() || row.norm;
        return Number(stmt('UPDATE entity_surface SET count = max(0, coalesce(count, 0) + ?) WHERE surface = ? AND entity_id = ?')
          .run(d, surface, Number(entityId)).changes) || 0;
      } catch {
        return 0;
      }
    },
    linkCandidates(memoryId, limit) {
      return stmt(
        `SELECT m.id, m.text, m.ts, COUNT(DISTINCT me2.entity_id) AS shared
           FROM memory_entity me1
           JOIN memory_entity me2 ON me2.entity_id = me1.entity_id AND me2.memory_id <> me1.memory_id
           JOIN memories m ON m.id = me2.memory_id
          WHERE me1.memory_id = ?
            AND COALESCE(NULLIF(me2.status, ''), 'active') = 'active'
            AND COALESCE(NULLIF(m.status, ''), 'active') = 'active'
          GROUP BY m.id ORDER BY shared DESC, m.ts DESC LIMIT ?`,
      ).all(String(memoryId), Math.max(1, Number(limit) || 20)) as Row[];
    },
    coarseWords() {
      return stmt(`SELECT e.id, e.norm, e.display, e.etype,
                          (SELECT count(*) FROM memory_entity me WHERE me.entity_id = e.id) AS df
                     FROM entities e
                    WHERE e.status = 'active'
                    ORDER BY df DESC, e.id`).all() as Row[];
    },
    entityIssue({ memoryId, norm, raw, reason, detail, now = Date.now() }) {
      try {
        stmt(`INSERT OR IGNORE INTO entity_issue(memory_id, entity_norm, raw_name, reason, detail, created_at)
              VALUES (?, ?, ?, ?, ?, ?)`)
          .run(String(memoryId), String(norm || ''), String(raw || ''), String(reason || ''), String(detail || ''), new Date(now).toISOString());
      } catch {
        /* 没有 entity_issue 表就算了，别把队列搞死 */
      }
    },
  };

  const queues: QueueRepository = {
    hasObserveTaskTable: () => tableExists('observe_task'),
    observeTaskPending(now, limit) {
      try {
        return stmt(`SELECT entity_key, entity_id, status, version, reason, tries
                       FROM observe_task
                      WHERE status = 'pending' OR (status = 'leased' AND lease_until < ?)
                      ORDER BY enqueued_ts ASC, entity_key ASC LIMIT ?`)
          .all(Number(now), Number(limit)) as Row[];
      } catch {
        return [];
      }
    },
    observeTaskVersion(entityKey) {
      const row = stmt('SELECT version FROM observe_task WHERE entity_key = ?').get(String(entityKey)) as Row | undefined;
      return Number(row?.version ?? 0);
    },
    enqueueObserveTask({ entityKey, entityId, reason, now }) {
      const key = String(entityKey);
      const before = stmt('SELECT version FROM observe_task WHERE entity_key = ?').get(key) as Row | undefined;
      stmt(`INSERT INTO observe_task(entity_key, entity_id, status, version, lease_owner, lease_until,
                                     enqueued_ts, updated_ts, tries, last_error, reason)
            VALUES (?, ?, 'pending', 1, '', 0, ?, ?, 0, '', ?)
            ON CONFLICT(entity_key) DO UPDATE SET
              version = observe_task.version + 1, status = 'pending', lease_owner = '', lease_until = 0,
              updated_ts = excluded.updated_ts,
              entity_id = CASE WHEN excluded.entity_id <> '' THEN excluded.entity_id ELSE observe_task.entity_id END,
              reason = excluded.reason`)
        .run(key, String(entityId), Number(now), Number(now), String(reason));
      return { version: this.observeTaskVersion(key), created: !before };
    },
    markObserveSkipped(entityKey, version, now, message) {
      return Number(stmt(`UPDATE observe_task
                            SET status = 'done', lease_owner = '', lease_until = 0, updated_ts = ?, last_error = ?
                          WHERE entity_key = ? AND version = ?
                            AND (status = 'pending' OR (status = 'leased' AND lease_until < ?))`)
        .run(Number(now), String(message), String(entityKey), Number(version), Number(now)).changes) || 0;
    },
    leaseObserveTask({ entityKey, version, owner, leaseUntil, now }) {
      return Number(stmt(`UPDATE observe_task
                            SET status = 'leased', lease_owner = ?, lease_until = ?, updated_ts = ?,
                                version = version + CASE WHEN status = 'leased' THEN 1 ELSE 0 END
                          WHERE entity_key = ? AND version = ?
                            AND (status = 'pending' OR (status = 'leased' AND lease_until < ?))`)
        .run(String(owner), Number(leaseUntil), Number(now), String(entityKey), Number(version), Number(now)).changes) || 0;
    },
    completeObserveTask(entityKey, version, now, owner = undefined) {
      const ownerText = owner === undefined || owner === null ? null : String(owner);
      return Number(stmt(`UPDATE observe_task
                            SET status = 'done', lease_owner = '', lease_until = 0, updated_ts = ?, last_error = ''
                          WHERE entity_key = ? AND status = 'leased' AND version = ?
                            AND (? IS NULL OR lease_owner = ?)`)
        .run(Number(now), String(entityKey), Number(version), ownerText, ownerText).changes) || 0;
    },
    failObserveTask(entityKey, version, now, message, owner = undefined) {
      const ownerText = owner === undefined || owner === null ? null : String(owner);
      return Number(stmt(`UPDATE observe_task
                            SET status = 'pending', tries = tries + 1, last_error = ?, lease_owner = '', lease_until = 0,
                                updated_ts = ?
                          WHERE entity_key = ? AND version = ?
                            AND (? IS NULL OR lease_owner = ?)`)
        .run(String(message), Number(now), String(entityKey), Number(version), ownerText, ownerText).changes) || 0;
    },
    ingestFile(path) {
      try { return stmt('SELECT * FROM ingest_files WHERE path = ?').get(String(path)) as Row | null; } catch { return null; }
    },
    ingestFileLastAcked(path) {
      try {
        const row = stmt('SELECT last_acked_ts FROM ingest_files WHERE path = ?').get(String(path)) as Row | undefined;
        return Number(row?.last_acked_ts ?? 0);
      } catch { return 0; }
    },
    ingestFileCount() {
      try { return countOf(stmt('SELECT count(*) AS n FROM ingest_files').get()); } catch { return 0; }
    },
    pendingOp(id) {
      try { return stmt('SELECT * FROM pending_ops WHERE id = ?').get(Number(id)) as Row | undefined; } catch { return undefined; }
    },
    pendingOpStatusAttempts(id) {
      try {
        const row = stmt('SELECT status, attempts FROM pending_ops WHERE id = ?').get(Number(id)) as Row | undefined;
        return row ? { status: String(row.status ?? ''), attempts: Number(row.attempts ?? 0) } : undefined;
      } catch { return undefined; }
    },
    pendingOpLastError(id) {
      try {
        const row = stmt('SELECT last_error FROM pending_ops WHERE id = ?').get(Number(id)) as Row | undefined;
        return String(row?.last_error ?? '');
      } catch { return ''; }
    },
    pendingOpByKindKey(kind, dedupeKey) {
      try {
        return stmt('SELECT * FROM pending_ops WHERE kind = ? AND dedupe_key = ?').get(String(kind), String(dedupeKey)) as Row | undefined;
      } catch { return undefined; }
    },
    updatePendingOp(id, input) {
      const sets: string[] = [];
      const args: SQLInputValue[] = [];
      if (input.attempts !== undefined) { sets.push('attempts = ?'); args.push(Number(input.attempts)); }
      if (input.nextTryAt !== undefined) { sets.push('next_try_at = ?'); args.push(Number(input.nextTryAt)); }
      if (input.lastError !== undefined) { sets.push('last_error = ?'); args.push(input.lastError); }
      if (input.status !== undefined) { sets.push('status = ?'); args.push(String(input.status)); }
      sets.push('updated_ts = ?'); args.push(Number(input.updatedTs));
      args.push(Number(id));
      return Number(stmt(`UPDATE pending_ops SET ${sets.join(', ')} WHERE id = ?`).run(...args).changes) || 0;
    },
    updatePendingOpByKindKey(kind, dedupeKey, input) {
      return Number(stmt(`UPDATE pending_ops SET attempts = ?, next_try_at = ?, last_error = ?, updated_ts = ?
                            WHERE kind = ? AND dedupe_key = ?`)
        .run(Number(input.attempts), Number(input.nextTryAt), input.lastError, Number(input.updatedTs), String(kind), String(dedupeKey)).changes) || 0;
    },
    enqueueMergeOp({ dedupeKey, payload, nextTryAt, createdTs, updatedTs }) {
      stmt(`INSERT INTO pending_ops
        (kind, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts)
        VALUES ('merge_op', ?, ?, 0, ?, ?, 'pending', ?, ?)
        ON CONFLICT(kind, dedupe_key) DO UPDATE SET
          payload_json = excluded.payload_json, updated_ts = excluded.updated_ts,
          attempts = CASE WHEN pending_ops.status = 'dead' AND pending_ops.payload_json <> excluded.payload_json
                          THEN 0 ELSE pending_ops.attempts END,
          status = CASE WHEN pending_ops.status = 'dead' AND pending_ops.payload_json <> excluded.payload_json
                        THEN 'pending' ELSE pending_ops.status END,
          next_try_at = CASE WHEN pending_ops.status = 'dead' AND pending_ops.payload_json <> excluded.payload_json
                             THEN excluded.updated_ts ELSE pending_ops.next_try_at END`)
        .run(String(dedupeKey), String(payload), Number(nextTryAt), null, Number(createdTs), Number(updatedTs));
    },
    latestCompactBudget() {
      try { return stmt("SELECT budget_json FROM curate_run WHERE channel='compact' ORDER BY started_ts DESC LIMIT 1").get() as Row | undefined; } catch { return undefined; }
    },
    upsertIngestFile({ path, mtime, size, lastAcked, status, attempts, lastError, updatedTs, mode }) {
      if (mode === 'insert') {
        stmt(`INSERT INTO ingest_files (path, mtime, size, last_acked_ts, status, attempts, last_error, updated_ts)
              VALUES (?, ?, ?, ?, ?, 0, NULL, ?) ON CONFLICT(path) DO NOTHING`)
          .run(String(path), Number(mtime), Number(size), Number(lastAcked), String(status), Number(updatedTs));
        return;
      }
      if (mode === 'ack') {
        stmt(`INSERT INTO ingest_files (path, mtime, size, last_acked_ts, status, attempts, last_error, updated_ts)
              VALUES (?, ?, ?, ?, ?, 0, NULL, ?)
              ON CONFLICT(path) DO UPDATE SET mtime=excluded.mtime, size=excluded.size,
                last_acked_ts=excluded.last_acked_ts, status=excluded.status, attempts=0,
                last_error=NULL, updated_ts=excluded.updated_ts`)
          .run(String(path), Number(mtime), Number(size), Number(lastAcked), String(status), Number(updatedTs));
        return;
      }
      stmt(`INSERT INTO ingest_files (path, mtime, size, last_acked_ts, status, attempts, last_error, updated_ts)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(path) DO UPDATE SET status=excluded.status, attempts=excluded.attempts,
              last_error=excluded.last_error, updated_ts=excluded.updated_ts`)
        .run(String(path), Number(mtime), Number(size), Number(lastAcked), String(status), Number(attempts), lastError, Number(updatedTs));
    },
    insertIngestFileIfMissing({ path, mtime, size, lastAcked, updatedTs }) {
      stmt(`INSERT INTO ingest_files (path, mtime, size, last_acked_ts, status, attempts, last_error, updated_ts)
            VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?)`).run(String(path), Number(mtime), Number(size), Number(lastAcked), Number(updatedTs));
    },
    updateIngestPending(path, lastAcked, updatedTs) {
      return Number(stmt("UPDATE ingest_files SET status='pending', last_acked_ts=?, attempts=0, last_error=NULL, updated_ts=? WHERE path=?")
        .run(Number(lastAcked), Number(updatedTs), String(path)).changes) || 0;
    },
    insertPendingOp({ kind, dedupeKey, payload, nextTryAt, now, channel = null }) {
      if (channel !== null && channel !== undefined) {
        stmt(`INSERT INTO pending_ops (kind, channel, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts)
              VALUES (?, ?, ?, ?, 0, ?, NULL, 'pending', ?, ?)
              ON CONFLICT(kind, dedupe_key) DO UPDATE SET payload_json=excluded.payload_json,
                channel=excluded.channel, updated_ts=excluded.updated_ts`)
          .run(String(kind), String(channel), String(dedupeKey), String(payload), Number(nextTryAt), Number(now), Number(now));
      } else {
        stmt(`INSERT INTO pending_ops (kind, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts)
              VALUES (?, ?, ?, 0, ?, NULL, 'pending', ?, ?)
              ON CONFLICT(kind, dedupe_key) DO UPDATE SET payload_json=excluded.payload_json, updated_ts=excluded.updated_ts`)
          .run(String(kind), String(dedupeKey), String(payload), Number(nextTryAt), Number(now), Number(now));
      }
    },
    revivePendingOp(kind, dedupeKey, nextTryAt, now) {
      stmt("UPDATE pending_ops SET attempts=0, status='pending', next_try_at=?, updated_ts=? WHERE kind=? AND dedupe_key=?")
        .run(Number(nextTryAt), Number(now), String(kind), String(dedupeKey));
    },
    duePendingOps({ now, kind = null, exclude = [], limit }) {
      const where = ["status = 'pending'", 'next_try_at <= ?'];
      const args: SQLInputValue[] = [Number(now)];
      if (kind) { where.push('kind = ?'); args.push(String(kind)); }
      const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
      if (skip.length) { where.push(`id NOT IN (${skip.map(() => '?').join(',')})`); args.push(...skip); }
      let sql = `SELECT * FROM pending_ops WHERE ${where.join(' AND ')} ORDER BY attempts ASC, next_try_at ASC, id ASC`;
      if (limit !== null) { sql += ' LIMIT ?'; args.push(Number(limit)); }
      return stmt(sql).all(...args) as Row[];
    },
    markRunningOp(id, now) {
      return Number(stmt("UPDATE pending_ops SET status = 'running', updated_ts = ? WHERE id = ? AND status = 'pending'")
        .run(Number(now), Number(id)).changes) || 0;
    },
    startCurateRun({ runId, channel, stage, owner, leaseExpires, now }) {
      stmt(`INSERT INTO curate_run(run_id, channel, state, stage, cursor_json, budget_json, owner,
                                   lease_expires, started_ts, heartbeat_ts, updated_ts)
            VALUES (?, ?, 'executing', ?, '{}', '{}', ?, ?, ?, ?, ?)`)
        .run(String(runId), String(channel), String(stage), String(owner), Number(leaseExpires),
          Number(now), Number(now), Number(now));
    },
    finishCurateRun({ runId, state, cursor, budget, now, stopReason }) {
      stmt(`UPDATE curate_run SET state=?, cursor_json=?, budget_json=?, updated_ts=?, heartbeat_ts=?,
                                 lease_expires=0, stop_reason=? WHERE run_id=?`)
        .run(String(state), String(cursor), String(budget), Number(now), Number(now), String(stopReason).slice(0, 300), String(runId));
    },
    reapCurateRuns(now, state) {
      try {
        return Number(stmt(`UPDATE curate_run SET state=?, updated_ts=?, stop_reason=?
                              WHERE state='executing' AND lease_expires>0 AND lease_expires<?`)
          .run(String(state), Number(now), 'lease_expired', Number(now)).changes) || 0;
      } catch { return 0; }
    },
    insertCompactRun({ runId, budget, owner, now }) {
      stmt(`INSERT INTO curate_run(run_id, channel, state, stage, cursor_json, budget_json, owner, lease_expires,
                                   started_ts, heartbeat_ts, updated_ts)
            VALUES (?, 'compact', 'done', 'compact', '{}', ?, ?, 0, ?, ?, ?)`)
        .run(String(runId), String(budget), String(owner), Number(now), Number(now), Number(now));
    },    hasCurateTables() {
      return tableExists('curate_queue') && tableExists('curate_run');
    },
    curateOps({ channel, kind, leaseMs }) {
      const channelName = String(channel);
      const kindName = String(kind);
      return {
        ready: () => this.hasCurateTables(),
        select: ({ limit, exclude = [], now }) => {
          const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
          const skipSql = skip.length ? ` AND id NOT IN (${skip.map(() => '?').join(',')})` : '';
          return stmt(`SELECT id, dedupe_key, payload_json, attempts, next_try_at
                         FROM curate_queue
                        WHERE state='ready' AND channel=? AND kind=? AND next_try_at<=?${skipSql}
                        ORDER BY priority, next_try_at, id LIMIT ?`)
            .all(channelName, kindName, Number(now), ...skip, Math.max(1, Number(limit) || 1)) as LedgerRow[];
        },
        markRunning: (row, { now, owner, leaseMs: lease }) => stmt(
          `UPDATE curate_queue
              SET state='leased', lease_owner=?, leased_ts=?, lease_expires=?, updated_ts=?, attempts=attempts+1
            WHERE id=? AND state='ready'`,
        ).run(String(owner || ''), Number(now), Number(now) + Math.max(1000, Number(lease) || Number(leaseMs) || 180000),
          Number(now), row.id as LedgerId).changes,
        mapClaimed: (row, attempts) => ({ ...row, attempts } as never),
        backState: 'ready',
        setDone: (id, { now }) => stmt(
          `UPDATE curate_queue SET state='done', lease_owner='', lease_expires=0, updated_ts=?, last_error=''
            WHERE id=? AND state='leased'`,
        ).run(Number(now), id as LedgerId).changes,
        setBack: (id, { message, attempts, nextTryAt, now }) => {
          if (attempts === null) {
            return stmt(`UPDATE curate_queue SET state='ready', lease_owner='', lease_expires=0, next_try_at=?, updated_ts=?, last_error=?
                          WHERE id=?`).run(Number(nextTryAt), Number(now), message, id as LedgerId).changes;
          }
          return stmt(`UPDATE curate_queue SET state='ready', lease_owner='', lease_expires=0, next_try_at=?, updated_ts=?, last_error=?, attempts=?
                        WHERE id=?`).run(Number(nextTryAt), Number(now), message, Number(attempts), id as LedgerId).changes;
        },
        setDead: (id, { message, attempts, now }) => {
          if (attempts === null) {
            return stmt(`UPDATE curate_queue SET state='dead', lease_owner='', lease_expires=0, updated_ts=?, last_error=?
                          WHERE id=?`).run(Number(now), message || 'attempts exhausted', id as LedgerId).changes;
          }
          return stmt(`UPDATE curate_queue SET state='dead', lease_owner='', lease_expires=0, updated_ts=?, last_error=?, attempts=?
                        WHERE id=?`).run(Number(now), message || 'attempts exhausted', Number(attempts), id as LedgerId).changes;
        },
        setSkipped: (id, { message, now }) => stmt(
          `UPDATE curate_queue SET state='skipped', lease_owner='', lease_expires=0, updated_ts=?, last_error=?
            WHERE id=? AND state='leased'`,
        ).run(Number(now), String(message ?? '').slice(0, 500), id as LedgerId).changes,
        reap: ({ now }) => stmt(
          `UPDATE curate_queue
              SET state='ready', lease_owner='', leased_ts=0, lease_expires=0, updated_ts=?
            WHERE state='leased' AND channel=? AND kind=? AND lease_expires>0 AND lease_expires<?`,
        ).run(Number(now), channelName, kindName, Number(now)).changes,
        counts: () => {
          const out: Record<string, number> = { total: 0 };
          for (const r of stmt('SELECT state, count(*) AS n FROM curate_queue WHERE channel=? AND kind=? GROUP BY state')
            .all(channelName, kindName) as Row[]) {
            out[String(r.state)] = Number(r.n) || 0;
            out.total += Number(r.n) || 0;
          }
          for (const s of ['ready', 'leased', 'done', 'dead', 'skipped']) if (!(s in out)) out[s] = 0;
          out.pending = out.ready;
          out.running = out.leased;
          return out as unknown as LedgerCounts;
        },
      };
    },
    curateQueueRow(channel, kind, dedupeKey) {
      const row = stmt('SELECT id, state FROM curate_queue WHERE channel=? AND kind=? AND dedupe_key=?')
        .get(String(channel), String(kind), String(dedupeKey)) as Row | undefined;
      return row ? { id: Number(row.id), state: String(row.state) } : undefined;
    },
    enqueueCurate({ channel, kind, dedupeKey, payload, priority, now }) {
      stmt(`INSERT INTO curate_queue(channel, kind, dedupe_key, payload_json, priority, entity_id,
                                     state, attempts, next_try_at, created_ts, updated_ts)
            VALUES (?, ?, ?, ?, ?, 0, 'ready', 0, ?, ?, ?)
            ON CONFLICT(channel, kind, dedupe_key) DO UPDATE
              SET payload_json = excluded.payload_json, priority = excluded.priority, updated_ts = excluded.updated_ts`)
        .run(String(channel), String(kind), String(dedupeKey), String(payload), Number(priority), Number(now), Number(now), Number(now));
      const row = stmt('SELECT id FROM curate_queue WHERE channel=? AND kind=? AND dedupe_key=?')
        .get(String(channel), String(kind), String(dedupeKey)) as Row | undefined;
      return row ? Number(row.id) : 0;
    },
    updateChannel(kind, channel) {
      try {
        return Number(stmt('UPDATE pending_ops SET channel = ? WHERE kind = ? AND channel <> ?')
          .run(String(channel), String(kind), String(channel)).changes) || 0;
      } catch {
        return 0;
      }
    },
    hasIngestTables() {
      return tableExists('ingest_files') && tableExists('pending_ops');
    },
    ensureChannelColumn() {
      if (!this.hasIngestTables()) return false;
      if (columnNames('pending_ops').includes('channel')) return true;
      try {
        stmt("ALTER TABLE pending_ops ADD COLUMN channel TEXT NOT NULL DEFAULT ''").run();
        stmt('CREATE INDEX IF NOT EXISTS idx_pending_channel ON pending_ops(channel, status, next_try_at, attempts)').run();
        return true;
      } catch {
        return false;
      }
    },
    ensurePendingKinds(wanted) {
      let sql = '';
      try { sql = String(tableSql('pending_ops') || ''); } catch { return false; }
      const missing = wanted.map(String).filter((k) => !sql.includes(`'${k}'`));
      if (!sql || !missing.length) return true;
      let nextSql = sql.replace('CHECK (kind IN (', `CHECK (kind IN (${missing.map((k) => `'${k}'`).join(',')},`);
      if (nextSql === sql) return false;
      const cols = columnNames('pending_ops');
      const hasChannel = cols.includes('channel');
      if (!hasChannel) {
        nextSql = nextSql.replace(/(\bkind\s+TEXT\s+NOT NULL)/i, "$1,\n  channel TEXT NOT NULL DEFAULT ''");
        if (!nextSql.includes('channel TEXT')) return false;
      }
      try {
        transaction(() => {
          const d = open();
          d.exec('ALTER TABLE pending_ops RENAME TO pending_ops_old');
          d.exec(nextSql);
          const target = 'id, kind, channel, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts';
          const source = hasChannel
            ? 'id, kind, channel, dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts'
            : "id, kind, '', dedupe_key, payload_json, attempts, next_try_at, last_error, status, created_ts, updated_ts";
          d.exec(`INSERT INTO pending_ops(${target}) SELECT ${source} FROM pending_ops_old`);
          d.exec('DROP TABLE pending_ops_old');
          d.exec('CREATE INDEX IF NOT EXISTS idx_pending_due ON pending_ops(status, next_try_at, attempts)');
          d.exec('CREATE INDEX IF NOT EXISTS idx_pending_channel ON pending_ops(channel, status, next_try_at, attempts)');
        });
        return true;
      } catch {
        return false;
      }
    },
    pendingOpsOps({ channel = '', kinds = [], leaseMs = 600000, ensure = null }) {
      const list = () => (Array.isArray(kinds) && kinds.length ? kinds : []);
      const ready = () => (typeof ensure === 'function' ? ensure() : this.ensureChannelColumn());
      const chan = String(channel || '');
      return {
        ready: () => this.hasIngestTables(),
        select: ({ limit, exclude = [], now, kinds: only }) => {
          const ks = Array.isArray(only) && only.length ? only : list();
          if (!ks.length) return [];
          ready();
          const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
          const skipSql = skip.length ? ` AND id NOT IN (${skip.map(() => '?').join(',')})` : '';
          return stmt(`SELECT * FROM pending_ops
                        WHERE status = 'pending' AND next_try_at <= ?
                          AND kind IN (${ks.map(() => '?').join(',')})
                          AND (channel = ? OR channel = '')${skipSql}
                        ORDER BY attempts ASC, next_try_at ASC, id ASC LIMIT ?`)
            .all(Number(now), ...ks, chan, ...skip, Math.max(1, Number(limit) || 1)) as LedgerRow[];
        },
        markRunning: (row, { now }) => stmt(
          "UPDATE pending_ops SET status = 'running', channel = ?, updated_ts = ? WHERE id = ? AND status = 'pending'",
        ).run(chan, Number(now), row.id as LedgerId).changes,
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
            nextTryAt: Number(row.next_try_at) || 0,
            lastError: String(row.last_error || ''),
          };
        },
        setDone: (id, { now, message }) => stmt(
          "UPDATE pending_ops SET status = 'done', last_error = ?, updated_ts = ? WHERE id = ?",
        ).run(message, Number(now), id as LedgerId).changes,
        setBack: (id, { message, attempts, nextTryAt, now }) => {
          if (attempts === null) {
            return stmt("UPDATE pending_ops SET status = 'pending', last_error = ?, updated_ts = ? WHERE id = ?")
              .run(message, Number(now), id as LedgerId).changes;
          }
          return stmt("UPDATE pending_ops SET status = 'pending', attempts = ?, next_try_at = ?, last_error = ?, updated_ts = ? WHERE id = ?")
            .run(Number(attempts), Number(nextTryAt), message, Number(now), id as LedgerId).changes;
        },
        setDead: (id, { message, attempts, now }) => {
          if (attempts === null) {
            return stmt("UPDATE pending_ops SET status = 'dead', last_error = ?, updated_ts = ? WHERE id = ?")
              .run(message || 'dead', Number(now), id as LedgerId).changes;
          }
          return stmt("UPDATE pending_ops SET status = 'dead', attempts = ?, last_error = ?, updated_ts = ? WHERE id = ?")
            .run(Number(attempts), message || 'dead', Number(now), id as LedgerId).changes;
        },
        reap: ({ now, maxAttempts }) => {
          const lease = Math.max(1000, Number(leaseMs) || 600000);
          const cap = Math.max(1, Math.floor(Number(maxAttempts) || 5));
          const chSql = chan ? ' AND channel = ?' : '';
          const args: SQLInputValue[] = [cap, cap, Number(now), Number(now) - lease];
          if (chan) args.push(chan);
          return stmt(`UPDATE pending_ops
                         SET attempts = attempts + 1,
                             status = CASE WHEN attempts + 1 >= ? THEN 'dead' ELSE 'pending' END,
                             last_error = CASE WHEN attempts + 1 >= ?
                                               THEN 'lease_expired: ' || COALESCE(NULLIF(last_error, ''), '租约过期，没留原因')
                                               ELSE 'lease_expired' END,
                             updated_ts = ?
                       WHERE status = 'running' AND updated_ts < ?${chSql}`).run(...args).changes;
        },
        counts: ({ kinds: only }) => {
          const ks = Array.isArray(only) && only.length ? only : list();
          const out: Record<string, number> & { total: number } = { total: 0 };
          if (!ks.length) return out as unknown as LedgerCounts;
          ready();
          try {
            const rows = stmt(`SELECT state, count(*) AS n FROM (
                                 SELECT CASE WHEN status = 'running' THEN 'running' ELSE status END AS state
                                   FROM pending_ops WHERE kind IN (${ks.map(() => '?').join(',')})
                                    AND (channel = ? OR channel = '')
                               ) GROUP BY state`).all(...ks, chan) as Row[];
            for (const r of rows) {
              out[String(r.state)] = Number(r.n) || 0;
              out.total += Number(r.n) || 0;
            }
            for (const s of ['pending', 'running', 'done', 'dead']) if (!(s in out)) out[s] = 0;
          } catch { /* 表不在/列没加：按空队列报 */ }
          return out as unknown as LedgerCounts;
        },
      };
    },
  };

  const people: PersonRepository = {
    indexVersion() {
      try {
        const row = stmt(
          `SELECT
             (SELECT value FROM meta WHERE key='person_schema_version') AS schema_version,
             (SELECT value FROM meta WHERE key='entity_surface_epoch') AS epoch,
             (SELECT count(*) FROM person_identifiers) AS ni,
             (SELECT coalesce(max(id), 0) FROM person_identifiers) AS mi,
             (SELECT count(*) FROM person_names) AS nn,
             (SELECT coalesce(max(id), 0) FROM person_names) AS mn,
             (SELECT count(*) FROM person_plays) AS np,
             (SELECT coalesce(max(id), 0) FROM person_plays) AS mp`,
        ).get() as Row | undefined;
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
        return (stmt("SELECT src_entity, dst_entity FROM entity_merge WHERE undone_at=''").all() as Row[])
          .map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    entityStatus(id) {
      try {
        const row = stmt('SELECT status FROM entities WHERE id=?').get(Number(id)) as Row | undefined;
        return row ? String(row.status ?? '') : null;
      } catch {
        return null;
      }
    },
    entityBrief(id) {
      return stmt('SELECT id, norm, display, etype, status FROM entities WHERE id=?').get(Number(id)) as Row | undefined;
    },
    nameRows() {
      return stmt(
        `SELECT pn.id, pn.entity_id, pn.scope, pn.norm, pn.display, pn.kind, pn.evidence, pn.confidence,
                e.display AS entity_display, e.status AS entity_status
           FROM person_names pn
           LEFT JOIN entities e ON e.id = pn.entity_id`,
      ).all() as Row[];
    },
    identifierRows() {
      return stmt(
        `SELECT pi.entity_id, pi.namespace, pi.scope, pi.key, pi.source, pi.confidence, e.status AS entity_status
           FROM person_identifiers pi
           LEFT JOIN entities e ON e.id = pi.entity_id`,
      ).all() as Row[];
    },
    playRows() {
      return stmt(
        `SELECT p.entity_id, p.camp_id, p.role_norm, p.role_disp, p.source, p.confidence, e.status AS entity_status
           FROM person_plays p LEFT JOIN entities e ON e.id = p.entity_id ORDER BY p.id`,
      ).all() as Row[];
    },
    surfaceRowsWithStatus() {
      try {
        return stmt(
          `SELECT s.surface, s.norm, s.entity_id, e.status AS entity_status
             FROM entity_surface s LEFT JOIN entities e ON e.id = s.entity_id
            WHERE s.entity_id <> 0`,
        ).all() as Row[];
      } catch {
        return [];
      }
    },
    memoryIdsOfEntities(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return (stmt(`SELECT DISTINCT memory_id FROM memory_entity WHERE entity_id IN (${list.map(() => '?').join(',')})`)
          .all(...list) as Row[]).map((r) => String(r.memory_id ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    memCounts(ids) {
      const list = [...new Set(ids.map(Number).filter(Number.isFinite))];
      const out = new Map<number, number>();
      if (!list.length) return out;
      try {
        const rows = stmt(`SELECT entity_id, count(*) AS n FROM memory_entity
                            WHERE entity_id IN (${list.map(() => '?').join(',')}) GROUP BY entity_id`)
          .all(...list) as Row[];
        for (const r of rows) out.set(Number(r.entity_id), Number(r.n ?? 0));
      } catch { /* 没 memory_entity 表就是 0 */ }
      return out;
    },
    recordName({ entityId, scope, norm, display, kind, evidence = '', confidence = 0.5 }) {
      const key = String(norm || '');
      try {
        const dup = stmt('SELECT 1 AS ok FROM person_names WHERE entity_id IS ? AND scope = ? AND norm = ? LIMIT 1')
          .get(entityId === null ? null : Number(entityId), String(scope), key);
        if (dup) {
          stmt('UPDATE person_names SET last_seen = ? WHERE entity_id IS ? AND scope = ? AND norm = ?')
            .run(new Date().toISOString(), entityId === null ? null : Number(entityId), String(scope), key);
          return 'exists';
        }
        stmt(`INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
              VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`)
          .run(entityId === null ? null : Number(entityId), String(scope), key, String(display), String(kind),
            String(evidence).slice(0, 400), Number(confidence), new Date().toISOString(), new Date().toISOString());
        return 'inserted';
      } catch {
        return 'skipped';
      }
    },
    pendingNameRows() {
      try {
        return stmt('SELECT id, scope, display FROM person_names WHERE entity_id IS NULL ORDER BY id').all() as Row[];
      } catch {
        return [];
      }
    },
    resolveName(id, entityId, confidence, evidence, lastSeen, display, scope) {
      return Number(stmt(`UPDATE person_names SET entity_id = ?, confidence = ?, evidence = ?, last_seen = ?
                            WHERE id = ? AND entity_id IS NULL AND display = ? AND scope = ?
                              AND EXISTS (SELECT 1 FROM entities e WHERE e.id = ? AND e.status = 'active')`)
        .run(Number(entityId), Number(confidence), String(evidence), String(lastSeen), Number(id),
          String(display), String(scope), Number(entityId)).changes) || 0;
    },
    nameStats() {
      const one = (sql: string): number => { try { return countOf(stmt(sql).get()); } catch { return 0; } };
      return {
        pending: one('SELECT count(*) AS n FROM person_names WHERE entity_id IS NULL'),
        low: one('SELECT count(*) AS n FROM person_names WHERE entity_id IS NULL AND confidence < 0.5'),
        conflict: one('SELECT count(*) AS n FROM (SELECT scope, norm FROM person_names WHERE entity_id IS NOT NULL GROUP BY scope, norm HAVING count(DISTINCT entity_id) > 1)'),
        multi: one("SELECT count(*) AS n FROM (SELECT entity_id FROM person_names WHERE entity_id IS NOT NULL AND scope='global' GROUP BY entity_id HAVING count(DISTINCT norm) > 1)"),
        merged: one("SELECT count(*) AS n FROM person_names pn JOIN entities e ON e.id = pn.entity_id WHERE e.status='merged'"),
      };
    },
    pendingLowRows(limit) {
      return stmt(`SELECT id, scope, norm, display, confidence FROM person_names
                    WHERE entity_id IS NULL AND confidence < 0.5 ORDER BY confidence ASC, id ASC LIMIT ?`)
        .all(Number(limit)) as Row[];
    },
    scopeConflictRows() {
      return stmt(`SELECT scope, norm, count(DISTINCT entity_id) AS n, group_concat(DISTINCT entity_id) AS ids
                     FROM person_names WHERE entity_id IS NOT NULL
                    GROUP BY scope, norm HAVING n > 1 ORDER BY n DESC, scope, norm`).all() as Row[];
    },
    multiGlobalRows() {
      return stmt(`SELECT entity_id, count(DISTINCT norm) AS n, group_concat(DISTINCT norm) AS norms
                     FROM person_names WHERE entity_id IS NOT NULL AND scope = 'global'
                    GROUP BY entity_id HAVING n > 1 ORDER BY n DESC, entity_id`).all() as Row[];
    },
    mergedNameRows() {
      return stmt(`SELECT pn.id, pn.entity_id, pn.scope, pn.norm FROM person_names pn
                     JOIN entities e ON e.id = pn.entity_id WHERE e.status = 'merged' ORDER BY pn.id`).all() as Row[];
    },
    metrics() {
      const one = (sql: string): number => { try { return countOf(stmt(sql).get()); } catch { return 0; } };
      return {
        ambiguous: one("SELECT count(*) AS n FROM memory_entity WHERE json_extract(attrs, '$.resolve') = 'ambiguous'"),
        needsConfirm: one(`SELECT count(*) AS n FROM memory_entity
                            WHERE json_extract(attrs, '$.resolve') = 'hit_name'
                              AND CAST(json_extract(attrs, '$.resolve_confidence') AS REAL) <= 0.5`),
        personIssue: one("SELECT count(*) AS n FROM entity_issue WHERE reason IN ('person_unresolved', 'person_ambiguous')"),
        resolved: one(`SELECT count(*) AS n FROM memory_entity me JOIN entities e ON e.id = me.entity_id
                        WHERE e.etype = 'person' AND json_valid(me.attrs) AND json_extract(me.attrs, '$.resolve') IS NOT NULL`),
        pendingNames: one('SELECT count(*) AS n FROM person_names WHERE entity_id IS NULL'),
        persons: one("SELECT count(*) AS n FROM entities WHERE etype = 'person' AND status = 'active'"),
      };
    },
    liveRelations(entityId, limit) {
      try {
        return stmt(
          `SELECT r.*, coalesce(k.label, r.kind) AS kind_label
             FROM person_relations r LEFT JOIN relation_kinds k ON k.kind = r.kind
            WHERE (r.src_entity_id=? OR r.dst_entity_id=?) AND r.valid_to='' AND r.status IN ('active','pending')
            ORDER BY r.updated_at DESC`,
        ).all(Number(entityId), Number(entityId)).slice(0, Math.max(0, Number(limit) || 20)) as Row[];
      } catch {
        return [];
      }
    },
    playRoleVersion() {
      const one = (sql: string): string => {
        try { return `${countOf(stmt(sql).get() as Row)}:${Number((stmt(sql).get() as Row)?.m || 0)}`; } catch { return 'na'; }
      };
      return [
        one('SELECT count(*) AS n, coalesce(max(id),0) AS m FROM person_plays'),
        one("SELECT count(*) AS n, coalesce(max(id),0) AS m FROM person_relations WHERE kind='plays'"),
      ].join('|');
    },
    playRoleNorms() {
      try {
        return (stmt('SELECT DISTINCT role_norm FROM person_plays').all() as Row[])
          .map((r) => String(r.role_norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    relationPlayNorms() {
      try {
        return (stmt(`SELECT DISTINCT e.norm AS norm FROM person_relations r JOIN entities e ON e.id = r.dst_entity_id
                       WHERE r.kind='plays' AND r.dst_entity_id IS NOT NULL`).all() as Row[])
          .map((r) => String(r.norm ?? '')).filter(Boolean);
      } catch {
        return [];
      }
    },
    identifierExists(entityId) {
      try {
        return Boolean(stmt('SELECT 1 AS ok FROM person_identifiers WHERE entity_id=? LIMIT 1').get(Number(entityId)));
      } catch {
        return false;
      }
    },
    findLiveRelation({ src, dst, dstLabel, kind, scope }) {
      try {
        return stmt(
          `SELECT * FROM person_relations
            WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=? AND coalesce(dst_label,'')=?
              AND kind=? AND scope=? AND valid_to='' AND status IN ('active','pending')`,
        ).get(Number(src), dst === null ? -1 : Number(dst), String(dstLabel), String(kind), String(scope)) as Row | undefined;
      } catch {
        return undefined;
      }
    },
    relationKind(kind) {
      try {
        return stmt('SELECT kind, direction FROM relation_kinds WHERE kind=?').get(String(kind)) as Row | undefined;
      } catch {
        return undefined;
      }
    },
    insertRelation(input) {
      const res = stmt(
        `INSERT INTO person_relations(src_entity_id, dst_entity_id, dst_label, kind, direction, scope, source,
           confidence, evidence, valid_from, valid_to, status, created_at, updated_at)
         VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)`,
      ).run(
        Number(input.src), input.dst === null ? null : Number(input.dst),
        input.dst === null ? String(input.dstLabel) : (String(input.dstLabel) || null),
        String(input.kind), String(input.direction), String(input.scope), String(input.source),
        Number(input.confidence), JSON.stringify(input.evidence), String(input.validFrom),
        String(input.status), String(input.now), String(input.now),
      );
      return Number(res.lastInsertRowid);
    },
    supersedeRelation(id, validTo, now) {
      return Number(stmt("UPDATE person_relations SET valid_to=?, status='superseded', updated_at=? WHERE id=?")
        .run(String(validTo), String(now), Number(id)).changes) || 0;
    },
    relationEdges(entityId = null) {
      try {
        return entityId === null || entityId === undefined
          ? stmt("SELECT r.id, r.kind, r.src_entity_id, r.dst_entity_id FROM person_relations r WHERE r.valid_to='' AND r.status='active' AND r.kind <> 'plays'").all() as Row[]
          : stmt("SELECT * FROM person_relations WHERE (src_entity_id=? OR dst_entity_id=?) AND valid_to=''")
            .all(Number(entityId), Number(entityId)) as Row[];
      } catch {
        return [];
      }
    },
    activePersons() {
      try {
        return (stmt("SELECT id, norm FROM entities WHERE etype='person' AND status='active'").all() as Row[])
          .map((r) => ({ id: Number(r.id), norm: String(r.norm ?? '') }));
      } catch {
        return [];
      }
    },
    nameRowsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return stmt(`SELECT * FROM person_names WHERE entity_id IN (${list.map(() => '?').join(',')}) ORDER BY id`)
          .all(...list) as Row[];
      } catch {
        return [];
      }
    },
    playRoleNormsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return stmt(`SELECT DISTINCT role_norm FROM person_plays WHERE entity_id IN (${list.map(() => '?').join(',')})`)
          .all(...list) as Row[];
      } catch {
        return [];
      }
    },
    identifierRowsOf(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        return stmt(`SELECT * FROM person_identifiers WHERE entity_id IN (${list.map(() => '?').join(',')}) ORDER BY id`)
          .all(...list) as Row[];
      } catch {
        return [];
      }
    },
    relationCountByKind() {
      const out = new Map<string, number>();
      try {
        const rows = stmt("SELECT kind, count(*) AS n FROM person_relations WHERE valid_to='' GROUP BY kind").all() as Row[];
        for (const r of rows) out.set(String(r.kind), countOf(r));
      } catch { /* 表不在就是空 */ }
      return out;
    },
    identifierCountByKind() {
      const out = new Map<string, number>();
      try {
        const rows = stmt("SELECT source, count(*) AS n FROM person_identifiers GROUP BY source").all() as Row[];
        for (const r of rows) out.set(String(r.source), countOf(r));
      } catch { /* 表不在就是空 */ }
      return out;
    },
    entityRowsLike(etype, status, limit = 50) {
      try {
        return stmt('SELECT id, norm, display FROM entities WHERE etype=? AND status=? ORDER BY mem_count DESC, id LIMIT ?')
          .all(String(etype), String(status), Number(limit)) as Row[];
      } catch {
        return [];
      }
    },
    nameDisplaysOf(entityId) {
      try {
        return (stmt('SELECT display FROM person_names WHERE entity_id=? ORDER BY id').all(Number(entityId)) as Row[])
          .map((r) => String(r.display ?? ''));
      } catch {
        return [];
      }
    },
    surfacesOfEntity(entityId, limit = 50) {
      try {
        return (stmt('SELECT surface FROM entity_surface WHERE entity_id=? LIMIT ?').all(Number(entityId), Number(limit)) as Row[])
          .map((r) => String(r.surface ?? ''));
      } catch {
        return [];
      }
    },
    relationRowsTouching(entityIds) {
      const list = [...new Set(entityIds.map(Number).filter(Number.isFinite))];
      if (!list.length) return [];
      try {
        const marks = list.map(() => '?').join(',');
        return stmt(`SELECT r.* FROM person_relations r WHERE r.valid_to='' AND r.status IN ('active','pending')
                      AND (r.src_entity_id IN (${marks}) OR r.dst_entity_id IN (${marks}))`)
          .all(...list, ...list) as Row[];
      } catch {
        return [];
      }
    },
    playActorsOfRole(roleNorm) {
      try {
        return stmt('SELECT entity_id, camp_id FROM person_plays WHERE role_norm=?').all(String(roleNorm)) as Row[];
      } catch {
        return [];
      }
    },
    playCamps() {
      return stmt(`SELECT DISTINCT pp.entity_id AS entity_id, pp.camp_id AS camp_id
                     FROM person_plays pp JOIN entities e ON e.id = pp.entity_id
                    WHERE pp.camp_id <> '' AND e.status = 'active' AND e.etype IN ('person','account')`).all() as Row[];
    },
    entityTypeStatus(id) {
      const row = stmt('SELECT etype, status FROM entities WHERE id=?').get(Number(id)) as Row | undefined;
      return row ? { etype: String(row.etype ?? ''), status: String(row.status ?? '') } : undefined;
    },
    deleteDerivedRelations(kind, source) {
      return Number(stmt('DELETE FROM person_relations WHERE kind=? AND source=?')
        .run(String(kind), String(source)).changes) || 0;
    },
    countDerivedRelations(kind, source, liveOnly) {
      const sql = liveOnly
        ? "SELECT count(*) AS n FROM person_relations WHERE kind=? AND source=? AND valid_to='' AND status='active'"
        : 'SELECT count(*) AS n FROM person_relations WHERE kind=? AND source=?';
      try { return countOf(stmt(sql).get(String(kind), String(source))); } catch { return 0; }
    },
    entityIdsByNameNorm(norm) {
      try {
        return (stmt('SELECT DISTINCT entity_id FROM person_names WHERE norm=? AND entity_id IS NOT NULL').all(String(norm)) as Row[])
          .map((r) => Number(r.entity_id));
      } catch {
        return [];
      }
    },
    identifierByNamespaceKey(namespace, key) {
      try {
        return stmt("SELECT entity_id FROM person_identifiers WHERE namespace=? AND key=? LIMIT 1")
          .get(String(namespace), String(key)) as Row | undefined;
      } catch {
        return undefined;
      }
    },
    hasActiveRelation(src, kind) {
      try {
        return Boolean(stmt("SELECT 1 AS ok FROM person_relations WHERE src_entity_id=? AND kind=? AND status='active' LIMIT 1")
          .get(Number(src), String(kind)));
      } catch {
        return false;
      }
    },
    candidateCount(personId, fishId, surfaces) {
      const like = surfaces.length ? ` OR ${surfaces.map(() => 'm.text LIKE ?').join(' OR ')}` : '';
      try {
        return countOf(stmt(`SELECT count(DISTINCT m.id) AS n
          FROM memory_entity me JOIN memories m ON m.id = me.memory_id
          WHERE me.entity_id = ?
            AND coalesce(nullif(m.status,''),'active') = 'active'
            AND (EXISTS (SELECT 1 FROM memory_entity f WHERE f.memory_id = m.id AND f.entity_id = ?)${like})`)
          .get(Number(personId), Number(fishId), ...surfaces.map((x) => `%${x}%`)));
      } catch {
        return 0;
      }
    },
    candidateMemories(personId, fishId, surfaces, cap) {
      const hasMeTs = columnNames('memory_entity').includes('ts');
      const atExpr = hasMeTs
        ? "coalesce(nullif(me.ts,''), nullif(m.ts,''), nullif(m.validFrom,''), '')"
        : "coalesce(nullif(m.ts,''), nullif(m.validFrom,''), '')";
      const like = surfaces.length ? ` OR ${surfaces.map(() => 'm.text LIKE ?').join(' OR ')}` : '';
      return stmt(`SELECT DISTINCT m.id AS id, m.text AS text, ${atExpr} AS at
        FROM memory_entity me JOIN memories m ON m.id = me.memory_id
        WHERE me.entity_id = ?
          AND coalesce(nullif(m.status,''),'active') = 'active'
          AND (EXISTS (SELECT 1 FROM memory_entity f WHERE f.memory_id = m.id AND f.entity_id = ?)${like})
        ORDER BY at DESC, m.id DESC LIMIT ?`)
        .all(Number(personId), Number(fishId), ...surfaces.map((x) => `%${x}%`), Number(cap)) as Row[];
    },
    upsertAffect({ srcEntityId, dstEntityId, valence, intensity, confidence, basis, evidence, algoVersion, updatedAt }) {
      stmt(`INSERT INTO person_affect(src_entity_id, dst_entity_id, valence, intensity, confidence, basis, evidence, algo_version, updated_at)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(src_entity_id, dst_entity_id, algo_version) DO UPDATE SET
              valence=excluded.valence, intensity=excluded.intensity, confidence=excluded.confidence,
              basis=excluded.basis, evidence=excluded.evidence, updated_at=excluded.updated_at`)
        .run(Number(srcEntityId), Number(dstEntityId), Number(valence), Number(intensity), String(confidence),
          String(basis), JSON.stringify(evidence), String(algoVersion), String(updatedAt));
    },
    readAffect(personId, fishId, algoVersion) {
      try {
        return stmt(`SELECT a.*, e.display AS src_display FROM person_affect a LEFT JOIN entities e ON e.id = a.src_entity_id
                      WHERE a.src_entity_id=? AND a.dst_entity_id=? AND a.algo_version=?`)
          .get(Number(personId), Number(fishId), String(algoVersion)) as Row | undefined;
      } catch {
        return undefined;
      }
    },
    staleAttitudeEdges(fishId) {
      try {
        return stmt(`SELECT id, src_entity_id, evidence FROM person_relations
                      WHERE kind='attitude' AND dst_entity_id=? AND scope='global' AND source='derived'
                        AND valid_to='' AND status='active'`).all(Number(fishId)) as Row[];
      } catch {
        return [];
      }
    },
    affectTableExists() {
      return tableExists('person_affect');
    },
    affectRows(dstEntityId, algoVersion) {
      try {
        return stmt('SELECT src_entity_id FROM person_affect WHERE dst_entity_id=? AND algo_version=?')
          .all(Number(dstEntityId), String(algoVersion)) as Row[];
      } catch {
        return [];
      }
    },
    deleteAffect(srcEntityId, dstEntityId, algoVersion) {
      return Number(stmt('DELETE FROM person_affect WHERE src_entity_id=? AND dst_entity_id=? AND algo_version=?')
        .run(Number(srcEntityId), Number(dstEntityId), String(algoVersion)).changes) || 0;
    },
    affectCount(dstEntityId, algoVersion) {
      try {
        return countOf(stmt('SELECT count(*) AS n FROM person_affect WHERE dst_entity_id=? AND algo_version=?')
          .get(Number(dstEntityId), String(algoVersion)));
      } catch {
        return 0;
      }
    },
  };

  const discards: DiscardRepository = {
    insert({ text, sourceFile, verdict, reason }) {
      stmt('INSERT INTO discards(text, source_file, verdict, reason, ts) VALUES (?, ?, ?, ?, ?)')
        .run(text, sourceFile, verdict, reason, new Date().toISOString());
    },
    record({ hash, text, matchedId, verdict, reason, sourceFile }) {
      const info = stmt(`INSERT INTO discards
        (candidate_hash, text, matched_id, verdict, reason, source_file, created_ts)
        VALUES (?, ?, ?, ?, ?, ?, ?)`)
        .run(String(hash), String(text), matchedId, verdict, reason, sourceFile, Date.now());
      return Number(info.lastInsertRowid);
    },
    count() {
      try { return countOf(stmt('SELECT count(*) AS n FROM discards').get()); } catch { return 0; }
    },
  };

  let vecReady = false;
  let vecDim = Number(options.dim) || 0;

  function ensureVec(): DatabaseSync {
    const d = open();
    if (!vecReady) {
      const ext = findVecExtension();
      try {
        d.loadExtension(ext);
      } catch (error) {
        if (!/already loaded/i.test(String((error as Error)?.message || error))) throw error;
      }
      try {
        const row = stmt("SELECT value FROM meta WHERE key = 'dim'").get() as Row | undefined;
        if (row?.value) vecDim = Number(row.value) || vecDim;
      } catch { /* 老库没有 meta 表也无所谓，用配置里的 dim */ }
      vecReady = true;
    }
    return d;
  }

  const vectors: VectorRepository = {
    get dim() { return vecDim; },
    get rows() {
      try { return countOf(stmt('SELECT count(*) AS n FROM vec_map').get()); } catch { return 0; }
    },
    insert(id, vec) {
      ensureVec();
      const next = Number((stmt('SELECT coalesce(max(rowid), 0) + 1 AS n FROM vec_map').get() as Row | undefined)?.n ?? 1);
      const u8 = new Uint8Array(vec.buffer, vec.byteOffset, vec.byteLength);
      stmt('INSERT INTO vec_items(rowid, embedding) VALUES (?, ?)').run(BigInt(next), u8);
      stmt('INSERT INTO vec_map(rowid, id) VALUES (?, ?)').run(next, String(id));
      return next;
    },
    remove(ids) {
      const list = (ids || []).map(String);
      if (!list.length) return 0;
      ensureVec();
      let n = 0;
      const sel = stmt('SELECT rowid FROM vec_map WHERE id = ?');
      for (const id of list) {
        const row = sel.get(id) as Row | undefined;
        if (!row) continue;
        stmt("DELETE FROM vec_items WHERE rowid = ?").run(row.rowid as SQLInputValue);
        stmt("DELETE FROM vec_map WHERE rowid = ?").run(row.rowid as SQLInputValue);
        n += 1;
      }
      return n;
    },
    replace(id, vec) {
      this.remove([id]);
      return this.insert(id, vec);
    },
    search(query, k, { allow = null } = {}) {
      const d = ensureVec();
      const q = query instanceof Float32Array ? query : Float32Array.from(query);
      const allowSet = allow === null || allow === undefined ? null : new Set([...allow].map(String));
      if (allowSet && allowSet.size === 0) return [];
      const total = countOf(stmt('SELECT count(*) AS c FROM vec_map').get());
      const ceiling = allowSet ? allowSet.size : (total || 1);
      const want = Math.max(1, Math.min(Math.trunc(k) || 1, ceiling));
      const pageSize = 4096;
      const u8 = new Uint8Array(q.buffer, q.byteOffset, q.byteLength);
      const base = 'SELECT v.distance AS distance, m.id AS id FROM vec_items v JOIN vec_map m ON m.rowid = v.rowid '
        + 'WHERE v.embedding MATCH ? AND k = ?';
      const first = d.prepare(`${base} ORDER BY v.distance`);
      const next = d.prepare(`${base} AND v.distance >= ? ORDER BY v.distance`);
      const out = new Map<string, number>();
      const seen = new Set<string>();
      let threshold: unknown = null;
      for (let page = 0; page < 16 && out.size < want; page += 1) {
        const ratio = allowSet ? Math.max(allowSet.size / Math.max(total, 1), 0.02) : 1;
        const pageK = threshold === null
          ? Math.min(pageSize, Math.max(want, Math.ceil(want / ratio) + want))
          : pageSize;
        const rows = threshold === null
          ? first.all(u8, BigInt(pageK)) as Array<{ id: unknown; distance: unknown }>
          : next.all(u8, BigInt(pageK), threshold as number) as Array<{ id: unknown; distance: unknown }>;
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
        threshold = rows[rows.length - 1].distance;
        if (fresh === 0) break;
        if (out.size >= want) break;
        if (!allowSet && added === 0) break;
      }
      return [...out.entries()].map(([id, similarity]) => ({ id, similarity }));
    },
    gaps() {
      return {
        orphans: countOf(stmt('SELECT count(*) AS c FROM vec_map v LEFT JOIN memories m ON m.id = v.id WHERE m.id IS NULL').get()),
        missing: countOf(stmt('SELECT count(*) AS c FROM memories m LEFT JOIN vec_map v ON v.id = m.id WHERE v.id IS NULL').get()),
      };
    },
    memoryRowsWithVectors(columns) {
      if (!tableExists('vec_map')) return [];
      ensureVec();
      return stmt(`SELECT ${columns.map((c) => `m.${c}`).join(', ')}, i.embedding
                     FROM memories m JOIN vec_map v ON v.id = m.id JOIN vec_items i ON i.rowid = v.rowid
                    ORDER BY m.rowSeq ASC`).all() as Row[];
    },
    memoryRowsWithoutVectors(columns) {
      if (!tableExists('vec_map')) return [];
      ensureVec();
      return stmt(`SELECT ${columns.map((c) => `m.${c}`).join(', ')}
                     FROM memories m LEFT JOIN vec_map v ON v.id = m.id
                    WHERE v.id IS NULL ORDER BY m.rowSeq ASC`).all() as Row[];
    },
    orphanVectors() {
      if (!tableExists('vec_map')) return [];
      ensureVec();
      return stmt(`SELECT v.id, i.embedding, v.rowid AS vecRowid
                     FROM vec_map v JOIN vec_items i ON i.rowid = v.rowid
                     LEFT JOIN memories m ON m.id = v.id
                    WHERE m.id IS NULL ORDER BY v.rowid ASC`).all() as Row[];
    },
    viewAll() {
      const out = new Map<string, Float32Array>();
      ensureVec();
      const rows = stmt(
        'SELECT m.id AS id, v.embedding AS emb FROM vec_items v JOIN vec_map m ON m.rowid = v.rowid',
      ).all() as Array<{ id: unknown; emb: Uint8Array }>;
      for (const r of rows) {
        const u8 = new Uint8Array(r.emb.buffer, r.emb.byteOffset, r.emb.byteLength);
        if (u8.byteLength === vecDim * 4) out.set(String(r.id), new Float32Array(u8.buffer, u8.byteOffset, vecDim));
      }
      return out;
    },
    checkpoint,
    backupTo,
    close() {
      if (ownsDb) {
        try { db?.close(); } catch { /* 忽略 */ }
        db = null;
        vecReady = false;
      }
    },
  };

  const backend: DatabaseBackend = {
    kind: 'sqlite',
    location: dbPath,
    dbPath,
    connect: open,
    close() {
      if (!ownsDb) return;
      try { db?.close(); } catch { /* 忽略 */ }
      db = null;
      statements.clear();
      vecReady = false;
    },
    tableExists,
    tableSql,
    columnNames,
    exec(sql) { open().exec(String(sql)); },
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
    tidy: createTidyRepository(open),
    queues,
    discards,
    vectors,
    vectorSearch(query, k, opts) {
      return vectors.search(query, k, opts);
    },
  };
  if (db) BACKENDS.set(db, backend);
  return backend;
}

/** 裸连接 / 后端都能用：测试传 DatabaseSync 时按连接缓存一个后端。 */
export function backendOf(target: DatabaseSync | DatabaseBackend): DatabaseBackend {
  // sqlite 后端与 pg 后端都带 transaction/memories/tableExists；裸 DatabaseSync 都没有。
  // src/db 的适配器是 DatabaseSync 形状的壳（有 transaction 但没有 tableExists），
  // 它把真正的后端挂在 `backend` 上，这里优先认那一个，别把壳当后端用。
  // src/db 的适配器壳把真后端挂在 BACKEND_KEY 上（Symbol，非枚举，不参与 duck typing）。
  // 不能用普通属性名 backend：StoreState 也有 backend 字段，backendTarget() 会误判成异步后端。
  const inner = (target as unknown as Record<symbol, DatabaseBackend | undefined>)[BACKEND_KEY];
  if (inner && (inner.kind === 'sqlite' || inner.kind === 'pg') && typeof inner.tableExists === 'function') {
    return inner;
  }
  const maybe = target as DatabaseBackend;
  if ((maybe?.kind === 'sqlite' || maybe?.kind === 'pg')
    && typeof maybe.transaction === 'function'
    && typeof maybe.tableExists === 'function') {
    return maybe;
  }
  const db = target as DatabaseSync;
  const hit = BACKENDS.get(db);
  if (hit) return hit;
  const created = createSqliteBackend({ connection: db, dbPath: ':memory:', pragmas: false });
  BACKENDS.set(db, created);
  return created;
}
