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
import type {
  DatabaseBackend, DiscardRepository, EntityRepository, LinkRepository, MemoryRepository, MetaRepository,
  VectorRepository,
} from './backend.js';
import type { Row } from './types.js';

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
    gateRows() {
      return stmt('SELECT id, text, entities, ts, status, rowSeq FROM memories ORDER BY rowSeq, id').all() as Array<{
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

  const discards: DiscardRepository = {
    insert({ text, sourceFile, verdict, reason }) {
      stmt('INSERT INTO discards(text, source_file, verdict, reason, ts) VALUES (?, ?, ?, ?, ?)')
        .run(text, sourceFile, verdict, reason, new Date().toISOString());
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
    transaction,
    readTransaction,
    checkpoint,
    integrityCheck,
    backupTo,
    meta,
    memories,
    links,
    entities,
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
  if ((target as DatabaseBackend)?.kind === 'sqlite' && typeof (target as DatabaseBackend).transaction === 'function') {
    return target as DatabaseBackend;
  }
  const db = target as DatabaseSync;
  const hit = BACKENDS.get(db);
  if (hit) return hit;
  const created = createSqliteBackend({ connection: db, dbPath: ':memory:', pragmas: false });
  BACKENDS.set(db, created);
  return created;
}
