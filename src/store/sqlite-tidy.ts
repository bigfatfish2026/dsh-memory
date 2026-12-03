/**
 * entity_tidy 的 SQL 仓储（2026-12-02，t-mx5l0t0n-o5si）。
 *
 * 实体整理/撤销合并是一条重维护路径，语句多、只跑夜间；把 SQL 收在这里，
 * src/entity-tidy.ts 只保留分组、判据、快照与账目逻辑。
 */
import type { DatabaseSync } from 'node:sqlite';
import type { Row } from './types.js';
import type { TidyRepository } from './backend.js';
import type { PersonRestoreStmts, TidyStmt, TidyStmts } from '../entity-tidy.js';

/** node:sqlite prepare 结果的最小结构；只在这里出现，业务层认 TidyStmt。 */
type SyncStmt = {
  all(...params: never[]): unknown[];
  get(...params: never[]): unknown;
  run(...params: never[]): { changes?: unknown; lastInsertRowid?: unknown };
};

/** 同步预编译语句包成 TidyStmt：同步桥把仓储方法 Promise 化后，语句面也必须是异步的。 */
function asyncStmt(stmt: SyncStmt): TidyStmt {
  return {
    async all(...params) {
      return stmt.all(...(params as never[])) as unknown as Array<Record<string, never>>;
    },
    async get(...params) {
      return stmt.get(...(params as never[])) as unknown as Record<string, never> | undefined;
    },
    async run(...params) {
      const out = stmt.run(...(params as never[]));
      return { changes: Number(out.changes) || 0, lastInsertRowid: Number(out.lastInsertRowid) || 0 };
    },
  };
}

function tableExists(db: DatabaseSync, name: string): boolean {
  try {
    return Boolean(db.prepare("SELECT 1 AS ok FROM sqlite_master WHERE type='table' AND name=?").get(name));
  } catch {
    return false;
  }
}

function personRestoreStatements(db: DatabaseSync): PersonRestoreStmts | null {
  const st = (sql: string): TidyStmt => asyncStmt(db.prepare(sql));
  try {
    const hasRel = tableExists(db, 'person_relations');
    return {
      byId: {
        names: st('SELECT * FROM person_names WHERE id=?'),
        plays: st('SELECT * FROM person_plays WHERE id=?'),
        identifiers: st('SELECT * FROM person_identifiers WHERE id=?'),
      },
      setEntity: {
        names: st('UPDATE person_names SET entity_id=? WHERE id=? AND entity_id=?'),
        plays: st('UPDATE person_plays SET entity_id=? WHERE id=? AND entity_id=?'),
        identifiers: st('UPDATE person_identifiers SET entity_id=? WHERE id=? AND entity_id=?'),
      },
      setMerged: {
        plays: st('UPDATE person_plays SET source=?, confidence=? WHERE id=?'),
        identifiers: st('UPDATE person_identifiers SET source=?, confidence=? WHERE id=?'),
      },
      insert: {
        names: st(`INSERT INTO person_names
          (id, entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
        plays: st(`INSERT INTO person_plays
          (id, entity_id, camp_id, role_norm, role_disp, source, confidence) VALUES (?, ?, ?, ?, ?, ?, ?)`),
        identifiers: st(`INSERT INTO person_identifiers
          (id, entity_id, namespace, scope, key, source, confidence, valid_from, valid_to)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`),
      },
      relation: hasRel ? {
        byId: st('SELECT * FROM person_relations WHERE id=?'),
        setSrc: st('UPDATE person_relations SET src_entity_id=? WHERE id=? AND src_entity_id=?'),
        setDst: st('UPDATE person_relations SET dst_entity_id=? WHERE id=? AND dst_entity_id=?'),
        insert: st(`INSERT INTO person_relations
          (id, src_entity_id, dst_entity_id, dst_label, kind, direction, scope, source, confidence, evidence,
           valid_from, valid_to, status, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
      } : null,
    };
  } catch {
    return null;
  }
}

export function createTidyRepository(connect: () => DatabaseSync): TidyRepository {
  const db = () => connect();
  return {
    hasPersonTables() {
      const d = db();
      return tableExists(d, 'person_identifiers') && tableExists(d, 'person_names') && tableExists(d, 'person_plays');
    },
    bumpSurfaceEpoch() {
      try {
        const d = db();
        const epoch = Number((d.prepare("SELECT value FROM meta WHERE key='entity_surface_epoch'").get() as Row | undefined)?.value || 0) + 1;
        d.prepare("INSERT INTO meta(key,value) VALUES ('entity_surface_epoch',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value")
          .run(String(epoch));
      } catch { /* 老库没有 meta 表：跳过 */ }
    },
    surfaceRowsFull() {
      try {
        return db().prepare('SELECT surface, norm, entity_id, count, flag FROM entity_surface').all() as Row[];
      } catch {
        return [];
      }
    },
    personDomainRows() {
      const d = db();
      const all = (sql: string): Row[] => {
        try { return d.prepare(sql).all() as Row[]; } catch { return []; }
      };
      return {
        names: all('SELECT entity_id, scope FROM person_names WHERE entity_id IS NOT NULL'),
        plays: all('SELECT entity_id, camp_id FROM person_plays'),
        identifiers: all('SELECT entity_id, namespace, scope, key FROM person_identifiers'),
      };
    },
    personDomainOfEntity(id) {
      try {
        const d = db();
        const scopes = new Set<string>();
        const camps = new Set<string>();
        const keys = new Set<string>();
        for (const r of d.prepare('SELECT scope FROM person_names WHERE entity_id=?').all(Number(id)) as Row[]) {
          const scope = String(r.scope ?? '');
          if (scope && scope !== 'global') scopes.add(scope);
        }
        for (const r of d.prepare('SELECT camp_id FROM person_plays WHERE entity_id=?').all(Number(id)) as Row[]) {
          const camp = String(r.camp_id ?? '');
          if (camp) camps.add(camp);
        }
        for (const r of d.prepare('SELECT namespace, scope, key FROM person_identifiers WHERE entity_id=?').all(Number(id)) as Row[]) {
          keys.add(`${String(r.namespace)}|${String(r.scope)}|${String(r.key)}`);
        }
        return { scopes: [...scopes], camps: [...camps], keys: [...keys] };
      } catch {
        return null;
      }
    },
    activeEntityRows() {
      return db().prepare("SELECT id, norm, display, etype, mem_count FROM entities WHERE status='active' ORDER BY id").all() as Row[];
    },
    applyStatements(hasOrigin) {
      const d = db();
      const st = (sql: string): TidyStmt => asyncStmt(d.prepare(sql));
      const hasPerson = this.hasPersonTables();
      const stmts: TidyStmts = { hasOrigin, hasPerson } as TidyStmts;
      try {
        stmts.selectMounts = st(`SELECT memory_id, role, ts,
            COALESCE(NULLIF(status, ''), 'active') AS status,
            attrs, version, prev_memory_id${hasOrigin ? ", COALESCE(origin, '') AS origin" : ''}
          FROM memory_entity WHERE entity_id=?`);
        stmts.mountRow = st('SELECT * FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
      } catch (error) {
        return { stmts: null, error: `memory_entity 读不了（${String((error as { message?: unknown })?.message || error)}）` };
      }
      try {
        stmts.insertMount = hasOrigin
          ? st(`INSERT OR IGNORE INTO memory_entity(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id, origin)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
          : st(`INSERT OR IGNORE INTO memory_entity(memory_id, entity_id, role, ts, status, attrs, version, prev_memory_id)
              VALUES (?, ?, ?, ?, ?, ?, ?, ?)`);
        stmts.moveSurfaces = st('UPDATE entity_surface SET entity_id=? WHERE surface=? AND entity_id=?');
        stmts.surfacesOf = st('SELECT surface, norm FROM entity_surface WHERE entity_id=?');
        stmts.deleteMount = st('DELETE FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
        stmts.mountOf = st('SELECT 1 AS ok FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
        stmts.entityOf = st('SELECT id, display, status FROM entities WHERE id=?');
        stmts.setStatus = st('UPDATE entities SET status=?, last_seen=? WHERE id=?');
        stmts.recalc = st('UPDATE entities SET mem_count=(SELECT count(*) FROM memory_entity WHERE entity_id=?) WHERE id=?');
        stmts.recordMerge = st(`INSERT INTO entity_merge(src_entity, dst_entity, reason, evidence, run_id, created_at)
          VALUES (?, ?, ?, ?, ?, ?)`);
        stmts.restoreSurface = st('UPDATE entity_surface SET entity_id=? WHERE surface=? AND entity_id=?');
        stmts.dropMount = st('DELETE FROM memory_entity WHERE entity_id=? AND memory_id=? AND role=?');
        stmts.earlierMount = st(`SELECT 1 AS ok FROM entity_merge e, json_each(e.evidence, '$.mounts') j
          WHERE e.id < ? AND e.undone_at = '' AND e.dst_entity = ?
            AND j.value ->> '$.memory_id' = ? AND j.value ->> '$.role' = ? LIMIT 1`);
        if (hasPerson) {
          stmts.personNamesOf = st('SELECT * FROM person_names WHERE entity_id=?');
          stmts.personPlaysOf = st('SELECT * FROM person_plays WHERE entity_id=?');
          stmts.personIdentifiersOf = st('SELECT * FROM person_identifiers WHERE entity_id=?');
          stmts.movePersonNames = st('UPDATE person_names SET entity_id=? WHERE entity_id=?');
          stmts.movePersonIdentifier = st('UPDATE person_identifiers SET entity_id=? WHERE id=?');
          stmts.mergePersonIdentifier = st('UPDATE person_identifiers SET source=?, confidence=? WHERE id=?');
          stmts.dropPersonIdentifier = st('DELETE FROM person_identifiers WHERE id=?');
          stmts.movePersonPlay = st('UPDATE person_plays SET entity_id=? WHERE id=?');
          stmts.mergePersonPlay = st('UPDATE person_plays SET source=?, confidence=? WHERE id=?');
          stmts.dropPersonPlay = st('DELETE FROM person_plays WHERE id=?');
          stmts.personLeft = st(`SELECT
              (SELECT count(*) FROM person_names WHERE entity_id=?)
            + (SELECT count(*) FROM person_plays WHERE entity_id=?)
            + (SELECT count(*) FROM person_identifiers WHERE entity_id=?) AS n`);
          stmts.restorePerson = personRestoreStatements(d);
          if (tableExists(d, 'person_relations')) {
            stmts.personRelationsOf = st('SELECT * FROM person_relations WHERE src_entity_id=? OR dst_entity_id=?');
            stmts.updateRelEnds = st('UPDATE person_relations SET src_entity_id=?, dst_entity_id=? WHERE id=?');
            stmts.findLiveRel = st(`SELECT * FROM person_relations
              WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=coalesce(?,-1)
                AND coalesce(dst_label,'')=coalesce(?,'') AND kind=? AND scope=?
                AND valid_to='' AND status IN ('active','pending')`);
            stmts.mergeRel = st('UPDATE person_relations SET evidence=?, confidence=?, valid_from=?, source=?, updated_at=? WHERE id=?');
            stmts.dropRel = st('DELETE FROM person_relations WHERE id=?');
            stmts.relLeft = st('SELECT count(*) AS n FROM person_relations WHERE src_entity_id=? OR dst_entity_id=?');
          }
        }
      } catch (error) {
        return { stmts: null, error: `账本表不全（${String((error as { message?: unknown })?.message || error)}）` };
      }
      return { stmts, error: '' };
    },
    mergePairsAll() {
      try {
        return (db().prepare('SELECT src_entity, dst_entity FROM entity_merge').all() as Row[])
          .map((r) => ({ src: Number(r.src_entity), dst: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    entityMergeRows() {
      try {
        return (db().prepare('SELECT src_entity, dst_entity FROM entity_merge').all() as Row[])
          .map((r) => ({ src_entity: Number(r.src_entity), dst_entity: Number(r.dst_entity) }));
      } catch {
        return [];
      }
    },
    recalcMemCount(id) {
      try {
        db().prepare('UPDATE entities SET mem_count=(SELECT count(*) FROM memory_entity WHERE entity_id=?) WHERE id=?')
          .run(Number(id), Number(id));
      } catch { /* 表不在就算了 */ }
    },
    mergeRowById(id = null) {
      try {
        return (id !== null && id !== undefined
          ? db().prepare("SELECT * FROM entity_merge WHERE id=? AND undone_at=''").get(Number(id))
          : db().prepare("SELECT * FROM entity_merge WHERE undone_at='' ORDER BY id DESC LIMIT 1").get()) as Row | undefined;
      } catch {
        return undefined;
      }
    },
    newerMerge(id, src, dst) {
      try {
        const row = db().prepare(`SELECT id FROM entity_merge
            WHERE undone_at='' AND id>? AND (src_entity IN (?,?) OR dst_entity IN (?,?))
            ORDER BY id DESC LIMIT 1`).get(Number(id), Number(src), Number(dst), Number(src), Number(dst)) as Row | undefined;
        return row ? { id: Number(row.id) } : undefined;
      } catch {
        return undefined;
      }
    },
    mergeRowsByRun(runId) {
      try {
        return (db().prepare("SELECT id FROM entity_merge WHERE run_id=? AND undone_at='' ORDER BY id DESC")
          .all(String(runId)) as Row[]).map((r) => ({ id: Number(r.id) }));
      } catch {
        return [];
      }
    },
    setEntityStatus(id, status, lastSeen) {
      db().prepare('UPDATE entities SET status=?, last_seen=? WHERE id=?').run(String(status), String(lastSeen), Number(id));
    },
    markMergeUndone(id, at) {
      try {
        return Number(db().prepare("UPDATE entity_merge SET undone_at=? WHERE id=? AND undone_at=''")
          .run(String(at), Number(id)).changes) || 0;
      } catch {
        return 0;
      }
    },
  };
}
