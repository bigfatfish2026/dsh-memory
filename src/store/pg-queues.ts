/**
 * pg 版 queues 仓储（2026-12-03，t-mx71b0xm-4fsi）。
 *
 * 覆盖 observe_task / ingest_files / pending_ops / curate_run / curate_queue。
 * SQL 与 sqlite 版逐条对应；pg 侧 bigint 主键没有 sequence，插入前统一用
 * runtime.nextId() 取 MAX(id)+1（同步桥只有一条连接，调用天然串行）。
 */
import type { LedgerCounts, LedgerId, LedgerRow } from '../ledger.js';
import type { QueueRepository } from './backend.js';
import type { PgRuntime } from './pg-runtime.js';
import type { Row } from './types.js';

export function createPgQueueRepository(rt: PgRuntime): QueueRepository {
  const countOne = (row: Row | undefined): number => Number(row?.n ?? row?.c ?? 0) || 0;
  return {
    hasObserveTaskTable: () => rt.tableExists('observe_task'),
    observeTaskPending(now, limit) {
      try {
        return rt.all(`SELECT "entity_key","entity_id","status","version","reason","tries"
                         FROM ${rt.tbl('observe_task')}
                        WHERE "status" = 'pending' OR ("status" = 'leased' AND "lease_until" < ?)
                        ORDER BY "enqueued_ts" ASC, "entity_key" ASC LIMIT ?`,
        [Number(now), Number(limit)]);
      } catch {
        return [];
      }
    },
    observeTaskVersion(entityKey) {
      return Number(rt.one(`SELECT "version" FROM ${rt.tbl('observe_task')} WHERE "entity_key" = ?`, [String(entityKey)])?.version ?? 0) || 0;
    },
    enqueueObserveTask({ entityKey, entityId, reason, now }) {
      const key = String(entityKey);
      const before = rt.one(`SELECT "version" FROM ${rt.tbl('observe_task')} WHERE "entity_key" = ?`, [key]);
      rt.run(`INSERT INTO ${rt.tbl('observe_task')}
                ("entity_key","entity_id","status","version","lease_owner","lease_until",
                 "enqueued_ts","updated_ts","tries","last_error","reason")
              VALUES (?, ?, 'pending', 1, '', 0, ?, ?, 0, '', ?)
              ON CONFLICT ("entity_key") DO UPDATE SET
                "version" = ${rt.tbl('observe_task')}."version" + 1, "status" = 'pending',
                "lease_owner" = '', "lease_until" = 0,
                "updated_ts" = excluded."updated_ts",
                "entity_id" = CASE WHEN excluded."entity_id" <> '' THEN excluded."entity_id" ELSE ${rt.tbl('observe_task')}."entity_id" END,
                "reason" = excluded."reason"`,
      [key, String(entityId), Number(now), Number(now), String(reason)]);
      return { version: this.observeTaskVersion(key), created: !before };
    },
    markObserveSkipped(entityKey, version, now, message) {
      return rt.run(`UPDATE ${rt.tbl('observe_task')}
                       SET "status" = 'done', "lease_owner" = '', "lease_until" = 0, "updated_ts" = ?, "last_error" = ?
                     WHERE "entity_key" = ? AND "version" = ?
                       AND ("status" = 'pending' OR ("status" = 'leased' AND "lease_until" < ?))`,
      [Number(now), String(message), String(entityKey), Number(version), Number(now)]);
    },
    leaseObserveTask({ entityKey, version, owner, leaseUntil, now }) {
      return rt.run(`UPDATE ${rt.tbl('observe_task')}
                       SET "status" = 'leased', "lease_owner" = ?, "lease_until" = ?, "updated_ts" = ?,
                           "version" = "version" + CASE WHEN "status" = 'leased' THEN 1 ELSE 0 END
                     WHERE "entity_key" = ? AND "version" = ?
                       AND ("status" = 'pending' OR ("status" = 'leased' AND "lease_until" < ?))`,
      [String(owner), Number(leaseUntil), Number(now), String(entityKey), Number(version), Number(now)]);
    },
    // 属主条件是「没传 owner 就不过滤」：裸 `? IS NULL` 在 pg 里没有类型上下文，
    // 规划阶段直接报 could not determine data type of parameter $n（生产上 observe
    // 收尾 20 条全 failed 就是它），所以参数显式 CAST(? AS text)。
    completeObserveTask(entityKey, version, now, owner = undefined) {
      const ownerText = owner === undefined || owner === null ? null : String(owner);
      return rt.run(`UPDATE ${rt.tbl('observe_task')}
                       SET "status" = 'done', "lease_owner" = '', "lease_until" = 0, "updated_ts" = ?, "last_error" = ''
                     WHERE "entity_key" = ? AND "status" = 'leased' AND "version" = ?
                       AND (CAST(? AS text) IS NULL OR "lease_owner" = ?)`,
      [Number(now), String(entityKey), Number(version), ownerText, ownerText]);
    },
    failObserveTask(entityKey, version, now, message, owner = undefined) {
      const ownerText = owner === undefined || owner === null ? null : String(owner);
      return rt.run(`UPDATE ${rt.tbl('observe_task')}
                       SET "status" = 'pending', "tries" = "tries" + 1, "last_error" = ?,
                           "lease_owner" = '', "lease_until" = 0, "updated_ts" = ?
                     WHERE "entity_key" = ? AND "version" = ?
                       AND (CAST(? AS text) IS NULL OR "lease_owner" = ?)`,
      [String(message), Number(now), String(entityKey), Number(version), ownerText, ownerText]);
    },
    ingestFile(path) {
      try { return rt.one(`SELECT * FROM ${rt.tbl('ingest_files')} WHERE "path" = ?`, [String(path)]) ?? null; } catch { return null; }
    },
    ingestFileLastAcked(path) {
      try {
        return Number(rt.one(`SELECT "last_acked_ts" FROM ${rt.tbl('ingest_files')} WHERE "path" = ?`, [String(path)])?.last_acked_ts ?? 0) || 0;
      } catch { return 0; }
    },
    ingestFileCount() {
      try { return countOne(rt.one(`SELECT count(*) AS "n" FROM ${rt.tbl('ingest_files')}`)); } catch { return 0; }
    },
    pendingOp(id) {
      try { return rt.one(`SELECT * FROM ${rt.tbl('pending_ops')} WHERE "id" = ?`, [Number(id)]); } catch { return undefined; }
    },
    pendingOpStatusAttempts(id) {
      try {
        const row = rt.one(`SELECT "status","attempts" FROM ${rt.tbl('pending_ops')} WHERE "id" = ?`, [Number(id)]);
        return row ? { status: String(row.status ?? ''), attempts: Number(row.attempts ?? 0) } : undefined;
      } catch { return undefined; }
    },
    pendingOpLastError(id) {
      try {
        return String(rt.one(`SELECT "last_error" FROM ${rt.tbl('pending_ops')} WHERE "id" = ?`, [Number(id)])?.last_error ?? '');
      } catch { return ''; }
    },
    pendingOpByKindKey(kind, dedupeKey) {
      try {
        return rt.one(`SELECT * FROM ${rt.tbl('pending_ops')} WHERE "kind" = ? AND "dedupe_key" = ?`,
          [String(kind), String(dedupeKey)]);
      } catch { return undefined; }
    },
    updatePendingOp(id, input) {
      const sets: string[] = [];
      const args: unknown[] = [];
      if (input.attempts !== undefined) { sets.push('"attempts" = ?'); args.push(Number(input.attempts)); }
      if (input.nextTryAt !== undefined) { sets.push('"next_try_at" = ?'); args.push(Number(input.nextTryAt)); }
      if (input.lastError !== undefined) { sets.push('"last_error" = ?'); args.push(input.lastError); }
      if (input.status !== undefined) { sets.push('"status" = ?'); args.push(String(input.status)); }
      sets.push('"updated_ts" = ?'); args.push(Number(input.updatedTs));
      args.push(Number(id));
      return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET ${sets.join(', ')} WHERE "id" = ?`, args);
    },
    updatePendingOpByKindKey(kind, dedupeKey, input) {
      return rt.run(`UPDATE ${rt.tbl('pending_ops')}
                       SET "attempts" = ?, "next_try_at" = ?, "last_error" = ?, "updated_ts" = ?
                     WHERE "kind" = ? AND "dedupe_key" = ?`,
      [Number(input.attempts), Number(input.nextTryAt), input.lastError, Number(input.updatedTs),
        String(kind), String(dedupeKey)]);
    },
    enqueueMergeOp({ dedupeKey, payload, nextTryAt, createdTs, updatedTs }) {
      rt.run(`INSERT INTO ${rt.tbl('pending_ops')}
                ("id","kind","dedupe_key","payload_json","attempts","next_try_at","last_error","status","created_ts","updated_ts")
              VALUES (?, 'merge_op', ?, ?, 0, ?, NULL, 'pending', ?, ?)
              ON CONFLICT ("kind","dedupe_key") DO UPDATE SET
                "payload_json" = excluded."payload_json", "updated_ts" = excluded."updated_ts",
                "attempts" = CASE WHEN ${rt.tbl('pending_ops')}."status" = 'dead'
                                    AND ${rt.tbl('pending_ops')}."payload_json" <> excluded."payload_json"
                                  THEN 0 ELSE ${rt.tbl('pending_ops')}."attempts" END,
                "status" = CASE WHEN ${rt.tbl('pending_ops')}."status" = 'dead'
                                  AND ${rt.tbl('pending_ops')}."payload_json" <> excluded."payload_json"
                                THEN 'pending' ELSE ${rt.tbl('pending_ops')}."status" END,
                "next_try_at" = CASE WHEN ${rt.tbl('pending_ops')}."status" = 'dead'
                                       AND ${rt.tbl('pending_ops')}."payload_json" <> excluded."payload_json"
                                     THEN excluded."updated_ts" ELSE ${rt.tbl('pending_ops')}."next_try_at" END`,
      [rt.nextId('pending_ops'), String(dedupeKey), String(payload), Number(nextTryAt), Number(createdTs), Number(updatedTs)]);
    },
    latestCompactBudget() {
      try {
        return rt.one(`SELECT "budget_json" FROM ${rt.tbl('curate_run')}
                        WHERE "channel"='compact' ORDER BY "started_ts" DESC LIMIT 1`);
      } catch { return undefined; }
    },
    upsertIngestFile({ path, mtime, size, lastAcked, status, attempts, lastError, updatedTs, mode }) {
      if (mode === 'insert') {
        rt.run(`INSERT INTO ${rt.tbl('ingest_files')}
                  ("path","mtime","size","last_acked_ts","status","attempts","last_error","updated_ts")
                VALUES (?, ?, ?, ?, ?, 0, NULL, ?) ON CONFLICT ("path") DO NOTHING`,
        [String(path), Number(mtime), Number(size), Number(lastAcked), String(status), Number(updatedTs)]);
        return;
      }
      if (mode === 'ack') {
        rt.run(`INSERT INTO ${rt.tbl('ingest_files')}
                  ("path","mtime","size","last_acked_ts","status","attempts","last_error","updated_ts")
                VALUES (?, ?, ?, ?, ?, 0, NULL, ?)
                ON CONFLICT ("path") DO UPDATE SET "mtime"=excluded."mtime", "size"=excluded."size",
                  "last_acked_ts"=excluded."last_acked_ts", "status"=excluded."status", "attempts"=0,
                  "last_error"=NULL, "updated_ts"=excluded."updated_ts"`,
        [String(path), Number(mtime), Number(size), Number(lastAcked), String(status), Number(updatedTs)]);
        return;
      }
      rt.run(`INSERT INTO ${rt.tbl('ingest_files')}
                ("path","mtime","size","last_acked_ts","status","attempts","last_error","updated_ts")
              VALUES (?, ?, ?, ?, ?, ?, ?, ?)
              ON CONFLICT ("path") DO UPDATE SET "status"=excluded."status", "attempts"=excluded."attempts",
                "last_error"=excluded."last_error", "updated_ts"=excluded."updated_ts"`,
      [String(path), Number(mtime), Number(size), Number(lastAcked), String(status), Number(attempts), lastError, Number(updatedTs)]);
    },
    insertIngestFileIfMissing({ path, mtime, size, lastAcked, updatedTs }) {
      rt.run(`INSERT INTO ${rt.tbl('ingest_files')}
                ("path","mtime","size","last_acked_ts","status","attempts","last_error","updated_ts")
              VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?)
              ON CONFLICT ("path") DO NOTHING`,
      [String(path), Number(mtime), Number(size), Number(lastAcked), Number(updatedTs)]);
    },
    updateIngestPending(path, lastAcked, updatedTs) {
      return rt.run(`UPDATE ${rt.tbl('ingest_files')}
                       SET "status"='pending', "last_acked_ts"=?, "attempts"=0, "last_error"=NULL, "updated_ts"=?
                     WHERE "path"=?`,
      [Number(lastAcked), Number(updatedTs), String(path)]);
    },
    insertPendingOp({ kind, dedupeKey, payload, nextTryAt, now, channel = null }) {
      if (channel !== null && channel !== undefined) {
        rt.run(`INSERT INTO ${rt.tbl('pending_ops')}
                  ("id","kind","channel","dedupe_key","payload_json","attempts","next_try_at","last_error","status","created_ts","updated_ts")
                VALUES (?, ?, ?, ?, ?, 0, ?, NULL, 'pending', ?, ?)
                ON CONFLICT ("kind","dedupe_key") DO UPDATE SET "payload_json"=excluded."payload_json",
                  "channel"=excluded."channel",
                  "updated_ts"=CASE WHEN ${rt.tbl('pending_ops')}."status"='running'
                                    THEN ${rt.tbl('pending_ops')}."updated_ts" ELSE excluded."updated_ts" END`,
        [rt.nextId('pending_ops'), String(kind), String(channel), String(dedupeKey), String(payload), Number(nextTryAt), Number(now), Number(now)]);
      } else {
        rt.run(`INSERT INTO ${rt.tbl('pending_ops')}
                  ("id","kind","dedupe_key","payload_json","attempts","next_try_at","last_error","status","created_ts","updated_ts")
                VALUES (?, ?, ?, ?, 0, ?, NULL, 'pending', ?, ?)
                ON CONFLICT ("kind","dedupe_key") DO UPDATE SET "payload_json"=excluded."payload_json",
                  "updated_ts"=CASE WHEN ${rt.tbl('pending_ops')}."status"='running'
                                    THEN ${rt.tbl('pending_ops')}."updated_ts" ELSE excluded."updated_ts" END`,
        [rt.nextId('pending_ops'), String(kind), String(dedupeKey), String(payload), Number(nextTryAt), Number(now), Number(now)]);
      }
    },
    revivePendingOp(kind, dedupeKey, nextTryAt, now) {
      rt.run(`UPDATE ${rt.tbl('pending_ops')}
                SET "attempts"=0, "status"='pending', "next_try_at"=?, "updated_ts"=?
              WHERE "kind"=? AND "dedupe_key"=?`,
      [Number(nextTryAt), Number(now), String(kind), String(dedupeKey)]);
    },
    duePendingOps({ now, kind = null, exclude = [], limit }) {
      const where = [`"status" = 'pending'`, '"next_try_at" <= ?'];
      const args: unknown[] = [Number(now)];
      if (kind) { where.push('"kind" = ?'); args.push(String(kind)); }
      const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
      if (skip.length) { where.push(`"id" NOT IN (${skip.map(() => '?').join(',')})`); args.push(...skip); }
      let sql = `SELECT * FROM ${rt.tbl('pending_ops')} WHERE ${where.join(' AND ')} ORDER BY "attempts" ASC, "next_try_at" ASC, "id" ASC`;
      if (limit !== null) { sql += ' LIMIT ?'; args.push(Number(limit)); }
      return rt.all(sql, args);
    },
    markRunningOp(id, now) {
      return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET "status" = 'running', "updated_ts" = ?
                      WHERE "id" = ? AND "status" = 'pending'`, [Number(now), Number(id)]);
    },
    startCurateRun({ runId, channel, stage, owner, leaseExpires, now }) {
      rt.run(`INSERT INTO ${rt.tbl('curate_run')}
                ("run_id","channel","state","stage","cursor_json","budget_json","owner",
                 "lease_expires","started_ts","heartbeat_ts","updated_ts")
              VALUES (?, ?, 'executing', ?, '{}', '{}', ?, ?, ?, ?, ?)`,
      [String(runId), String(channel), String(stage), String(owner), Number(leaseExpires),
        Number(now), Number(now), Number(now)]);
    },
    finishCurateRun({ runId, state, cursor, budget, now, stopReason }) {
      rt.run(`UPDATE ${rt.tbl('curate_run')}
                SET "state"=?, "cursor_json"=?, "budget_json"=?, "updated_ts"=?, "heartbeat_ts"=?,
                    "lease_expires"=0, "stop_reason"=? WHERE "run_id"=?`,
      [String(state), String(cursor), String(budget), Number(now), Number(now), String(stopReason).slice(0, 300), String(runId)]);
    },
    reapCurateRuns(now, state) {
      try {
        return rt.run(`UPDATE ${rt.tbl('curate_run')} SET "state"=?, "updated_ts"=?, "stop_reason"=?
                        WHERE "state"='executing' AND "lease_expires">0 AND "lease_expires"<?`,
        [String(state), Number(now), 'lease_expired', Number(now)]);
      } catch { return 0; }
    },
    insertCompactRun({ runId, budget, owner, now }) {
      rt.run(`INSERT INTO ${rt.tbl('curate_run')}
                ("run_id","channel","state","stage","cursor_json","budget_json","owner","lease_expires",
                 "started_ts","heartbeat_ts","updated_ts")
              VALUES (?, 'compact', 'done', 'compact', '{}', ?, ?, 0, ?, ?, ?)`,
      [String(runId), String(budget), String(owner), Number(now), Number(now), Number(now)]);
    },
    hasCurateTables() {
      return rt.tableExists('curate_queue') && rt.tableExists('curate_run');
    },
    curateOps({ channel, kind, leaseMs }) {
      const channelName = String(channel);
      const kindName = String(kind);
      return {
        ready: () => this.hasCurateTables(),
        select: ({ limit, exclude = [], now }) => {
          const skip = (Array.isArray(exclude) ? exclude : []).map((x) => Number(x)).filter((x) => Number.isFinite(x));
          const skipSql = skip.length ? ` AND "id" NOT IN (${skip.map(() => '?').join(',')})` : '';
          return rt.all(`SELECT "id","dedupe_key","payload_json","attempts","next_try_at"
                           FROM ${rt.tbl('curate_queue')}
                          WHERE "state"='ready' AND "channel"=? AND "kind"=? AND "next_try_at"<=?${skipSql}
                          ORDER BY "priority", "next_try_at", "id" LIMIT ?`,
          [channelName, kindName, Number(now), ...skip, Math.max(1, Number(limit) || 1)]) as LedgerRow[];
        },
        markRunning: (row, { now, owner, leaseMs: lease }) => rt.run(
          `UPDATE ${rt.tbl('curate_queue')}
              SET "state"='leased', "lease_owner"=?, "leased_ts"=?, "lease_expires"=?, "updated_ts"=?, "attempts"="attempts"+1
            WHERE "id"=? AND "state"='ready'`,
          [String(owner || ''), Number(now), Number(now) + Math.max(1000, Number(lease) || Number(leaseMs) || 180000),
            Number(now), row.id as LedgerId],
        ),
        mapClaimed: (row, attempts) => ({ ...row, attempts } as never),
        backState: 'ready',
        setDone: (id, { now }) => rt.run(
          `UPDATE ${rt.tbl('curate_queue')} SET "state"='done', "lease_owner"='', "lease_expires"=0, "updated_ts"=?, "last_error"=''
            WHERE "id"=? AND "state"='leased'`,
          [Number(now), id as LedgerId],
        ),
        setBack: (id, { message, attempts, nextTryAt, now }) => {
          if (attempts === null) {
            return rt.run(`UPDATE ${rt.tbl('curate_queue')}
                            SET "state"='ready', "lease_owner"='', "lease_expires"=0, "next_try_at"=?, "updated_ts"=?, "last_error"=?
                          WHERE "id"=?`, [Number(nextTryAt), Number(now), message, id as LedgerId]);
          }
          return rt.run(`UPDATE ${rt.tbl('curate_queue')}
                          SET "state"='ready', "lease_owner"='', "lease_expires"=0, "next_try_at"=?, "updated_ts"=?, "last_error"=?, "attempts"=?
                        WHERE "id"=?`, [Number(nextTryAt), Number(now), message, Number(attempts), id as LedgerId]);
        },
        setDead: (id, { message, attempts, now }) => {
          if (attempts === null) {
            return rt.run(`UPDATE ${rt.tbl('curate_queue')}
                            SET "state"='dead', "lease_owner"='', "lease_expires"=0, "updated_ts"=?, "last_error"=?
                          WHERE "id"=?`, [Number(now), message || 'attempts exhausted', id as LedgerId]);
          }
          return rt.run(`UPDATE ${rt.tbl('curate_queue')}
                          SET "state"='dead', "lease_owner"='', "lease_expires"=0, "updated_ts"=?, "last_error"=?, "attempts"=?
                        WHERE "id"=?`, [Number(now), message || 'attempts exhausted', Number(attempts), id as LedgerId]);
        },
        setSkipped: (id, { message, now }) => rt.run(
          `UPDATE ${rt.tbl('curate_queue')} SET "state"='skipped', "lease_owner"='', "lease_expires"=0, "updated_ts"=?, "last_error"=?
            WHERE "id"=? AND "state"='leased'`,
          [Number(now), String(message ?? '').slice(0, 500), id as LedgerId],
        ),
        reap: ({ now }) => rt.run(
          `UPDATE ${rt.tbl('curate_queue')}
              SET "state"='ready', "lease_owner"='', "leased_ts"=0, "lease_expires"=0, "updated_ts"=?
            WHERE "state"='leased' AND "channel"=? AND "kind"=? AND "lease_expires">0 AND "lease_expires"<?`,
          [Number(now), channelName, kindName, Number(now)],
        ),
        counts: () => {
          const out: Record<string, number> = { total: 0 };
          for (const r of rt.all(`SELECT "state", count(*) AS "n" FROM ${rt.tbl('curate_queue')}
                                   WHERE "channel"=? AND "kind"=? GROUP BY "state"`,
          [channelName, kindName]) as Row[]) {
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
      const row = rt.one(`SELECT "id","state" FROM ${rt.tbl('curate_queue')}
                           WHERE "channel"=? AND "kind"=? AND "dedupe_key"=?`,
      [String(channel), String(kind), String(dedupeKey)]);
      return row ? { id: Number(row.id), state: String(row.state) } : undefined;
    },
    enqueueCurate({ channel, kind, dedupeKey, payload, priority, now }) {
      rt.run(`INSERT INTO ${rt.tbl('curate_queue')}
                ("id","channel","kind","dedupe_key","payload_json","priority","entity_id",
                 "state","attempts","next_try_at","created_ts","updated_ts")
              VALUES (?, ?, ?, ?, ?, ?, 0, 'ready', 0, ?, ?, ?)
              ON CONFLICT ("channel","kind","dedupe_key") DO UPDATE
                SET "payload_json" = excluded."payload_json", "priority" = excluded."priority",
                    "updated_ts" = excluded."updated_ts"`,
      [rt.nextId('curate_queue'), String(channel), String(kind), String(dedupeKey), String(payload),
        Number(priority), Number(now), Number(now), Number(now)]);
      const row = rt.one(`SELECT "id" FROM ${rt.tbl('curate_queue')}
                           WHERE "channel"=? AND "kind"=? AND "dedupe_key"=?`,
      [String(channel), String(kind), String(dedupeKey)]);
      return row ? Number(row.id) : 0;
    },
    updateChannel(kind, channel) {
      try {
        return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET "channel" = ? WHERE "kind" = ? AND "channel" <> ?`,
          [String(channel), String(kind), String(channel)]);
      } catch {
        return 0;
      }
    },
    hasIngestTables() {
      return rt.tableExists('ingest_files') && rt.tableExists('pending_ops');
    },
    ensureChannelColumn() {
      if (!this.hasIngestTables()) return false;
      if (rt.columnNames('pending_ops').includes('channel')) return true;
      try {
        rt.run(`ALTER TABLE ${rt.tbl('pending_ops')} ADD COLUMN "channel" TEXT NOT NULL DEFAULT ''`);
        rt.run(`CREATE INDEX IF NOT EXISTS "idx_pending_channel" ON ${rt.tbl('pending_ops')}("channel","status","next_try_at","attempts")`);
        return true;
      } catch {
        return false;
      }
    },
    ensurePendingKinds(wanted) {
      // pg 侧 pending_ops 没有 sqlite 的 CHECK(kind IN ...)：表结构由迁移脚本一次性建好，
      // 新 kind 直接可写，这里只需确认表在。
      if (!this.hasIngestTables()) return false;
      void wanted;
      return true;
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
          const skipSql = skip.length ? ` AND "id" NOT IN (${skip.map(() => '?').join(',')})` : '';
          return rt.all(`SELECT * FROM ${rt.tbl('pending_ops')}
                          WHERE "status" = 'pending' AND "next_try_at" <= ?
                            AND "kind" IN (${ks.map(() => '?').join(',')})
                            AND ("channel" = ? OR "channel" = '')${skipSql}
                          ORDER BY "attempts" ASC, "next_try_at" ASC, "id" ASC LIMIT ?`,
          [Number(now), ...ks, chan, ...skip, Math.max(1, Number(limit) || 1)]) as LedgerRow[];
        },
        markRunning: (row, { now }) => rt.run(
          `UPDATE ${rt.tbl('pending_ops')} SET "status" = 'running', "channel" = ?, "updated_ts" = ?
            WHERE "id" = ? AND "status" = 'pending'`,
          [chan, Number(now), row.id as LedgerId],
        ),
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
        setDone: (id, { now, message }) => rt.run(
          `UPDATE ${rt.tbl('pending_ops')} SET "status" = 'done', "last_error" = ?, "updated_ts" = ? WHERE "id" = ?`,
          [message, Number(now), id as LedgerId],
        ),
        setBack: (id, { message, attempts, nextTryAt, now }) => {
          if (attempts === null) {
            return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET "status" = 'pending', "last_error" = ?, "updated_ts" = ? WHERE "id" = ?`,
              [message, Number(now), id as LedgerId]);
          }
          return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET "status" = 'pending', "attempts" = ?, "next_try_at" = ?, "last_error" = ?, "updated_ts" = ? WHERE "id" = ?`,
            [Number(attempts), Number(nextTryAt), message, Number(now), id as LedgerId]);
        },
        setDead: (id, { message, attempts, now }) => {
          if (attempts === null) {
            return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET "status" = 'dead', "last_error" = ?, "updated_ts" = ? WHERE "id" = ?`,
              [message || 'dead', Number(now), id as LedgerId]);
          }
          return rt.run(`UPDATE ${rt.tbl('pending_ops')} SET "status" = 'dead', "attempts" = ?, "last_error" = ?, "updated_ts" = ? WHERE "id" = ?`,
            [Number(attempts), message || 'dead', Number(now), id as LedgerId]);
        },
        reap: ({ now, maxAttempts }) => {
          const lease = Math.max(1000, Number(leaseMs) || 600000);
          const cap = Math.max(1, Math.floor(Number(maxAttempts) || 5));
          const chSql = chan ? ' AND "channel" = ?' : '';
          const args: unknown[] = [cap, cap, Number(now), Number(now) - lease];
          if (chan) args.push(chan);
          return rt.run(`UPDATE ${rt.tbl('pending_ops')}
                           SET "attempts" = "attempts" + 1,
                               "status" = CASE WHEN "attempts" + 1 >= ? THEN 'dead' ELSE 'pending' END,
                               "last_error" = CASE WHEN "attempts" + 1 >= ?
                                                 THEN 'lease_expired: ' || COALESCE(NULLIF("last_error", ''), '租约过期，没留原因')
                                                 ELSE 'lease_expired' END,
                               "updated_ts" = ?
                         WHERE "status" = 'running' AND "updated_ts" < ?${chSql}`, args);
        },
        counts: ({ kinds: only }) => {
          const ks = Array.isArray(only) && only.length ? only : list();
          const out: Record<string, number> & { total: number } = { total: 0 };
          if (!ks.length) return out as unknown as LedgerCounts;
          ready();
          try {
            const rows = rt.all(`SELECT "state", count(*) AS "n" FROM (
                                   SELECT CASE WHEN "status" = 'running' THEN 'running' ELSE "status" END AS "state"
                                     FROM ${rt.tbl('pending_ops')} WHERE "kind" IN (${ks.map(() => '?').join(',')})
                                      AND ("channel" = ? OR "channel" = '')
                                 ) x GROUP BY "state"`, [...ks, chan]) as Row[];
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
}
