/**
 * 人物索引夜间维护（S5）：
 *
 *   - resolvePendingNames：待审名字（person_names.entity_id IS NULL）每晚无条件重算一遍，
 *     能解析到人就改指过去；不新建实体、不问模型。幂等：同一状态连跑两次表内容不变。
 *   - scanPendingNameIssues：只报不写。四类清单给 entity-tidy-report.md，不出队列、不自动合。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §9.5（派生数据重算 / 扫待审名字）。
 * 与运行时同一条 resolve 链（person-resolve.ts），这边只负责「什么时候重算」和「怎么记账」。
 */
import type { DatabaseSync } from 'node:sqlite';
import { personResolverOf } from './person-resolve.js';
import { withNestedTransaction } from './shared/tx.js';

/** 一轮待审名字重算的账。 */
export interface PendingResolveResult {
  /** 本轮扫到的待审行数（entity_id IS NULL）。 */
  scanned: number;
  /** 本轮改指成功的行数。 */
  resolved: number;
  /** 解析出歧义的行数（保持待审）。 */
  ambiguous: number;
  /** 仍然解析不出的行数（保持待审）。 */
  unresolved: number;
  /** 按解析路径分项（hit_name / hit_role / hit_identifier / ambiguous / none）。 */
  byPath: Record<string, number>;
}

/** 待审名字清单的一类问题。 */
export interface PendingNameIssue {
  kind: 'pending_low_confidence' | 'scope_conflict' | 'multi_global' | 'points_merged';
  /** 一行一条，已按人可读格式拼好（含 id / scope / norm / 原因）。 */
  detail: string;
}

/** 扫待审名字的产物。 */
export interface PendingNameScan {
  /** 四类问题的总条数（不是明细条数上限）。 */
  total: number;
  /** 明细，每类最多 20 条，其余只报数。 */
  items: PendingNameIssue[];
  /** 分项计数，写报告与日志用。 */
  counts: Record<PendingNameIssue['kind'], number>;
  /** 待审行总数（entity_id IS NULL）。 */
  pending: number;
}

/** 低置信阈值：低于它才算「待审且不可信」（与 resolveAndRecord 写待审行时的 0.4 同档）。 */
const LOW_CONFIDENCE = 0.5;

/** 明细每类最多铺几条。 */
const DETAIL_LIMIT = 20;

/**
 * 待审名字重算。只动 person_names.entity_id / confidence / evidence / last_seen 四列。
 * @returns 账；dryRun 时只算不写，账的口径与真跑一致。
 */
export function resolvePendingNames(
  db: DatabaseSync,
  { dryRun = false, now = Date.now(), log = null }: {
    dryRun?: boolean;
    now?: number;
    log?: ((line: string) => void) | null;
  } = {},
): PendingResolveResult {
  const emit: (line: string) => void = typeof log === 'function' ? log : () => {};
  const out: PendingResolveResult = { scanned: 0, resolved: 0, ambiguous: 0, unresolved: 0, byPath: {} };
  let rows: Array<{ id: number; scope: string; display: string }>;
  try {
    rows = db.prepare(
      'SELECT id, scope, display FROM person_names WHERE entity_id IS NULL ORDER BY id',
    ).all() as Array<{ id: number; scope: string; display: string }>;
  } catch (error) {
    // 三表没建的老库：安静跳过（维护 task 每天都会入队，不是错误）。
    emit(`[person-pending] 跳过：person_names 读不到（${String((error as Error | null)?.message || error)}）`);
    return out;
  }
  out.scanned = rows.length;
  if (!rows.length) {
    emit(`[person-pending] 无待审名字（scanned=0）dryRun=${dryRun}`);
    return out;
  }
  const resolver = personResolverOf(db);
  const index = resolver.indexSnapshot();
  if (!index) {
    emit('[person-pending] 跳过：人物索引不可用（person_schema_version 缺失）');
    out.unresolved = rows.length;
    return out;
  }
  const stamp = new Date(now).toISOString();
  const updates: Array<{ id: number; entityId: number; confidence: number; evidence: string; display: string; scope: string }> = [];
  for (const row of rows) {
    const scope = String(row.scope ?? '') || 'global';
    const r = resolver.resolveWithIndex(index, row.display, scope, {
      campId: scope.startsWith('c:') ? scope.slice(2) : '',
    });
    out.byPath[r.path] = (out.byPath[r.path] || 0) + 1;
    if (r.entityId === null) {
      if (r.path === 'ambiguous') out.ambiguous += 1;
      else out.unresolved += 1;
      continue;
    }
    // 角色反查只证明「演过这个角色」，不证明这个角色名是演员的别名：
    // 待审行保持待审，别把它写成 person_names 的已确认名字（审计 P0-6，角色只写 plays）。
    if (r.path === 'hit_role') {
      out.unresolved += 1;
      continue;
    }
    out.resolved += 1;
    updates.push({
      id: Number(row.id),
      entityId: Number(r.entityId),
      confidence: Number(r.confidence.toFixed(3)),
      evidence: `pending_resolve ${r.path}: ${r.reason}`.slice(0, 400),
      display: String(row.display ?? ''),
      scope: String(row.scope ?? ''),
    });
  }
  if (!dryRun && updates.length) {
    const planned = out.resolved;
    // 事务包一层：外层已有事务就走 SAVEPOINT，别再 BEGIN 把调用方的事务顶掉（审计 P0-7）。
    // 条件带 display/scope → 扫描后名字被改写的不写；带 actors 状态 → 指向墓碑的不写；
    // 计数按 changes 而不是待写列表长度。
    const stmt = db.prepare(`UPDATE person_names SET entity_id = ?, confidence = ?, evidence = ?, last_seen = ?
      WHERE id = ? AND entity_id IS NULL AND display = ? AND scope = ?
        AND EXISTS (SELECT 1 FROM entities e WHERE e.id = ? AND e.status = 'active')`);
    let done = 0;
    withNestedTransaction(db, 'person_pending_resolve', () => {
      for (const u of updates) {
        done += Number(stmt.run(u.entityId, u.confidence, u.evidence, stamp, u.id, u.display, u.scope, u.entityId).changes) || 0;
      }
    });
    out.resolved = done;
    if (done < planned) out.unresolved += planned - done;
  }
  emit(
    `[person-pending] 待审名字 扫描 ${out.scanned} 命中 ${out.resolved} 歧义 ${out.ambiguous} 未解析 ${out.unresolved} ` +
      `（dryRun=${dryRun} path=${JSON.stringify(out.byPath)}）`,
  );
  return out;
}

/**
 * 扫待审名字（只读）：稿 §9.5 的四类清单。
 * 1) entity_id 为空且置信度低；2) 同一 (scope, norm) 指向多个 actor；
 * 3) 同一个 actor 挂两个以上 global 名；4) 指向的 actor 已是 status='merged'。
 */
export function scanPendingNameIssues(db: DatabaseSync, { log = null }: { log?: ((line: string) => void) | null } = {}): PendingNameScan {
  const emit: (line: string) => void = typeof log === 'function' ? log : () => {};
  const counts: Record<PendingNameIssue['kind'], number> = {
    pending_low_confidence: 0,
    scope_conflict: 0,
    multi_global: 0,
    points_merged: 0,
  };
  const items: PendingNameIssue[] = [];
  const push = (kind: PendingNameIssue['kind'], detail: string): void => {
    counts[kind] += 1;
    if (counts[kind] <= DETAIL_LIMIT) items.push({ kind, detail });
  };
  let pending = 0;
  try {
    pending = Number((db.prepare('SELECT count(*) AS n FROM person_names WHERE entity_id IS NULL').get() as { n?: unknown } | undefined)?.n || 0);
    const low = db.prepare(
      `SELECT id, scope, norm, display, confidence FROM person_names
        WHERE entity_id IS NULL AND confidence < ? ORDER BY confidence ASC, id ASC`,
    ).all(LOW_CONFIDENCE) as Array<Record<string, unknown>>;
    for (const r of low) {
      push('pending_low_confidence', `id=${r.id} scope=${r.scope} norm=${r.norm} display=${r.display} confidence=${r.confidence}`);
    }
    const conflict = db.prepare(
      `SELECT scope, norm, count(DISTINCT entity_id) AS n, group_concat(DISTINCT entity_id) AS ids
         FROM person_names WHERE entity_id IS NOT NULL
        GROUP BY scope, norm HAVING n > 1 ORDER BY n DESC, scope, norm`,
    ).all() as Array<Record<string, unknown>>;
    for (const r of conflict) {
      push('scope_conflict', `scope=${r.scope} norm=${r.norm} 指向 ${r.n} 个 actor：${r.ids}`);
    }
    const multi = db.prepare(
      `SELECT entity_id, count(DISTINCT norm) AS n, group_concat(DISTINCT norm) AS norms
         FROM person_names WHERE entity_id IS NOT NULL AND scope = 'global'
        GROUP BY entity_id HAVING n > 1 ORDER BY n DESC, entity_id`,
    ).all() as Array<Record<string, unknown>>;
    for (const r of multi) {
      push('multi_global', `entity=${r.entity_id} 挂 ${r.n} 个 global 名：${r.norms}`);
    }
    const merged = db.prepare(
      `SELECT pn.id, pn.entity_id, pn.scope, pn.norm FROM person_names pn
         JOIN entities e ON e.id = pn.entity_id WHERE e.status = 'merged' ORDER BY pn.id`,
    ).all() as Array<Record<string, unknown>>;
    for (const r of merged) {
      push('points_merged', `id=${r.id} entity=${r.entity_id} scope=${r.scope} norm=${r.norm}`);
    }
  } catch (error) {
    emit(`[person-pending] 扫待审失败（三表不在？）：${String((error as Error | null)?.message || error)}`);
  }
  const total = Object.values(counts).reduce((s, n) => s + n, 0);
  emit(
    `[person-pending] 待审清单 pending=${pending} 低置信 ${counts.pending_low_confidence} ` +
      `scope冲突 ${counts.scope_conflict} 多global名 ${counts.multi_global} 指墓碑 ${counts.points_merged}`,
  );
  return { total, items, counts, pending };
}
