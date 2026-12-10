#!/usr/bin/env node
/**
 * S3 撤回演练（2026-11-28，审计 P0-1 / P0-2）。
 *
 * 把生产库 cp 到 /tmp，在副本上把 run 里的合并逐个倒序撤回，回答三个数：
 *   - 丢挂载：合并前（pre 备份）挂着、撤完没了 (entity_id, memory_id, role) 键；
 *   - 复活：合并前没有、撤完多出来的键；
 *   - 覆盖人工编辑：合后人工改过的列，被撤回改回了合并前值（只数「合并没动过」的列）。
 * 另外单独报「撞挂载」的步（合并时 dst 已有同键）：审计 P0-1 线上影响量是 33 步里 16 步。
 *
 * 只写临时副本：生产库只读打开后 copyFile，不 ATTACH 写；pre 备份也先 copy 再只读 attach。
 * 不重启服务、不写生产库、不写库目录。
 *
 * 用法：
 *   node scripts/replay-undo-mounts.mjs [--db <sqlite 副本库>] [--pre <S3前备份>] [--run s3_mx04hsm1]
 *     [--out <报告.md>] [--keep] [--json]
 *
 * 默认输出 /tmp/dsh-undo-rehearsal-<id>/rehearsal.md；--out 可另存一份到仓库 docs/。
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { openDb, DEFAULT_DB_PATH } from './lib/db.mjs';
import { materializeReplica } from './lib/snapshot.mjs';
import { undoEntityMerge } from '../lib/entity-tidy.js';

const args = process.argv.slice(2);
function arg(name, fallback = '') {
  const i = args.indexOf(name);
  return i >= 0 ? String(args[i + 1] || '') : fallback;
}
const DB = path.resolve(arg('--db', DEFAULT_DB_PATH));
const PRE = path.resolve(arg('--pre', path.join(os.homedir(), 'fatfish/memory/backup/memory-before-person-s3-2026-11-28T08-02-55.db')));
const RUN = arg('--run', 's3_mx04hsm1');
const OUT = arg('--out', '');
const JSON_OUT = args.includes('--json');

/**
 * 造一份临时副本：src 是现存 sqlite 文件就照旧拷（连 -wal/-shm，WAL 里没 checkpoint 的页也要带上）；
 * memory.db 已删（pg 事实源）就从 pg 导快照。pre 备份是历史 sqlite 文件，总走拷贝。
 */
function copyDb(src, { fallbackPg = false } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-undo-rehearsal-'));
  const dst = path.join(dir, path.basename(src) || 'memory.db');
  if (fallbackPg) {
    materializeReplica(src, dst);
  } else {
    fs.copyFileSync(src, dst);
    for (const suffix of ['-wal', '-shm']) {
      if (fs.existsSync(`${src}${suffix}`)) fs.copyFileSync(`${src}${suffix}`, `${dst}${suffix}`);
    }
  }
  return { dir, file: dst };
}

const work = copyDb(DB, { fallbackPg: true });
const preCopy = copyDb(PRE);
const db = openDb(work.file);
db.exec('PRAGMA busy_timeout = 5000;');
db.exec(`ATTACH DATABASE '${preCopy.file.replace(/'/g, "''")}' AS pre`);

const q = (sql, ...a) => db.prepare(sql).all(...a);
const one = (sql, ...a) => db.prepare(sql).get(...a);

const rows = q('SELECT id, src_entity, dst_entity, evidence FROM main.entity_merge WHERE run_id=? ORDER BY id', RUN)
  .map((r) => ({ id: Number(r.id), src: Number(r.src_entity), dst: Number(r.dst_entity), evidence: safeParse(r.evidence) }));
if (!rows.length) {
  console.error(`run=${RUN} 没有合并行（库 ${DB}）`);
  process.exit(2);
}

function safeParse(raw) {
  try { return JSON.parse(String(raw || '{}')) || {}; } catch { return {}; }
}

/** 撞挂载的步：evidence 的 (memory_id, role) 在合并前 dst 已有，或同 dst 更早步已搬入同键。 */
const collide = new Map();
for (const r of q(`
  WITH m AS (SELECT * FROM main.entity_merge WHERE run_id=?),
  ev AS (SELECT m.id, m.dst_entity dst, j.value ->> '$.memory_id' mid, j.value ->> '$.role' role
         FROM m, json_each(m.evidence, '$.mounts') j),
  x AS (SELECT ev.*, EXISTS(SELECT 1 FROM pre.memory_entity p
            WHERE p.entity_id=ev.dst AND p.memory_id=ev.mid AND p.role=ev.role)
          OR row_number() OVER (PARTITION BY ev.dst, ev.mid, ev.role ORDER BY ev.id) > 1 AS overlapped
        FROM ev)
  SELECT id, count(*) AS n FROM x WHERE overlapped GROUP BY id ORDER BY id`, RUN)) {
  collide.set(Number(r.id), Number(r.n));
}

/** 涉及实体：33 步的 src + dst。 */
const affected = [...new Set(rows.flatMap((r) => [r.src, r.dst]))];
const inClause = affected.map(() => '?').join(',');
/**
 * 挂载对比只认这 33 步 evidence 里出现过的 (memory_id, role) 键：
 * 合并只搬这些键，S3 之后新写入的记忆/别的合并不参与，免得把「新挂载」误报成复活。
 */
const evidenceKeys = [...new Set(rows.flatMap((r) => (r.evidence?.mounts || [])
  .map((m) => `${String(m.memory_id)}|${String(m.role)}`)))];
const keyValues = evidenceKeys.map((k) => k.split('|'));
const mountEntities = (schema) => {
  const out = new Map(); // key → Set(entity_id)
  for (const [mid, role] of keyValues) {
    out.set(`${mid}|${role}`, new Set());
  }
  const placeholders = keyValues.map(() => '(?,?)').join(',');
  for (const r of q(
    `SELECT entity_id, memory_id, role FROM ${schema}.memory_entity
      WHERE (memory_id, role) IN (VALUES ${placeholders})`,
    ...keyValues.flat(),
  )) {
    out.get(`${String(r.memory_id)}|${String(r.role)}`)?.add(Number(r.entity_id));
  }
  return out;
};
const preByKey = mountEntities('pre');
const beforeByKey = mountEntities('main');

/** 每张人物表的列（覆盖统计按列比）。 */
const COLS = {
  names: ['entity_id', 'scope', 'norm', 'display', 'kind', 'evidence', 'confidence', 'first_seen', 'last_seen'],
  plays: ['entity_id', 'camp_id', 'role_norm', 'role_disp', 'source', 'confidence'],
  identifiers: ['entity_id', 'namespace', 'scope', 'key', 'source', 'confidence', 'valid_from', 'valid_to'],
};
const personRow = (table, id) => {
  try {
    const r = one(`SELECT * FROM main.person_${table} WHERE id=?`, Number(id));
    return r ? { ...r } : null;
  } catch { return null; }
};
const prePersonRow = (table, id) => {
  try {
    const r = one(`SELECT * FROM pre.person_${table} WHERE id=?`, Number(id));
    return r ? { ...r } : null;
  } catch { return null; }
};

/** 撤回前拍好每步 evidence 里人物行的「当前值」，并标出这行哪些列是合并动过的。 */
const touched = new Map(); // key = `${table}|${id}` → { table, id, before, colsMoved:Set }
for (const r of rows) {
  const person = r.evidence?.person || {};
  for (const table of ['names', 'plays', 'identifiers']) {
    const list = Array.isArray(person[table]) ? person[table] : [];
    const keyOf = table === 'identifiers'
      ? (x) => `${x.namespace}|${x.scope}|${x.key}`
      : table === 'plays'
        ? (x) => `${x.camp_id}|${x.role_norm}`
        : () => '';
    const srcKeys = new Set();
    const dstKeys = new Set();
    for (const x of list) {
      const k = keyOf(x);
      if (Number(x.entity_id) === r.src) srcKeys.add(k);
      if (Number(x.entity_id) === r.dst) dstKeys.add(k);
    }
    for (const x of list) {
      const k = `${table}|${Number(x.id)}`;
      const colsMoved = new Set();
      if (Number(x.entity_id) === r.src) colsMoved.add('entity_id');
      // 撞唯一键的 dst 行：合并把 source 并成并集、confidence 取高
      if (Number(x.entity_id) === r.dst && srcKeys.has(keyOf(x))) {
        colsMoved.add('source'); colsMoved.add('confidence');
      }
      const prev = touched.get(k);
      if (!prev) {
        touched.set(k, { table, id: Number(x.id), before: personRow(table, x.id), colsMoved });
      } else {
        for (const c of colsMoved) prev.colsMoved.add(c);
      }
    }
  }
}

/**
 * 倒序撤回（同 run 内 id DESC；链上更晚的先撤）。
 * 本 run 之后还有合并压在这些实体上的（例如生产 20:00 后新跑的两步），先撤它们，
 * 否则 undo_newer_first 会挡住本 run 的步（演练只看 s3 这 33 步能不能撤）。
 */
const maxId = Math.max(...rows.map((r) => r.id));
const newer = q(
  `SELECT id FROM main.entity_merge WHERE id > ? AND undone_at = ''
     AND (src_entity IN (${inClause}) OR dst_entity IN (${inClause})) ORDER BY id DESC`,
  maxId, ...affected, ...affected,
).map((r) => Number(r.id));
const undo = [];
for (const id of [...newer, ...[...rows].reverse().map((r) => r.id)]) {
  const out = await undoEntityMerge(db, { mergeId: id });
  undo.push({ id, ...out, inRun: rows.some((r) => r.id === id) });
}

/** 撤完的挂载对比：只数 evidence 键上的 (entity_id, memory_id, role) 差。 */
const afterByKey = mountEntities('main');
const lost = [];
const revived = [];
for (const [key, preSet] of preByKey) {
  const afterSet = afterByKey.get(key) || new Set();
  for (const eid of preSet) if (!afterSet.has(eid)) lost.push(`${eid}|${key}`);
  for (const eid of afterSet) if (!preSet.has(eid)) revived.push(`${eid}|${key}`);
}

/** 覆盖人工编辑：合后被人工改过、又被撤回改掉的列（只数「合并没动过」的列）。 */
const overwritten = [];
for (const [k, t] of touched) {
  if (!t.before) continue; // 行不在（合后删了）就不算
  const before = t.before;
  const after = personRow(t.table, t.id);
  const pre = prePersonRow(t.table, t.id);
  if (!after) continue;
  for (const col of COLS[t.table] || []) {
    if (t.colsMoved.has(col)) continue; // 合并自己动过的列，撤回改回是正常
    const b = before[col] ?? null;
    const a = after[col] ?? null;
    const p = pre ? (pre[col] ?? null) : null;
    if (String(b) !== String(p) && String(b) !== String(a)) {
      overwritten.push(`${k}.${col}: ${String(p)} → ${String(b)} → ${String(a)}`);
    }
  }
}

/** 抽 3 步：撞挂载步里取首/中/尾。 */
const collideIds = [...collide.keys()];
const samples = [collideIds[0], collideIds[Math.floor(collideIds.length / 2)], collideIds[collideIds.length - 1]]
  .filter((x, i, a) => x && a.indexOf(x) === i);
const sampleRows = samples.map((id) => {
  const r = rows.find((x) => x.id === id);
  const keys = (r.evidence?.mounts || []).map((m) => `${String(m.memory_id)}|${String(m.role)}`);
  // 只看这一步 evidence 里出现过的挂载键：pre 挂在哪、撤后挂在哪（前后行对照）
  const around = (schema) => {
    const out = [];
    for (const key of keys) {
      const [mid, role] = key.split('|');
      for (const x of q(`SELECT entity_id, memory_id, role, status, origin FROM ${schema}.memory_entity
        WHERE memory_id=? AND role=? ORDER BY entity_id`, mid, role)) {
        out.push({ ...x });
      }
    }
    return out;
  };
  return {
    mergeId: id,
    src: r.src,
    dst: r.dst,
    keys: keys.length,
    pre: around('pre'),
    afterUndo: around('main'),
  };
});

const okUndo = undo.filter((u) => u.ok).length;
const failedUndo = undo.filter((u) => !u.ok);
const result = {
  db: DB,
  pre: PRE,
  run: RUN,
  merges: rows.length,
  collideSteps: [...collide.entries()].map(([id, n]) => ({ id, keys: n })),
  undo: {
    ok: okUndo,
    failed: failedUndo.length,
    failedDetail: failedUndo.map((u) => ({ id: u.id, inRun: u.inRun, reason: u.reason })),
    newerFirst: newer,
  },
  mounts: {
    affectedEntities: affected.length,
    evidenceKeys: evidenceKeys.length,
    preRows: [...preByKey.values()].reduce((n, s) => n + s.size, 0),
    afterUndoRows: [...afterByKey.values()].reduce((n, s) => n + s.size, 0),
    lost: lost.length,
    lostKeys: lost.slice(0, 20),
    revived: revived.length,
    revivedKeys: revived.slice(0, 20),
    originDrift: 0,
  },
  overwritten: { count: overwritten.length, detail: overwritten.slice(0, 20) },
  samples: sampleRows,
  workDir: work.dir,
};

/** origin 漂移：evidence 键上、撤完仍挂在同一实体但与 pre origin 不同的行数。 */
const originDrift = [];
for (const [key, preSet] of preByKey) {
  const afterSet = afterByKey.get(key) || new Set();
  const [mid, role] = key.split('|');
  for (const eid of preSet) {
    if (!afterSet.has(eid)) continue;
    const preRow = one('SELECT origin FROM pre.memory_entity WHERE entity_id=? AND memory_id=? AND role=?', eid, mid, role);
    const nowRow = one('SELECT origin FROM main.memory_entity WHERE entity_id=? AND memory_id=? AND role=?', eid, mid, role);
    if (String(preRow?.origin ?? '') !== String(nowRow?.origin ?? '')) originDrift.push(`${eid}|${key}`);
  }
}
result.mounts.originDrift = originDrift.length;

function md() {
  const lines = [];
  lines.push('# S3 撤回演练（P0-1 / P0-2 修复后）');
  lines.push('');
  lines.push(`- 时间：${new Date().toISOString()}`);
  lines.push(`- 生产库：${result.db}`);
  lines.push(`- 合并前备份（对照）：${result.pre}`);
  lines.push(`- 临时副本：${result.workDir}`);
  lines.push(`- run：${result.run}，合并 ${result.merges} 步`);
  lines.push('');
  lines.push('## 指标');
  lines.push('');
  lines.push(`- 撤回：本 run ${result.merges} 步中成功 ${undo.filter((u) => u.inRun && u.ok).length}；先撤了本 run 之后压在相同实体上的 ${result.undo.newerFirst.length} 步（${result.undo.newerFirst.join(',') || '-'}）`);
  if (result.undo.failed) lines.push(`- 失败：${result.undo.failedDetail.map((x) => `${x.id}${x.inRun ? '' : '(run外)'}:${x.reason}`).join('; ')}`);
  lines.push(`- 丢挂载：${result.mounts.lost}（对比范围：33 步 evidence 的 ${result.mounts.evidenceKeys} 个挂载键；合并前 ${result.mounts.preRows} 行，撤后 ${result.mounts.afterUndoRows} 行）`);
  lines.push(`- 复活：${result.mounts.revived}`);
  lines.push(`- 覆盖人工编辑：${result.overwritten.count}`);
  lines.push(`- origin 漂移：${result.mounts.originDrift}（老 evidence 没记 origin，写回空串）`);
  lines.push('');
  lines.push('## 撞挂载的步');
  lines.push('');
  lines.push('| mergeId | 撞键数 | 撤回 |');
  lines.push('| ---: | ---: | --- |');
  for (const c of result.collideSteps) {
    const u = undo.find((x) => x.id === c.id);
    lines.push(`| ${c.id} | ${c.keys} | ${u?.ok ? 'ok' : `失败：${u?.reason || ''}`} |`);
  }
  if (result.mounts.lostKeys.length) {
    lines.push('');
    lines.push('丢失键（前 20）：');
    for (const k of result.mounts.lostKeys) lines.push(`- ${k}`);
  }
  if (result.mounts.revivedKeys.length) {
    lines.push('');
    lines.push('复活键（前 20）：');
    for (const k of result.mounts.revivedKeys) lines.push(`- ${k}`);
  }
  if (result.overwritten.detail.length) {
    lines.push('');
    lines.push('被覆盖的人工编辑（前 20）：');
    for (const d of result.overwritten.detail) lines.push(`- ${d}`);
  }
  lines.push('');
  lines.push('## 抽查 3 步：撤回后挂载行');
  lines.push('');
  for (const s of result.samples) {
    lines.push(`### merge ${s.mergeId}（src ${s.src} → dst ${s.dst}，evidence 挂载键 ${s.keys} 个）`);
    lines.push('');
    lines.push('| 来源 | entity | memory_id | role | status | origin |');
    lines.push('| --- | ---: | --- | --- | --- | --- |');
    for (const x of s.pre) lines.push(`| 合并前 | ${x.entity_id} | ${x.memory_id} | ${x.role} | ${x.status} | ${x.origin} |`);
    for (const x of s.afterUndo) lines.push(`| 撤后 | ${x.entity_id} | ${x.memory_id} | ${x.role} | ${x.status} | ${x.origin} |`);
    lines.push('');
  }
  return lines.join('\n');
}

const report = md();
const reportFile = path.join(work.dir, 'rehearsal.md');
fs.writeFileSync(reportFile, report, 'utf8');
if (OUT) {
  fs.mkdirSync(path.dirname(OUT), { recursive: true });
  fs.writeFileSync(OUT, report, 'utf8');
}
if (JSON_OUT) console.log(JSON.stringify(result, null, 2));
else {
  console.log(`[rehearsal] 本 run 撤回 ${undo.filter((u) => u.inRun && u.ok).length}/${result.merges}（另先撤 run 外 ${result.undo.newerFirst.length} 步），丢挂载 ${result.mounts.lost}，复活 ${result.mounts.revived}，覆盖人工编辑 ${result.overwritten.count}，origin 漂移 ${result.mounts.originDrift}`);
  console.log(`[rehearsal] 报告 ${reportFile}${OUT ? `，另存 ${OUT}` : ''}`);
  if (result.undo.failed) console.log(`[rehearsal] 失败：${result.undo.failedDetail.map((x) => `${x.id}:${x.reason}`).join('; ')}`);
}
db.close();
