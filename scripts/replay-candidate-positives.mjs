#!/usr/bin/env node
/**
 * 候选上限 K 的「正例」覆盖率回放（2026-11-24，t-mwuiomo3-ujmd）。
 *
 * 为什么另起一个脚本：replay-candidate-k.mjs 的召回拿「旧 300 条」当分母，只衡量新排序跟旧排序
 * 兼不兼容，不是召回真值。这一个以「整理动作实际碰过的旧条目」当正例：
 *
 *   正例 = 11-22 21:00 那轮 pool 里被 update/merge 过的旧 id
 *        （= 改动前旧 id 的 id；merge 的旧成员在库里落 status='merged'/'archived'，update 的原地改）
 *
 * 日志里能直接拿到 id 的只有 [merge] op 作废行（被拒的提案），落地的那 17 合并 / 7 修订没有逐条 id
 * 日志（src/sleep/agent-ops.ts 只在 result 里攒、不打 id），所以正例集 = 两种来源的并集：
 *   A. 日志：11-22 21:00–21:50 的 [merge] op 作废 op=update|merge 行里的 ids（去重）
 *   B. 库：11-22 21:50–23:59 静默成 merged/archived 的条目（= 那轮被 merge 走的旧成员；update 的
 *      原地改 ts 不变、库里认不出，这部分只存在于日志）
 * 打 `--log <memory_sleep.log>` 才走 A；不给就只用 B。
 *
 * 每条的「被操作之前」：
 *   - 若给了 --sessions-root 且找到该条目的来源会话，用「该会话 transcript 在本条 ts 之后、
 *     操作时刻之前的增量」当候选的命中源（真正的「被操作发生之前」，整理动作之后的部分不进来）；
 *   - 找不到会话（老条目）就退成「本条自己的正文 + 实体名」，这是它自己的上下文，不含本轮整理产物。
 * 条目池一律做 as-of 截断：ts 晚于本条 ts 的条目不参与（否则是拿整理之后的全库算）。
 *
 * 覆盖率两口径，一起报：
 *   fillHit  = 装填的 K 条里命中正例的比例（分母 = 该批的 K 条）
 *   posCover = 正例集被装填到的比例（分母 = 该批正例数）
 *
 * 只读：sqlite READONLY；不打开 store，不写库。
 *
 * 用法：
 *   node scripts/replay-candidate-positives.mjs --db <sqlite 副本库> [--log <log>] [--k 80,120,200]
 *       [--from 2026-11-22T21:00:00] [--to 2026-11-22T21:50:00] [--sessions-root <dir>] [--json]
 */
import fs from 'node:fs';
import path from 'node:path';
import { DEFAULT_DB_PATH, openDb } from './lib/db.mjs';
import { selectCandidates, pickCandidates } from '../lib/sleep/env.js';
import { foldForMatch } from '../lib/shared/entity-normalize.js';

const args = process.argv.slice(2);
function arg(name, fallback = '') {
  const i = args.indexOf(name);
  return i >= 0 ? String(args[i + 1] || '') : fallback;
}
const DB = arg('--db', DEFAULT_DB_PATH);
const LOG = arg('--log', '');
const JSON_OUT = args.includes('--json');
const KS = arg('--k', '80,120,200').split(',').map((x) => Number(x.trim())).filter((n) => n > 0);
/** 向量路进池资格上限（与生产 sleepVectorTopN 同口径，默认 200，0 = 不限）；只转给 selectCandidates，门槛不另抄。 */
const VECTOR_TOP_N = Number(arg('--vector-top', '200'));
const FROM = arg('--from', '2026-11-22T21:00:00');
const TO = arg('--to', '2026-11-22T21:50:00');
const SESSIONS_ROOT = arg('--sessions-root', '');
/** 正例口径 B 的时间窗：那轮 pool 从开跑到收尾。 */
const POOL_FROM = FROM;
const POOL_TO = arg('--pool-to', '2026-11-22T23:59:59');
const DAY = 86400000;

/** 开库走 src/db 适配器：--db 指定副本 → sqlite，默认路径跟事实源走 pg。 */
function openReadonly(file) {
  return openDb(file || null, { readOnly: true, allowExtension: true });
}

function safeJson(v, fallback) {
  try { const got = JSON.parse(String(v ?? '')); return Array.isArray(got) ? got : fallback; } catch { return fallback; }
}

/** 全表读一次（id / 正文 / 实体 / ts / status），后续按 ts 做 as-of 过滤，不再重复开库。 */
function loadRows(file) {
  const db = openReadonly(file);
  try {
    const rows = db.prepare(
      'SELECT id, text, tags, type, confidence, entities, validFrom, validTo, ts, status, reason, supersededBy, source FROM memories',
    ).all();
    return rows.map((r) => ({
      id: String(r.id),
      text: String(r.text ?? ''),
      tags: safeJson(r.tags, []),
      type: String(r.type ?? 'world'),
      confidence: r.confidence === null ? null : Number(r.confidence),
      entities: safeJson(r.entities, []),
      validFrom: String(r.validFrom ?? ''),
      validTo: String(r.validTo ?? ''),
      ts: String(r.ts ?? ''),
      status: String(r.status ?? 'null'),
      supersededBy: String(r.supersededBy ?? ''),
      source: String(r.source ?? ''),
      reason: String(r.reason ?? ''),
    }));
  } finally {
    db.close();
  }
}

/** as-of：只留 ts 不晚于 cut 的条目（ts 解析不了的不算，与生产 recentIds 同口径）。 */
function activeAsOf(all, cutMs) {
  return all.filter((m) => {
    const t = Date.parse(m.ts);
    return Number.isFinite(t) && t <= cutMs;
  });
}

/** 日志 A：`[merge] op 作废 op=update|merge ids=a+b reason=…`。 */
function positivesFromLog(file, fromMs, toMs) {
  const text = fs.readFileSync(file, 'utf8');
  const out = [];
  const re = /^\[([^\]]+)\] \[merge\] op 作废 op=(update|merge) ids=([^ ]+) reason=(\S+)/gm;
  let m;
  while ((m = re.exec(text)) !== null) {
    const t = Date.parse(m[1]);
    if (!Number.isFinite(t) || t < fromMs || t > toMs) continue;
    out.push({ at: t, op: m[2], ids: m[3].split('+').filter(Boolean), reason: m[4] });
  }
  return out;
}

/** 口径 B：时间窗内静默结束的条目（合并吃掉的旧成员）。 */
function positivesFromDb(all, fromMs, toMs) {
  return all
    .filter((m) => (m.status === 'merged' || m.status === 'archived') && m.source === 'sleep:merge')
    .filter((m) => {
      const t = Date.parse(m.ts);
      return Number.isFinite(t) && t >= fromMs && t <= toMs;
    })
    .map((m) => m.id);
}

function pct(n, d) {
  return d ? `${(n / d * 100).toFixed(1)}%` : '-';
}

function main() {
  const all = loadRows(DB);
  const byId = new Map(all.map((m) => [m.id, m]));
  const fromMs = Date.parse(FROM);
  const toMs = Date.parse(TO);

  // ---- 正例集 ----
  const logOps = LOG ? positivesFromLog(LOG, fromMs, toMs) : [];
  const logIds = [...new Set(logOps.flatMap((o) => o.ids))];
  const dbIds = positivesFromDb(all, fromMs, Date.parse(POOL_TO));
  const cases = [];
  const seen = new Set();
  for (const op of logOps) {
    for (const id of op.ids) {
      if (seen.has(id)) continue;
      seen.add(id);
      cases.push({ id, batch: `log:${op.reason}`, op: op.op, known: byId.has(id) });
    }
  }
  for (const id of dbIds) {
    if (seen.has(id)) continue;
    seen.add(id);
    cases.push({ id, batch: 'db:merged', op: 'merge', known: true });
  }
  const batches = [...new Set(cases.map((c) => c.batch))];

  // ---- 逐条回放 ----
  const perK = KS.map((cap) => ({ cap, fillHit: 0, posCover: 0, batches: 0, pickedSum: 0, hitSum: 0, posSum: 0, rows: [] }));
  const detail = [];
  for (const c of cases) {
    const base = byId.get(c.id);
    const cutMs = base ? Date.parse(base.ts) : fromMs;
    const pool = activeAsOf(all, Number.isFinite(cutMs) ? cutMs : fromMs);
    // 命中源：本条自己的正文 + 实体名（见文件头，找不到会话时的退路）
    const folded = base ? foldForMatch(`${base.text} ${base.entities.join(' ')}`) : '';
    const vecOf = new Map();
    for (const k of perK) {
      const sel = selectCandidates(pool, vecOf, folded, { cap: k.cap, now: cutMs, vectorTopN: VECTOR_TOP_N });
      const pk = pickCandidates(sel, pool, { cap: k.cap, now: cutMs });
      const got = new Set(pk.picked.map((m) => m.id));
      const hit = got.has(c.id) ? 1 : 0;
      k.batches += 1;
      k.pickedSum += pk.picked.length;
      k.hitSum += hit;
      k.posSum += 1;
      k.fillHit += pk.picked.length ? hit / pk.picked.length : 0;
      k.posCover += hit;
      if (k.cap === perK[0].cap) {
        detail.push({ id: c.id, batch: c.batch, known: c.known, pool: pool.length, picked: pk.picked.length, hit, ts: base ? base.ts : '-' });
      }
    }
  }

  const out = {
    db: DB, log: LOG || null, window: [FROM, TO], poolWindow: POOL_TO,
    activeAll: all.length,
    positives: { total: cases.length, fromLog: logIds.length, fromDb: dbIds.length, batches: batches.length, batchNames: batches,
      knownInDb: cases.filter((x) => x.known).length },
    perK: perK.map((k) => ({
      cap: k.cap,
      fillHit: k.batches ? k.fillHit / k.batches : 0,
      posCover: k.batches ? k.posCover / k.batches : 0,
      pickedAvg: k.batches ? k.pickedSum / k.batches : 0,
      hits: k.hitSum, cases: k.batches,
    })),
    detail,
  };
  if (JSON_OUT) { process.stdout.write(`${JSON.stringify(out, null, 2)}\n`); return; }

  console.log(`[positives] db=${DB} log=${LOG || '-'} 窗口=${FROM}~${TO} 库内条目=${all.length}`);
  console.log(`[positives] 正例 ${cases.length} 条（日志 ${logIds.length} / 库 ${dbIds.length}，库内能对上的 ${out.positives.knownInDb}）`
    + `，来自 ${batches.length} 类批次：${batches.join(', ')}`);
  for (const k of out.perK) {
    console.log(`[positives] K=${k.cap} 批=${k.cases} 平均装填=${k.pickedAvg.toFixed(1)} 条`
      + ` fillHit=${pct(k.hits, 1)}条份 命中${k.hits}/${k.cases}`
      + ` fillHit率=${(k.fillHit * 100).toFixed(2)}% posCover=${(k.posCover * 100).toFixed(1)}%`);
  }
}

main();
