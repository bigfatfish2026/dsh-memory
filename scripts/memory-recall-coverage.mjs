#!/usr/bin/env node
/**
 * 「现有记忆」候选覆盖率回放（2026-11-24，t-mwuiomo3-ujmd；口径来自 t6 方案）。
 *
 * 为什么不用 replay-candidate-k.mjs 的召回：那套分母是「旧代码会发的 300 条」，只衡量新排序
 * 跟旧排序兼不兼容，不是召回真值。这里以「整理动作实际动过的旧条目」当正例：
 *
 * 批（一次 memoryTexts 调用）= `[sleep] 现有记忆候选 …` 那行日志；批开始时刻 = 相邻两行的中点，
 *   让同一秒的整理产物尽量落到它所属的那一节。
 * 正例集（某批）= 本批开始之后、下一批开始之前 updatedAt 落在窗口里的旧条目：
 *   - memories.updatedAt：update 原地改必写（src/store/records.ts:322），merge 的源条也写
 *     `reason='merged into <新 id>'`（records.ts:520），以库为准，不靠日志猜 id；
 *   - 同一 id 一轮只算第一次相邻的那批；同一条 fixture 不许在多批里重复计；
 *   - 同一秒里 ≥3 个 id 一起被改 → 视为批量整理产物，整组剔除（t6 口径）；
 *   - 不收 status='archived' 且 reason='split' 的，不收 reason 以 'merged into' 开头的（已经是
 *     merge 源条，另算进「merge 产物」那一块）；
 *   - merge 产物（source='sleep:merge'，ts 落在窗口里）另算一块，同样进应召回集。
 *
 * 每批候选：池 = 本批开始前已存在（ts ≤ 批开始）且当时还活着（not superseded、status 不是
 * merged/archived——supersededBy 只在合并那刻写，所以只能拿「现在」的 supersededBy 与状态做
 * 近似，这一层偏严会在报告里注明），向量走库里 vec_items；命中源 = 批窗口内被改条目的正文 +
 * 实体名（即「这批在谈什么」的产物；日志不带 transcript，这是能拿到的最近似的上下文）。
 *
 * 指标（对批取平均）：
 *   A1 = 覆盖率：本批正例被 K 条候选覆盖的比例
 *   A2 = 整批命中率：正例 ≥50% 被覆盖的批占比
 *   A3 = 截断损失：应召回集里被 K 截掉的条数 / 应召回集条数（应召回集 = 正例 ∪ 池里排序靠前那条
 *        流量的前 N 条；这里用「池内排序 top max(正例数*10, 300) 但被 cap 截掉」近似，见输出说明）
 *
 * 只读：sqlite READONLY，不打开 store、不写库。
 *
 * 用法：
 *   node scripts/memory-recall-coverage.mjs --db <sqlite 副本库> --log <memory_sleep.log>
 *        [--k 40,60,80,100,120,160,200,300] [--json] [--dump-positives]
 */
import fs from 'node:fs';
import path from 'node:path';
import { DEFAULT_DB_PATH, openDb } from './lib/db.mjs';
import { selectCandidates, pickCandidates } from '../lib/sleep/env.js';
import { foldForMatch } from '../lib/shared/entity-normalize.js';
import { cosine } from '../lib/batch-planner.js';
import { estimateTokens } from '../lib/token-window.js';
import { MEMORY_ITEM_OVERHEAD_TOKENS } from '../lib/sleep/batching.js';

const args = process.argv.slice(2);
function arg(name, fallback = '') {
  const i = args.indexOf(name);
  return i >= 0 ? String(args[i + 1] || '') : fallback;
}
const DB = arg('--db', DEFAULT_DB_PATH);
const LOG = arg('--log', '');
const JSON_OUT = args.includes('--json');
const DUMP = args.includes('--dump-positives');
/** 对照用：按修前 env.ts 的口径（实体直接命中者跳过余弦）重算邻域，看那一处修了多少。 */
const SKIP_HIT_COS = args.includes('--skip-hit-cos');
/**
 * 向量路进池资格上限（2026-11-24，backlog-bl-mwuf10gc-a948 推荐档）：与生产 sleepVectorTopN 同口径，
 * 默认 200 对齐生产默认；0 = 不限（改前 cos>0 全收，拿来当对照）。脚本不另抄门槛，只把值传给 selectCandidates。
 */
const VECTOR_TOP_N = Number(arg('--vector-top', '200'));
const KS = arg('--k', '40,60,80,100,120,160,200,300').split(',').map((x) => Number(x.trim())).filter((n) => n > 0);
const SINCE = arg('--since', '');
const A2_THRESHOLD = 0.5;
const BULK_SAME_MS = 3;

/**
 * 开库走 src/db 适配器：--db 指定副本文件 → sqlite；默认路径跟事实源走 pg。
 * loadExtension 只有 sqlite 分支认（pg 侧是空实现，见 src/db/types.ts）。
 */
function openReadonly(file) {
  return openDb(file || null, { readOnly: true, allowExtension: true });
}
function safeJson(v, fb) {
  try { const g = JSON.parse(String(v ?? '')); return Array.isArray(g) ? g : fb; } catch { return fb; }
}
function pct(n) { return `${(n * 100).toFixed(1)}%`; }

function loadRows(file) {
  const db = openReadonly(file);
  try {
    const rows = db.prepare(
      'SELECT id, text, tags, type, confidence, entities, validFrom, validTo, ts, status, reason, supersededBy, source, updatedAt FROM memories',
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
      reason: String(r.reason ?? ''),
      supersededBy: String(r.supersededBy ?? ''),
      source: String(r.source ?? ''),
      updatedAt: String(r.updatedAt ?? ''),
    }));
  } finally {
    db.close();
  }
}

function loadVectors(dbFile, ids) {
  const db = openReadonly(dbFile);
  const vecOf = new Map();
  try {
    const ext = path.resolve(path.dirname(new URL(import.meta.url).pathname), '../node_modules/sqlite-vec-linux-arm64/vec0.so');
    if (typeof db.loadExtension === 'function' && fs.existsSync(ext)) db.loadExtension(ext);
    const rows = db.prepare('SELECT m.id AS id, i.embedding AS vector FROM vec_map v JOIN vec_items i ON i.rowid = v.rowid JOIN memories m ON m.id = v.id').all();
    for (const r of rows) {
      if (!ids.has(String(r.id))) continue;
      const raw = r.vector;
      const vec = raw instanceof Uint8Array
        ? new Float32Array(raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength))
        : Float32Array.from(typeof raw === 'string' ? JSON.parse(raw) : raw);
      vecOf.set(String(r.id), vec);
    }
    return vecOf;
  } catch (e) {
    console.error(`[coverage] 向量表读不到（${e.message}），只算实体命中 + 关键词 + 兜底`);
    return vecOf;
  } finally {
    db.close();
  }
}

/** 批：`[sleep] 现有记忆候选 …` 行；返回 [{at, raw}]，按时间升序。 */
function loadBatches(logFile) {
  const text = fs.readFileSync(logFile, 'utf8');
  const out = [];
  const re = /^\[([^\]]+)\] \[sleep\] 现有记忆候选 .*$/gm;
  let m;
  while ((m = re.exec(text)) !== null) {
    const t = Date.parse(m[1]);
    if (!Number.isFinite(t)) continue;
    if (SINCE && t < Date.parse(SINCE)) continue;
    out.push({ at: t, raw: m[0] });
  }
  out.sort((a, b) => a.at - b.at);
  return out;
}

/**
 * 复刻修前行为（2026-11-24 之前 env.ts:411-419）：邻域只看实体未直接命中的条目，命中集的余弦按 0 计。
 * 做法：算实体命中集 → 把那批 id 的向量从送入 selectCandidates 的 map 里剔掉，
 * 于是「命中集余弦恒 0」这件事按原样复现，不用事后再改分。
 */
function vecWithoutHits(pool, vecAll, folded) {
  const hitIds = new Set(pool.filter((m) => (m.entities || []).some((e) => {
    const f = foldForMatch(String(e));
    return f.length >= 2 && folded.includes(f);
  })).map((m) => m.id));
  const out = new Map();
  for (const [id, v] of vecAll) if (!hitIds.has(id)) out.set(id, v);
  return out;
}

function main() {
  const all = loadRows(DB);
  const byId = new Map(all.map((m) => [m.id, m]));
  const vecAll = loadVectors(DB, new Set(all.map((m) => m.id)));
  const batches = loadBatches(LOG);

  // 批窗口：本批开始 → 下一次调用的开始（不是中点）。用中点会把「下一次调用前后刚写入的」
  // 切到上一批去；这里按 t6 的「相邻两行 ts 差就是一节」取起点，终点 = 下一行前半段。
  const windows = batches.map((b, i) => {
    const next = batches[i + 1] ? batches[i + 1].at : b.at + 3600_000;
    // 中点：同一秒/紧挨着的产物归哪批本来就分不开，取中点减少系统性偏移
    return { start: b.at, end: next, opEnd: b.at + (next - b.at) / 2, raw: b.raw };
  });
  const spanStart = windows.length ? windows[0].start : 0;
  const spanEnd = windows.length ? windows[windows.length - 1].end : 0;

  // ---- 正例：updatedAt 落在窗口里的旧条目 ----
  // 先按 updatedAt 排序，同一 id 只认第一次（一轮只算一次）
  const touched = all
    .filter((m) => m.updatedAt && Date.parse(m.updatedAt) >= spanStart && Date.parse(m.updatedAt) <= spanEnd)
    .sort((a, b) => Date.parse(a.updatedAt) - Date.parse(b.updatedAt));
  const firstSeen = new Map();
  for (const m of touched) if (!firstSeen.has(m.id)) firstSeen.set(m.id, m);
  // 同一秒 ≥3 个 id 一起被改：整组视为批量整理产物，剔除
  const bySecond = new Map();
  for (const m of firstSeen.values()) {
    const s = m.updatedAt.slice(0, 19);
    if (!bySecond.has(s)) bySecond.set(s, []);
    bySecond.get(s).push(m.id);
  }
  const bulk = new Set();
  for (const [, ids] of bySecond) if (ids.length >= BULK_SAME_MS) for (const id of ids) bulk.add(id);

  const positives = new Map(); // batchIndex -> Set<id>
  const reasons = { keyed: 0, bulk: 0, split: 0, mergedInto: 0, kept: 0 };
  for (const m of firstSeen.values()) {
    if (bulk.has(m.id)) { reasons.bulk += 1; continue; }
    if (m.status === 'archived' && m.reason === 'split') { reasons.split += 1; continue; }
    if (m.reason.startsWith('merged into')) { reasons.mergedInto += 1; continue; }
    const t = Date.parse(m.updatedAt);
    // 找窗口：t 落在 [start, opEnd) 的批
    let idx = -1;
    for (let i = 0; i < windows.length; i += 1) {
      if (t >= windows[i].start && t < windows[i].opEnd) { idx = i; break; }
    }
    if (idx < 0) continue; // 落在窗口外的半截里，不计
    if (!positives.has(idx)) positives.set(idx, new Map());
    positives.get(idx).set(m.id, m);
    reasons.kept += 1;
  }
  // merge 产物：source='sleep:merge' 且 ts 落在窗口里的新条，也进应召回集
  let mergeProducts = 0;
  for (const m of all) {
    if (m.source !== 'sleep:merge') continue;
    const t = Date.parse(m.ts);
    if (!Number.isFinite(t) || t < spanStart || t > spanEnd) continue;
    let idx = -1;
    for (let i = 0; i < windows.length; i += 1) {
      if (t >= windows[i].start && t < windows[i].opEnd) { idx = i; break; }
    }
    if (idx < 0) continue;
    if (!positives.has(idx)) positives.set(idx, new Map());
    positives.get(idx).set(m.id, m);
    mergeProducts += 1;
  }

  // ---- 逐批回放 ----
  const perK = KS.map((cap) => ({ cap, batchesWithPos: 0, a1: 0, a2: 0, a3: 0, truncSum: 0, truncPos: 0, pickedSum: 0, recCases: 0, recHit: 0 }));
  const detail = [];
  const totalPickedTokens = [];
  for (let i = 0; i < windows.length; i += 1) {
    const pos = positives.get(i);
    if (!pos || pos.size === 0) continue;
    const cut = windows[i].start;
    // 池：批开始前已存在，且现在看起来还活着（近似，见文件头）
    // 提交时刻：ts 是整理开始时的 now，内存里改的条目 ts 一直不变，要到提交才落库。
    // 判定「本批开始前就在库里」用 updatedAt 兜：updatedAt 早于本批开始 = 上一批提交的；
    // updatedAt 晚于本批开始 = 本批之后才提交的，本批看不见（这正是同批产物召回不了的原因）。
    const pool = all.filter((m) => {
      const t = Date.parse(m.ts);
      return Number.isFinite(t) && t <= cut && !m.supersededBy && m.status !== 'merged' && m.status !== 'archived';
    });
    const posList = [...pos.values()];
    const posIds = new Set(posList.map((m) => m.id));
    /** 正例已经不在池里（这轮之前就被合并/归档）：召回不了，标注出来，别当成候选的锅。 */
    const inPool = new Set(pool.map((x) => x.id));
    const posMissing = posList.filter((m) => !inPool.has(m.id)).length;
    const posProduced = posList.filter((m) => /^sleep:(split|merge)/.test(m.source) && Date.parse(m.ts) >= windows[i].start).length;
    // 可召回正例：本批开始前已在库里（ts ≤ 批开始）——同批 split/merge 产出的新条此刻还没提交，
    // 它们由「合并产物」那一块单独计；这里只留「上一批就该看见、这一批又被动」的旧条目。
    const posRecoverable = posList.filter((m) => Date.parse(m.ts) <= cut);
    const folded = foldForMatch(posList.map((m) => `${m.text} ${m.entities.join(' ')}`).join('\n'));
    const vecNoHit = SKIP_HIT_COS ? vecWithoutHits(pool, vecAll, folded) : vecAll;
    for (const k of perK) {
      const sel = selectCandidates(pool, SKIP_HIT_COS ? vecNoHit : vecAll, folded, { cap: k.cap, now: cut, vectorTopN: VECTOR_TOP_N });
      const pk = pickCandidates(sel, pool, { cap: k.cap, now: cut });
      const got = new Set(pk.picked.map((m) => m.id));
      const hitIds = posList.filter((m) => got.has(m.id)).map((m) => m.id);
      const cover = hitIds.length / posList.length;
      const hitRec = posRecoverable.filter((m) => got.has(m.id)).length;
      // A3：池内按分排序、因上限被截掉的条数（不管它是不是正例）
      const trunc = Math.max(0, sel.scored.length - Math.min(sel.scored.length, pk.picked.length));
      k.batchesWithPos += 1;
      k.a1 += cover;
      k.recCases += posRecoverable.length;
      k.recHit += hitRec;
      k.a2 += cover >= A2_THRESHOLD ? 1 : 0;
      k.truncSum += trunc;
      k.truncPos += sel.scored.length;
      k.pickedSum += pk.picked.length;
      if (k.cap === perK[0].cap) {
        detail.push({
          batch: i, at: new Date(cut).toISOString(), pos: posList.length, posMissing, posProduced, hit: hitIds.length, cover,
          hitsHits: sel.scored.filter((x) => x.hits > 0).length, hitsInPicked: pk.picked.filter((m) => posIds.has(m.id)).length,
          pool: pool.length, scored: sel.scored.length, picked: pk.picked.length, locked: pk.locked,
          missIds: posList.filter((m) => !got.has(m.id)).map((m) => m.id),
        });
        const tok = pk.picked.reduce((n, m) => n + estimateTokens(m.text) + MEMORY_ITEM_OVERHEAD_TOKENS, 0);
        totalPickedTokens.push(tok);
      }
    }
  }
  const summary = perK.map((k) => ({
    cap: k.cap,
    batches: k.batchesWithPos,
    A1: k.batchesWithPos ? k.a1 / k.batchesWithPos : 0,
    A2: k.batchesWithPos ? k.a2 / k.batchesWithPos : 0,
    A3: k.truncPos ? k.truncSum / k.truncPos : 0,
    A1recoverable: k.recCases ? k.recHit / k.recCases : 0,
    recoverable: k.recCases,
    pickedAvg: k.batchesWithPos ? k.pickedSum / k.batchesWithPos : 0,
  }));
  const positiveTotal = reasons.kept + mergeProducts;
  const batchCount = positives.size;
  const avgPickTokens = totalPickedTokens.length ? totalPickedTokens.reduce((a, b) => a + b, 0) / totalPickedTokens.length : 0;

  const out = {
    db: DB, log: LOG || null, span: [new Date(spanStart).toISOString(), new Date(spanEnd).toISOString()],
    batchLines: batches.length, batchesWithPositives: batchCount,
    positives: { total: positiveTotal, keyed: reasons.kept, mergeProducts, dropped: { bulk: reasons.bulk, split: reasons.split, mergedInto: reasons.mergedInto } },
    summary, avgPickTokensAtFirstK: avgPickTokens, detail,
  };
  if (JSON_OUT) { process.stdout.write(`${JSON.stringify(out, null, 2)}\n`); return; }
  console.log(`[coverage] db=${DB} log=${LOG} 窗口=${out.span[0]}~${out.span[1]} 候选行=${batches.length}`);
  console.log(`[coverage] 正例 ${positiveTotal} 条（updatedAt 命中 ${reasons.kept} + merge 产物 ${mergeProducts}），落在 ${batchCount} 批；`
    + `剔除：同秒≥${BULK_SAME_MS}条 ${reasons.bulk}、split ${reasons.split}`);
  console.log('[coverage] K\t批数\tA1覆盖率\tA2整批命中(≥50%)\tA3截断损失\t平均装填');
  for (const s of summary) {
    console.log(`[coverage] ${s.cap}\t${s.batches}\t${pct(s.A1)}\t${pct(s.A2)}\t${pct(s.A3)}\t${s.pickedAvg.toFixed(1)}`);
  }
  console.log('[coverage] 旁证 A1旧条 = 只算「本批开始前已在库」的正例（同批 split/merge 产物不计入分母）');
  for (const s of summary) {
    console.log(`[coverage] 旁证 K=${s.cap} 旧条正例 ${s.recoverable} 条 → A1旧条=${pct(s.A1recoverable)}`);
  }
  if (DUMP) {
    for (const d of detail) {
      console.log(`[coverage] 批#${d.batch} ${d.at} 正例${d.pos}(池外${d.posMissing}/本批产物${d.posProduced}) 命中${d.hit} 覆盖${pct(d.cover)} 池${d.pool} 打完分${d.scored} 截掉${d.scored - d.picked} 实体命中${d.hitsHits} 未命中${d.missIds.join(',') || '-'}`);
    }
  }
  console.log(`[coverage] K=${KS[0]} 时平均装填 ${avgPickTokens.toFixed(0)} token（单条按 estimateTokens(正文)+${MEMORY_ITEM_OVERHEAD_TOKENS} 估）`);
}

main();
