#!/usr/bin/env node
/**
 * 「现有记忆」候选上限 K 的只读回放（2026-11-24，t-mwufb7x4-wj11）。
 *
 * 背景：睡觉链 memoryTexts（src/sleep/env.ts）旧写法按实体命中先到先得塞满 300 条，
 * 11-22 那一轮 188 次候选构造全是「实体命中=300、向量邻域=0、兜底=0」，单条正文实测 122.6 字。
 * 改成「打分 top K + 保底 30%」之后，上限从 300 收到 K（默认 120）。本脚本只读回放：
 * 拿现库当候选池，按与 memoryTexts **同一套规则**（同一份打分权重、同一份保底顺序）算
 * 不同 K 下哪些条目被截掉，看召回掉多少、被截掉的是些什么。
 *
 * 口径：
 *   - 「本批召回应有的条目」= 旧口径下会进候选的条目（实体命中 ∪ 向量邻域 cos>0 ∪ 最近 7 天兜底），
 *     即旧行为在 K=∞ 时能拿到的全集；召回率 = 新口径 K 条里命中旧集合 / 旧集合大小。
 *     旧集合本身随 K 变化（K=300 时就是旧行为的结果，召回恒为 1），所以同时给
 *     「对 K=300 基线」的召回：以旧代码实际发给模型的 300 条（实体命中按 hits+ts 排序截断）为准。
 *   - 向量：库里 sqlite-vec 的 vec_items / vec_map 读（node:sqlite 要加载 vec0 扩展）；
 *     读不到就退化成只有实体命中 + 兜底，结论里注明向量那一路没参与。
 *   - 「真值集」口径（ticket 里说的 hits≥1）：被截条目里 hits≥1 的比例，用来判断收窄是否把
 *     实体直接命中的条目挤掉了。
 *
 * 用法（只读，不写库）：
 *   node scripts/replay-candidate-k.mjs [--db <sqlite 副本库>] [--k 80,120,200] [--json]
 *   node scripts/replay-candidate-k.mjs --transcript-file <txt>   # 用真实会话当实体命中源
 * 不给 transcript 时，按「库里每个实体都算命中」跑一遍，这是最坏情况：
 * 实体命中集最大、竞争最激烈，召回最容易掉。
 *
 * 只读保证：sqlite 连接 READONLY；不打开 store，不做任何写操作。
 */
import fs from 'node:fs';
import path from 'node:path';
import { DEFAULT_DB_PATH, openDb } from './lib/db.mjs';
import {
  selectCandidates, pickCandidates, candidateCapOf, DEFAULT_MEMORY_CANDIDATE_CAP, MEMORY_CANDIDATE_CAP,
  MEMORY_BACKSTOP_RATIO,
} from '../lib/sleep/env.js';
import { foldForMatch } from '../lib/shared/entity-normalize.js';

const args = process.argv.slice(2);
function arg(name, fallback = '') {
  const i = args.indexOf(name);
  return i >= 0 ? String(args[i + 1] || '') : fallback;
}
const DB = arg('--db', DEFAULT_DB_PATH);
const JSON_OUT = args.includes('--json');
const KS = arg('--k', '80,120,200').split(',').map((x) => Number(x.trim())).filter((n) => n > 0);
/** 向量路进池资格上限（与生产 sleepVectorTopN 同口径，默认 200，0 = 不限）；只转给 selectCandidates，门槛不另抄。 */
const VECTOR_TOP_N = Number(arg('--vector-top', '200'));
const TRANSCRIPT_FILE = arg('--transcript-file', '');
const QUERIES_FILE = arg('--queries', '');
const ASOF = arg('--asof', '');
const NO_VEC = args.includes('--no-vec');
/** 诊断用：跳过保底锁位、直接取打分前 K 条，看「打分本身」能对上旧 300 条多少。 */
const SCORE_ONLY = args.includes('--score-only');
/** 诊断用：用改前的打分公式（hits 封顶 4、无区分度、无关键词）重排同一份候选池，做 A/B 对照。 */
const OLD_SCORE = args.includes('--old-score');
const DAY = 86400000;

/**
 * 开库走 src/db 适配器：--db 指定副本 → sqlite，默认路径跟事实源走 pg。
 * allowExtension 必须在开库时给（与 src/store/state.ts:98 同口径），否则后面 loadExtension 会被拒。
 */
function openReadonly(file) {
  return openDb(file || null, { readOnly: true, allowExtension: true });
}

function loadActive(file) {
  const db = openReadonly(file);
  try {
    // --asof：只算这个时刻之前就存在的条目，用来回放「那一轮的库长什么样」
    const rows = db.prepare(
      `SELECT id, text, tags, type, confidence, entities, validFrom, validTo, ts, status, reason
         FROM memories WHERE COALESCE(status, 'active') = 'active'`
        + (ASOF ? ` AND (ts IS NOT NULL AND ts != '' AND ts <= '${ASOF.replace(/'/g, "''")}')` : ''),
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
      status: String(r.status ?? 'active'),
      reason: String(r.reason ?? ''),
    }));
  } finally {
    db.close();
  }
}

function safeJson(v, fallback) {
  try { const got = JSON.parse(String(v ?? '')); return Array.isArray(got) ? got : fallback; } catch { return fallback; }
}

/**
 * 向量：库里的 sqlite-vec 表（vec_map.rowid → memories.id，vec_items 存 float32 块）。
 * 注意 CLI 的 sqlite3 没编 vec0，要在 node:sqlite 里先加载 sqlite-vec-linux-arm64 扩展；
 * 加载不了就退化成「只有实体命中 + 兜底」，回放结论里要说清向量那一路没参与。
 */
function loadVectorsFromDb(db, file, ids) {
  const vecOf = new Map();
  try {
    const ext = path.resolve(path.dirname(new URL(import.meta.url).pathname),
      '../node_modules/sqlite-vec-linux-arm64/vec0.so');
    if (typeof db.loadExtension === 'function' && fs.existsSync(ext)) db.loadExtension(ext);
    const info = db.prepare('SELECT * FROM vec_items_info').all();
    const dimRow = info.find((r) => /dim/i.test(String(r.key ?? '')));
    const rows = db.prepare(
      'SELECT m.id AS id, i.embedding AS vector FROM vec_map v JOIN vec_items i ON i.rowid = v.rowid JOIN memories m ON m.id = v.id',
    ).all();
    let dim = Number(dimRow?.value) || 0;
    for (const r of rows) {
      if (!ids.has(String(r.id))) continue;
      const raw = r.vector;
      const vec = raw instanceof Uint8Array
        ? new Float32Array(raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength))
        : Float32Array.from(typeof raw === 'string' ? JSON.parse(raw) : raw);
      if (!dim) dim = vec.length;
      vecOf.set(String(r.id), vec);
    }
    return { vecOf, note: `vec_items：dim=${dim || '?'}，对齐 active ${vecOf.size} 条` };
  } catch (e) {
    return { vecOf: new Map(), note: `向量表读不到（${e.message}），回放只算实体命中 + 兜底` };
  }
}

function pct(n, d) {
  return d ? `${(n / d * 100).toFixed(1)}%` : '-';
}

function dist(list) {
  if (!list.length) return '（空）';
  const hits = { 0: 0, 1: 0, 2: 0, '3+': 0 };
  const types = {};
  const ages = [];
  const now = Date.now();
  for (const x of list) {
    if (x.hits >= 3) hits['3+'] += 1; else hits[x.hits] += 1;
    types[x.m.type] = (types[x.m.type] || 0) + 1;
    const t = Date.parse(x.m.ts || '');
    if (Number.isFinite(t)) ages.push((now - t) / DAY);
  }
  ages.sort((a, b) => a - b);
  const q = (p) => (ages.length ? ages[Math.min(ages.length - 1, Math.floor(ages.length * p))].toFixed(0) : '-');
  return `hits 分布 ${JSON.stringify(hits)}；类型 ${JSON.stringify(types)}；年龄(天) P50=${q(0.5)} P90=${q(0.9)} max=${q(1)}`;
}

/** 一次回放：给定 transcript，算旧 300 条基线 + 新 K 条，返回对比。 */
/** 每条实体的挂载条数（折叠名 → 条数），用来判「这条记忆挂的是不是小众实体」。 */
function mountTableOf(listed) {
  const mount = new Map();
  for (const m of listed) {
    for (const e of m.entities || []) {
      const k = foldForMatch(e);
      if (k.length >= 2) mount.set(k, (mount.get(k) || 0) + 1);
    }
  }
  return mount;
}

/**
 * 一次回放，按给定上限 cap 选候选。
 * 2026-11-24（t-mwuiomo3-ujmd）：以前这里写死 DEFAULT_MEMORY_CANDIDATE_CAP，--k 解析了却没用，
 * 所有 K 跑出来是同一条曲线。现在 cap 由调用方按 --k 传进来，保底名额 backstopQuotaOf(cap)
 * 随 cap 一起变——与 memoryTexts 同一份 pickCandidates，脚本不另抄。
 */
function compareOne(listed, vecOf, folded, now, mountTable, cap) {
  const scored = selectCandidates(listed, vecOf, folded, { cap: Number.MAX_SAFE_INTEGER, now, vectorTopN: VECTOR_TOP_N }).scored;
  // 旧口径（改前 env.ts:394-409）：实体命中按 hits 降序、同分 ts 降序，截 300
  const legacyRows = scored
    .filter((x) => x.hits > 0)
    .sort((a, b) => b.hits - a.hits || String(b.m.ts || '').localeCompare(String(a.m.ts || '')))
    .slice(0, MEMORY_CANDIDATE_CAP);
  const legacyIds = legacyRows.map((x) => x.m.id);
  const legacySet = new Set(legacyIds);
  const sel = selectCandidates(listed, vecOf, folded, { cap, now, vectorTopN: VECTOR_TOP_N });
  if (OLD_SCORE) {
    const TYPE_W = { opinion: 1, observation: 0.9, experience: 0.6, world: 0.5 };
    const ts = (m) => { const t = Date.parse(String(m.ts || '')); return Number.isFinite(t) ? t : 0; };
    for (const x of sel.scored) {
      const t = ts(x.m);
      const days = t ? (now - t) / 86400000 : 120;
      const fresh = Math.exp(-Math.max(0, days) / 30);
      x.score = 0.4 * (Math.min(x.hits, 4) / 4)
        + 0.3 * (sel.vecOf.get(x.m.id) || 0)
        + 0.2 * fresh
        + 0.07 * (TYPE_W[String(x.m.type || '')] ?? TYPE_W.world)
        + 0.03 * Math.max(0, Math.min(1, Number(x.m.confidence) || 0));
    }
    sel.scored.sort((a, b) => b.score - a.score || ts(b.m) - ts(a.m) || String(a.m.id).localeCompare(String(b.m.id)));
  }
  const pk = SCORE_ONLY
    ? { picked: sel.scored.slice(0, cap).map((x) => x.m), locked: 0 }
    : pickCandidates(sel, listed, { cap, now });
  const got = new Set(pk.picked.map((m) => m.id));
  const kept = legacyIds.filter((id) => got.has(id)).length;
  // 保底锁位：pickCandidates 真实锁进去的条数（locked + 池外补漏占用），
  // 不是「锁位候选集 ∩ picked」——后者会被打分路径撞上的重复项放大。
  const lockIn = pk.picked.slice(0, pk.locked);
  // 小众实体覆盖：picked 里「命中实体全部挂载 ≤5 条」的条数占比。
  // 这条不拿旧 300 条当分母，用来验证「泛实体掉权」这个改动本身有没有生效。
  const rare = pk.picked.filter((m) => {
    const hit = (m.entities || [])
      .map((e) => foldForMatch(e))
      .filter((k) => k.length >= 2 && folded.includes(k));
    if (!hit.length) return false;
    return hit.every((k) => (mountTable.get(k) || 0) <= 5);
  }).length;
  return {
    legacy: legacyIds.length,
    rareShare: pk.picked.length ? rare / pk.picked.length : 0,
    kept,
    recall: legacyIds.length ? kept / legacyIds.length : 1,
    /** 这一行用的上限（--k 给的值）。 */
    cap,
    // 拿旧 300 条当分母时的理论上限：cap/300
    ceiling: Math.min(cap, legacyIds.length) / Math.max(1, legacyIds.length),
    lock: lockIn.length,
    lockUseful: lockIn.filter((id) => legacySet.has(id)).length,
    picked: got.size,
    pool: scored.length,
    // 候选池构成：只看这三路各自有多少条进池，判断谁在主导排序
    poolEntity: scored.filter((x) => x.hits > 0).length,
    poolKeyword: scored.filter((x) => x.keywords > 0).length,
    poolVectorOnly: scored.filter((x) => x.hits === 0 && x.keywords === 0).length,
  };
}

async function main() {
  const listed = loadActive(DB);
  const idSet = new Set(listed.map((m) => m.id));
  const mountTable = mountTableOf(listed);
  const loaded = loadVectorsFromDb(openReadonly(DB), DB, idSet);
  const vecOf = NO_VEC ? new Map() : loaded.vecOf;
  const note = NO_VEC ? '--no-vec：向量那一路关掉，只算实体命中 + 关键词 + 兜底' : loaded.note;
  const now = ASOF ? Date.parse(ASOF) : Date.now();

  // 逐条查询口径：每一行当一个「这批在谈什么」
  if (QUERIES_FILE) {
    const phrases = fs.readFileSync(QUERIES_FILE, 'utf8').split('\n').map((x) => x.trim()).filter(Boolean);
    // 每个 K 单独一轮（以前这里只跑默认 K，--k 形同虚设）
    const perK = [];
    for (const cap of KS) {
      const rows = [];
      for (const q of phrases) {
        const r = compareOne(listed, vecOf, foldForMatch(q), now, mountTable, cap);
        if (r.legacy >= 10) rows.push({ q: q.slice(0, 40), ...r });
      }
      const rates = rows.map((r) => r.recall).sort((a, b) => a - b);
      const avg = rates.reduce((a, b) => a + b, 0) / rates.length;
      perK.push({
        cap,
        batches: rows.length,
        recallAvg: avg,
        recallMedian: rates[Math.floor(rates.length / 2)],
        recallMin: rates[0],
        recallMax: rates[rates.length - 1],
        ceilingAvg: rows.reduce((n, r) => n + r.ceiling, 0) / rows.length,
        lockTotal: rows.reduce((n, r) => n + r.lock, 0),
        lockUseful: rows.reduce((n, r) => n + r.lockUseful, 0),
        rareShareAvg: rows.reduce((n, r) => n + r.rareShare, 0) / rows.length,
        pickedAvg: rows.reduce((n, r) => n + r.picked, 0) / rows.length,
        rows,
      });
    }
    const summary = { mode: 'queries', db: DB, asof: ASOF || null, active: listed.length, vec: note, ks: KS };
    if (JSON_OUT) { process.stdout.write(`${JSON.stringify({ summary, perK }, null, 2)}\n`); return; }
    console.log(`[replay-candidate-k] 口径=逐条查询 db=${DB} asof=${ASOF || '-'} active=${listed.length} K=${KS.join(',')}`);
    console.log(`[replay-candidate-k] 向量：${note}`);
    for (const b of perK) {
      console.log(`[replay-candidate-k] K=${b.cap} 批=${b.batches} 平均传入=${b.pickedAvg.toFixed(1)} 条`);
      console.log(`[replay-candidate-k] K=${b.cap} 召回（对每批自己的旧 300 条）：平均 ${(b.recallAvg * 100).toFixed(1)}%`
        + ` 中位 ${(b.recallMedian * 100).toFixed(1)}% 最低 ${(b.recallMin * 100).toFixed(1)}% 最高 ${(b.recallMax * 100).toFixed(1)}%`);
      console.log(`[replay-candidate-k] K=${b.cap} 同口径理论上限（K / 旧 300 条）：平均 ${(b.ceilingAvg * 100).toFixed(1)}%`);
      console.log(`[replay-candidate-k] K=${b.cap} 小众实体覆盖（picked 里命中实体全挂 ≤5 条的比例）：平均 ${(b.rareShareAvg * 100).toFixed(1)}%`);
      console.log(`[replay-candidate-k] K=${b.cap} 保底锁位合计 ${b.lockTotal} 条，其中本来就在旧 300 里 ${b.lockUseful} 条`
        + ` → ${(b.lockUseful / Math.max(1, b.lockTotal) * 100).toFixed(1)}%`);
    }
    return;
  }

  const transcript = TRANSCRIPT_FILE
    ? fs.readFileSync(TRANSCRIPT_FILE, 'utf8')
    : (() => {
        const names = new Set();
        for (const m of listed) for (const e of m.entities) names.add(String(e));
        return [...names].join(' ');
      })();
  const folded = foldForMatch(transcript);
  // 整批口径同样按 --k 跑一组，而不是固定默认 K
  const rows = KS.map((cap) => ({ cap, ...compareOne(listed, vecOf, folded, now, mountTable, cap) }));
  if (JSON_OUT) {
    process.stdout.write(`${JSON.stringify({
      mode: 'batch', db: DB, asof: ASOF || null, active: listed.length, transcriptChars: transcript.length, vec: note, ks: KS, rows,
    }, null, 2)}\n`);
    return;
  }
  console.log(`[replay-candidate-k] 口径=整批 db=${DB} asof=${ASOF || '-'} active=${listed.length} 命中源=${TRANSCRIPT_FILE || '全库实体（最坏情况）'} transcriptChars=${transcript.length} K=${KS.join(',')}`);
  console.log(`[replay-candidate-k] 向量：${note}`);
  for (const r of rows) {
    console.log(`[replay-candidate-k] K=${r.cap}：旧 300 条基线 ${r.legacy} 条 → 传入 ${r.picked} 条，`
      + `拿回 ${r.kept} 条 = ${(r.recall * 100).toFixed(1)}%（同口径理论上限 ${(r.ceiling * 100).toFixed(1)}%）`
      + ` 池=${r.pool} 保底锁=${r.lock}`);
  }
  for (const r of rows) {
    console.log(`[replay-candidate-k] K=${r.cap} 小众实体覆盖（picked 里命中实体全挂 ≤5 条的比例）${(r.rareShare * 100).toFixed(1)}%`);
  }
}

main().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
