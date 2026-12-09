#!/usr/bin/env node
/**
 * 50 条抽检重判（S9 验收）：按 docs/person-relations-eval-2026-11-29.md §二/§三 的同一批样本，
 * 查 memory.db 重新判一遍，报展示口径 / 语义口径的总准确率与分项。
 *
 * 口径（与明细 §一 一致）：
 *   - 展示口径 = 端点与方向对 + kind 对 + whois 展示的首条证据能支撑该行；
 *   - 语义口径 = 只算前两项；
 *   - co-player 的「前 5 条外不显示」是 whois 截断，不算错。
 *
 * 关系行独立判定（不看文档判定列）；态度事件按文档判定列给期望集，
 * 另外核两条不变量：同一 actor 的 evidence 里归一 quote 不重复、无「只有代词」的引句。
 *
 * 用法：
 *   node scripts/eval-person-relations-50.mjs [--db ...] [--md ...] [--json]
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { evidenceItemSupportsKind } from '../lib/person-relation.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';
import { normalizeEventQuote, quoteSubjectResolvable } from '../lib/person-affect.js';
import { resolvePerson } from '../lib/person-resolve.js';

const DEFAULT_MD = path.join(os.homedir(), 'fatfish/docs/person-relations-eval-2026-11-29.md');
const norm = (s) => normalizeEntity(String(s)).norm;

function parseArgs(argv) {
  const out = { db: null, md: DEFAULT_MD, json: false };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--db') out.db = argv[++i];
    else if (a.startsWith('--db=')) out.db = a.slice(5);
    else if (a === '--md') out.md = argv[++i];
    else if (a.startsWith('--md=')) out.md = a.slice(5);
    else if (a === '--json') out.json = true;
    else if (a === '--help' || a === '-h') out.help = true;
  }
  return out;
}

/** 从 markdown 表格抠出 R/A 行。 */
export function parseSamples(md) {
  const relations = [];
  const attitudes = [];
  for (const line of String(md).split('\n')) {
    if (!line.startsWith('|')) continue;
    const cells = line.split('|').map((s) => s.trim());
    if (cells.length < 8) continue;
    const key = cells[1];
    if (/^R\d{2}$/.test(key)) {
      const kind = cells[2].replace(/`/g, '');
      const arrow = cells[3].split('→');
      if (arrow.length !== 2) continue;
      const src = arrow[0].trim();
      const dstRaw = arrow[1].trim();
      const team = /（团）/.test(dstRaw);
      const dst = dstRaw.replace(/（团）/g, '').trim();
      const evidence = (cells[5].match(/m_[a-z0-9_]+/i) || [''])[0];
      relations.push({ key, kind, src, dst, team, evidence, judged: cells[6], reason: cells[7] });
    } else if (/^A\d{2}$/.test(key)) {
      const level = cells[2];
      const srcCell = cells[3].split('→')[0].trim();
      const m = srcCell.match(/^(.*?)（#(\d+)）/);
      const evidenceText = cells[5];
      const memoryId = (evidenceText.match(/m_[a-z0-9_]+/i) || [''])[0];
      const valence = evidenceText.match(/valence\s*(-?\d+(?:\.\d+)?)/);
      attitudes.push({
        key,
        level,
        srcId: m ? Number(m[2]) : null,
        srcName: m ? m[1].trim() : srcCell,
        memoryId,
        valence: valence ? Number(valence[1]) : null,
        judged: cells[6],
        reason: cells[7],
      });
    }
  }
  // §九 的复核表会重复出现 R01–R07（格式还带 scope）：按 key 保留第一次出现（§二 的样本行）。
  const dedupe = (list) => {
    const seen = new Map();
    for (const x of list) if (!seen.has(x.key)) seen.set(x.key, x);
    return [...seen.values()];
  };
  return { relations: dedupe(relations), attitudes: dedupe(attitudes) };
}

function edgeRowsOf(db, kind) {
  return db.prepare(
    `SELECT r.id, r.kind, r.scope, r.source, r.status, r.confidence, r.dst_label, r.evidence,
            se.display AS sdisplay, se.norm AS snorm,
            de.display AS ddisplay, de.norm AS dnorm
     FROM person_relations r
     JOIN entities se ON se.id = r.src_entity_id
     LEFT JOIN entities de ON de.id = r.dst_entity_id
     WHERE r.kind=? AND r.valid_to='' AND r.status IN ('active','pending')`,
  ).all(kind);
}

const sameName = (a, b) => String(a ?? '') === String(b ?? '') || norm(a) === norm(b);

/** 找样本对应的活边：src 名字对、方向 src→dst、dst 名字（或团名）对。 */
export function findEdge(db, sample) {
  const rows = edgeRowsOf(db, sample.kind);
  return rows.find((r) => {
    if (!sameName(r.sdisplay, sample.src) && !sameName(r.snorm, sample.src)) return false;
    if (sample.team) {
      // 团名可能写成 camp id（giraffe-case）或中文名（长颈鹿窃案）：两者都认，scope 里也有 camp。
      return String(r.scope) === `c:${sample.dst}`
        || sameName(r.dst_label, sample.dst) || sameName(r.ddisplay, sample.dst) || sameName(r.dnorm, sample.dst);
    }
    return sameName(r.ddisplay, sample.dst) || sameName(r.dnorm, sample.dst) || sameName(r.dst_label, sample.dst);
  }) || null;
}

function parseEvidence(raw) {
  try {
    const v = JSON.parse(String(raw ?? '[]'));
    return Array.isArray(v) ? v.map(String) : [];
  } catch {
    return [];
  }
}

/** person_affect.evidence 是对象数组（{memory_id,event,quote,at,weight}），跟边表的字符串数组不同。 */
function parseAffectEvidence(raw) {
  try {
    const v = JSON.parse(String(raw ?? '[]'));
    return Array.isArray(v) ? v.filter((x) => x && typeof x === 'object') : [];
  } catch {
    return [];
  }
}

/** 端点是不是能看到：走 whois 同一条解析链（person_names / 角色名 / 标识），不只看 etype。 */
function whoisVisible(db, name, scope) {
  const r = resolvePerson(db, name, scope || 'global');
  return Boolean(r && r.entityId);
}

function judgeRelation(db, s) {
  const edge = findEdge(db, s);
  if (!edge) return { ...s, hit: false, semantic: false, display: false, note: '库里没有对应活边' };
  const evidence = parseEvidence(edge.evidence);
  // 展示口径：whois 只显示 evidence[0]，首项自己得撑得住 kind（pending 时行尾有「待核」）。
  const supports = evidence.length ? evidenceItemSupportsKind(db, s.kind, evidence[0]) : false;
  // 端点可见性：src 端必须能 whois 解析（R05 的错因就是解析不到）
  const visible = whoisVisible(db, s.src, s.team ? `c:${s.dst}` : '');
  const semantic = Boolean(edge) && visible;
  const display = semantic && (supports || edge.status === 'pending');
  const note = [
    `edge#${edge.id} ${edge.status}`,
    `evidence[0]=${evidence[0] || '(空)'}`,
    supports ? '首项支撑 kind' : '首项撑不住 kind',
    visible ? 'whois 可见' : 'whois 解析不到',
  ].join('，');
  return { ...s, hit: true, semantic, display, note };
}

function affectRowOf(db, srcId, fishId) {
  return db.prepare(
    `SELECT valence, confidence, evidence FROM person_affect
     WHERE src_entity_id=? AND dst_entity_id=? ORDER BY updated_at DESC LIMIT 1`,
  ).get(srcId, fishId) || null;
}

function judgeAttitude(db, s, fishId) {
  const row = affectRowOf(db, s.srcId, fishId);
  if (!row) return { ...s, hit: false, ok: false, note: '没有 person_affect 行' };
  const evidence = parseAffectEvidence(row.evidence);
  const ids = evidence.map((e) => String(e.memory_id ?? ''));
  if (/行级/.test(s.level)) {
    const ok = s.valence === null ? Boolean(row) : Math.abs(Number(row.valence) - s.valence) < 0.011;
    return { ...s, hit: true, ok, note: `行级 valence=${row.valence} 证据 ${evidence.length} 条` };
  }
  const present = ids.includes(s.memoryId);
  // 文档判定「错」的两条（A11 同句重复、A20 代词指错）修复后应当不在证据集里
  const expectPresent = s.judged === '对';
  const ok = present === expectPresent;
  return { ...s, hit: present, ok, note: present ? '在证据集里' : '不在证据集里' };
}

/** 两条不变量：同一 actor 的证据里归一 quote 不重复；没有只有代词的引句。 */
function checkAttitudeInvariants(db, fishId) {
  const out = { duplicateQuotes: 0, pronounQuotes: 0, actors: 0, examples: [] };
  const fishNames = new Set(['鱼鱼']);
  for (const r of db.prepare('SELECT display FROM person_names WHERE entity_id=?').all(fishId)) {
    if (r.display) fishNames.add(String(r.display));
  }
  const rows = db.prepare('SELECT src_entity_id, display, evidence FROM person_affect a JOIN entities e ON e.id=a.src_entity_id').all();
  for (const r of rows) {
    const evidence = parseAffectEvidence(r.evidence);
    out.actors += 1;
    const names = [String(r.display ?? '')];
    for (const n of db.prepare('SELECT display FROM person_names WHERE entity_id=?').all(Number(r.src_entity_id))) {
      if (n.display) names.push(String(n.display));
    }
    const seen = new Set();
    for (const ev of evidence) {
      const quote = String(ev.quote ?? '');
      const key = normalizeEventQuote(quote);
      if (key) {
        if (seen.has(key)) {
          out.duplicateQuotes += 1;
          out.examples.push(`${r.display} 重复 quote: ${key.slice(0, 30)}`);
        }
        seen.add(key);
      }
      if (!quoteSubjectResolvable(quote, names, [...fishNames])) {
        out.pronounQuotes += 1;
        out.examples.push(`${r.display} 代词无主体: ${quote.slice(0, 30)}`);
      }
    }
  }
  return out;
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) {
    console.log('用法：node scripts/eval-person-relations-50.mjs [--db PATH] [--md PATH] [--json]');
    return;
  }
  const mdPath = path.resolve(args.md);
  const md = fs.readFileSync(mdPath, 'utf8');
  const { relations, attitudes } = parseSamples(md);
  const dbPath = path.resolve(args.db || resolveDbPath());
  const db = openDb(dbPath, { readOnly: true });
  try {
    const fishRow = db.prepare("SELECT id, display, norm FROM entities WHERE norm='鱼鱼' AND etype='person' LIMIT 1").get();
    const fishId = Number(fishRow?.id || 0);
    const rel = relations.map((s) => judgeRelation(db, s));
    const att = attitudes.map((s) => judgeAttitude(db, s, fishId));
    const inv = checkAttitudeInvariants(db, fishId);

    const relSem = rel.filter((x) => x.semantic).length;
    const relDisp = rel.filter((x) => x.display).length;
    const asserted = rel.filter((x) => x.kind !== 'co-player');
    const derived = rel.filter((x) => x.kind === 'co-player');
    const gmOf = rel.filter((x) => x.kind === 'gm-of');
    const attRow = att.filter((x) => /行级/.test(x.level));
    const attEv = att.filter((x) => !/行级/.test(x.level));
    const total = rel.length + att.length;
    const okDisplay = relDisp + att.filter((x) => x.ok).length;
    const okSemantic = relSem + att.filter((x) => x.ok).length;
    const pct = (n) => `${n}/${total} = ${(n / total).toFixed(2)}`;

    const report = {
      dbPath, mdPath,
      samples: { relations: rel.length, attitudes: att.length },
      accuracy: {
        display: pct(okDisplay),
        semantic: pct(okSemantic),
        relations: { display: `${relDisp}/${rel.length}`, semantic: `${relSem}/${rel.length}` },
        asserted: { display: `${asserted.filter((x) => x.display).length}/${asserted.length}`, semantic: `${asserted.filter((x) => x.semantic).length}/${asserted.length}` },
        gmOf: `${gmOf.filter((x) => x.display).length}/${gmOf.length}`,
        derived: `${derived.filter((x) => x.display).length}/${derived.length}`,
        attitude: { row: `${attRow.filter((x) => x.ok).length}/${attRow.length}`, event: `${attEv.filter((x) => x.ok).length}/${attEv.length}` },
      },
      invariants: inv,
      misses: [...rel.filter((x) => !x.display), ...att.filter((x) => !x.ok)]
        .map((x) => `${x.key} ${x.kind || x.level} ${x.src || x.srcName}→${x.dst || '鱼鱼'}：${x.note}`),
    };
    if (args.json) {
      console.log(JSON.stringify(report, null, 2));
      return;
    }
    console.log(`库：${dbPath}`);
    console.log(`样本：关系 ${rel.length}（asserted ${asserted.length} / derived ${derived.length}）+ 态度 ${att.length}（行级 ${attRow.length} / 事件 ${attEv.length}）`);
    console.log(`展示口径：${report.accuracy.display}   语义口径：${report.accuracy.semantic}`);
    console.log(`关系：展示 ${report.accuracy.relations.display} / 语义 ${report.accuracy.relations.semantic}`);
    console.log(`  asserted 展示 ${report.accuracy.asserted.display}（gm-of ${report.accuracy.gmOf}），derived ${report.accuracy.derived}`);
    console.log(`态度：行级 ${report.accuracy.attitude.row}，事件级 ${report.accuracy.attitude.event}`);
    console.log(`不变量：重复 quote ${inv.duplicateQuotes} 条，只有代词的 quote ${inv.pronounQuotes} 条（checked actors=${inv.actors}）`);
    if (report.misses.length) {
      console.log('\n剩余错例：');
      for (const m of report.misses) console.log(`  ${m}`);
    }
  } finally {
    db.close();
  }
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  try {
    main();
  } catch (error) {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  }
}
