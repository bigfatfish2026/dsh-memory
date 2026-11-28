#!/usr/bin/env node
/**
 * 人物关系种子（S6）：person_relations 第一批数据。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §7（关系与情感）/ §8 S6-S8，
 * 候选清单 docs/person-relations-candidates-2026-11-28.md（185 条）：
 *
 *   1) 断言边（asserted）：人-人 14 条里现实关系那 7 条，evidence 带记忆 id + 原句（≤40 字），
 *      confidence 按清单高/中/低 → 0.9 / 0.7 / 0.5。
 *      角色与角色之间的 7 条（安奇是安娜的猫姐姐、阿丽莎↔吉诺、坎娜↔摩根、凯伦老师→4 人）
 *      是虚构关系，归 sbi，不进这张表；ROLE_PAIRS_EXCLUDED 里逐条列出，跑完照实报。
 *   2) 无名端点（dst_label）：索菲娅的妹妹、芙露的养父；不硬造 person 实体。
 *      芙露（1547）是 etype=unknown 的已有实体，src 绑它，报告里单列「etype 待提」。
 *   3) 派生（derived）：同团玩家 co-player，person_plays 同 camp 自连接，
 *      scope=c:<camp>，confidence 按「这一对一起跑过几个团」：1 团 0.4 / 2 团 0.6 / 3 团以上 0.8。
 *      饰演不重复进这张表（物理落点仍是 person_plays）。
 *
 * 幂等：写边走 src/person-relation.ts 的 recordRelation（同键同内容 no-op），
 * 派生行全量对账，不在期望集合里的旧 co-player 行删掉；连跑两次第二次 changes=0。
 *
 * 用法：
 *   node scripts/seed-person-relations.mjs [--db ...]            # 只读预览
 *   node scripts/seed-person-relations.mjs --apply               # 真写（单事务）
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { recordRelation, RELATION_KINDS } from '../lib/person-relation.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';

/** 主群 openid（members.json:4；群主-群友边的 scope）。 */
export const MAIN_GROUP = 'BD816D36C5D621AB29FFB148BC33A175';

/**
 * 断言边：人-人 14 条里现实关系的 7 条。
 * 方向按稿 §7.2：master-servant src=主人→从属（候选清单写 99→1，这里翻正）；
 * group-owner src=群主→群友：主群群主是 Anri（members.json:28 的 note + m_mw8t71cj_j8sp），
 * 原 R11（Julia→Anri）/ R14（鱼鱼→Jellyfish）把群内地位当成群主依据，已一并改成 Anri 出发；
 * 10 档里没有「地位/peer」档，这几条仍借 group-owner 落，缺口见稿 §8。
 */
export const ASSERTED_EDGES = [
  {
    key: 'R1', src: 1, dst: 99, kind: 'master-servant', scope: 'global', confidence: 0.9,
    evidence: ['m_mwwranw1_9uyf', 'm_mwzxg0ry_1obj', '“主人”身份只按 Julia 的 openid 认定'],
    note: '候选清单写 99→1；按稿 §7.2 src=主人→从属 翻成 1→99',
  },
  {
    key: 'R3', src: 102, dst: 6519, kind: 'plays', scope: 'c:little-witch', confidence: 0.9,
    evidence: ['m_mwzx3cav_smvi', '由 GM Anri 扮演'], note: '真人→角色，饰演桥（NPC 实体化）',
  },
  {
    key: 'R4', src: 141, dst: 638, kind: 'plays', scope: 'c:old-fashioned', confidence: 0.9,
    evidence: ['m_mwzxgqll_viy3', '此人在《过时之人》演凯瑟琳-库珀'], note: '真人→角色，饰演桥',
  },
  {
    key: 'R11', src: 102, dst: 1, kind: 'group-owner', scope: `g:${MAIN_GROUP}`, confidence: 0.7,
    evidence: [
      'm_mw8t71cj_j8sp',
      'm_mwzxgo96_v0fl',
      '主群 BD816D36C5D621AB29FFB148BC33A175 的群主是 Anri（群昵称自由睡觉者）；地位排序句 m_mwzxgo96 只当旁证',
    ],
    note: '群主是 Anri；evidence 首项必须是群主句（明细 §9.4）',
  },
  {
    key: 'R13', src: 102, dst: 99, kind: 'group-owner', scope: `g:${MAIN_GROUP}`, confidence: 0.7,
    evidence: [
      'm_mw8t71cj_j8sp',
      'm_mwzjhftw_2eiv',
      'm_mwwmqpgi_erb4',
      '主群群主是 Anri；m_mwzjhftw 只讲玩笑试探，不当群主依据',
    ],
    note: '群主-成员；原 evidence[0] 是玩笑句，群主句补到首位',
  },
  {
    key: 'R14', src: 102, dst: 141, kind: 'group-owner', scope: `g:${MAIN_GROUP}`, confidence: 0.7,
    evidence: [
      'm_mw8t71cj_j8sp',
      'm_mwzxgo96_v0fl',
      '主群群主是 Anri；地位排序句只当旁证，原 R14 把「鱼鱼第三、肥黄垫底」误读成 鱼鱼→Jellyfish',
    ],
    note: '群主是 Anri；evidence 首项是群主句',
  },
];

/**
 * 已作废的边：每次 seed 前把同键活行落成 superseded（留历史，不硬删）。
 * 2026-11-28：原 R11（Julia→Anri group-owner）把群内地位「主人第一」当成群主依据；
 * 主群群主是 Anri（members.json:28 的 note；m_mw8t71cj_j8sp），已改为 Anri→Julia。
 */
export const RETIRED_EDGES = [
  {
    src: 1, dst: 102, kind: 'group-owner', scope: `g:${MAIN_GROUP}`,
    reason: '原 R11：群内地位「主人第一」被误当群主边；主群群主是 Anri',
  },
  {
    src: 99, dst: 141, kind: 'group-owner', scope: `g:${MAIN_GROUP}`,
    reason: '原 R14：把「鱼鱼第三、肥黄垫底」当成 鱼鱼 是群主；主群群主是 Anri',
  },
];

/**
 * GM 带的团（gm-of）：候选清单 docs/person-relations-candidates-2026-11-28.md B2–B14，
 * src 全是 Anri（102）。dst 口径（明细 §六/§9.4）：团实体化了就填 entity id，
 * 没建就 dst_label 记团名；13 个团里 7 个已有实体（etype 是 repo/org/project/config 四种）、6 个没建。
 * 证据：B2–B9 有记忆（id + 原句）；B10–B14 只有 sbi/persons.json 的 gm 启发式，confidence 0.5。
 */
export const GM_SRC_ENTITY_ID = 102;

/** B2–B7 共用同一条记忆：主持多个团、至少包括这几部。 */
const gmMemory = (...teams) => [
  'm_mwr33gkt_baoi',
  `Anri 在 SBI 语料中主持多个团，至少包括${teams.map((t) => `《${t}》`).join('')}`,
];

export const GM_OF_EDGES = [
  { key: 'B2', camp: 'sky-post', team: '天空邮局', dst: 4821, confidence: 0.9, validFrom: '2026-11-22', evidence: gmMemory('天空邮局') },
  { key: 'B3', camp: 'giraffe-case', team: '长颈鹿窃案', dst: null, confidence: 0.9, validFrom: '2026-11-22', evidence: gmMemory('长颈鹿窃案') },
  { key: 'B4', camp: 'caution', team: 'CAUTION！血与聚光灯', dst: null, confidence: 0.9, validFrom: '2026-11-22', evidence: gmMemory('CAUTION！血与聚光灯') },
  { key: 'B5', camp: 'white-feather', team: '从一片白色的羽毛说起', dst: 5676, confidence: 0.9, validFrom: '2026-11-22', evidence: gmMemory('从一片白色的羽毛说起') },
  { key: 'B6', camp: 'butt-bloom', team: '屁股开花模拟器', dst: 6512, confidence: 0.9, validFrom: '2026-11-22', evidence: gmMemory('屁股开花模拟器') },
  { key: 'B7', camp: 'squirrel', team: '代号：松鼠', dst: 4744, confidence: 0.9, validFrom: '2026-11-22', evidence: gmMemory('代号：松鼠') },
  {
    key: 'B8', camp: 'future-land', team: '眺望未来之国', dst: 5793, confidence: 0.9, validFrom: '2026-11-24',
    evidence: ['m_mwr33gkt_baoi', 'm_mwu90uhj_zglj', 'Anri 在《眺望未来之国》中同时担任 GM 和玩家，扮演 PC 老水手'],
  },
  {
    key: 'B9', camp: 'little-witch', team: '小魔女她', dst: 5675, confidence: 0.9, validFrom: '2026-11-28',
    evidence: ['m_mwr33gkt_baoi', 'm_mwzx3cav_smvi', '《小魔女她》里的安奇由 GM Anri 扮演'],
  },
  { key: 'B10', camp: 'gold-rush', team: '夺金狂热', dst: 4909, confidence: 0.5, validFrom: '2026-11-28', evidence: ['sbi/persons.json', 'persons.json gm=Anri（发言最多的玩家，启发式）'] },
  { key: 'B11', camp: 'last-sky', team: '末置天穹', dst: null, confidence: 0.5, validFrom: '2026-11-28', evidence: ['sbi/persons.json', 'persons.json gm=Anri（发言最多的玩家，启发式）'] },
  { key: 'B12', camp: 'jiangba', team: '被解救的姜巴', dst: null, confidence: 0.5, validFrom: '2026-11-28', evidence: ['sbi/persons.json', 'persons.json gm=Anri（发言最多的玩家，启发式）'] },
  { key: 'B13', camp: 'mirror-flower', team: '镜花奇谭', dst: null, confidence: 0.5, validFrom: '2026-11-28', evidence: ['sbi/persons.json', 'persons.json gm=Anri（发言最多的玩家，启发式）'] },
  { key: 'B14', camp: 'mouse', team: '鼠', dst: null, confidence: 0.5, validFrom: '2026-11-28', evidence: ['sbi/persons.json', 'persons.json gm=Anri（发言最多的玩家，启发式）'] },
];

/**
 * 芙露（#1547）：kin 边存在但实体 etype=unknown、person_names 没有行，whois 解析不到（明细 R05）。
 * 补成 person + 名字行；两次重跑幂等。
 */
export const FULU = { id: 1547, name: '芙露', scope: 'c:sky-post', evidence: 'm_mwre7fo0_8guf' };

/** 无名端点：dst 没建人，写 dst_label（不硬造 person 实体）。 */
export const LABEL_EDGES = [
  {
    key: 'D1', src: 5290, dstLabel: '妹妹', kind: 'kin', scope: 'c:ring-opening', confidence: 0.7,
    evidence: ['m_mvmrhui_ndsj', '打给疗养院确认妹妹安全'], note: '索菲娅的妹妹，名字未给',
  },
  {
    key: 'D2', src: 1547, dstLabel: '养父', kind: 'kin', scope: 'c:sky-post', confidence: 0.7,
    evidence: ['m_mwre7fo0_8guf', '芙露发现养父正是屠龙凶手'],
    note: '芙露是 etype=unknown 的已有实体，src 绑它；etype 待提，不硬造「养父」实体',
  },
];

/**
 * 角色↔角色（虚构关系，归 sbi，不进表）。跑完照实报，等 sbi 那边核对。
 * 名单来自候选清单 A 区 R2/R5-R10。
 */
export const ROLE_PAIRS_EXCLUDED = [
  { key: 'R2', src: 6519, dst: 6517, kind: 'kin', note: '安奇是安娜的猫姐姐（两只都是《小魔女她》角色）' },
  { key: 'R5', src: 4681, dst: 4680, kind: 'co-player', note: '阿丽莎↔吉诺，功能性搭档（《长颈鹿窃案》两个角色）' },
  { key: 'R6', src: 6508, dst: 6008, kind: 'kin', note: '坎娜↔摩根，笔友（《屁股开花模拟器》角色）' },
  { key: 'R7', src: 7018, dst: 6008, kind: 'kin', note: '凯伦老师→摩根，师生（剧情内监考委托）' },
  { key: 'R8', src: 7018, dst: 6030, kind: 'kin', note: '凯伦老师→米拉贝拉，师生' },
  { key: 'R9', src: 7018, dst: 5913, kind: 'kin', note: '凯伦老师→利斯欧普，师生' },
  { key: 'R10', src: 7018, dst: 6509, kind: 'kin', note: '凯伦老师→加西娅，师生' },
];

/** 同一对一起跑过几个团 → 置信（任务口径：1 团 0.4、2 团 0.6、3 团以上 0.8）。 */
export function coPlayerConfidence(campCount) {
  if (campCount >= 3) return 0.8;
  if (campCount === 2) return 0.6;
  return 0.4;
}

function tableExists(db, name) {
  return Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(name));
}

/** 同团玩家对（派生）：返回 [{a,b,camps:[...]}]，a<b。 */
export function deriveCoPlayerPairs(db) {
  const rows = db.prepare(
    `SELECT pp.camp_id AS camp_id, pp.entity_id AS entity_id
     FROM person_plays pp JOIN entities e ON e.id = pp.entity_id
     WHERE pp.camp_id <> '' AND e.status = 'active'`,
  ).all();
  const byCamp = new Map();
  for (const r of rows) {
    const camp = String(r.camp_id);
    if (!byCamp.has(camp)) byCamp.set(camp, new Set());
    byCamp.get(camp).add(Number(r.entity_id));
  }
  const pairCamps = new Map(); // "a|b" -> Set(camp)
  for (const [camp, ids] of byCamp) {
    const list = [...ids].sort((x, y) => x - y);
    for (let i = 0; i < list.length; i += 1) {
      for (let j = i + 1; j < list.length; j += 1) {
        const key = `${list[i]}|${list[j]}`;
        if (!pairCamps.has(key)) pairCamps.set(key, new Set());
        pairCamps.get(key).add(camp);
      }
    }
  }
  return [...pairCamps.entries()].map(([key, camps]) => {
    const [a, b] = key.split('|').map(Number);
    return { a, b, camps: [...camps].sort() };
  });
}

/** 记忆 ts → valid_from（取日期部分；查不到留空）。 */
function validFromOf(db, memoryId) {
  try {
    const row = db.prepare('SELECT ts FROM memories WHERE id=?').get(String(memoryId));
    const ts = String(row?.ts ?? '');
    return /^\d{4}-\d{2}-\d{2}/.test(ts) ? ts.slice(0, 10) : '';
  } catch {
    return '';
  }
}

/**
 * 主入口：断言 + 无名端点 + 同团派生，一个事务。
 * @returns {{dryRun:boolean, applied:boolean, stats:object, counts:object, excluded:object[]}}
 */
export function seedPersonRelations(dbPath, { dryRun = false, apply = false, logger = console.log } = {}) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  const guard = openDb(dbPath, { readOnly: true });
  try {
    for (const t of ['entities', 'person_plays', 'person_relations', 'relation_kinds']) {
      if (!tableExists(guard, t)) throw new Error(`缺表 ${t}：先跑 apply-person-schema.mjs --apply`);
    }
    const kindCount = Number(guard.prepare('SELECT count(*) AS n FROM relation_kinds').get()?.n || 0);
    if (kindCount < RELATION_KINDS.length) throw new Error(`relation_kinds 只有 ${kindCount} 档，先跑 apply-person-schema.mjs --apply`);
  } finally {
    guard.close();
  }

  const writeMode = Boolean(apply) && !dryRun;
  const stats = {
    asserted: { inserted: 0, superseded: 0, skipped: {} },
    label: { inserted: 0, superseded: 0, skipped: {} },
    gmOf: { inserted: 0, superseded: 0, skipped: {} },
    coPlayer: { inserted: 0, superseded: 0, deleted: 0, pairs: 0, edges: 0, skipped: {} },
    /** 芙露提 etype / 补名字行改了几处（幂等：第二次 0）。 */
    promote: 0,
    changes: 0,
  };
  const bump = (bucket, key, n = 1) => { stats[bucket][key] += n; };
  const skip = (bucket, why) => { stats[bucket].skipped[why] = (stats[bucket].skipped[why] || 0) + 1; };

  const db = openDb(dbPath);
  db.exec('PRAGMA busy_timeout = 10000');
  try {
    db.exec('BEGIN IMMEDIATE');
    try {
      const pairs = deriveCoPlayerPairs(db);
      stats.coPlayer.pairs = pairs.length;
      // 0) 作废边：同键活行落 superseded，留历史（重跑幂等）
      const stamp = new Date().toISOString();
      const stampDay = stamp.slice(0, 10);
      for (const e of RETIRED_EDGES) {
        const retired = db.prepare(
          `UPDATE person_relations SET valid_to=?, status='superseded', updated_at=?
           WHERE src_entity_id=? AND coalesce(dst_entity_id,-1)=? AND kind=? AND scope=?
             AND valid_to='' AND status='active'`,
        ).run(stampDay, stamp, e.src, e.dst, e.kind, e.scope);
        stats.changes += Number(retired.changes) || 0;
      }
      // 0.5) 芙露 #1547：etype 提成 person + 补名字行，whois 才解析得到（明细 R05）
      if (tableExists(db, 'person_names')) {
        const promoted = db.prepare("UPDATE entities SET etype='person' WHERE id=? AND etype<>'person'").run(FULU.id);
        stats.promote += Number(promoted.changes) || 0;
        const fuluNorm = normalizeEntity(FULU.name).norm;
        const named = db.prepare('SELECT id FROM person_names WHERE entity_id=? AND norm=? LIMIT 1').get(FULU.id, fuluNorm);
        if (!named) {
          db.prepare(
            `INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence)
             VALUES(?, ?, ?, ?, 'nickname', ?, 0.9)`,
          ).run(FULU.id, FULU.scope, fuluNorm, FULU.name, FULU.evidence);
          stats.promote += 1;
        }
      }
      // 1) 断言边
      for (const e of ASSERTED_EDGES) {
        const out = recordRelation(db, {
          srcEntityId: e.src,
          dstEntityId: e.dst,
          kind: e.kind,
          scope: e.scope,
          source: 'asserted',
          confidence: e.confidence,
          evidence: e.evidence,
          validFrom: validFromOf(db, e.evidence[0]),
          allowRoleEndpoint: e.kind === 'plays',
        });
        if (out.skipped) { skip('asserted', out.skipped); continue; }
        if (out.inserted) bump('asserted', 'inserted');
        if (out.superseded) bump('asserted', 'superseded');
        stats.changes += out.inserted + out.superseded;
      }
      // 2) 无名端点
      for (const e of LABEL_EDGES) {
        const out = recordRelation(db, {
          srcEntityId: e.src,
          dstLabel: e.dstLabel,
          kind: e.kind,
          scope: e.scope,
          source: 'asserted',
          confidence: e.confidence,
          evidence: e.evidence,
          validFrom: validFromOf(db, e.evidence[0]),
        });
        if (out.skipped) { skip('label', out.skipped); continue; }
        if (out.inserted) bump('label', 'inserted');
        if (out.superseded) bump('label', 'superseded');
        stats.changes += out.inserted + out.superseded;
      }
      // 2.5) GM 带的团：B2–B14 共 13 条，7 团填实体、6 团只记团名；幂等靠 recordRelation
      for (const e of GM_OF_EDGES) {
        const out = recordRelation(db, {
          srcEntityId: GM_SRC_ENTITY_ID,
          dstEntityId: e.dst,
          dstLabel: e.team,
          kind: 'gm-of',
          scope: `c:${e.camp}`,
          source: 'asserted',
          confidence: e.confidence,
          evidence: e.evidence,
          validFrom: e.validFrom || validFromOf(db, e.evidence[0]),
        });
        if (out.skipped) { skip('gmOf', out.skipped); continue; }
        if (out.inserted) bump('gmOf', 'inserted');
        if (out.superseded) bump('gmOf', 'superseded');
        stats.changes += out.inserted + out.superseded;
      }
      // 3) 同团派生：每 (对, 团) 一条，confidence 按这一对的总团数；全量对账删旧行
      const wanted = new Set();
      for (const pair of pairs) {
        const conf = coPlayerConfidence(pair.camps.length);
        for (const camp of pair.camps) {
          wanted.add(`${pair.a}|${pair.b}|c:${camp}`);
          const out = recordRelation(db, {
            srcEntityId: pair.a,
            dstEntityId: pair.b,
            kind: 'co-player',
            scope: `c:${camp}`,
            source: 'derived',
            confidence: conf,
            evidence: pair.camps,
            allowRoleEndpoint: true, // 同团玩家按 person_plays 算，演员是真人；角色端点不适用
          });
          if (out.skipped) { skip('coPlayer', out.skipped); continue; }
          if (out.inserted) bump('coPlayer', 'inserted');
          if (out.superseded) bump('coPlayer', 'superseded');
          stats.coPlayer.edges += 1;
          stats.changes += out.inserted + out.superseded;
        }
      }
      const stale = db.prepare(
        `SELECT id, src_entity_id, dst_entity_id, scope FROM person_relations
         WHERE kind='co-player' AND source='derived' AND valid_to='' AND status='active'`,
      ).all().filter((r) => !wanted.has(`${Number(r.src_entity_id)}|${Number(r.dst_entity_id)}|${String(r.scope)}`))
        .map((r) => Number(r.id));
      // 派生行全量重算：旧行直接 DELETE（不是 supersede），否则下一次重跑会把它们当新行插回来。
      for (const id of stale) {
        stats.changes += Number(db.prepare('DELETE FROM person_relations WHERE id=?').run(id).changes) || 0;
        bump('coPlayer', 'deleted');
      }
      const counts = {};
      for (const t of ['person_relations', 'relation_kinds']) {
        counts[t] = Number(db.prepare(`SELECT count(*) AS n FROM ${t}`).get()?.n ?? 0);
      }
      const byKind = db.prepare(
        `SELECT kind, source, count(*) AS n FROM person_relations
         WHERE valid_to='' AND status='active' GROUP BY 1,2 ORDER BY 1,2`,
      ).all().map((r) => ({ kind: String(r.kind), source: String(r.source), n: Number(r.n) }));
      if (writeMode) db.exec('COMMIT'); else db.exec('ROLLBACK');
      const out = {
        dbPath, dryRun: !writeMode, applied: writeMode, stats, counts, byKind,
        excluded: ROLE_PAIRS_EXCLUDED,
      };
      logger(JSON.stringify(out, null, 2));
      return out;
    } catch (error) {
      try { db.exec('ROLLBACK'); } catch { /* 交给 sqlite */ }
      throw error;
    }
  } finally {
    db.close();
  }
}

async function main() {
  const argv = process.argv.slice(2);
  const argOf = (k, d) => (argv.includes(k) ? argv[argv.indexOf(k) + 1] : d);
  const dbPath = path.resolve(argOf('--db', resolveDbPath()));
  const apply = argv.includes('--apply') && !argv.includes('--dry-run');
  seedPersonRelations(dbPath, { apply });
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
