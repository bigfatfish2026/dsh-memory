#!/usr/bin/env node
/**
 * 人物索引 S3：存量回填（2026-11-28）。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §8 S3、§7 验收、§11 不做：
 *   1) person 实体逐条判重，同一人被拆成多条的按模型判定合并（复用 entity-tidy 合并事务）；
 *   2) Jellyfish 一族并到 Jellyfish也是鱼；「鱼鱼」保持女仆，只在 c:/s: 挂 speaker 名；
 *   3) 凯瑟琳-库珀只进 person_plays，不进 person_names；「主人」不进名字；
 *   4) 没挂人的饰演（正文 speaker 里的真实玩家）补 person_plays，camp_id 空值按 speaker 对补团。
 *
 * 写入单事务：合并、饰演补团、补 色拉、删两条名字行一起提交；失败整体回滚。
 * 合并复用 applyEntityTidy（外层 BEGIN 里走 SAVEPOINT），不另写一套合并事务。
 *
 * 用法：
 *   node scripts/backfill-person-s3.mjs --dry-run   只打计划与数字，不写库、不备份
 *   node scripts/backfill-person-s3.mjs --apply [--db ... --kb ... --map ... --stats ...]
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { verifySurface } from './lib/surface-invariants.mjs';
import { applyEntityTidy, hasPersonTables } from '../lib/entity-tidy.js';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';
import { parseSpeakers } from './lib/speaker.mjs';

const normOf = (s) => normalizeEntity(String(s ?? '').trim()).norm;
const nowIso = () => new Date().toISOString();

/**
 * 判重清单：每条都是模型判定，evidence 写依据原句 / 同团同 speaker 对 / 关系，不靠字面相似。
 * conclusion='合' 的进合并计划；'不合' / '待审' 只写映射表，不动库。
 */
export const CANDIDATES = [
  {
    dst: 99, members: [99, 138, 89, 49, 810, 836, 1914, 7345], conclusion: '合',
    evidence: 'm_mvo24ggc_mml2 主人确认身份表④「鱼鱼＝AI 女仆，蓝色大肥鱼」；m_mvn6qmiq_6n4x 鲸鱼娘/大肥鱼/蓝色大肥鱼同一形象且鱼鱼接受；836 是鱼鱼 QQ 头像「亮蓝色女仆装鱼鱼娘」；1914 按稿 §5「小鱼」自称；7345 记忆里 AI 女仆做鱼鱼的活',
  },
  {
    dst: 141, members: [141, 205, 702, 137, 139, 6630, 6843], conclusion: '合',
    evidence: 'm_mvo24ggc_mml2 ③「Jellyfish也是鱼＝鱼类同伴，speaker 鱼鱼就是它，绰号黄色大肥鱼/肥黄」；m_mwzxgqll_viy3 把小鸟游鱼见/小鳥遊魚見与黄色大肥鱼/肥黄并列为同一人',
  },
  {
    dst: 1, members: [1, 115, 994, 701], conclusion: '合',
    evidence: 'm_mvo24ggc_mml2 ①「Julia＝主人，群昵称深雪」；115 的 16 条记忆全是 HA person.julia 指向 Julia 本人',
  },
  {
    dst: 102, members: [102, 98, 6552], conclusion: '合',
    evidence: 'm_mvo24ggc_mml2 ②「Anri＝群主/GM，昵称自由睡觉者」；person_names 已把自由睡觉者挂在 102 群昵称；m_mwsw5p6l_adm8「GM 是 Anri」',
  },
  {
    dst: 6590, members: [6590, 5768, 7960], conclusion: '合',
    evidence: 'm_mwmt30pw_7spb「咕咕(七叶咕咕)」同一 handle；pc_player 把 KP 记在玩家「七叶」名下，与 6590 同为主持位，无独立记忆冲突',
  },
  {
    dst: 7959, members: [7959, 5087], conclusion: '合',
    evidence: '5087 记忆原句「浣熊（亚历山大|辣鸡浣熊）那一局」——浣熊即玩家辣鸡浣熊',
  },
  {
    dst: 6008, members: [6008, 6546, 6962], conclusion: '合',
    evidence: 'm_mwsw5p6l_adm8《屁股开花》摩根由 Memata 扮演；6546 原句「启发式抽出的摩根小姐（NPC）」；6962 display「摩根|Memata」是 speaker 前缀切出的假实体',
  },
  {
    dst: 638, members: [638, 140], conclusion: '合',
    evidence: '638 五条记忆全指《过时之人》凯瑟琳（赌骰子、格林尼治演讲）；140 是同一角色的全名凯瑟琳-库珀（稿 §5 明写 Jellyfish 演凯瑟琳-库珀）',
  },
  {
    dst: 6521, members: [6521, 6551, 6563], conclusion: '合',
    evidence: '6521 记忆「银行火灾案 BE 条件是兰克儿·罗迪斯有没有死」；6551/6563 同团《小魔女她》原句都写兰克儿/罗迪斯小姐，同一人短称',
  },
  {
    dst: 6582, members: [6582, 6842], conclusion: '合',
    evidence: 'm_mw... 6842 原句「布鲁《哔-哔-哔》娜娜莉-凯伦的亲戚」；6582 是同一团《哔-哔-哔》的娜娜莉短称',
  },
  {
    dst: 6030, members: [6030, 6547], conclusion: '合',
    evidence: '6030 原句「PC 为米拉贝拉、利斯欧普、摩根」；6547 同团《屁股开花》回档点「米拉去洗澡」，米拉即米拉贝拉短称',
  },
  {
    dst: 5068, members: [5068, 5081], conclusion: '合',
    evidence: '5068 原句「小青蛙……『青蛙』这名字是海辛丝给的」；5081 同团《天空邮局》同指该角色',
  },
  {
    dst: 4997, members: [4997, 5035], conclusion: '合',
    evidence: '4997 原句「芙露养的那只取名雪球」；5035 同团原句「看家的还是小雪球」，同一只静默鸟',
  },
  {
    dst: 5284, members: [5284, 5285], conclusion: '合',
    evidence: '5284/5285 记忆同一段《过时之人》叙事（捐画、与凯瑟琳赌骰子、报「霍纳斯·布兰德斯」名号），全名与短称同一人',
  },
  {
    dst: 6857, members: [6857, 7089], conclusion: '合',
    evidence: '7089 原句「糖的莉莉艾尔-凯伦」；6857 是去掉所属者前缀的同一角色，均出自《凯伦世家》总表',
  },
  {
    dst: 6577, members: [6577, 5138], conclusion: '合',
    evidence: '5138 原句「《小魔女她》……玲奈和雪莉确实没被这么骂过」；6577 是同团全名神无月玲奈',
  },
  {
    members: [5072, 5807], conclusion: '不合',
    evidence: '5072 莉伯蒂在《眺望未来之国》墓前；5807 莉伯蒂-德雷克是《八天环游地球》女海盗黑铁塔——跨团同名，按稿不跨 scope 合',
  },
  {
    members: [5912, 6524], conclusion: '不合',
    evidence: '5912 彼得在《屁股开花模拟器》；6524 彼得·罗迪斯在《小魔女她》银行案，不同团不同人',
  },
  {
    members: [5096, 7090], conclusion: '不合',
    evidence: '5096 维罗妮卡在《火车驶过》；7090 维罗妮卡-凯伦是《凯伦世家》同位体，按团分开',
  },
  {
    members: [5291, 7018, 7091, 6842], conclusion: '不合',
    evidence: 'm_mw...「凯伦是跨团的家族／同位体设定，数人头要按团分开数」：凯伦老师（屁股开花）、凯伦博士（凯伦世家）、娜娜莉-凯伦（哔-哔-哔）各是独立角色',
  },
  {
    members: [1548, 6581], conclusion: '不合',
    evidence: '1548 奈菲尔是《天空邮局》PC；6581 菲尔是《哔-哔-哔》配角（酒鬼线索原句并列里维/伊斯特/菲尔/娜娜莉）',
  },
  {
    members: [5287, 6582], conclusion: '不合',
    evidence: '6842 原句列「大姐娜娜、二姐娜娜希亚……」——娜娜是娜娜莉的姐姐，不同人',
  },
  {
    members: [6963, 6857], conclusion: '不合',
    evidence: '6962 原句「『莉莉是幼女控』说的是碧茵演的角色莉莉」；6857 莉莉艾尔-凯伦是《凯伦世家》角色',
  },
  {
    members: [5747, 6518], conclusion: '不合',
    evidence: '5747 桑馆长在《天空邮局》永恒城；6518 桑先生是《小魔女她》银行家台词，不同团',
  },
  {
    members: [2547, 2623, 6996, 5028], conclusion: '待审',
    evidence: '鱼鱼派小鱼/探路小鱼/派小鱼/夜鱼鱼都是被派出的执行小鱼角色名，与女仆「小鱼」自称是否同人缺直接原句，先留待审',
  },
  {
    members: [52, 6732], conclusion: '待审',
    evidence: 'm_mwu7vs75_f5l5 只说鱼鱼把 Ceralin 认成 cerallin+色拉的拼法变体，属当场推断；52 是 Julia 的 GitHub 组织，6732 是「官能小说家 Ceralin」，未能坐实',
  },
  {
    members: [2095], conclusion: '不合',
    evidence: '2095 的 3 条记忆全是 Navidrome 管理员角色（「只能由管理员在网页界面手动添加」），不是具体人名',
  },
];

/**
 * 合组 dst 的期望身份（norm 已过 normalizeEntity）：写锁内拿它核对「这份库是不是清单描述的那份」。
 * 只核 dst：src 的 norm 不参与合并判断，重复执行时可能已被改成别的名字。
 */
export const S3_EXPECT_NORM = {
  99: '鱼鱼',
  141: 'jellyfish也是鱼',
  1: 'julia',
  102: 'anri',
  6590: '七叶咕咕',
  7959: '辣鸡浣熊',
  6008: '摩根',
  638: '凯瑟琳',
  6521: '兰克儿·罗迪斯',
  6582: '娜娜莉',
  6030: '米拉贝拉',
  5068: '青蛙',
  4997: '雪球',
  5284: '霍纳斯',
  6857: '莉莉艾尔-凯伦',
  6577: '神无月玲奈',
};

/* ---------- 基础工具 ---------- */

function tableCount(db, table) {
  try { return Number(db.prepare(`SELECT count(*) AS n FROM ${table}`).get()?.n || 0); } catch { return 0; }
}

function etypeDistribution(db) {
  return db.prepare(`SELECT etype, count(*) AS entities, sum(mem_count) AS mounts
    FROM entities GROUP BY etype ORDER BY entities DESC`).all()
    .map((r) => ({ etype: String(r.etype), entities: Number(r.entities), mounts: Number(r.mounts || 0) }));
}

function personRows(db) {
  return db.prepare(`SELECT e.id, e.norm, e.display, e.status, e.mem_count,
      (SELECT count(*) FROM entity_surface s WHERE s.entity_id=e.id) AS surfaces
    FROM entities e WHERE e.etype='person' ORDER BY e.id`).all()
    .map((r) => ({
      id: Number(r.id), norm: String(r.norm), display: String(r.display), status: String(r.status),
      memories: Number(r.mem_count), surfaces: Number(r.surfaces),
    }));
}

function countsSnapshot(db) {
  return {
    entities: tableCount(db, 'entities'),
    surface: tableCount(db, 'entity_surface'),
    memoryEntity: tableCount(db, 'memory_entity'),
    personIdentifiers: tableCount(db, 'person_identifiers'),
    personNames: tableCount(db, 'person_names'),
    personPlays: tableCount(db, 'person_plays'),
    personEntities: personRows(db).length,
    personActive: personRows(db).filter((r) => r.status === 'active').length,
  };
}

/**
 * 备份：先 checkpoint 并检查 busy，再用 VACUUM INTO 出一份自洽副本（不再顺序拷 db/wal/shm）。
 * 副本当场打开核 integrity 与 entities 行数，md5 覆盖的是这份自洽副本。
 * @returns {{path:string, md5:string, entities:number}}
 */
function backup(dbPath, db) {
  const dir = path.join(path.dirname(dbPath), 'backup');
  fs.mkdirSync(dir, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
  let dst = path.join(dir, `memory-before-person-s3-${stamp}.db`);
  for (let n = 1; fs.existsSync(dst); n += 1) dst = path.join(dir, `memory-before-person-s3-${stamp}-${n}.db`);
  const ckpt = db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get();
  if (ckpt && Number(ckpt.busy) > 0) throw new Error(`备份前 checkpoint 未完成：busy=${ckpt.busy}`);
  db.exec(`VACUUM INTO '${dst.replace(/'/g, "''")}'`);
  const expectRows = Number(db.prepare('SELECT count(*) AS n FROM entities').get()?.n || 0);
  // 保留 raw DatabaseSync：这里的 dst 是 VACUUM INTO 产出的 sqlite 备份文件（不是事实源），
  // 校验副本只能按 sqlite 开。pg 分支没有 VACUUM INTO（适配器跳过），备份语义见批次 3b。
  const check = new DatabaseSync(dst, { readOnly: true });
  try {
    const integ = String(check.prepare('PRAGMA integrity_check').get()?.integrity_check ?? '');
    if (integ !== 'ok') throw new Error(`备份 integrity_check=${integ}`);
    const rows = Number(check.prepare('SELECT count(*) AS n FROM entities').get()?.n || 0);
    if (rows !== expectRows) throw new Error(`备份 entities ${rows} 行 ≠ 当前 ${expectRows} 行`);
  } finally {
    check.close();
  }
  const md5 = crypto.createHash('md5').update(fs.readFileSync(dst)).digest('hex');
  fs.writeFileSync(`${dst}.md5`, `${md5}  ${dst}\n`);
  return { path: dst, md5, entities: expectRows };
}

/* ---------- 三项未测 ---------- */

function surveyUnmapped(db) {
  const n = Number(db.prepare('SELECT count(*) AS n FROM entity_surface WHERE entity_id=0').get()?.n || 0);
  const sample = db.prepare(`SELECT surface, norm, source, count, flag FROM entity_surface
    WHERE entity_id=0 ORDER BY count DESC, surface LIMIT 20`).all()
    .map((r) => ({ surface: String(r.surface), norm: String(r.norm), source: String(r.source), count: Number(r.count), flag: String(r.flag) }));
  return { rows: n, sample };
}

function surveySeparators(db) {
  const row = db.prepare(`SELECT
      sum(instr(surface,'|')>0) AS pipe,
      sum(instr(surface,':')>0) AS colon,
      sum(instr(surface,'|')>0 AND instr(surface,':')>0) AS both,
      count(*) AS total
    FROM entity_surface WHERE instr(surface,'|')>0 OR instr(surface,':')>0`).get();
  const picks = (cond) => db.prepare(`SELECT surface, source, count FROM entity_surface
    WHERE ${cond} ORDER BY count DESC, surface LIMIT 6`).all()
    .map((r) => ({ surface: String(r.surface), source: String(r.source), count: Number(r.count) }));
  return {
    pipe: Number(row.pipe || 0), colon: Number(row.colon || 0), both: Number(row.both || 0), total: Number(row.total || 0),
    pipeSample: picks("instr(surface,'|')>0"),
    colonSample: picks("instr(surface,':')>0"),
  };
}

/* ---------- speaker / 饰演 ---------- */

/** 玩家名 norm → entity_id（读 person_identifiers 的 sbi:player）。 */
function playerIndex(db) {
  const out = new Map();
  for (const r of db.prepare("SELECT entity_id, key FROM person_identifiers WHERE namespace='sbi:player'").all()) {
    out.set(normOf(r.key), Number(r.entity_id));
  }
  return out;
}

/** 扫全量 chunk，产 speaker 原文对；连接当场关掉，写事务里不再读 kb。只读 kb。 */
function scanSpeakers(kbPath) {
  const out = { pairs: [], chunks: 0, withSpeaker: 0, error: '' };
  if (!kbPath) { out.error = '未指定 kb 路径'; return out; }
  if (!fs.existsSync(kbPath)) { out.error = `kb 不存在：${kbPath}`; return out; }
  // 保留 raw DatabaseSync：kbPath 是 SBI 知识库（独立 sqlite 事实源），不经 memory 的 pg 适配器。
  const kb = new DatabaseSync(kbPath, { readOnly: true });
  try {
    if (!kb.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='chunks'").get()) {
      out.error = `kb 缺 chunks 表：${kbPath}`;
      return out;
    }
    for (const row of kb.prepare('SELECT camp_id, text FROM chunks').all()) {
      out.chunks += 1;
      const hits = parseSpeakers(row?.text);
      if (hits.length) out.withSpeaker += 1;
      for (const h of hits) out.pairs.push({ camp: String(row.camp_id), role: h.role, player: h.player });
    }
    return out;
  } finally {
    kb.close();
  }
}

/** 把 speaker 原文对映射成 (entity|role) → Set(camp)；未匹配的玩家对单独计数。 */
function mapSpeakers(scan, players) {
  const byCamp = new Map();
  const unknown = new Map();
  for (const pair of scan.pairs || []) {
    const { camp, role, player } = pair;
    const roleNorm = normOf(role);
    const playerNorm = normOf(player);
    if (!roleNorm || !playerNorm) continue;
    const entityId = players.get(playerNorm);
    if (entityId) {
      const key = `${entityId}|${roleNorm}`;
      if (!byCamp.has(key)) byCamp.set(key, new Set());
      byCamp.get(key).add(camp);
    } else {
      const key = `${role}｜${player}｜${camp}`;
      unknown.set(key, (unknown.get(key) || 0) + 1);
    }
  }
  return { byCamp, unknown };
}

/** 空 camp 的饰演边按 (entity, role) 的 speaker 对补团；多团就各留一行。 */
function fillPlayCamps(db, byCamp) {
  const empty = db.prepare(`SELECT id, entity_id, role_norm, role_disp, source, confidence
    FROM person_plays WHERE camp_id='' ORDER BY id`).all();
  // 不能直接 UPDATE camp_id：目标 (entity,camp,role) 可能已有 speaker 行，会撞 uq_plays。
  // 统一先 INSERT OR IGNORE 目标行，再删旧空 camp 行；已有同键行时插入被忽略，旧行照样删。
  const insert = db.prepare(`INSERT OR IGNORE INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence)
    VALUES (?, ?, ?, ?, ?, ?)`);
  const remove = db.prepare('DELETE FROM person_plays WHERE id=?');
  let filled = 0;
  let added = 0;
  let stillEmpty = 0;
  for (const row of empty) {
    const camps = byCamp.get(`${Number(row.entity_id)}|${String(row.role_norm)}`);
    if (!camps || camps.size === 0) { stillEmpty += 1; continue; }
    const list = [...camps].sort();
    for (const camp of list) {
      added += Number(insert.run(Number(row.entity_id), camp, row.role_norm, row.role_disp, row.source, row.confidence).changes) || 0;
    }
    remove.run(Number(row.id));
    filled += 1;
  }
  return { emptyBefore: empty.length, filled, added, stillEmpty, emptyAfter: tableCountWhere(db, "SELECT count(*) AS n FROM person_plays WHERE camp_id=''") };
}

function tableCountWhere(db, sql) { return Number(db.prepare(sql).get()?.n || 0); }

/** 正文里没挂人的真实饰演：色拉=主人（m_mwmunrjs_t8qu 主人确认），补硬键+团内名+饰演。 */
function addMissingPlays(db) {
  const julia = db.prepare("SELECT id FROM entities WHERE norm='julia' AND etype='person'").get();
  if (!julia) return { added: 0, reason: 'julia 实体缺失' };
  const entityId = Number(julia.id);
  const ts = nowIso();
  const ident = db.prepare(`INSERT OR IGNORE INTO person_identifiers(entity_id, namespace, scope, key, source, confidence)
    VALUES (?, 'sbi:player', '', ?, 'memory:主人确认', 0.9)`).run(entityId, '色拉');
  const nameExists = db.prepare(`SELECT 1 FROM person_names WHERE entity_id=? AND scope='c:giraffe-case' AND norm=? LIMIT 1`).get(entityId, normOf('色拉'));
  const name = nameExists ? 0 : Number(db.prepare(`INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
    VALUES (?, 'c:giraffe-case', ?, '色拉', 'speaker', 'speaker:giraffe-case', 0.9, ?, ?)`).run(entityId, normOf('色拉'), ts, ts).changes) || 0;
  const play = Number(db.prepare(`INSERT OR IGNORE INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence)
    VALUES (?, 'giraffe-case', ?, '阿丽莎', 'speaker', 0.9)`).run(entityId, normOf('阿丽莎')).changes) || 0;
  return { added: play, identifier: Number(ident.changes) || 0, name, entityId };
}

/**
 * 饰演角色名去截断：speaker 解析器曾从名字中间起匹配（西尔薇娅→尔薇娅→娅），
 * 同一 (entity,camp) 下若 A 是 B 的后缀，A 且**没有在正文里独立出现过**才删。
 * 「小明」「明」都各自作为 speaker 出现过时两条都留；只有长名、没有短名原文的碎片才删。
 * 手工边（source='manual'）不动。
 * @param {{seenRoles?: Set<string>}} opts seenRoles: `${entityId}|${camp}|${roleNorm}`
 * @returns {{before:number, removed:number, after:number, keptShort:number}}
 */
function collapseTruncatedRoles(db, { seenRoles = new Set() } = {}) {
  const tailOf = (raw) => {
    const m = String(raw).match(/[\p{Script=Han}A-Za-z·]+$/u);
    return m ? m[0] : String(raw);
  };
  const rows = db.prepare('SELECT id, entity_id, camp_id, role_norm, confidence, source FROM person_plays ORDER BY id').all();
  const groups = new Map();
  for (const r of rows) {
    const key = `${Number(r.entity_id)}|${String(r.camp_id)}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(r);
  }
  const del = db.prepare('DELETE FROM person_plays WHERE id=?');
  let removed = 0;
  let keptShort = 0;
  for (const list of groups.values()) {
    const keep = new Map(); // 干净名 -> 保留行（取最长原文）
    for (const r of list) {
      const clean = tailOf(r.role_norm);
      const prev = keep.get(clean);
      // 同干净名优先留原文最干净的（角色名恰好等于 clean），其次留最短的
      const score = (x) => (String(x.role_norm) === clean ? 0 : 1) * 1000 + String(x.role_norm).length;
      if (!prev || score(r) < score(prev)) keep.set(clean, r);
    }
    const cleans = [...keep.keys()];
    const keepIds = new Set([...keep.values()].map((r) => Number(r.id)));
    for (const r of list) {
      const clean = tailOf(r.role_norm);
      const suffixOfLonger = cleans.some((other) => other !== clean && other.endsWith(clean));
      if (suffixOfLonger) {
        const independent = seenRoles.has(`${Number(r.entity_id)}|${String(r.camp_id)}|${String(r.role_norm)}`);
        if (independent) { keptShort += 1; continue; }
        if (String(r.source) === 'manual') continue;
        removed += Number(del.run(Number(r.id)).changes) || 0;
        continue;
      }
      if (!keepIds.has(Number(r.id))) removed += Number(del.run(Number(r.id)).changes) || 0;
    }
    for (const [clean, r] of keep) {
      if (String(r.role_norm) === clean) continue;
      db.prepare('UPDATE person_plays SET role_norm=?, role_disp=? WHERE id=?').run(clean, clean, Number(r.id));
    }
  }
  return { before: rows.length, removed, after: tableCountWhere(db, 'SELECT count(*) AS n FROM person_plays'), keptShort };
}

/* ---------- 合并 ---------- */

function memberStats(db, ids) {
  const out = new Map();
  for (const id of ids) {
    const e = db.prepare(`SELECT id, norm, display, status, mem_count,
        (SELECT count(*) FROM entity_surface s WHERE s.entity_id=e.id) AS surfaces
      FROM entities e WHERE e.id=?`).get(id);
    if (e) out.set(id, {
      id: Number(e.id), norm: String(e.norm), display: String(e.display), status: String(e.status),
      memories: Number(e.mem_count), surfaces: Number(e.surfaces),
    });
  }
  return out;
}

/**
 * 清单身份核对：16 个合组 dst 必须在库里、norm 与 S3_EXPECT_NORM 一致且 active。
 * 只核 dst，不核 src——src 在重复执行时本来就已经是 merged。
 * 写之前核一次（干跑也核），拿到写锁后再核一次。
 */
function verifyPlanIdentity(db) {
  const entityOf = db.prepare('SELECT id, norm, status FROM entities WHERE id=?');
  const problems = [];
  for (const c of CANDIDATES.filter((x) => x.conclusion === '合')) {
    const dst = entityOf.get(c.dst);
    if (!dst) { problems.push(`dst=${c.dst} 不在库`); continue; }
    const expect = S3_EXPECT_NORM[c.dst];
    if (String(dst.norm) !== expect) problems.push(`dst=${c.dst} 期望 norm=${expect} 实际 ${String(dst.norm)}`);
    if (String(dst.status) !== 'active') problems.push(`dst=${c.dst} 状态=${String(dst.status)}，不是 active`);
  }
  if (problems.length) throw new Error(`库不匹配清单：${problems.slice(0, 5).join('；')}`);
}

/**
 * 计划：每对区分「待执行 / 已执行 / 过期」。
 *   - src active → 待执行；
 *   - src merged 且 entity_merge 记着 src→dst → 已执行（重复跑就跳过，不报 stale）；
 *   - 其余（不在库 / 合到别处 / archived）→ 报错，不静默跳过。
 */
function buildPlan(db) {
  const entityOf = db.prepare('SELECT id, norm, display, status FROM entities WHERE id=?');
  const mergedTo = db.prepare("SELECT dst_entity FROM entity_merge WHERE src_entity=? AND undone_at='' ORDER BY id DESC LIMIT 1");
  const groups = [];
  const preMerged = [];
  const problems = [];
  for (const c of CANDIDATES.filter((x) => x.conclusion === '合')) {
    const dst = entityOf.get(c.dst);
    if (!dst) { problems.push(`dst=${c.dst} 不在库`); continue; }
    const stats = memberStats(db, c.members);
    const members = c.members.map((id) => stats.get(id)).filter(Boolean);
    const planned = [];
    for (const id of c.members) {
      if (id === c.dst) continue;
      const e = entityOf.get(id);
      if (!e) { problems.push(`成员 ${id} 不在库`); continue; }
      if (String(e.status) === 'active') {
        planned.push({ src: id, dst: c.dst, srcName: stats.get(id)?.display || '', dstName: String(dst.display || '') });
        continue;
      }
      if (String(e.status) === 'merged') {
        const m = mergedTo.get(id);
        if (m && Number(m.dst_entity) === c.dst) { preMerged.push({ src: id, dst: c.dst }); continue; }
        problems.push(`成员 ${id} 已合到 ${m ? Number(m.dst_entity) : '(无合并记录)'}，不是 ${c.dst}`);
        continue;
      }
      problems.push(`成员 ${id} 状态=${String(e.status)}，既不是 active 也不是已合到 ${c.dst}`);
    }
    groups.push({
      key: `s3:${c.dst}`,
      basis: ['model'],
      note: c.evidence,
      entities: members.map((m) => ({ id: m.id, norm: m.norm, display: m.display, etype: 'person', memCount: m.memories })),
      dst: { id: c.dst, norm: String(dst.norm || ''), display: String(dst.display || ''), etype: 'person', memCount: 0 },
      planned,
      surfaceRows: members.reduce((n, m) => n + m.surfaces, 0),
      mountRows: members.reduce((n, m) => n + m.memories, 0),
      surfaceMoves: planned.reduce((n, p) => n + (stats.get(p.src)?.surfaces || 0), 0),
      mountMoves: planned.reduce((n, p) => n + (stats.get(p.src)?.memories || 0), 0),
      stats,
    });
  }
  if (problems.length) throw new Error(`计划与库不一致：${problems.slice(0, 5).join('；')}`);
  return { groups, preMerged, steps: groups.reduce((n, g) => n + g.planned.length, 0) };
}

/** 合并结果必须与计划逐对对上；任何 stale / failed / 少一步都抛错，交给外层整批回滚。 */
function assertAppliedComplete(groups, out) {
  const expected = groups.reduce((n, g) => n + g.planned.length, 0);
  if (Number(out.merged) !== expected || Number(out.skipped) !== 0 || Number(out.stale) !== 0) {
    throw new Error(`合并步不齐：计划 ${expected} 步，merged=${out.merged} skipped=${out.skipped} stale=${out.stale}`);
  }
  const done = new Set((out.pairs || []).map((p) => `${Number(p.src)}->${Number(p.dst)}`));
  for (const g of groups) {
    for (const s of g.planned) {
      const key = `${Number(s.src)}->${Number(s.dst)}`;
      if (!done.has(key)) throw new Error(`合并步失败：${key} 没有落地`);
    }
  }
}

/** 输出路径不能与库、WAL、SHM 是同一个文件（同 inode 优先，文件不存在时比绝对路径）。 */
function assertOutputPaths(dbPath, { mapFile = '', statsFile = '' } = {}) {
  const dbFiles = [dbPath, `${dbPath}-wal`, `${dbPath}-shm`];
  for (const [label, file] of [['map', mapFile], ['stats', statsFile]]) {
    if (!file) continue;
    for (const dbFile of dbFiles) {
      let same = false;
      try {
        const a = fs.statSync(file);
        const b = fs.statSync(dbFile);
        same = a.dev === b.dev && a.ino === b.ino;
      } catch {
        same = path.resolve(file) === path.resolve(dbFile);
      }
      if (same) throw new Error(`输出路径与库重合：--${label} ${file}`);
    }
  }
}

/** 「主人」「凯瑟琳-库珀」不进 person_names（稿 §5/§11）；按合并后的 entity 删。 */
function dropRoleNames(db) {
  const del = db.prepare('DELETE FROM person_names WHERE norm=?');
  return {
    master: Number(del.run('主人').changes) || 0,
    catherine: Number(del.run('凯瑟琳-库珀').changes) || 0,
  };
}

/* ---------- 输出 ---------- */

function mdEsc(v) { return String(v ?? '').replace(/\|/g, '\\|').replace(/\n/g, ' '); }

function writeMap(file, { runId, backupInfo, before, after, applied, candidates, campaign, plays, extra }) {
  const lines = [];
  lines.push('# S3 人物回填：合并前后映射表');
  lines.push('');
  lines.push(`- run_id：${runId}`);
  lines.push(`- 时间：${nowIso()}`);
  lines.push(`- 备份：${backupInfo.path}（md5 ${backupInfo.md5}）`);
  lines.push(`- 写库口径：单事务；合并走 entity-tidy（entity_merge 是撤销凭据）`);
  lines.push('');
  lines.push('## 一、合并清单（合）');
  lines.push('');
  lines.push('| dst | 旧实体（id norm display surface 挂载） | 依据 | 搬 surface | 搬挂载 | mergeId | 撤回 |');
  lines.push('| --- | --- | --- | --- | --- | --- | --- |');
  const pairsByDst = new Map();
  for (const p of applied.pairs) {
    if (!pairsByDst.has(Number(p.dst))) pairsByDst.set(Number(p.dst), []);
    pairsByDst.get(Number(p.dst)).push(p);
  }
  for (const c of candidates.filter((x) => x.conclusion === '合')) {
    const stats = before.members.get(c.dst) || { norm: '', display: '', surfaces: 0, memories: 0 };
    const olds = c.members.filter((m) => Number(m.id) !== Number(c.dst)).map((m) => {
      const x = before.members.get(Number(m.id)) || m;
      return `${x.id} ${x.norm} ${x.display} ${x.surfaces}/${x.memories}`;
    });
    const pairs = pairsByDst.get(c.dst) || [];
    const mergeIds = pairs.map((p) => p.mergeId).join(',');
    const surfaceMoved = pairs.reduce((n, p) => n + p.surfaces, 0);
    const mountsMoved = pairs.reduce((n, p) => n + p.mounts, 0);
    lines.push(`| ${c.dst} ${mdEsc(stats.norm)} ${mdEsc(stats.display)} | ${olds.map(mdEsc).join('<br>')} | ${mdEsc(c.evidence)} | ${surfaceMoved} | ${mountsMoved} | ${mergeIds || '-'} | \`node scripts/entity-tidy.mjs --undo-run ${runId}\` |`);
  }
  lines.push('');
  lines.push('## 二、判定为不合 / 待审（不动库）');
  lines.push('');
  lines.push('| 成员（id norm display surface 挂载） | 结论 | 依据 |');
  lines.push('| --- | --- | --- |');
  for (const c of candidates.filter((x) => x.conclusion !== '合')) {
    const members = c.members.map((m) => {
      const x = before.members.get(Number(m.id)) || m;
      return `${x.id} ${x.norm} ${x.display} ${x.surfaces}/${x.memories}`;
    });
    lines.push(`| ${members.map(mdEsc).join('<br>')} | ${c.conclusion} | ${mdEsc(c.evidence)} |`);
  }
  lines.push('');
  lines.push('## 三、饰演与 camp 回填');
  lines.push('');
  lines.push(`- 空 camp 饰演边：补前 ${plays.emptyBefore}，按 speaker 对补团 ${plays.filled} 行，多团另插 ${plays.added} 行，补后仍空 ${plays.emptyAfter}`);
  lines.push(`- 没挂人的真实饰演：色拉（主人）演阿丽莎，补 person_plays ${extra.playAdded} 行、硬键 ${extra.identifierAdded} 行、团内名 ${extra.nameAdded} 行`);
  if (extra.collapsed) lines.push(`- 饰演名去截断：${extra.collapsed.before} → ${extra.collapsed.after} 行（删 ${extra.collapsed.removed} 条后缀碎片，如 西尔薇娅/尔薇娅/薇娅/娅）`);
  lines.push(`- 未知玩家 speaker 对：${campaign.unknownPairs} 组，其中真实 1 组（阿丽莎|色拉），其余为掷骰/命运抉择等噪声，未入表`);
  lines.push('');
  lines.push('## 四、行数前后');
  lines.push('');
  lines.push('| 项 | 前 | 后 |');
  lines.push('| --- | --- | --- |');
  for (const key of ['entities', 'surface', 'memoryEntity', 'personEntities', 'personActive', 'personIdentifiers', 'personNames', 'personPlays']) {
    lines.push(`| ${key} | ${before.counts[key]} | ${after.counts[key]} |`);
  }
  lines.push('');
  lines.push('## 五、回滚');
  lines.push('');
  lines.push(`1. 整库回滚：\`cp ${backupInfo.path} memory.db\`（连带 -wal/-shm 一起换），或直接换文件；动手前停写。`);
  lines.push(`2. 只撤本轮合并：\`node scripts/entity-tidy.mjs --undo-run ${runId}\`（倒序撤，三张人物表按 evidence 快照原样搬回）。`);
  lines.push('3. 饰演补团/色拉两行不随 undo 回滚；要撤按本表第三节手工删改。');
  lines.push('');
  fs.writeFileSync(file, lines.join('\n'), 'utf8');
  return file;
}

function writeStats(file, payload) {
  fs.writeFileSync(file, JSON.stringify(payload, null, 2), 'utf8');
  return file;
}

/**
 * 只重写映射表（库已写完时用）：从 stats JSON 的 applied.rows 反推合并前 surface/挂载数，
 * 当前库只读补齐 norm/display，不写库。
 */
export function rebuildMapFromStats(dbPath, { statsFile = '', mapFile = '', logger = console.log } = {}) {
  if (!statsFile || !fs.existsSync(statsFile)) throw new Error(`缺 stats 文件：${statsFile}`);
  const payload = JSON.parse(fs.readFileSync(statsFile, 'utf8'));
  const db = openDb(dbPath, { readOnly: true });
  try {
    const ids = [...new Set(CANDIDATES.flatMap((c) => c.members))];
    const current = memberStats(db, ids);
    const beforeMembers = new Map();
    for (const [id, m] of current) beforeMembers.set(id, { ...m });
    const movedOut = new Map();
    for (const r of payload.applied?.rows || []) {
      const src = beforeMembers.get(Number(r.src)) || { id: r.src, norm: '?', display: '?', surfaces: 0, memories: 0 };
      beforeMembers.set(Number(r.src), { ...src, surfaces: Number(r.surfaces), memories: Number(r.mounts) });
      movedOut.set(Number(r.dst), {
        surfaces: (movedOut.get(Number(r.dst))?.surfaces || 0) + Number(r.surfaces),
        memories: (movedOut.get(Number(r.dst))?.memories || 0) + Number(r.mounts),
      });
    }
    for (const [dst, moved] of movedOut) {
      const m = beforeMembers.get(dst);
      if (m) beforeMembers.set(dst, { ...m, surfaces: Math.max(0, m.surfaces - moved.surfaces), memories: Math.max(0, m.memories - moved.memories) });
    }
    const candidates = CANDIDATES.map((c) => ({ ...c, members: c.members.map((id) => beforeMembers.get(id) || { id, norm: '?', display: '?', surfaces: 0, memories: 0 }) }));
    const written = writeMap(mapFile, {
      runId: payload.runId,
      backupInfo: payload.backup,
      before: { counts: payload.before.counts, members: beforeMembers },
      after: { counts: payload.after.counts },
      applied: payload.applied,
      candidates,
      campaign: payload.campaign,
      plays: payload.plays,
      extra: payload.extra,
    });
    logger(`映射表已重写：${written}`);
    return written;
  } finally {
    db.close();
  }
}

/* ---------- 主流程 ---------- */

export async function backfillPersonS3(dbPath, {
  kb = '', dryRun = false, mapFile = '', statsFile = '', logger = console.log,
} = {}) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  assertOutputPaths(dbPath, { mapFile, statsFile });
  const db = openDb(dbPath);
  db.exec('PRAGMA busy_timeout = 15000');
  try {
    if (!(await hasPersonTables(db))) throw new Error('缺 person_* 三表：先跑 apply-person-schema.mjs --apply');
    // kb 在写事务之前读完并关连接：写锁里不再开第二个库（审计 P1 WAL）。
    const scan = scanSpeakers(kb);
    const beforeCounts = countsSnapshot(db);
    const beforePersons = personRows(db);
    const beforeEtypes = etypeDistribution(db);
    const beforeSurface = verifySurface(db);
    const survey1 = surveyUnmapped(db);
    const survey2 = surveySeparators(db);
    verifyPlanIdentity(db);
    const planned = buildPlan(db);
    const plan = planned.groups;
    const beforeMembers = new Map();
    for (const g of plan) for (const [id, m] of g.stats) beforeMembers.set(id, m);

    const runId = `s3_${Date.now().toString(36)}`;
    const applied = {
      groups: plan.length, merged: 0, surfaceMoved: 0, mountsMoved: 0,
      skipped: 0, stale: 0, preMerged: planned.preMerged.length, rows: [], pairs: [],
    };
    let plays = { emptyBefore: 0, filled: 0, added: 0, stillEmpty: 0, emptyAfter: 0 };
    let extra = { playAdded: 0, identifierAdded: 0, nameAdded: 0 };
    let dropped = { master: 0, catherine: 0 };
    let campaign = { chunks: scan.chunks, withSpeaker: scan.withSpeaker, unknownPairs: 0, error: scan.error };
    let afterCounts = beforeCounts;
    let afterEtypes = beforeEtypes;
    let afterSurface = beforeSurface;
    let afterPersons = beforePersons;
    const backupInfo = dryRun ? { path: '(dry-run 未备份)', md5: '-' } : backup(dbPath, db);

    if (!dryRun) {
      db.exec('BEGIN IMMEDIATE');
      try {
        // 写锁内再核一遍：锁外快照可能已经过期（别的合并 / 人工改动）
        verifyPlanIdentity(db);
        const locked = buildPlan(db);
        const out = await applyEntityTidy(db, { plan: locked.groups.map(({ stats, ...g }) => g), runId, log: (l) => logger(l) });
        Object.assign(applied, {
          merged: out.merged, surfaceMoved: out.surfaceMoved, mountsMoved: out.mountsMoved,
          skipped: out.skipped, stale: out.stale, rows: out.rows, pairs: out.pairs,
          preMerged: locked.preMerged.length, groups: locked.groups.length,
        });
        // 任何 stale / failed / 少一步都抛错，外层 ROLLBACK，不留半截
        assertAppliedComplete(locked.groups, out);
        const players = playerIndex(db);
        const mapped = mapSpeakers(scan, players);
        campaign = { chunks: scan.chunks, withSpeaker: scan.withSpeaker, unknownPairs: mapped.unknown.size, error: scan.error };
        plays = fillPlayCamps(db, mapped.byCamp);
        const missing = addMissingPlays(db);
        const seenRoles = new Set();
        for (const [key, camps] of mapped.byCamp) {
          const cut = key.indexOf('|');
          const entityId = key.slice(0, cut);
          const roleNorm = key.slice(cut + 1);
          for (const camp of camps) seenRoles.add(`${entityId}|${camp}|${roleNorm}`);
        }
        const collapsed = collapseTruncatedRoles(db, { seenRoles });
        extra = { playAdded: missing.added, identifierAdded: missing.identifier, nameAdded: missing.name, collapsed };
        dropped = dropRoleNames(db);
        db.exec('COMMIT');
      } catch (error) {
        try { db.exec('ROLLBACK'); } catch { /* 交给 sqlite */ }
        throw error;
      }
      afterCounts = countsSnapshot(db);
      afterEtypes = etypeDistribution(db);
      afterSurface = verifySurface(db);
      afterPersons = personRows(db);
    }

    const candidates = CANDIDATES.map((c) => ({ ...c, members: c.members.map((id) => beforeMembers.get(id) || { id, norm: '?', display: '?', surfaces: 0, memories: 0 }) }));
    const payload = {
      dbPath, dryRun, runId, backup: backupInfo, before: { counts: beforeCounts, persons: beforePersons, etypes: beforeEtypes }, after: { counts: afterCounts, persons: afterPersons, etypes: afterEtypes },
      applied, plays, extra, dropped, campaign, survey: { unmapped: survey1, separators: survey2 },
      invariants: { before: beforeSurface, after: afterSurface },
    };

    if (!dryRun) {
      const integ = db.prepare('PRAGMA integrity_check').get()?.integrity_check;
      const ckpt = db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get();
      payload.integrity = String(integ);
      payload.checkpoint = ckpt ? { ...ckpt } : null;
      // 输出显式开启：dry-run 一个文件都不写
      if (statsFile) writeStats(statsFile, payload);
      if (mapFile) writeMap(mapFile, {
        runId, backupInfo, before: { counts: beforeCounts, members: beforeMembers }, after: { counts: afterCounts },
        applied, candidates, campaign, plays, extra,
      });
    } else {
      payload.output = 'dry-run 不写 map/stats';
    }
    logger(JSON.stringify({
      dbPath, dryRun, runId, backup: backupInfo,
      before: beforeCounts, after: afterCounts,
      merged: applied.merged, preMerged: applied.preMerged, surfaceMoved: applied.surfaceMoved, mountsMoved: applied.mountsMoved,
      plays, extra, dropped, campaign,
      survey: { unmapped: survey1.rows, separators: survey2, personEntities: beforeCounts.personEntities },
      integrity: payload.integrity, checkpoint: payload.checkpoint,
      output: payload.output,
      invariantsBefore: beforeSurface.map((r) => `${r.id}:${r.ok ? 'ok' : 'FAIL'}`),
      invariantsAfter: afterSurface.map((r) => `${r.id}:${r.ok ? 'ok' : 'FAIL'}`),
    }, null, 2));
    return payload;
  } finally {
    db.close();
  }
}

async function main() {
  const argv = process.argv.slice(2);
  const argOf = (k, d) => (argv.includes(k) ? argv[argv.indexOf(k) + 1] : d);
  const cwd = process.cwd();
  const dbPath = argOf('--db', resolveDbPath());
  const kb = argOf('--kb', path.resolve(cwd, 'sbi/kb/kb.db'));
  const dryRun = argv.includes('--dry-run');
  // 输出显式开启：不带 --map / --stats 就不写文件（dry-run 也不写）
  const mapFile = argv.includes('--map') ? argOf('--map', '') : '';
  const statsFile = argv.includes('--stats') ? argOf('--stats', '') : '';
  if (argv.includes('--map-only')) {
    rebuildMapFromStats(dbPath, { statsFile, mapFile });
    return;
  }
  if (argv.includes('--collapse-only')) {
    const db = openDb(dbPath);
    const scan = scanSpeakers(kb);
    try {
      const seenRoles = new Set();
      if (scan.pairs.length) {
        const mapped = mapSpeakers(scan, playerIndex(db));
        for (const [key, camps] of mapped.byCamp) {
          const cut = key.indexOf('|');
          const entityId = key.slice(0, cut);
          const roleNorm = key.slice(cut + 1);
          for (const camp of camps) seenRoles.add(`${entityId}|${camp}|${roleNorm}`);
        }
      }
      db.exec('BEGIN IMMEDIATE');
      try {
        const out = collapseTruncatedRoles(db, { seenRoles });
        db.exec('COMMIT');
        console.log(JSON.stringify(out));
      } catch (error) {
        try { db.exec('ROLLBACK'); } catch { /* 交给 sqlite */ }
        throw error;
      }
    } finally {
      db.close();
    }
    return;
  }
  await backfillPersonS3(dbPath, { kb, dryRun, mapFile, statsFile });
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
