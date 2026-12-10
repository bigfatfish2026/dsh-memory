#!/usr/bin/env node
/**
 * 人物索引一期（S2）：三路种子灌进 person_identifiers / person_names / person_plays。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §8 S2：
 *   1) members.json   → 群/私聊 openid 硬键 + 群昵称软名（source='members.json'，1.0/0.9/0.7）
 *   2) pc_player.json → 15 个玩家名硬键 sbi:player + 78 条「玩家-角色」饰演边（0.9，camp 未知留空）
 *   3) 正文 speaker   → 「角色|玩家: 台词」解析（scripts/lib/speaker.mjs），camp 已知：
 *                       玩家名软名 c:<camp_id>（0.8）+ 饰演边（0.8），并报与 pc_player 的一致率
 *   4) 记忆实体       → entities 里 etype='person' 的 active 行落 global 软名（1.0），让人有基准写法
 *
 * 口径：
 *   - norm 一律走 normalizeEntity（src/shared/entity-normalize.ts 同一份），不另起归一化。
 *   - person_names 无唯一约束，按 (entity_id, scope, norm) 手工查重，重复执行不加行。
 *   - person_identifiers / person_plays 靠表上的唯一约束 + INSERT OR IGNORE 幂等。
 *   - 缺 person 实体时补一行 entities(etype='person') 并配 entity_surface，分项报新建数；
 *     命中墓碑（merged/archived）沿 entity_merge 找活终点，找不到就待审不挂；etype 只认
 *     person/account，其余 actor 不挂硬键。
 *   - 缺源只 warn：某个来源文件不存在就保留上次该来源的行，不拿空快照整源清。
 *   - 读 kb 在写事务之外，写完就关连接：不在写锁里读另一份库（审计 P1 WAL）。
 *   - 默认只读，写必须显式 apply；干跑与真跑走同一条代码路径，末尾 ROLLBACK。
 *
 * 用法：
 *   node scripts/seed-person-index.mjs [--db ... --members ... --pc-player ... --kb ...]   # 只读预览
 *   node scripts/seed-person-index.mjs --apply                                            # 真写
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { normalizeEntity } from '../lib/shared/entity-normalize.js';
import { parseSpeakers } from './lib/speaker.mjs';

/** members.json 的 5 个解析垃圾键（稿 §8 S2.2 点名，跑一次库确认过）。 */
export const JUNK_PLAYERS = new Set([
  '前置技能',
  '获得速度调整',
  '可以制造建筑。创造物',
  '可以烹制食物。创造物',
  '区区的奇妙冒险 [用户]掷骰',
]);

/** 允许挂人物名字/硬键的 actor 类型；account 是旧库已有行，脚本明确兼容。 */
export const ACTOR_ETYPES = new Set(['person', 'account']);

/** qq 硬键：32 位 hex，统一大写（审计 P1 硬键输入不对称）。 */
export const QQ_KEY_RE = /^[0-9A-F]{32}$/;

/**
 * sbi:player 玩家名 → 记忆实体的显式覆盖。
 *
 * pc_player.json 只给「角色→玩家」，不给 openid；「鱼鱼」在记忆库里是 AI 女仆（id 99），
 * 在跑团正文里是 Jellyfish也是鱼（id 141）。members.json:40 写着「跑团 log 里的
 * speaker『鱼鱼』就是它」，2026-10-26 Julia 本人确认。设计稿 §5 把这个映射列为标准案例，
 * 所以这里显式钉住，不靠名字猜。人工确认过的新映射往这里加，别改推断逻辑。
 */
export const PLAYER_ENTITY_OVERRIDES = {
  鱼鱼: 'Jellyfish也是鱼',
};

const normOf = (raw) => normalizeEntity(raw).norm;
const now = () => new Date().toISOString();
/** qq 键规范化；非法返回空串（调用方记 bad_qq_key，不原样入库）。 */
const qqKeyOf = (raw) => {
  const s = String(raw ?? '').trim().toUpperCase();
  return QQ_KEY_RE.test(s) ? s : '';
};

function newStats(source) {
  return { source, identifiers: { inserted: 0, skipped: 0 }, names: { inserted: 0, skipped: 0 }, plays: { inserted: 0, skipped: 0 }, entities: { created: 0, reused: 0 }, skipReasons: {} };
}
function bump(stats, bucket, key, n = 1) {
  stats[bucket][key] += n;
}
function skipReason(stats, reason, n = 1) {
  stats.skipReasons[reason] = (stats.skipReasons[reason] || 0) + n;
}

function readJson(file) {
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

/** 玩家名是否像人：显式黑名单 + 名字特征（方括号 / 掷骰 / 空白 / 超长）。 */
export function isJunkPlayer(name) {
  const s = String(name || '').trim();
  if (!s) return true;
  if (JUNK_PLAYERS.has(s)) return true;
  if (s.length > 12) return true;
  if (/[[\]]/.test(s)) return true;
  if (/掷骰|骰子/.test(s)) return true;
  if (/\s/.test(s)) return true;
  return false;
}

function tableExists(db, name) {
  return Boolean(db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(name));
}

/**
 * 实体解析器：norm 命中就复用；墓碑沿 entity_merge 找活终点；etype 只认 person/account。
 * 找不到活终点返回 {id:null, action}，由调用方记 skipReason，不把名字挂到墓碑上。
 */
function makePersonResolver(db) {
  const byNorm = db.prepare('SELECT id, norm, display, etype, status FROM entities WHERE norm = ?');
  const entityOf = db.prepare('SELECT id, etype, status FROM entities WHERE id = ?');
  // 老库可能还没建 entity_merge：没有合并链就把墓碑当待审，不硬猜。
  const mergeOf = tableExists(db, 'entity_merge')
    ? db.prepare("SELECT dst_entity FROM entity_merge WHERE src_entity=? AND undone_at='' ORDER BY id DESC LIMIT 1")
    : null;
  const insEntity = db.prepare(
    `INSERT INTO entities(norm, display, etype, first_seen, last_seen, status)
     VALUES(?, ?, 'person', ?, ?, 'active')`,
  );
  const insSurface = db.prepare(
    `INSERT OR IGNORE INTO entity_surface(surface, norm, entity_id, source, count, first_seen, last_seen, flag)
     VALUES(?, ?, ?, 'manual', 0, ?, ?, '')`,
  );
  return function resolve(name, stats) {
    const s = String(name || '').trim();
    const norm = normOf(s);
    if (!norm) return { id: null, action: 'empty_norm' };
    const hit = byNorm.get(norm);
    if (!hit) {
      const ts = now();
      const r = insEntity.run(norm, s, ts, ts);
      const id = Number(r.lastInsertRowid);
      insSurface.run(s, norm, id, ts, ts);
      bump(stats, 'entities', 'created');
      return { id, action: 'created', etype: 'person' };
    }
    let id = Number(hit.id);
    let etype = String(hit.etype);
    if (String(hit.status) !== 'active') {
      // 墓碑：沿受验证合并链找活终点；链断（无记录/环/超过 16 跳）就当待审。
      let cur = id;
      let live = null;
      for (let hops = 0; hops < 16; hops += 1) {
        const row = entityOf.get(cur);
        if (!row) break;
        if (String(row.status) === 'active') { live = Number(row.id); etype = String(row.etype); break; }
        if (String(row.status) !== 'merged' || !mergeOf) break;
        const next = mergeOf.get(cur);
        if (!next || Number(next.dst_entity) === cur) break;
        cur = Number(next.dst_entity);
      }
      if (live === null) return { id: null, action: `status_${String(hit.status)}`, etype };
      id = live;
      bump(stats, 'entities', 'reused');
      return { id, action: 'reused_merged', etype };
    }
    if (!ACTOR_ETYPES.has(etype)) return { id: null, action: `etype_${etype}`, etype };
    bump(stats, 'entities', 'reused');
    return { id, action: 'reused', etype };
  };
}

/** person_names 手工幂等：同一 (entity_id, scope, norm) 只留一行，kind 不同也算同一条。 */
function nameExists(db, entityId, scope, norm) {
  return Boolean(db.prepare(
    'SELECT 1 FROM person_names WHERE entity_id IS ? AND scope = ? AND norm = ? LIMIT 1',
  ).get(entityId, scope, norm));
}

function insertName(db, stats, { entityId, scope, norm, display, kind, evidence, confidence }) {
  if (!norm) { bump(stats, 'names', 'skipped'); skipReason(stats, 'empty_norm'); return false; }
  if (nameExists(db, entityId, scope, norm)) { bump(stats, 'names', 'skipped'); skipReason(stats, 'dup_name'); return false; }
  db.prepare(`INSERT INTO person_names(entity_id, scope, norm, display, kind, evidence, confidence, first_seen, last_seen)
              VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`).run(entityId, scope, norm, display, kind, evidence, confidence, now(), now());
  bump(stats, 'names', 'inserted');
  return true;
}

function insertIdentifier(db, stats, { entityId, namespace, scope, key, source, confidence }) {
  const r = db.prepare(`INSERT OR IGNORE INTO person_identifiers(entity_id, namespace, scope, key, source, confidence)
                        VALUES(?, ?, ?, ?, ?, ?)`).run(entityId, namespace, scope, key, source, confidence);
  if (Number(r.changes)) { bump(stats, 'identifiers', 'inserted'); return true; }
  bump(stats, 'identifiers', 'skipped');
  skipReason(stats, 'dup_identifier');
  return false;
}

function insertPlay(db, stats, { entityId, campId, roleNorm, roleDisp, source, confidence }) {
  if (!roleNorm) { bump(stats, 'plays', 'skipped'); skipReason(stats, 'empty_role_norm'); return false; }
  const r = db.prepare(`INSERT OR IGNORE INTO person_plays(entity_id, camp_id, role_norm, role_disp, source, confidence)
                        VALUES(?, ?, ?, ?, ?, ?)`).run(entityId, campId, roleNorm, roleDisp, source, confidence);
  if (Number(r.changes)) { bump(stats, 'plays', 'inserted'); return true; }
  bump(stats, 'plays', 'skipped');
  skipReason(stats, 'dup_play');
  return false;
}

/* ---------- 三路种子 ---------- */

/** members.json：openid 硬键 + 群昵称软名。 */
function seedMembers(db, members, resolver, stats) {
  const groups = members?.groups || {};
  for (const [key, person] of Object.entries(members?.people || {})) {
    const ent = resolver(key, stats);
    if (!ent.id) { skipReason(stats, `member_no_entity:${ent.action}`); continue; }
    insertName(db, stats, {
      entityId: ent.id, scope: 'global', norm: normOf(key), display: person.name || key,
      kind: 'nickname', evidence: 'members.json', confidence: 0.9,
    });
    for (const alias of person.aliases || []) {
      const openid = qqKeyOf(alias?.openid);
      if (!openid) { skipReason(stats, 'bad_qq_key'); continue; }
      if (alias.scope === 'group') {
        const group = qqKeyOf(alias.groupOpenid);
        if (!group) { skipReason(stats, 'bad_qq_key'); continue; }
        if (!groups[group]) skipReason(stats, 'group_not_in_members');
        insertIdentifier(db, stats, {
          entityId: ent.id, namespace: 'qq:group', scope: group, key: openid,
          source: 'members.json', confidence: 1.0,
        });
        if (alias.nickname) {
          insertName(db, stats, {
            entityId: ent.id, scope: `g:${group}`, norm: normOf(alias.nickname), display: alias.nickname,
            kind: 'nickname', evidence: `members.json#group:${group}`, confidence: 0.7,
          });
        } else {
          skipReason(stats, 'group_alias_without_nickname');
        }
      } else if (alias.scope === 'c2c') {
        insertIdentifier(db, stats, {
          entityId: ent.id, namespace: 'qq:c2c', scope: '', key: openid,
          source: 'members.json', confidence: 1.0,
        });
        if (!alias.nickname) skipReason(stats, 'c2c_alias_without_nickname');
      } else {
        skipReason(stats, `unknown_alias_scope:${String(alias.scope)}`);
      }
    }
  }
}

/** pc_player.json：玩家名硬键 + 玩家-角色饰演边（camp 未知留空串）。 */
function seedPcPlayer(db, mapping, resolver, stats, speakers) {
  const playerEnt = new Map(); // 玩家原名 -> entity_id
  const junk = [];
  for (const player of new Set(Object.values(mapping || {}))) {
    if (isJunkPlayer(player)) { junk.push(player); skipReason(stats, 'junk_player'); continue; }
    const target = PLAYER_ENTITY_OVERRIDES[player] || player;
    const ent = resolver(target, stats);
    if (!ent.id) { skipReason(stats, `player_no_entity:${ent.action}`); continue; }
    playerEnt.set(player, ent.id);
    insertIdentifier(db, stats, {
      entityId: ent.id, namespace: 'sbi:player', scope: '', key: player,
      source: 'pc_player.json', confidence: 0.9,
    });
    if (speakers) speakers.set(normOf(player), { entityId: ent.id, display: player });
  }
  for (const [role, player] of Object.entries(mapping || {})) {
    if (isJunkPlayer(player)) continue;
    const entityId = playerEnt.get(player);
    if (!entityId) { skipReason(stats, 'play_without_player_entity'); continue; }
    insertPlay(db, stats, {
      entityId, campId: '', roleNorm: normOf(role), roleDisp: role,
      source: 'pc_player.json', confidence: 0.9,
    });
  }
  return { junk, players: playerEnt.size };
}

/**
 * 只读扫描 kb：把 speaker 原文对全部取出来，连接当场关掉。
 * 写事务里不再碰 kb（审计 P1：两进程争写时写锁内读另一库会拖长持锁）。
 */
export function scanSpeakerPairs(kbPath) {
  if (!kbPath) return { ok: false, reason: '未指定 kb 路径', pairs: [], chunks: 0, chunksWithSpeaker: 0 };
  if (!fs.existsSync(kbPath)) return { ok: false, reason: `kb 不存在：${kbPath}`, pairs: [], chunks: 0, chunksWithSpeaker: 0 };
  // 保留 raw DatabaseSync：kbPath 是 SBI 知识库（独立 sqlite 事实源），只读扫 chunks，不迁 pg。
  const kb = new DatabaseSync(kbPath, { readOnly: true });
  try {
    if (!tableExists(kb, 'chunks')) return { ok: false, reason: `kb 缺 chunks 表：${kbPath}`, pairs: [], chunks: 0, chunksWithSpeaker: 0 };
    const rows = kb.prepare('SELECT camp_id, text FROM chunks').all();
    const pairs = [];
    let withSpeaker = 0;
    for (const row of rows) {
      const hits = parseSpeakers(row?.text);
      if (hits.length) withSpeaker += 1;
      for (const h of hits) pairs.push({ camp: String(row.camp_id), role: h.role, player: h.player });
    }
    return { ok: true, reason: '', pairs, chunks: rows.length, chunksWithSpeaker: withSpeaker };
  } finally {
    kb.close();
  }
}

/** 正文 speaker：把扫描结果按 (实体, 团, 角色) 归并，写 c:<camp> 软名 + 饰演边。 */
function seedSpeaker(db, scan, speakers, stats, consistency) {
  const plainPairs = new Set(); // (playerNorm|roleNorm)：算 pc_player 一致率用
  consistency.plainPairs = plainPairs;
  const triples = new Map(); // entity|camp|roleNorm -> 三元组
  const unknown = new Set(); // 玩家名不在 pc_player 的 distinct 三元组
  const emptyRole = new Set();
  for (const pair of scan.pairs || []) {
    const { camp, role, player } = pair;
    const playerNorm = normOf(player);
    const roleNorm = normOf(role);
    if (!roleNorm) { emptyRole.add(`${playerNorm}\u0001${camp}\u0001${role}`); continue; }
    const who = speakers.get(playerNorm);
    if (!who) { unknown.add(`${playerNorm}\u0001${camp}\u0001${roleNorm}`); continue; }
    plainPairs.add(`${playerNorm}\u0001${roleNorm}`);
    triples.set(`${who.entityId}\u0001${camp}\u0001${roleNorm}`, {
      entityId: who.entityId, camp, player, playerNorm, role, roleNorm,
    });
  }
  for (const t of triples.values()) {
    insertName(db, stats, {
      entityId: t.entityId, scope: `c:${t.camp}`, norm: t.playerNorm, display: t.player,
      kind: 'speaker', evidence: `speaker:${t.camp}`, confidence: 0.8,
    });
    insertPlay(db, stats, {
      entityId: t.entityId, campId: t.camp, roleNorm: t.roleNorm, roleDisp: t.role,
      source: 'speaker', confidence: 0.8,
    });
  }
  skipReason(stats, 'speaker_player_not_in_pc_player', unknown.size);
  skipReason(stats, 'empty_role_norm', emptyRole.size);
  consistency.chunks = scan.chunks;
  consistency.chunksWithSpeaker = scan.chunksWithSpeaker;
  consistency.playerRoleCamp = triples.size;
  consistency.unknownPlayerTriples = unknown.size;
}

/** 记忆实体：etype='person' 的 active 行各落一条 global 软名，给解析一个基准。 */
function seedEntities(db, stats) {
  const rows = db.prepare("SELECT id, norm, display FROM entities WHERE etype = 'person' AND status = 'active'").all();
  for (const row of rows) {
    insertName(db, stats, {
      entityId: Number(row.id), scope: 'global', norm: String(row.norm), display: String(row.display),
      kind: 'alias', evidence: `entities:${row.id}`, confidence: 1.0,
    });
  }
  return rows.length;
}

/**
 * 种子来源是权威：按「这次真正拿到的来源」清空再重建，保证身份证改指（如「鱼鱼」→ Jellyfish）
 * 能纠正旧行。缺某个来源时保留它上次写的行（不拿空快照整源清），人工/运行时写的行始终不动。
 * @param {{members?:boolean, pcPlayer?:boolean, kb?:boolean}} sources
 */
function clearSeedRows(db, sources) {
  const out = {};
  const playWhere = [];
  const nameWhere = [`evidence LIKE 'entities:%'`]; // 实体那路读自己的库，每轮都能重建
  const identWhere = [];
  if (sources.members) {
    nameWhere.push(`evidence = 'members.json' OR evidence LIKE 'members.json#%'`);
    identWhere.push(`source='members.json'`);
  }
  if (sources.pcPlayer) {
    playWhere.push(`source='pc_player.json'`);
    identWhere.push(`source='pc_player.json'`);
  }
  if (sources.kb) {
    playWhere.push(`source='speaker'`);
    nameWhere.push(`evidence LIKE 'speaker:%'`);
  }
  out.plays = playWhere.length
    ? Number(db.prepare(`DELETE FROM person_plays WHERE ${playWhere.join(' OR ')}`).run().changes)
    : 0;
  out.names = Number(db.prepare(`DELETE FROM person_names WHERE ${nameWhere.join(' OR ')}`).run().changes);
  out.identifiers = identWhere.length
    ? Number(db.prepare(`DELETE FROM person_identifiers WHERE ${identWhere.join(' OR ')}`).run().changes)
    : 0;
  return out;
}

/** 打开一个来源：返回 {ok, doc|scan, reason}。文件存在但解析/结构坏掉要 fail-loud，不当空快照。 */
function loadJsonSource(file, label) {
  if (!file) return { ok: false, reason: `未指定 ${label}`, doc: null };
  if (!fs.existsSync(file)) return { ok: false, reason: `${label} 不存在：${file}`, doc: null };
  return { ok: true, reason: '', doc: readJson(file) };
}

/**
 * 主入口：四路种子写进一个事务。
 * @returns {{dryRun:boolean, applied:boolean, warnings:string[], bySource:object, consistency:object, db:{counts:object}}}
 */
export function seedPersonIndex(dbPath, {
  members = null, pcPlayer = null, kb = null, dryRun = false, apply = false, logger = console.log,
} = {}) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  const guard = openDb(dbPath, { readOnly: true });
  try {
    for (const t of ['entities', 'entity_surface', 'person_identifiers', 'person_names', 'person_plays']) {
      if (!tableExists(guard, t)) throw new Error(`缺表 ${t}：先跑 apply-person-schema.mjs --apply`);
    }
  } finally {
    guard.close();
  }

  const warnings = [];
  const memberSrc = loadJsonSource(members, 'members.json');
  const pcSrc = loadJsonSource(pcPlayer, 'pc_player.json');
  if (!memberSrc.ok) warnings.push(`缺源 ${memberSrc.reason}：保留上次 members.json 的行不删`);
  if (!pcSrc.ok) warnings.push(`缺源 ${pcSrc.reason}：保留上次 pc_player.json 的行不删`);
  // kb 在写事务之前读完并关连接
  const kbScan = scanSpeakerPairs(kb);
  if (!kbScan.ok) warnings.push(`缺源 ${kbScan.reason}：保留上次 speaker 的行不删`);

  const mapping = pcSrc.doc || {};
  const memberDoc = memberSrc.doc || {};
  const sources = { members: memberSrc.ok, pcPlayer: pcSrc.ok, kb: kbScan.ok };

  const sMembers = newStats('members.json');
  const sPc = newStats('pc_player.json');
  const sSpeaker = newStats('speaker');
  const sEntities = newStats('entities');
  const consistency = {};
  const speakers = new Map();
  const writeMode = Boolean(apply) && !dryRun;

  const db = openDb(dbPath);
  db.exec('PRAGMA busy_timeout = 10000');
  try {
    // 干跑也开事务，末尾 ROLLBACK：统计口径跟真跑完全同一条代码路径。
    db.exec('BEGIN IMMEDIATE');
    try {
      const removed = clearSeedRows(db, sources);
      const resolver = makePersonResolver(db);
      if (sources.members) seedMembers(db, memberDoc, resolver, sMembers);
      const pc = sources.pcPlayer
        ? seedPcPlayer(db, mapping, resolver, sPc, speakers)
        : { junk: [], players: 0 };
      if (sources.kb) seedSpeaker(db, kbScan, speakers, sSpeaker, consistency);
      const personRows = seedEntities(db, sEntities);

      // 一致率：pc_player 每行「角色-玩家」在正文 speaker 里出现过没有（按 norm 比）
      const plainPairs = consistency.plainPairs || new Set();
      let pcPairs = 0;
      let pcHit = 0;
      for (const [role, player] of Object.entries(mapping || {})) {
        if (isJunkPlayer(player)) continue;
        pcPairs += 1;
        if (plainPairs.has(`${normOf(player)}\u0001${normOf(role)}`)) pcHit += 1;
      }
      consistency.pcPlayerRows = pcPairs;
      consistency.pcPlayerRowsInText = pcHit;
      consistency.rate = pcPairs ? Number((pcHit / pcPairs).toFixed(3)) : null;
      consistency.pcJunkPlayers = pc.junk;
      delete consistency.plainPairs;

      const counts = {};
      for (const t of ['person_identifiers', 'person_names', 'person_plays', 'entities']) {
        counts[t] = Number(db.prepare(`SELECT count(*) AS n FROM ${t}`).get()?.n ?? 0);
      }
      if (writeMode) db.exec('COMMIT'); else db.exec('ROLLBACK');
      const out = {
        dbPath, dryRun: !writeMode, applied: writeMode, warnings, personRows, removed, sources,
        bySource: { members: sMembers, pcPlayer: sPc, speaker: sSpeaker, entities: sEntities },
        consistency, counts,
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
  const cwd = process.cwd();
  const dbPath = argOf('--db', resolveDbPath());
  const members = argOf('--members', path.resolve(cwd, 'members.json'));
  const pcPlayer = argOf('--pc-player', path.resolve(cwd, 'sbi/pc_player.json'));
  const kb = argOf('--kb', path.resolve(cwd, 'sbi/kb/kb.db'));
  const apply = argv.includes('--apply') && !argv.includes('--dry-run');
  seedPersonIndex(dbPath, { members, pcPlayer, kb, apply });
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
