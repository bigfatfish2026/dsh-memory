/**
 * 同团玩家（co-player）派生边（S8）：夜间全量重算，只读结构化数据，不碰记忆正文。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §7.4 / §8 S8 / §9.5：
 *
 *   - 数据源 = 记忆库 person_plays + sbi 库同团 speaker 对（`角色|玩家:`）。
 *     团成员来自 sbi 库，记忆库只提供已落库的「玩家→角色→团」；
 *     sbi 只读打开，一行不改（§十.6）。
 *   - 只连 person 实体：角色名不算人，解析走 person-resolve（只认硬键/名字命中，
 *     角色名反查的 hit_role 不算），端点还要 etype='person'、active、非纯角色。
 *   - 同一对按 id 归一（a<b）；两端同一人跳过；空 camp_id 不算同团。
 *   - 全量重算：同一事务里先删 kind='co-player' AND source='derived' 的旧行再插，
 *     跑两次行数一致。derived 行不留历史（§7.4：重算任务的数据不是断言）。
 *   - 失败只向上抛给池的 release 记 attempts，池本身照常跑下一件活；不拖整轮。
 */
import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { personResolverOf } from './person-resolve.js';
import { isRoleOnlyEntity, recordRelation, roleNormSet } from './person-relation.js';
import { withNestedTransaction } from './shared/tx.js';

/** speaker 行：`角色|玩家:`（与 CLI 侧 scripts/lib/speaker.mjs 同一口径，那边给脚本用）。 */
const SPEAKER_RE = /(?:^|[。！？…!?]\s*)([^|｜:：\n]{1,64}?)\s*[|｜]\s*([^|｜:：\n]{1,64}?)\s*[:：]\s*/gu;

/** 同一对一起跑过几个团 → 置信（§8 S8：1 团 0.4 / 2 团 0.6 / 3 团以上 0.8）。 */
export function coPlayerConfidence(campCount: number): number {
  if (campCount >= 3) return 0.8;
  if (campCount === 2) return 0.6;
  return 0.4;
}

/** 一对同团玩家：a<b，camps 是共同出现过的团（已排序）。 */
export interface CoPlayerPair {
  a: number;
  b: number;
  camps: string[];
}

/** 派生结果与对账口径。 */
export interface CoPlayerDerived {
  pairs: CoPlayerPair[];
  /** 参与派生的团数（玩家数 ≥ 1 的团）。 */
  camps: number;
  /** 参与派生的玩家实体数（去重）。 */
  players: number;
  /** 从 sbi speaker 补充进来的团数 / 玩家数（不含 person_plays 已有的）。 */
  sbiCamps: number;
  sbiPlayers: number;
  /** person_plays 本身贡献的对数（对账用）。 */
  playsPairs: number;
}

/** 重算入参。 */
export interface CoPlayerRecalcOptions {
  /** sbi 库路径；空 = 按 storePath 同级推 sbi/kb/kb.db（DSH_SBI_DB 优先）。 */
  sbiDbPath?: string;
  /** 记忆库目录（storePath），只用于推 sbi 默认路径。 */
  storePath?: string;
  now?: number;
  dryRun?: boolean;
  log?: ((line: string) => void) | null;
}

/** 一轮重算的账。 */
export interface CoPlayerRecalcResult extends CoPlayerDerived {
  dryRun: boolean;
  /** 本轮删除的旧 derived 行数。 */
  deleted: number;
  /** 本轮插入的边数（含写入被 skip 的按 0 算）。 */
  inserted: number;
  /** 重算后库里的 co-player derived 活行数（dryRun 时 = 计划插入数）。 */
  rows: number;
}

/**
 * sbi 库默认路径：显式配置 > DSH_SBI_DB > storePath 同级 sbi/kb/kb.db。
 * 本机 storePath=/home/julia/fatfish/memory → /home/julia/fatfish/sbi/kb/kb.db。
 */
export function defaultSbiDbPath(storePath?: string): string {
  const explicit = String(process.env.DSH_SBI_DB ?? '').trim();
  if (explicit) return explicit;
  const base = String(storePath ?? '').trim() || path.resolve(process.cwd(), 'memory');
  return path.resolve(base, '../sbi/kb/kb.db');
}

/** 一行正文里的 speaker 对（角色|玩家）。 */
export function parseSpeakerPairs(text: string): Array<{ role: string; player: string }> {
  const out: Array<{ role: string; player: string }> = [];
  for (const line of String(text ?? '').split('\n')) {
    const re = new RegExp(SPEAKER_RE.source, 'gu');
    let m: RegExpExecArray | null;
    while ((m = re.exec(line))) {
      const role = m[1].trim();
      const player = m[2].trim();
      if (role && player) out.push({ role, player });
    }
  }
  return out;
}

/** 团 → 玩家实体集合（person_plays）。 */
function playsByCamp(db: DatabaseSync): Map<string, Set<number>> {
  const rows = db.prepare(
    `SELECT DISTINCT pp.entity_id AS entity_id, pp.camp_id AS camp_id
     FROM person_plays pp JOIN entities e ON e.id = pp.entity_id
     WHERE pp.camp_id <> '' AND e.status = 'active' AND e.etype IN ('person','account')`,
  ).all() as Array<{ entity_id?: unknown; camp_id?: unknown }>;
  const byCamp = new Map<string, Set<number>>();
  for (const r of rows) {
    const camp = String(r.camp_id ?? '');
    const id = Number(r.entity_id);
    if (!camp || !id) continue;
    if (!byCamp.has(camp)) byCamp.set(camp, new Set());
    byCamp.get(camp)!.add(id);
  }
  return byCamp;
}

/**
 * 实体能不能当 co-player 端点。
 *
 * person = 真人；account = 平台账号（红白 / Memata / 咩咩塔 这几个跑团玩家在 entities 里是
 * account，§4.1 的 person 定义不含账号，但 §8 的对账公式按 person_plays 全量算，算玩家不能漏）。
 * 角色名/纯角色实体由 isRoleOnlyEntity 挡掉——那才是「角色名不算」这条要拦的东西。
 */
function eligiblePerson(db: DatabaseSync, entityId: number, roles: Set<string>): boolean {
  const row = db.prepare('SELECT etype, status FROM entities WHERE id=?').get(entityId) as
    | { etype?: unknown; status?: unknown }
    | undefined;
  const etype = String(row?.etype ?? '');
  if (!row || (etype !== 'person' && etype !== 'account') || String(row.status ?? '') !== 'active') return false;
  return !isRoleOnlyEntity(db, entityId, roles);
}

/**
 * 从 sbi 的 speaker 对补团成员：只认 person-resolve 的硬键/名字命中。
 * 角色名反查（hit_role）不算——那是在说「谁演了这个角色」，不是「这个人在这场里」。
 */
function augmentFromSbi(
  db: DatabaseSync,
  byCamp: Map<string, Set<number>>,
  { sbiDbPath, log }: { sbiDbPath: string; log: (line: string) => void },
): { sbiCamps: number; sbiPlayers: number } {
  const empty = { sbiCamps: 0, sbiPlayers: 0 };
  if (!sbiDbPath || !fs.existsSync(sbiDbPath)) {
    log(`[co-player] sbi 库不在（${sbiDbPath || '(未配置)'}），只按 person_plays 重算`);
    return empty;
  }
  let sbi: DatabaseSync | null = null;
  try {
    sbi = new DatabaseSync(sbiDbPath, { readOnly: true });
    const camps = (sbi.prepare('SELECT DISTINCT camp_id FROM chunks').all() as Array<{ camp_id?: unknown }>)
      .map((r) => String(r.camp_id ?? '')).filter(Boolean);
    const resolver = personResolverOf(db);
    const index = resolver.indexSnapshot();
    if (!index) {
      log('[co-player] 人物索引不可用，sbi speaker 不参与本轮');
      return empty;
    }
    const roles = roleNormSet(db);
    const added = new Set<number>();
    const touched = new Set<string>();
    for (const camp of camps) {
      const rows = sbi.prepare(
        "SELECT text FROM chunks WHERE kind='post' AND camp_id=? AND (text LIKE '%|%' OR text LIKE '%｜%')",
      ).all(camp) as Array<{ text?: unknown }>;
      if (!rows.length) continue;
      const names = new Set<string>();
      for (const r of rows) for (const p of parseSpeakerPairs(String(r.text ?? ''))) names.add(p.player);
      if (!names.size) continue;
      const players = byCamp.get(camp) ?? new Set<number>();
      let before = players.size;
      for (const name of names) {
        const hit = resolver.resolveWithIndex(index, name, `c:${camp}`, { campId: camp, playerName: name });
        if (!hit.entityId) continue;
        if (hit.path !== 'hit_identifier' && hit.path !== 'hit_name') continue;
        const id = Number(hit.entityId);
        if (!eligiblePerson(db, id, roles)) continue;
        if (!players.has(id)) {
          players.add(id);
          added.add(id);
        }
      }
      if (players.size > before) touched.add(camp);
      if (players.size) byCamp.set(camp, players);
    }
    if (added.size) log(`[co-player] sbi speaker 补充玩家 ${added.size} 个（${touched.size} 个团）`);
    return { sbiCamps: touched.size, sbiPlayers: added.size };
  } catch (error) {
    // sbi 读失败不让整件事失败：person_plays 已经能算，下一轮再补。
    log(`[co-player] sbi 读失败，按 person_plays 重算：${String((error as Error | null)?.message || error)}`);
    return empty;
  } finally {
    try { sbi?.close(); } catch { /* 只读句柄关失败不影响结果 */ }
  }
}

/** 团成员集合 → 两两去重（a<b）的 pairCamps。 */
function pairsOf(byCamp: Map<string, Set<number>>): Map<string, Set<string>> {
  const pairCamps = new Map<string, Set<string>>();
  for (const [camp, ids] of byCamp) {
    const list = [...ids].sort((a, b) => a - b);
    for (let i = 0; i < list.length; i += 1) {
      for (let j = i + 1; j < list.length; j += 1) {
        const key = `${list[i]}|${list[j]}`;
        if (!pairCamps.has(key)) pairCamps.set(key, new Set());
        pairCamps.get(key)!.add(camp);
      }
    }
  }
  return pairCamps;
}

/** 只算不写：给夜间池与 --dry-run 共用。 */
export function deriveCoPlayer(
  db: DatabaseSync,
  { sbiDbPath = '', storePath = '', log = null }: CoPlayerRecalcOptions = {},
): CoPlayerDerived {
  const emit: (line: string) => void = typeof log === 'function' ? log : () => {};
  const byCamp = playsByCamp(db);
  // person_plays 的 entity_id 理论上都是人，但存量里可能有纯角色实体（角色名被抽成 person 的漏网行）。
  // 先按同一套角色判定剔掉，别让角色名当 co-player 端点。
  const roles = roleNormSet(db);
  for (const ids of byCamp.values()) {
    for (const id of [...ids]) if (!eligiblePerson(db, id, roles)) ids.delete(id);
  }
  const playsPairs = pairsOf(byCamp).size;
  const sbi = augmentFromSbi(db, byCamp, { sbiDbPath: sbiDbPath || defaultSbiDbPath(storePath), log: emit });
  const pairCamps = pairsOf(byCamp);
  const pairs: CoPlayerPair[] = [...pairCamps.entries()]
    .map(([key, camps]) => {
      const [a, b] = key.split('|').map(Number);
      return { a, b, camps: [...camps].sort() };
    })
    .sort((x, y) => x.a - y.a || x.b - y.b);
  const players = new Set<number>();
  let camps = 0;
  for (const ids of byCamp.values()) {
    if (!ids.size) continue;
    camps += 1;
    for (const id of ids) players.add(id);
  }
  return { pairs, camps, players: players.size, ...sbi, playsPairs };
}

/**
 * 全量重算 co-player 派生边。
 *
 * 先在同一事务里删掉 kind='co-player' AND source='derived' 的全部旧行（含 superseded 历史），
 * 再按本轮派生结果逐 (对, 团) 插一条。单事务、幂等：同一份数据跑两次行数一致。
 * dryRun 只算账、一个字节都不写。
 */
export function recalcCoPlayer(db: DatabaseSync, opts: CoPlayerRecalcOptions = {}): CoPlayerRecalcResult {
  const { now = Date.now(), dryRun = false, log = null } = opts;
  const emit: (line: string) => void = typeof log === 'function' ? log : () => {};
  if (!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='person_relations'").get()) {
    throw new Error('recalcCoPlayer：person_relations 表不在，先跑 scripts/apply-person-schema.mjs --apply');
  }
  const derived = deriveCoPlayer(db, opts);
  const planned = derived.pairs.reduce((n, p) => n + p.camps.length, 0);
  const oldRows = Number((db.prepare(
    "SELECT count(*) AS n FROM person_relations WHERE kind='co-player' AND source='derived'",
  ).get() as { n?: unknown } | undefined)?.n || 0);

  if (dryRun) {
    emit(
      `[co-player] dryRun 对=${derived.pairs.length} 边=${planned} 团=${derived.camps} 玩家=${derived.players} `
      + `sbi团=${derived.sbiCamps} sbi玩家=${derived.sbiPlayers} 将删=${oldRows} 将插=${planned}（不写库）`,
    );
    return {
      ...derived, dryRun: true, deleted: 0, inserted: 0, rows: oldRows,
    };
  }

  let deleted = 0;
  let inserted = 0;
  withNestedTransaction(db, 'recalc_co_player', () => {
    deleted = Number(db.prepare(
      "DELETE FROM person_relations WHERE kind='co-player' AND source='derived'",
    ).run().changes) || 0;
    for (const pair of derived.pairs) {
      const confidence = coPlayerConfidence(pair.camps.length);
      for (const camp of pair.camps) {
        const out = recordRelation(db, {
          srcEntityId: pair.a,
          dstEntityId: pair.b,
          kind: 'co-player',
          scope: `c:${camp}`,
          source: 'derived',
          confidence,
          evidence: pair.camps,
          validFrom: '',
          now,
        });
        if (out.skipped) {
          emit(`[co-player] skip ${pair.a}~${pair.b} @ c:${camp}：${out.skipped}`);
          continue;
        }
        inserted += out.inserted;
      }
    }
  });
  const rows = Number((db.prepare(
    "SELECT count(*) AS n FROM person_relations WHERE kind='co-player' AND source='derived' AND valid_to='' AND status='active'",
  ).get() as { n?: unknown } | undefined)?.n || 0);
  emit(
    `[co-player] 重算 对=${derived.pairs.length} 边=${planned} 团=${derived.camps} 玩家=${derived.players} `
    + `sbi团=${derived.sbiCamps} sbi玩家=${derived.sbiPlayers} 删=${deleted} 插=${inserted} 活行=${rows}`,
  );
  return { ...derived, dryRun: false, deleted, inserted, rows };
}
