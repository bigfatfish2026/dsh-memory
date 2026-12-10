#!/usr/bin/env node
/**
 * 清掉误入 person_names 的角色名（S5 收尾，2026-11-28）。
 *
 * 背景：S3 回填时给每个 person 实体写了一条 global alias，把「角色实体」也写了进去
 * （詹妮 7365、瑞秋 4689…）。结果 resolve('吉诺') 先命中角色实体，反查不到演员，
 * 违背稿 §八 S3「角色名不进 person_names，只进 person_plays」。
 *
 * 判据（四条同时成立才删，宁可少删）：
 *   1. person_names.scope='global' 且 kind='alias'，evidence 是 S3 批量补的 `entities:<id>`；
 *   2. 该 norm 出现在 person_plays.role_norm（是某个团的角色名）；
 *   3. 该行指向的实体不饰演任何角色（不是演员本人，是角色实体）；
 *   4. 该实体没有任何 person_identifiers 行（没有 openid / 玩家名等硬证据）。
 * 人工源（evidence 不是 entities: 前缀，如 manual/主人确认）一条不动。
 *
 * 事务口径（审计 P0-10）：BEGIN IMMEDIATE 之后带完整谓词重新选一遍，删除也用同一条谓词；
 * 预览只是另一次只读执行，不再把预览时的 id 列表拿去删。删掉的行在同事务里写进备份 JSON。
 *
 * 用法：
 *   node scripts/clean-role-name-aliases.mjs                    # 干跑；默认库按 DSH_MEMORY_BACKEND / auto 选后端
 *   node scripts/clean-role-name-aliases.mjs --db ... --apply   # 备份 + 单事务删除（显式库文件 → 副本语义走 sqlite）
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';

/** 候选谓词：SELECT 与 DELETE 共用，避免两处口径漂移。 */
const CANDIDATE_WHERE = `
   pn.scope = 'global' AND pn.kind = 'alias'
   AND pn.evidence LIKE 'entities:%'
   AND EXISTS (SELECT 1 FROM person_plays pp WHERE pp.role_norm = pn.norm)
   AND NOT EXISTS (SELECT 1 FROM person_plays pp2 WHERE pp2.entity_id = pn.entity_id)
   AND NOT EXISTS (SELECT 1 FROM person_identifiers pi WHERE pi.entity_id = pn.entity_id)`;

export const CANDIDATE_SELECT = `
SELECT pn.id, pn.entity_id, pn.scope, pn.norm, pn.display, pn.kind, pn.confidence,
       pn.evidence, pn.first_seen, pn.last_seen,
       e.display AS entity_display
  FROM person_names pn JOIN entities e ON e.id = pn.entity_id
 WHERE ${CANDIDATE_WHERE}
 ORDER BY pn.id`;

const CANDIDATE_DELETE = `DELETE FROM person_names
 WHERE id IN (SELECT pn.id FROM person_names pn JOIN entities e ON e.id = pn.entity_id WHERE ${CANDIDATE_WHERE})`;

/** 开库走 src/db 封装层：默认库交给 factory（事实源 pg），显式路径按副本语义走 sqlite。 */
function open(dbPath, readOnly = false) {
  return openDb(dbPath || null, { readOnly });
}

function totalNames(db) {
  return Number(db.prepare('SELECT count(*) AS n FROM person_names').get()?.n || 0);
}

/** 只读预览：与 --apply 用的是同一条谓词，但不开事务。 */
export function previewRoleNameAliases(dbPath) {
  const db = open(dbPath, true);
  try {
    return { dbPath, total: totalNames(db), rows: db.prepare(CANDIDATE_SELECT).all() };
  } finally {
    db.close();
  }
}

/**
 * 清理主入口。
 * @param {{apply?: boolean, logger?: Function}} opts apply=false 只预览不写
 * @returns {{deleted:number, rows:Array, total:number, backupDb?:string, deletedFile?:string, integrity?:string, after?:number}}
 */
export function cleanRoleNameAliases(dbPath, { apply = false, logger = console.log } = {}) {
  const preview = previewRoleNameAliases(dbPath);
  if (!apply) {
    logger(`库：${dbPath}`);
    logger(`person_names 共 ${preview.total} 行；待清角色名 ${preview.rows.length} 行（干跑，不写）`);
    for (const r of preview.rows) logger(`  id=${r.id} ${r.display}（实体 ${r.entity_id} ${r.entity_display}，置信 ${r.confidence}）`);
    return { deleted: 0, rows: preview.rows, total: preview.total };
  }

  const db = open(dbPath);
  try {
    db.exec('PRAGMA busy_timeout = 10000');
    // 备份在写事务之前：VACUUM INTO 出一份自洽副本（顺序拷 db/wal/shm 在 WAL 下可能缺页）
    const stamp = new Date().toISOString().replace(/[-:T]/g, '').slice(0, 14);
    const backupDir = path.join(path.dirname(dbPath), 'backup');
    fs.mkdirSync(backupDir, { recursive: true });
    db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    let backupDb = path.join(backupDir, `memory-before-role-name-cleanup-${stamp}.db`);
    for (let n = 1; fs.existsSync(backupDb); n += 1) {
      backupDb = path.join(backupDir, `memory-before-role-name-cleanup-${stamp}-${n}.db`);
    }
    db.exec(`VACUUM INTO '${backupDb.replace(/'/g, "''")}'`);

    let rows = [];
    let deleted = 0;
    let deletedFile = path.join(backupDir, `memory-before-role-name-cleanup-${stamp}.deleted.json`);
    for (let n = 1; fs.existsSync(deletedFile); n += 1) {
      deletedFile = path.join(backupDir, `memory-before-role-name-cleanup-${stamp}-${n}.deleted.json`);
    }
    const total = totalNames(db);
    db.exec('BEGIN IMMEDIATE');
    try {
      // 写锁内带完整谓词重选：预览之后补的硬键/改名都算数
      rows = db.prepare(CANDIDATE_SELECT).all();
      fs.writeFileSync(deletedFile, JSON.stringify(rows, null, 2), 'utf8');
      if (rows.length) deleted = Number(db.prepare(CANDIDATE_DELETE).run().changes) || 0;
      db.exec('COMMIT');
    } catch (error) {
      try { db.exec('ROLLBACK'); } catch { /* 事务没起来 */ }
      throw error;
    }
    const integrity = db.prepare('PRAGMA integrity_check').get();
    const after = totalNames(db);
    logger(`库：${dbPath}`);
    logger(`person_names 共 ${total} 行；待清角色名 ${rows.length} 行`);
    for (const r of rows) logger(`  id=${r.id} ${r.display}（实体 ${r.entity_id} ${r.entity_display}，置信 ${r.confidence}）`);
    logger(`已删 ${deleted} 行：person_names ${total} → ${after}`);
    logger(`备份：${backupDb}`);
    logger(`删掉的行：${deletedFile}`);
    logger(`integrity_check：${Object.values(integrity || {})[0]}`);
    return {
      deleted, rows, total, after, backupDb, deletedFile,
      integrity: String(Object.values(integrity || {})[0] ?? ''),
    };
  } finally {
    db.close();
  }
}

async function main() {
  const args = process.argv.slice(2);
  const argOf = (name, dflt = '') => {
    const i = args.indexOf(`--${name}`);
    return i >= 0 && args[i + 1] && !args[i + 1].startsWith('--') ? args[i + 1] : dflt;
  };
  const apply = args.includes('--apply');
  // 默认库交给 factory（事实源 pg）；显式 --db 是非默认路径，auto 会按副本语义走 sqlite。
  const dbPath = argOf('db', resolveDbPath());
  const out = cleanRoleNameAliases(dbPath, { apply });
  if (apply && out.integrity !== 'ok') process.exitCode = 1;
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
