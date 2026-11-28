#!/usr/bin/env node
/**
 * 清掉误入 person_names 的角色名（S5 收尾，2026-11-28）。
 *
 * 背景：S3 回填时给每个 person 实体写了一条 global alias，把「角色实体」也写了进去
 * （詹妮 7365、瑞秋 4689…）。结果 resolve('吉诺') 先命中角色实体，反查不到演员，
 * 违背稿 §八 S3「角色名不进 person_names，只进 person_plays」。
 *
 * 判据（四条同时成立才删，宁可少删）：
 *   1. person_names.scope='global' 且 kind='alias'（S3 批量补的那一类；speaker/昵称不动）；
 *   2. 该 norm 出现在 person_plays.role_norm（是某个团的角色名）；
 *   3. 该行指向的实体不饰演任何角色（不是演员本人，是角色实体）；
 *   4. 该实体没有任何 person_identifiers 行（没有 openid / 玩家名等硬证据）。
 *
 * 删除只动 person_names 这一行，person_plays 一条不动；删掉的行写进备份 JSON，可人工回插。
 *
 * 用法：
 *   node scripts/clean-role-name-aliases.mjs --db /home/julia/fatfish/memory/memory.db            # 干跑
 *   node scripts/clean-role-name-aliases.mjs --db ... --apply                                    # 备份 + 单事务删除
 */
import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const args = process.argv.slice(2);
const argOf = (name, dflt = '') => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith('--') ? args[i + 1] : dflt;
};
const apply = args.includes('--apply');
const dbPath = argOf('db', path.resolve(import.meta.dirname, '../../../memory/memory.db'));

const SELECT = `
SELECT pn.id, pn.entity_id, pn.scope, pn.norm, pn.display, pn.kind, pn.confidence,
       pn.evidence, pn.first_seen, pn.last_seen,
       e.display AS entity_display
  FROM person_names pn JOIN entities e ON e.id = pn.entity_id
 WHERE pn.scope = 'global' AND pn.kind = 'alias'
   AND EXISTS (SELECT 1 FROM person_plays pp WHERE pp.role_norm = pn.norm)
   AND NOT EXISTS (SELECT 1 FROM person_plays pp2 WHERE pp2.entity_id = pn.entity_id)
   AND NOT EXISTS (SELECT 1 FROM person_identifiers pi WHERE pi.entity_id = pn.entity_id)
 ORDER BY pn.id`;

const db = new DatabaseSync(dbPath);
const rows = db.prepare(SELECT).all();
const playsOf = db.prepare(
  'SELECT role_disp, camp_id, entity_id FROM person_plays WHERE role_norm = ? ORDER BY id',
);
const total = Number(db.prepare('SELECT count(*) AS n FROM person_names').get().n || 0);

console.log(`库：${dbPath}`);
console.log(`person_names 共 ${total} 行；待清角色名 ${rows.length} 行${apply ? '' : '（干跑，不写）'}`);
for (const r of rows) {
  const plays = playsOf.all(r.norm).map((p) => `${p.camp_id}→${p.entity_id}`).join('；');
  console.log(`  id=${r.id} ${r.display}（实体 ${r.entity_id} ${r.entity_display}，置信 ${r.confidence}）饰演边：${plays || '-'}`);
}

if (!apply || !rows.length) {
  db.close();
  process.exitCode = 0;
} else {
  const stamp = new Date().toISOString().replace(/[-:T]/g, '').slice(0, 14);
  const backupDir = path.join(path.dirname(dbPath), 'backup');
  fs.mkdirSync(backupDir, { recursive: true });
  try { db.exec('PRAGMA wal_checkpoint(TRUNCATE)'); } catch { /* 非 WAL 库 */ }
  const backupDb = path.join(backupDir, `memory-before-role-name-cleanup-${stamp}.db`);
  fs.copyFileSync(dbPath, backupDb);
  const deletedFile = path.join(backupDir, `memory-before-role-name-cleanup-${stamp}.deleted.json`);
  fs.writeFileSync(deletedFile, JSON.stringify(rows, null, 2), 'utf8');

  const stmt = db.prepare('DELETE FROM person_names WHERE id = ?');
  db.exec('BEGIN');
  try {
    for (const r of rows) stmt.run(r.id);
    db.exec('COMMIT');
  } catch (error) {
    try { db.exec('ROLLBACK'); } catch { /* 事务没起来 */ }
    throw error;
  }
  const integrity = db.prepare('PRAGMA integrity_check').get();
  const after = Number(db.prepare('SELECT count(*) AS n FROM person_names').get().n || 0);
  db.close();
  console.log(`已删 ${rows.length} 行：person_names ${total} → ${after}`);
  console.log(`备份：${backupDb}`);
  console.log(`删掉的行：${deletedFile}`);
  console.log(`integrity_check：${Object.values(integrity || {})[0]}`);
  process.exitCode = String(Object.values(integrity || {})[0]) === 'ok' ? 0 : 1;
}
