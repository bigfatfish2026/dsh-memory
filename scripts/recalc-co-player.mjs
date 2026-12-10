#!/usr/bin/env node
/**
 * co-player 全量重算（二期 S8）：person_plays + sbi speaker 对 → person_relations 派生边。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §7.4 / §8 S8 / §9.5。
 * 夜间由 compact 池的 co_player_recalc 调用同一个 recalcCoPlayer；这个脚本只给人工核对/补跑。
 *
 * 跑法：
 *   node scripts/recalc-co-player.mjs                 只算不写（默认，安全）
 *   node scripts/recalc-co-player.mjs --apply         真跑（单事务；先 VACUUM INTO 备份）
 *   node scripts/recalc-co-player.mjs --json          结果以 JSON 打印
 *   可选 --db /path/to/sqlite-copy.db、--sbi /path/sbi/kb/kb.db
 *
 * sbi 库只读打开，一行不改。默认路径按记忆库同级推（DSH_SBI_DB 优先）。
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { recalcCoPlayer } from '../lib/person-co-player.js';

const USAGE = `用法：node scripts/recalc-co-player.mjs [选项]

  --apply            真写（单事务；默认只算不写）
  --json             结果以 JSON 打印
  --db PATH          记忆库路径（默认 resolveDbPath()）
  --sbi PATH         跑团库路径（默认按记忆库同级推 sbi/kb/kb.db）
  --help, -h         打印这段
`;

function parseArgs(argv) {
  const out = { apply: false, json: false, db: null, sbi: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--apply') out.apply = true;
    else if (a === '--json') out.json = true;
    else if (a === '--help' || a === '-h') out.help = true;
    else if (a === '--db') out.db = argv[++i];
    else if (a === '--sbi') out.sbi = argv[++i];
    else if (a.startsWith('--db=')) out.db = a.slice(5);
    else if (a.startsWith('--sbi=')) out.sbi = a.slice(6);
    else throw new Error(`不认识的参数：${a}`);
  }
  return out;
}

/** WAL 活库的一致快照 + md5；返回 { path, bytes, md5 }。 */
function backupDb(db, dbPath) {
  const stamp = new Date().toISOString().replace(/[-:]/g, '').replace(/\..*/, '').replace('T', '-');
  const dir = path.join(path.dirname(dbPath), 'backup');
  fs.mkdirSync(dir, { recursive: true });
  let target = path.join(dir, `memory-before-co-player-${stamp}.db`);
  for (let n = 1; fs.existsSync(target); n += 1) target = path.join(dir, `memory-before-co-player-${stamp}-${n}.db`);
  db.exec('PRAGMA wal_checkpoint(PASSIVE)');
  db.exec(`VACUUM INTO '${target.replace(/'/g, "''")}'`);
  const buf = fs.readFileSync(target);
  const md5 = crypto.createHash('md5').update(buf).digest('hex');
  fs.writeFileSync(`${target}.md5`, `${md5}  ${path.basename(target)}\n`);
  return { path: target, bytes: buf.length, md5, source: dbPath };
}

function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) { console.log(USAGE); return; }
  const dbPath = path.resolve(args.db || resolveDbPath());
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  const db = openDb(dbPath);
  db.exec('PRAGMA busy_timeout = 10000;');
  let backup = null;
  try {
    if (args.apply) backup = backupDb(db, dbPath);
    const result = recalcCoPlayer(db, {
      sbiDbPath: args.sbi || '',
      storePath: path.dirname(dbPath),
      dryRun: !args.apply,
      log: (line) => console.log(line),
    });
    if (args.json) {
      console.log(JSON.stringify({ dbPath, backup, sbiDbPath: args.sbi || '', ...result }, null, 2));
    } else {
      console.log(`\n=== co-player 重算 dryRun=${!args.apply} ===`);
      if (backup) console.log(`备份：${backup.path}  ${backup.bytes} bytes  md5=${backup.md5}`);
      console.log(
        `对=${result.pairs.length} 边=${result.pairs.reduce((n, p) => n + p.camps.length, 0)} `
        + `团=${result.camps} 玩家=${result.players} sbi补团=${result.sbiCamps} sbi补玩家=${result.sbiPlayers} `
        + `删=${result.deleted} 插=${result.inserted} 活行=${result.rows}`,
      );
    }
  } finally {
    db.close();
  }
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) main();
