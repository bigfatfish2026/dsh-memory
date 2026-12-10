#!/usr/bin/env node
/**
 * 态度重算（二期 S8）：person_affect 整表刷 + attitude 边投影。
 *
 * 依据 docs/dsh-memory-person-index-2026.md §7.2（attitude 档）/ §8 S8 / §9.5（周级整表刷）。
 *
 * 跑法：
 *   node scripts/recalc-affect.mjs --dry-run                 只算不写（模型照调；默认连事实源，已是 pg）
 *   node scripts/recalc-affect.mjs                           真跑（先备份到 memory/backup/）
 *   node scripts/recalc-affect.mjs --entity 102              只算一个人
 *   node scripts/recalc-affect.mjs --limit 20                最多算 20 个人（按 mem_count 降序）
 *   node scripts/recalc-affect.mjs --json                    结果以 JSON 打印
 *   可选 --db <sqlite 副本路径>、--model group/ds、--base-url http://127.0.0.1:3425/v1、--batch 50
 *
 * 模型：走 scripts/rehearse-pipeline.mjs 的 createRehearseLlm（与回放脚本同一条路），
 * 环境变量 DSH_REHEARSE_BASE_URL / DSH_REHEARSE_MODEL / DSH_REHEARSE_API_KEY，命令行优先。
 * 开库：走 scripts/lib/db.mjs 的 openDb（src/db/factory.ts 选路）。默认跟着事实源走 pg；
 *       --db 给的是非默认路径 = sqlite 副本语义（副本文件不存在就直接报错）。
 * 备份：sqlite 用 VACUUM INTO 拿一致快照；pg 事实源用 exportPgSnapshot 导一份 sqlite 快照
 *       （<stamp>-affect.pg.db，与 3b 的每日备份同口径）；备份 md5 打在输出里。
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath, locationOf } from './lib/db.mjs';
import { exportPgSnapshot } from './lib/snapshot.mjs';
import { createRehearseLlm } from './rehearse-pipeline.mjs';
import { recalcAffect } from '../lib/person-affect.js';

const USAGE = `用法：node scripts/recalc-affect.mjs [选项]

  --dry-run          只算不写（模型照调）
  --limit N          人数上限（按 mem_count 降序）
  --entity ID        只算一个实体
  --json             结果以 JSON 打印
  --db PATH          库路径（默认 resolveDbPath()）
  --batch N          每批条数（默认 50，上限 50）
  --model NAME       模型（默认 DSH_REHEARSE_MODEL 或 group/ds）
  --base-url URL     网关（默认 DSH_REHEARSE_BASE_URL 或 http://127.0.0.1:3425/v1）
  --dump PATH        把逐条判定（含 none）写成 JSON，人工核对用
  --help, -h         打印这段
`;

function parseArgs(argv) {
  const out = { dryRun: false, json: false, limit: null, entityId: null, db: null, batch: null, model: null, baseUrl: null, dump: null };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--dry-run') out.dryRun = true;
    else if (a === '--json') out.json = true;
    else if (a === '--help' || a === '-h') out.help = true;
    else if (a === '--limit') out.limit = Number(argv[++i]);
    else if (a === '--entity') out.entityId = Number(argv[++i]);
    else if (a === '--db') out.db = argv[++i];
    else if (a === '--batch') out.batch = Number(argv[++i]);
    else if (a === '--model') out.model = argv[++i];
    else if (a === '--base-url') out.baseUrl = argv[++i];
    else if (a === '--dump') out.dump = argv[++i];
    else if (a.startsWith('--limit=')) out.limit = Number(a.slice(8));
    else if (a.startsWith('--entity=')) out.entityId = Number(a.slice(9));
    else if (a.startsWith('--db=')) out.db = a.slice(5);
    else if (a.startsWith('--batch=')) out.batch = Number(a.slice(8));
    else if (a.startsWith('--model=')) out.model = a.slice(8);
    else if (a.startsWith('--base-url=')) out.baseUrl = a.slice(11);
    else if (a.startsWith('--dump=')) out.dump = a.slice(7);
    else throw new Error(`不认识的参数：${a}`);
  }
  return out;
}

/** WAL 活库的一致快照 + md5；返回 { path, bytes, md5 }。 */
function backupDb(db, dbPath) {
  const stamp = new Date().toISOString().replace(/[-:]/g, '').replace(/\..*/, '').replace('T', '-');
  if (db.kind === 'pg') return backupPgDb(stamp);
  // 备份放在「被改的那个库」旁边的 backup/：sqlite 分支是副本库同目录，pg 分支落 ~/fatfish/memory/backup/
  // → ~/fatfish/memory/backup/，不是 cwd/memory（cwd 是插件目录时会落错地方）。
  const dir = path.join(path.dirname(dbPath), 'backup');
  fs.mkdirSync(dir, { recursive: true });
  let target = path.join(dir, `memory-before-affect-${stamp}.db`);
  for (let n = 1; fs.existsSync(target); n += 1) target = path.join(dir, `memory-before-affect-${stamp}-${n}.db`);
  db.exec('PRAGMA wal_checkpoint(PASSIVE)');
  db.exec(`VACUUM INTO '${target.replace(/'/g, "''")}'`);
  const buf = fs.readFileSync(target);
  const md5 = crypto.createHash('md5').update(buf).digest('hex');
  fs.writeFileSync(`${target}.md5`, `${md5}  ${path.basename(target)}\n`);
  return { path: target, bytes: buf.length, md5, source: dbPath };
}

/**
 * pg 事实源没有库文件可 VACUUM：导一份 sqlite 快照（scripts/lib/snapshot.mjs，与批 3b 的
 * 每日备份同口径，含 vec0 向量，能直接 sqlite 打开恢复）。
 */
function backupPgDb(stamp) {
  const dir = path.join(os.homedir(), 'fatfish', 'memory', 'backup');
  fs.mkdirSync(dir, { recursive: true });
  let target = path.join(dir, `memory-before-affect-${stamp}-pg.db`);
  for (let n = 1; fs.existsSync(target); n += 1) target = path.join(dir, `memory-before-affect-${stamp}-pg-${n}.db`);
  const info = exportPgSnapshot(target, { vectors: true, log: (line) => console.log(line) });
  const buf = fs.readFileSync(info.path);
  const md5 = crypto.createHash('md5').update(buf).digest('hex');
  fs.writeFileSync(`${info.path}.md5`, `${md5}  ${path.basename(info.path)}\n`);
  return { path: info.path, bytes: buf.length, md5, source: `pg:${info.tables} 表 ${info.rows} 行` };
}

const pct = (v) => `${v >= 0 ? '+' : ''}${v.toFixed(3)}`;
const row = (s) => `${s.display}(#${s.entityId}) 训${s.counts.criticize} 夸${s.counts.praise} 玩笑${s.counts.tease} 帮忙${s.counts.help} valence=${pct(s.valence)} intensity=${s.intensity.toFixed(3)} ${s.confidence}`;

function printReport(r, backup) {
  console.log(`\n=== 态度重算 ${r.algoVersion} dryRun=${r.dryRun} ===`);
  if (backup) console.log(`备份：${backup.path}  ${backup.bytes} bytes  md5=${backup.md5}`);
  console.log(`鱼鱼实体：#${r.fishEntityId}（${r.fishDisplay}）`);
  console.log(`算出人数=${r.persons}  person_affect 行数=${r.rows}  删除陈旧行=${r.removedRows}`);
  console.log(`attitude 边：本轮插入 ${r.edgesInserted} / 撤销 ${r.edgesSuperseded}`);
  console.log(`valence 分布：正 ${r.valence.positive} / 中 ${r.valence.neutral} / 负 ${r.valence.negative}`);
  console.log(`低置信=${r.lowConfidence}  needs_review=${r.review.length}  模型失败批=${r.failedBatches}  none=${r.noneCount}`);
  console.log(`事件去重=${r.dedupedEvents ?? 0}  代词无主体剔除=${r.pronounSkipped ?? 0}`);
  if (r.pool) {
    const p = r.pool;
    console.log(
      `候选池：actor 扫描 ${p.actorsScanned}，有候选 ${p.personsWithCandidates} 人；` +
      `过筛 ${p.matchedPairs} 条（每人上限截断后 ${p.candidatePairs} 条，去重记忆 ${p.distinctMemories} 条）；` +
      `本地挡掉（原文没提到本人）${p.actorNotInText} 条；送模型 ${p.sentPairs} 条 / ${p.batches} 批；` +
      `双判不一致 ${p.conflictPairs} 条，一致率 ${(p.agreementRate * 100).toFixed(2)}%`,
    );
  }
  const section = (title, list) => {
    console.log(`\n${title} top${list.length}:`);
    if (!list.length) console.log('  （无）');
    for (const s of list) console.log(`  ${row(s)}`);
  };
  section('被训最多', r.criticized);
  section('被夸最多', r.praised);
  section('被帮忙最多', r.helped);
  if (r.review.length) {
    console.log('\n两次判定不一致（不计分）：');
    for (const x of r.review.slice(0, 10)) console.log(`  ${x.display}(#${x.entityId}) ${x.memoryId} ${x.labels.join(' vs ')}`);
  }
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) { console.log(USAGE); return; }
  // 默认路径跟着事实源走 pg（factory 的 auto）；--db 给非默认路径 = sqlite 副本语义。
  const explicitDb = args.db ? path.resolve(args.db) : null;
  const db = openDb(explicitDb);
  const dbPath = db.kind === 'sqlite' ? resolveDbPath(explicitDb) : locationOf(db, '');
  console.log(`库：${db.kind} ${dbPath}`);

  const model = args.model || process.env.DSH_REHEARSE_MODEL || 'group/ds';
  const baseUrl = args.baseUrl || process.env.DSH_REHEARSE_BASE_URL || 'http://127.0.0.1:3425/v1';
  const llm = createRehearseLlm({ baseUrl, model, apiKey: process.env.DSH_REHEARSE_API_KEY || '' });

  db.exec('PRAGMA busy_timeout = 10000;');
  let backup = null;
  try {
    if (!args.dryRun) backup = backupDb(db, dbPath);
    const result = await recalcAffect({
      db,
      limit: Number.isFinite(args.limit) && args.limit > 0 ? args.limit : undefined,
      entityId: Number.isFinite(args.entityId) && args.entityId > 0 ? args.entityId : undefined,
      dryRun: args.dryRun,
      llm,
      model,
      batchSize: args.batch || undefined,
      dumpJudgments: Boolean(args.dump),
      log: (line) => console.log(line),
    });
    if (args.dump) {
      fs.writeFileSync(path.resolve(args.dump), `${JSON.stringify(result.judgments, null, 2)}\n`);
      console.log(`逐条判定已写 ${path.resolve(args.dump)}（${result.judgments.length} 条）`);
    }
    if (args.json) {
      console.log(JSON.stringify({ dbPath, backup, model, usage: llm.usage, ...result }, null, 2));
    } else {
      printReport(result, backup);
      console.log(`\n模型调用 ${llm.usage.calls} 次 / 输入 ${llm.usage.promptTokens} tok / 输出 ${llm.usage.completionTokens} tok / 错误 ${llm.usage.errors}`);
    }
    if (!result.persons && !args.dryRun) console.error('警告：一个人都没算出，检查候选记忆与模型输出');
  } finally {
    db.close();
  }
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
