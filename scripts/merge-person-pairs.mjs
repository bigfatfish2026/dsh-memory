#!/usr/bin/env node
/**
 * 人物实体手工合并（S6 顺手两组）：Cerallin/Ceralin、凯伦/凯伦老师。
 *
 * 走 entity-tidy 的合并事务（applyEntityTidy），不另写一套搬表逻辑：
 * surface / memory_entity / person_identifiers / person_names / person_plays / person_relations 一起搬，
 * entity_merge 留撤销凭据，撞唯一键按「保留 dst、并掉 src」处理。
 *
 * 证据（合并前逐条打印，先看证据再合）：
 *   Cerallin(52) vs Ceralin(6732)：m_mwu7vriq_rhiv 里 Anri 连问「官能小说家小鸟游鱼见」「Ceralin」，
 *     两个写法只差一个 l，mem_count 17 vs 1，dst 取 52。
 *   凯伦(5291) vs 凯伦老师(7018)：m_mwvms05n_844m「凯伦老师因公务离校」，m_mwv6wvxn_tqf1
 *     「凯伦是跨团的家族／同位体设定」；mem_count 6 vs 1，dst 取 5291。
 *
 * 用法：
 *   node scripts/merge-person-pairs.mjs [--db ...]          # 只读：打印证据 + 计划
 *   node scripts/merge-person-pairs.mjs --apply             # 真合（每对一次合并事务）
 *   node scripts/merge-person-pairs.mjs --undo <mergeId>    # 按 entity_merge.id 撤回
 */
import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { openDb, resolveDbPath } from './lib/db.mjs';
import { applyEntityTidy, undoEntityMerge } from '../lib/entity-tidy.js';

export const MANUAL_PAIRS = [
  {
    src: 6732, dst: 52, key: 'cerallin/ceralin',
    evidence: ['m_mwu7vriq_rhiv', 'Anri 连问「官能小说家小鸟游鱼见」与「官能小说家 Ceralin」；Cerallin(52, mem 17) 与 Ceralin(6732, mem 1) 只差一个 l，判同人错拼'],
  },
  {
    src: 7018, dst: 5291, key: 'kailun/kailun-teacher',
    evidence: ['m_mwvms05n_844m', 'm_mwv6wvxn_tqf1', '「凯伦老师因公务离校」与「凯伦是跨团的家族／同位体设定」；凯伦(5291, mem 6) 与凯伦老师(7018, mem 1) 判同人分叉'],
  },
];

function loadEntity(db, id) {
  const row = db.prepare('SELECT id, norm, display, etype, status, mem_count FROM entities WHERE id=?').get(Number(id));
  if (!row) throw new Error(`实体不存在：${id}`);
  return { id: Number(row.id), norm: String(row.norm), display: String(row.display), etype: String(row.etype), status: String(row.status), memCount: Number(row.mem_count) || 0 };
}

function countsOf(db, id) {
  const n = (sql) => Number(db.prepare(sql).get(Number(id))?.n || 0);
  return {
    surfaces: n('SELECT count(*) AS n FROM entity_surface WHERE entity_id=?'),
    mounts: n('SELECT count(*) AS n FROM memory_entity WHERE entity_id=?'),
    names: n('SELECT count(*) AS n FROM person_names WHERE entity_id=?'),
    plays: n('SELECT count(*) AS n FROM person_plays WHERE entity_id=?'),
    relations: (() => {
      try {
        return n('SELECT count(*) AS n FROM person_relations WHERE src_entity_id=? OR dst_entity_id=?');
      } catch {
        return 0;
      }
    })(),
  };
}

function buildGroup(db, pair) {
  const dst = loadEntity(db, pair.dst);
  const src = loadEntity(db, pair.src);
  const sc = countsOf(db, pair.src);
  const planned = [{ src: src.id, dst: dst.id, srcName: src.display, dstName: dst.display }];
  return {
    key: `manual:${pair.key}`,
    basis: ['manual'],
    note: pair.evidence.join(' | '),
    entities: [
      { id: dst.id, norm: dst.norm, display: dst.display, etype: dst.etype, memCount: dst.memCount },
      { id: src.id, norm: src.norm, display: src.display, etype: src.etype, memCount: src.memCount },
    ],
    dst: { id: dst.id, norm: dst.norm, display: dst.display, etype: dst.etype, memCount: dst.memCount },
    planned,
    surfaceRows: sc.surfaces,
    mountRows: sc.mounts,
    surfaceMoves: sc.surfaces,
    mountMoves: sc.mounts,
  };
}

export async function mergePersonPairs(dbPath, { apply = false, undoId = 0, logger = console.log } = {}) {
  if (!fs.existsSync(dbPath)) throw new Error(`库不存在：${dbPath}`);
  const db = openDb(dbPath);
  db.exec('PRAGMA busy_timeout = 15000');
  try {
    if (undoId) {
      const out = await undoEntityMerge(db, { mergeId: Number(undoId), log: (line) => logger(line) });
      logger(JSON.stringify(out));
      return out;
    }
    const plans = [];
    for (const pair of MANUAL_PAIRS) {
      const dst = loadEntity(db, pair.dst);
      const src = loadEntity(db, pair.src);
      const sc = countsOf(db, pair.src);
      logger(`[merge] ${pair.key}：${src.id}/${src.norm}(mem ${src.memCount}, surface ${sc.surfaces}, mount ${sc.mounts}, names ${sc.names}, plays ${sc.plays}, rel ${sc.relations})`);
      logger(`[merge]   → ${dst.id}/${dst.norm}(mem ${dst.memCount}, status ${dst.status}), src status=${src.status}`);
      for (const line of pair.evidence) logger(`[merge]   证据 ${line}`);
      if (src.status !== 'active' || dst.status !== 'active') {
        logger(`[merge]   跳过（src 或 dst 不是 active，可能已合过）`);
        continue;
      }
      plans.push(buildGroup(db, pair));
    }
    if (!plans.length) {
      logger('[merge] 没有可合并的对（已合过）');
      return { merged: 0, groups: 0, pairs: [] };
    }
    if (!apply) {
      const out = await applyEntityTidy(db, { plan: plans, dryRun: true, runId: 'manual-person-pairs', log: (line) => logger(line) });
      logger(JSON.stringify({ dryRun: true, ...out }));
      return { dryRun: true, ...out };
    }
    const out = await applyEntityTidy(db, { plan: plans, runId: `manual_${new Date().toISOString().slice(0, 10)}`, log: (line) => logger(line) });
    for (const p of out.pairs) logger(`[merge] 已合 mergeId=${p.mergeId} ${p.src} ${p.srcName} → ${p.dst} ${p.dstName}（surface ${p.surfaces} / mount ${p.mounts}）`);
    logger(JSON.stringify(out));
    return out;
  } finally {
    db.close();
  }
}

async function main() {
  const argv = process.argv.slice(2);
  const argOf = (k, d) => (argv.includes(k) ? argv[argv.indexOf(k) + 1] : d);
  const dbPath = path.resolve(argOf('--db', resolveDbPath()));
  const undoId = argv.includes('--undo') ? Number(argOf('--undo', 0)) : 0;
  await mergePersonPairs(dbPath, { apply: argv.includes('--apply') && !undoId, undoId });
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isCli) {
  main().catch((error) => {
    console.error(`失败：${error?.message || error}`);
    process.exitCode = 1;
  });
}
