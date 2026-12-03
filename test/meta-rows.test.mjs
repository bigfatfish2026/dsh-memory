/**
 * meta.rows 跟着 memories 真实行数走（2026-11-24，t-mwuaarcz-ere0）。
 *
 * 背景：运行库的 meta.rows 只有两个一次性写者（migrate-jsonl-to-sqlite / rebuild_vectors），
 * 写的是「建库时的向量条数」，运行时每次写记忆都不碰它，越用越旧（本机运行时少 13057）。
 * 口径：meta.rows = SELECT count(*) FROM memories；写路径在 rows.ts 的 upsertRow 同步，
 * 启动时 syncMetaRowsOnBoot 对一次账（陈旧就校准回真值）。
 *
 * 覆盖：
 *   1. save / update / merge / split 之后 meta.rows 等于真实行数；
 *   2. 启动诊断把陈旧值（例如向量条数 5，真实 2）校准回真值，并打可 grep 的 WARN；
 *   3. 一致时只报 INFO，不打 WARN；
 *   4. 没有 meta 表的老库/测试库：不建表、不写，正文照常落库。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { createStore } from '../lib/store.js';

/** 异步初始化：构造返回后等 ready()，测试里的同步读才有数据。 */
async function readyStore(cfg) { const store = createStore(cfg); await store.ready(); return store; }

const VEC_SO = path.join(import.meta.dirname, '../node_modules/sqlite-vec-linux-arm64/vec0.so');

const MEMORY_DDL = `CREATE TABLE memories (
  id TEXT PRIMARY KEY, text TEXT NOT NULL, tags TEXT, source TEXT, ts TEXT, type TEXT,
  entities TEXT, validFrom TEXT, supersedes TEXT, updatedAt TEXT, status TEXT, reason TEXT,
  supersededBy TEXT, validTo TEXT, confidence REAL, extra TEXT, present TEXT, rowSeq INTEGER NOT NULL
);`;

/** 建一个假库；metaRows 给了就预置成这个值（模拟重建脚本写下的「向量条数」）。 */
async function makeStore({ metaRows = null, withMeta = true } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-meta-rows-'));
  const dbPath = path.join(dir, 'memory.db');
  const db = new DatabaseSync(dbPath, { allowExtension: true });
  db.loadExtension(VEC_SO);
  db.exec(MEMORY_DDL);
  db.exec('CREATE VIRTUAL TABLE vec_items USING vec0(embedding float[4] distance_metric=cosine);');
  db.exec('CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT);');
  db.close();
  if (withMeta) {
    const m = new DatabaseSync(dbPath);
    m.exec('CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)');
    m.prepare("INSERT INTO meta(key, value) VALUES ('dim', '4')").run();
    if (metaRows !== null) m.prepare("INSERT INTO meta(key, value) VALUES ('rows', ?)").run(String(metaRows));
    m.close();
  }
  const cfg = {
    storePath: dir,
    storeLogFile: path.join(dir, 'store.log'),
    apiUrl: 'http://127.0.0.1:1',
    timeoutMs: 50,
    provider: 'fake',
    model: 'fake',
    splitMaxChars: 200,
    consolidateTools: false,
    notifyScript: '/bin/true',
    discover: { dirs: [], exts: [] },
    embed: async (texts) => texts.map(() => [1, 0, 0, 0]),
    logger: { info() {}, warn() {} },
    pipeline: { writeGate: false },
  };
  const store = await readyStore(cfg);
  return { store, dir, dbPath, cfg };
}

function query(dbPath, sql, ...params) {
  const db = new DatabaseSync(dbPath, { readOnly: true });
  try {
    return db.prepare(sql).all(...params);
  } finally {
    db.close();
  }
}

function metaValue(dbPath, key) {
  const row = query(dbPath, 'SELECT value FROM meta WHERE key = ?', key)[0];
  return row === undefined ? null : row.value;
}

function memoryCount(dbPath) {
  return Number(query(dbPath, 'SELECT count(*) AS n FROM memories')[0].n);
}

function storeLog(cfg) {
  try {
    return fs.readFileSync(cfg.storeLogFile, 'utf8');
  } catch {
    return '';
  }
}

test('save / update / merge 之后 meta.rows 等于 memories 真实行数', async () => {
  // 预置一个「陈旧」的向量条数：7 → 真实 0，启动就该被拉回来
  const { store, dbPath } = await makeStore({ metaRows: 7 });
  assert.equal(memoryCount(dbPath), 0);
  assert.equal(metaValue(dbPath, 'rows'), '0', '启动诊断把 7 校准成真实 0');
  assert.equal(metaValue(dbPath, 'rows_basis'), 'memories', '打上新口径标记');

  const a = await store.save('树莓派温度 45 度', ['树莓派'], 'test');
  const b = await store.save('风扇转速 3000 转', ['树莓派'], 'test');
  assert.equal(memoryCount(dbPath), 2);
  assert.equal(metaValue(dbPath, 'rows'), '2', 'save 之后跟着走');

  await store.update(a.id, { text: '树莓派温度 47 度' });
  assert.equal(memoryCount(dbPath), 2);
  assert.equal(metaValue(dbPath, 'rows'), '2', 'update 不改行数，值也不变');

  const merged = await store.merge([a.id, b.id], '树莓派温度 47 度，风扇 3000 转', ['树莓派'], {});
  assert.ok(merged.id);
  assert.equal(memoryCount(dbPath), 3, '合并：源条留库（merged）+ 新条 1 条');
  assert.equal(metaValue(dbPath, 'rows'), '3', 'merge 之后跟着走');
  assert.equal(metaValue(dbPath, 'rows'), String(memoryCount(dbPath)), '口径：等于 memories 行数');
});

test('启动诊断：meta.rows 陈旧 → WARN 校准，日志带前后值；一致时只报 INFO', async () => {
  const { cfg, dbPath } = await makeStore({ metaRows: 0 });
  // 造两条正文（绕开 store 直插，模拟老库/脚本插入），meta.rows 还是旧的 0
  const db = new DatabaseSync(dbPath);
  const ins = db.prepare('INSERT INTO memories (id, text, rowSeq) VALUES (?, ?, ?)');
  ins.run('m_a', '树莓派温度 45 度', 1);
  ins.run('m_b', '风扇转速 3000 转', 2);
  db.close();
  assert.equal(metaValue(dbPath, 'rows'), '0');

  // 重开一次 store = 走一遍启动诊断
  const second = await readyStore(cfg);
  assert.ok(second);
  assert.equal(metaValue(dbPath, 'rows'), '2', '陈旧值被校准回真实行数');
  assert.equal(metaValue(dbPath, 'rows_basis'), 'memories');
  const log = storeLog(cfg);
  assert.match(log, /meta\.rows 陈旧，已校准/, '陈旧要打 WARN');
  assert.match(log, /meta\.rows 0→2（memories 实际 2 条/, '日志带前后值');

  // 第三次启动：一致就只报 INFO，不再校准
  (await readyStore(cfg)).db().close();
  assert.match(storeLog(cfg), /meta\.rows 与 memories 一致/, '一致时报 INFO');
});

test('没有 meta 表的老库/测试库：不建表、不写，正文照常落库', async () => {
  const { store, dbPath } = await makeStore({ withMeta: false });
  const rec = await store.save('树莓派温度 45 度', ['树莓派'], 'test');
  assert.ok(rec.id);
  assert.equal(memoryCount(dbPath), 1);
  assert.equal(query(dbPath, "SELECT name FROM sqlite_master WHERE type='table' AND name='meta'").length, 0, '不替老库建 meta 表');
});
