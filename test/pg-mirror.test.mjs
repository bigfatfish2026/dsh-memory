/**
 * pg 镜像（src/store/pg-mirror.ts）单测。
 *
 * 用内存假 sink 钉四件事：
 *   1. cursor 类：按 batchSize 切批、游标推进不回头、重跑幂等；
 *   2. timestamp 类：同一毫秒多条不漏（主键元组 tie-break）；
 *   3. diff 类：内容变化要 upsert、本地没有的 pg 行要删；
 *   4. 失败只退避不抛，恢复后从原水位继续。
 * 另钉一次低频对账：pg 侧少一行，对账能补回来。
 *
 * 全部 tmpdir 假库，不碰真库、不连真 pg。
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { PgMirror, keySig } from '../lib/store/pg-mirror.js';

function tmpDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pg-mirror-'));
  const db = new DatabaseSync(':memory:');
  db.exec(`
    CREATE TABLE entities (
      id INTEGER PRIMARY KEY, norm TEXT, display TEXT, etype TEXT, aliases_note TEXT,
      attrs TEXT, first_seen TEXT, last_seen TEXT, mem_count INTEGER, status TEXT);
    CREATE TABLE memory_link (
      src TEXT NOT NULL, dst TEXT NOT NULL, rel TEXT NOT NULL, origin TEXT,
      attr_key TEXT, ts TEXT, created_ts INTEGER, UNIQUE (src, dst, rel));
    CREATE TABLE entity_surface (
      surface TEXT PRIMARY KEY, norm TEXT, entity_id INTEGER, source TEXT,
      count INTEGER, first_seen TEXT, last_seen TEXT, flag TEXT, scope TEXT) WITHOUT ROWID;
    CREATE TABLE vec_map (rowid INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL);
    CREATE TABLE vec_items (rowid INTEGER PRIMARY KEY, embedding BLOB);
  `);
  return { dir, db };
}

function fakeSink(readyTables) {
  const tables = new Map();
  const states = new Map();
  const batches = [];
  let failures = 0;
  const tableFailures = new Map();
  const tableOf = (name) => {
    let t = tables.get(name);
    if (!t) {
      t = new Map();
      tables.set(name, t);
    }
    return t;
  };
  const sink = {
    ensure: async () => {},
    isReady: (spec) => readyTables.includes(spec.name),
    readState: async (name) => states.get(name) ?? null,
    maxCursor: async (spec, col) => {
      const t = tables.get(spec.name);
      if (!t || !t.size) return null;
      let m = null;
      for (const row of t.values()) {
        const n = Number(row[col]);
        if (Number.isFinite(n) && (m === null || n > m)) m = n;
      }
      return m;
    },
    maxTimestamp: async (spec, col) => sink.maxCursor(spec, col),
    readKeys: async (spec) => [...tableOf(spec.name).values()].map((r) => spec.pk.map((c) => r[c])),
    readRows: async (spec, keys) => keys.map((k) => tableOf(spec.name).get(keySig(k))).filter(Boolean),
    writeBatch: async (spec, { rows = [], deletes = [], replaceBy, state } = {}) => {
      if ((tableFailures.get(spec.name) ?? 0) > 0) {
        tableFailures.set(spec.name, tableFailures.get(spec.name) - 1);
        throw new Error(`fake sink 写入失败（${spec.name}）`);
      }
      if (failures > 0) {
        failures -= 1;
        throw new Error('fake sink 写入失败');
      }
      const t = tableOf(spec.name);
      // 模拟 pg 的 replaceBy 语义：先按列删旧行，vec_map 删掉的旧 rowid 级联删 vec_items。
      if (replaceBy?.keys.length) {
        const cols = replaceBy.columns;
        const remove = [];
        for (const [sig, row] of t) {
          const hit = replaceBy.keys.some((k) => cols.every((c, j) => String(row[c]) === String(k[j])));
          if (!hit) continue;
          if (replaceBy.exceptPk?.some((k) => String(k[0]) === String(row[spec.pk[0]]))) continue;
          remove.push([sig, row]);
        }
        for (const [sig, row] of remove) {
          t.delete(sig);
          const child = spec.name === 'vec_map' ? tables.get('vec_items') : null;
          if (child) child.delete(keySig([row.rowid]));
        }
      }
      // 模拟 pg 侧 vec_map(id) 唯一索引：同 id 不同 rowid 的旧行还在就会撞。
      if (spec.name === 'vec_map') {
        for (const row of rows) {
          for (const [sig, old] of t) {
            if (String(old.id) === String(row.id) && String(old[spec.pk[0]]) !== String(row[spec.pk[0]])) {
              throw new Error('duplicate key value violates unique constraint "vec_map_id_key"');
            }
          }
        }
      }
      for (const row of rows) t.set(keySig(spec.pk.map((c) => row[c])), { ...row });
      for (const k of deletes) t.delete(keySig(k));
      if (state) states.set(spec.name, { ...state });
      batches.push({ table: spec.name, rows: rows.length, deletes: deletes.length, replaceBy: replaceBy?.keys.length ?? 0 });
    },
    close: async () => {},
    // 测试辅助
    _tables: tables,
    _states: states,
    _batches: batches,
    _failNext(n) { failures = n; },
    _failTable(name, n) { tableFailures.set(name, n); },
    _add(spec, row) { tableOf(spec.name).set(keySig(spec.pk.map((c) => row[c])), { ...row }); },
    _del(spec, key) { tableOf(spec.name).delete(keySig(key)); },
  };
  return sink;
}

const READY = ['entities', 'memory_link', 'entity_surface'];

test('cursor 类：按批切分、水位推进、重跑幂等', async () => {
  const { db } = tmpDb();
  try {
    for (let i = 1; i <= 5; i += 1) {
      db.exec(`INSERT INTO entities (id, norm, display, etype, aliases_note, attrs, first_seen, last_seen, mem_count, status)
        VALUES (${i}, 'n${i}', 'd${i}', 'person', '', '{}', '', '', 0, 'active')`);
    }
    const sink = fakeSink(READY);
    const mirror = new PgMirror({ db: () => db, sink, intervalMs: 100, batchSize: 2, reconcileMinutes: 0 });
    const first = await mirror.runUntilIdle();
    assert.equal(first.done, true);
    assert.equal(sink._tables.get('entities').size, 5);
    const sizes = sink._batches.filter((b) => b.table === 'entities').map((b) => b.rows);
    assert.deepEqual(sizes, [2, 2, 1], 'batchSize=2 应切成 2/2/1');
    assert.equal(sink._states.get('entities').cursor, '5');
    const batchesAfterFirst = sink._batches.length;

    const second = await mirror.runUntilIdle();
    assert.equal(second.rows, 0);
    assert.equal(sink._batches.length, batchesAfterFirst, '重跑不应再写');
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('timestamp 类：同一毫秒多条不漏', async () => {
  const { db } = tmpDb();
  try {
    for (const [src, dst] of [['a', 'x'], ['b', 'x'], ['c', 'x']]) {
      db.exec(`INSERT INTO memory_link (src, dst, rel, origin, attr_key, ts, created_ts)
        VALUES ('${src}', '${dst}', 'supersedes', 'queue', '', '2026-12-01T00:00:00Z', 1000)`);
    }
    const sink = fakeSink(READY);
    const mirror = new PgMirror({ db: () => db, sink, intervalMs: 100, batchSize: 2, reconcileMinutes: 0 });
    const r = await mirror.runUntilIdle();
    assert.equal(r.done, true);
    assert.equal(sink._tables.get('memory_link').size, 3, '三条同毫秒行都要到 pg');
    const cursor = sink._states.get('memory_link');
    assert.equal(cursor.cursorTs, 1000);
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('diff 类：内容变化 upsert、pg 多余行删除', async () => {
  const { db } = tmpDb();
  try {
    db.exec("INSERT INTO entity_surface VALUES ('s1','n1',1,'gate',1,'','','','')");
    db.exec("INSERT INTO entity_surface VALUES ('s2','n2',2,'gate',2,'','','','')");
    db.exec("INSERT INTO entity_surface VALUES ('s3','n3',3,'gate',3,'','','','')");
    const sink = fakeSink(READY);
    const spec = { name: 'entity_surface', pk: ['surface'] };
    sink._add(spec, { surface: 's1', norm: 'n1', entity_id: 1, source: 'gate', count: 0, first_seen: '', last_seen: '', flag: '', scope: '' });
    sink._add(spec, { surface: 's2', norm: 'n2', entity_id: 2, source: 'gate', count: 2, first_seen: '', last_seen: '', flag: '', scope: '' });
    sink._add(spec, { surface: 'extra', norm: 'nx', entity_id: 9, source: 'gate', count: 9, first_seen: '', last_seen: '', flag: '', scope: '' });

    const mirror = new PgMirror({ db: () => db, sink, intervalMs: 100, batchSize: 10, reconcileMinutes: 0 });
    const r = await mirror.runUntilIdle();
    assert.equal(r.done, true);
    const rows = sink._tables.get('entity_surface');
    assert.equal(rows.get('s:extra'), undefined, 'pg 多余行要删');
    assert.equal(rows.get('s:s1').count, 1, '变化行要更新');
    assert.equal(rows.get('s:s2').count, 2);
    assert.equal(rows.get('s:s3')?.count, 3, '缺失行要补');
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('连接失败只退避不抛，失败间隔逐次拉长', async () => {
  const { db } = tmpDb();
  try {
    const mirror = new PgMirror({
      db: () => db,
      pg: { passwordFile: '/nonexistent/pg.env' },
      intervalMs: 100,
      batchSize: 10,
      reconcileMinutes: 0,
    });
    const delays = [];
    for (let i = 0; i < 3; i += 1) delays.push(await mirror.poll());
    assert.ok(delays[0] > 100, `第一次失败应退避，实际 ${delays[0]}`);
    assert.ok(delays[1] > delays[0], `第二次退避应更长，实际 ${delays[1]}`);
    assert.ok(delays[2] > delays[1], `第三次退避应更长，实际 ${delays[2]}`);
    assert.equal(mirror.stats().errors, 3);
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('单次写入失败不抛，跳过该表后下一圈从原水位重试成功', async () => {
  const { db } = tmpDb();
  try {
    db.exec("INSERT INTO entities (id, norm, display, etype, aliases_note, attrs, first_seen, last_seen, mem_count, status) VALUES (1,'n1','d1','person','','{}','','',0,'active')");
    const sink = fakeSink(READY);
    sink._failNext(1);
    const mirror = new PgMirror({ db: () => db, sink, intervalMs: 100, batchSize: 10, reconcileMinutes: 0 });
    const delays = [];
    for (let i = 0; i < 60; i += 1) delays.push(await mirror.poll());
    assert.ok(delays.every((d) => d <= 100), '单表失败不拖整链退避');
    assert.equal(mirror.stats().errors, 1);
    assert.equal(mirror.stats().failStreak, 0);
    assert.equal(sink._tables.get('entities').size, 1);
    assert.equal(sink._states.get('entities').cursor, '1');
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('低频对账：pg 侧少一行能补回来', async () => {
  const { db } = tmpDb();
  try {
    for (let i = 1; i <= 3; i += 1) {
      db.exec(`INSERT INTO entities (id, norm, display, etype, aliases_note, attrs, first_seen, last_seen, mem_count, status)
        VALUES (${i}, 'n${i}', 'd${i}', 'person', '', '{}', '', '', 0, 'active')`);
    }
    const sink = fakeSink(READY);
    const mirror = new PgMirror({ db: () => db, sink, intervalMs: 100, batchSize: 10, reconcileMinutes: 1 });
    await mirror.runUntilIdle();
    const spec = { name: 'entities', pk: ['id'] };
    assert.equal(sink._tables.get('entities').size, 3);

    sink._del(spec, [2]);
    assert.equal(sink._tables.get('entities').size, 2);
    mirror.requestReconcile();
    for (let i = 0; i < 40 && sink._tables.get('entities').size < 3; i += 1) await mirror.poll();
    assert.equal(sink._tables.get('entities').size, 3, '对账把缺的行补回来');
    assert.ok(sink._tables.get('entities').get('n:2'));
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('vec_map：同一 id 换 rowid 时按 id 先删旧行，不撞 id 唯一键；vec_items 旧 rowid 一起清', async () => {
  const { db } = tmpDb();
  try {
    const vec = (v) => new Uint8Array(new Float32Array([v, 0, 0]).buffer);
    db.prepare('INSERT INTO vec_map (rowid, id) VALUES (?, ?)').run(1, 'm_a');
    db.prepare('INSERT INTO vec_items (rowid, embedding) VALUES (?, ?)').run(1, vec(1));
    const sink = fakeSink([...READY, 'vec_map', 'vec_items']);
    const vecMapSpec = { name: 'vec_map', pk: ['rowid'], cursor: 'rowid', replaceBy: ['id'] };
    const vecItemsSpec = { name: 'vec_items', pk: ['rowid'], cursor: 'rowid', replaceBy: ['rowid'] };
    sink._add(vecMapSpec, { rowid: 1, id: 'm_a' });
    sink._add(vecItemsSpec, { rowid: 1, embedding: vec(1) });

    const mirror = new PgMirror({ db: () => db, sink, intervalMs: 100, batchSize: 10, reconcileMinutes: 0 });
    await mirror.runUntilIdle();
    assert.equal(sink._tables.get('vec_map').size, 1);

    // 重建向量：sqlite 侧先删旧 id，再拿新 rowid（sqlite-backend replace 的语义）
    db.exec('DELETE FROM vec_items WHERE rowid = 1');
    db.exec('DELETE FROM vec_map WHERE rowid = 1');
    db.prepare('INSERT INTO vec_items (rowid, embedding) VALUES (?, ?)').run(5, vec(2));
    db.prepare('INSERT INTO vec_map (rowid, id) VALUES (?, ?)').run(5, 'm_a');

    const r = await mirror.runUntilIdle();
    assert.equal(r.done, true);
    const map = sink._tables.get('vec_map');
    assert.equal(map.size, 1, 'pg 侧一个 id 只留一行');
    assert.equal(map.get('n:1'), undefined, '旧 rowid 行要删');
    assert.equal(map.get('n:5').id, 'm_a');
    const items = sink._tables.get('vec_items');
    assert.equal(items.size, 1, 'vec_items 旧 rowid 一起清掉');
    assert.equal(items.get('n:1'), undefined);
    assert.ok(items.get('n:5'));
    await mirror.stop();
  } finally {
    db.close();
  }
});

test('单表写入失败只跳过该表，其它表继续推进', async () => {
  const { db } = tmpDb();
  try {
    db.exec("INSERT INTO entities (id, norm, display, etype, aliases_note, attrs, first_seen, last_seen, mem_count, status) VALUES (1,'n1','d1','person','','{}','','',0,'active')");
    db.exec("INSERT INTO entities (id, norm, display, etype, aliases_note, attrs, first_seen, last_seen, mem_count, status) VALUES (2,'n2','d2','person','','{}','','',0,'active')");
    db.prepare('INSERT INTO vec_map (rowid, id) VALUES (?, ?)').run(1, 'm_a');
    const logs = [];
    const sink = fakeSink(['entities', 'vec_map']);
    sink._failTable('vec_map', 100);
    const mirror = new PgMirror({
      db: () => db, sink, intervalMs: 100, batchSize: 10, reconcileMinutes: 0,
      log: (level, message) => logs.push(`${level} ${message}`),
    });
    for (let i = 0; i < 40; i += 1) await mirror.poll();
    assert.equal(sink._tables.get('entities').size, 2, 'entities 不被 vec_map 拖死');
    assert.equal(sink._states.get('entities').cursor, '2');
    assert.ok(logs.some((l) => l.includes('跳过表 vec_map')), `要打出跳过的表：\n${logs.join('\n')}`);
    assert.ok(mirror.stats().errors >= 1);
    await mirror.stop();
  } finally {
    db.close();
  }
});
