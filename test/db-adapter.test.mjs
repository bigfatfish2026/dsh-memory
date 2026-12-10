/**
 * src/db 封装层的单测（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 覆盖：
 *   - SQL 方言翻译（纯函数）：占位符不动、INSERT OR IGNORE/REPLACE、AUTOINCREMENT、
 *     memories 的 5 个大写列名、字符串字面量不误伤、json_each → jsonb_array_elements、
 *     GLOB → 正则；
 *   - sqlite 适配器的事务语义：提交 / 回滚 / 嵌套 SAVEPOINT / iterate；
 *   - pg 适配器（批 1）：readOnly 用 SET default_transaction_read_only=on 拦写、
 *     int8 超 2^53 回退字符串。pg 连不上时 skip，不把单测变成环境依赖。
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import { openSqliteDb } from '../lib/db/sqlite-adapter.js';
import { pragmaToSql } from '../lib/db/pragma.js';
import { globToRegex, translateSql } from '../lib/db/sql-translate.js';
import { pgOptionsOf } from '../lib/db/factory.js';
import { openPgDb } from '../lib/db/pg-adapter.js';
import { DEFAULT_PG_MIRROR, readPasswordFile } from '../lib/store/pg-mirror.js';

const ctx = {
  camelColumns: ['validFrom', 'updatedAt', 'supersededBy', 'validTo', 'rowSeq'],
  primaryKeys: { meta: ['key'], memory_link: ['src', 'dst', 'rel'] },
};

test('占位符保持 ?（换 $n 是 pg 同步壳的活，不能在这里换两次）', () => {
  const sql = 'SELECT * FROM memories WHERE id = ? AND status = ?';
  assert.equal(translateSql(sql, ctx), sql);
});

test('INSERT OR IGNORE 翻成 ON CONFLICT DO NOTHING', () => {
  const out = translateSql('INSERT OR IGNORE INTO memory_entity(memory_id, entity_id) VALUES (?, ?)', ctx);
  assert.match(out, /^INSERT INTO memory_entity/);
  assert.match(out, /ON CONFLICT DO NOTHING$/);
  assert.equal((out.match(/\?/g) || []).length, 2);
});

test('已有 ON CONFLICT 的 INSERT OR IGNORE 不重复追加', () => {
  const out = translateSql(
    'INSERT OR IGNORE INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value',
    ctx,
  );
  assert.equal((out.match(/ON CONFLICT/g) || []).length, 1);
});

test('INSERT OR REPLACE 按主键翻成 upsert，只更新非主键列', () => {
  const out = translateSql('INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)', ctx);
  assert.equal(out, 'INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value=excluded.value');
});

test('INSERT OR REPLACE 遇到表清单里没有的表时原样返回', () => {
  const sql = 'INSERT OR REPLACE INTO unknown_table (a, b) VALUES (?, ?)';
  assert.equal(translateSql(sql, ctx), sql);
});

test('AUTOINCREMENT 翻成 BIGSERIAL，BLOB 翻成 BYTEA', () => {
  const out = translateSql('CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, payload BLOB)', ctx);
  assert.match(out, /id BIGSERIAL PRIMARY KEY/);
  assert.match(out, /payload BYTEA/);
});

test('memories 的大写列名加引号，其他标识符不动', () => {
  const out = translateSql('SELECT rowSeq, validFrom, updatedAt, supersededBy, validTo FROM memories', ctx);
  assert.equal(out, 'SELECT "rowSeq", "validFrom", "updatedAt", "supersededBy", "validTo" FROM memories');
});

test('已经加过引号的列名不重复加', () => {
  const out = translateSql('SELECT "rowSeq" FROM memories WHERE "rowSeq" > ?', ctx);
  assert.equal((out.match(/"rowSeq"/g) || []).length, 2);
});

test('字符串字面量里出现列名不改写', () => {
  const out = translateSql("SELECT 1 FROM meta WHERE value = 'rowSeq'", ctx);
  assert.match(out, /'rowSeq'/);
});

test('翻译幂等：连跑两遍结果不变', () => {
  const once = translateSql('INSERT OR IGNORE INTO memory_entity(a, b) VALUES (?, ?)', ctx);
  assert.equal(translateSql(once, ctx), once);
});

test('PRAGMA table_info 翻成 information_schema 查询', () => {
  const mapped = pragmaToSql('PRAGMA table_info(memories)');
  assert.ok(mapped);
  assert.match(mapped.sql, /information_schema\.columns/);
  assert.match(mapped.sql, /table_name = 'memories'/);
});

test('PRAGMA index_list / index_info 翻成 pg_catalog', () => {
  const list = pragmaToSql('PRAGMA index_list(entity_surface)');
  assert.ok(list);
  assert.match(list.sql, /pg_index/);
  const info = pragmaToSql("PRAGMA index_info('idx_me_origin')");
  assert.ok(info);
  assert.match(info.sql, /pg_attribute/);
});

test('PRAGMA integrity_check 返回常量 ok，busy_timeout 跳过', () => {
  assert.match(pragmaToSql('PRAGMA integrity_check').sql, /'ok' AS integrity_check/);
  assert.equal(pragmaToSql('PRAGMA busy_timeout = 15000').skip, true);
});

test('非 PRAGMA 返回 null', () => {
  assert.equal(pragmaToSql('SELECT 1'), null);
});

test('sqlite 适配器：事务提交与回滚', () => {
  const db = openSqliteDb({ dbPath: ':memory:' });
  try {
    db.exec('CREATE TABLE t (a TEXT)');
    db.transaction(() => {
      db.prepare('INSERT INTO t (a) VALUES (?)').run('committed');
    });
    assert.equal(db.prepare('SELECT count(*) AS n FROM t').get().n, 1);

    assert.throws(() => {
      db.transaction(() => {
        db.prepare('INSERT INTO t (a) VALUES (?)').run('rolled-back');
        throw new Error('boom');
      });
    }, /boom/);
    assert.equal(db.prepare('SELECT count(*) AS n FROM t').get().n, 1);
    assert.equal(db.isTransaction, false);
  } finally {
    db.close();
  }
});

test('sqlite 适配器：嵌套事务走 SAVEPOINT，内层回滚不影响外层', () => {
  const db = openSqliteDb({ dbPath: ':memory:' });
  try {
    db.exec('CREATE TABLE t (a TEXT)');
    db.transaction(() => {
      db.prepare('INSERT INTO t (a) VALUES (?)').run('outer');
      assert.throws(() => {
        db.transaction(() => {
          db.prepare('INSERT INTO t (a) VALUES (?)').run('inner');
          throw new Error('inner-boom');
        });
      }, /inner-boom/);
      assert.equal(db.isTransaction, true);
      db.prepare('INSERT INTO t (a) VALUES (?)').run('outer-2');
    });
    assert.deepEqual(db.prepare('SELECT a FROM t ORDER BY a').all().map((r) => r.a), ['outer', 'outer-2']);
  } finally {
    db.close();
  }
});

test('sqlite 适配器：statement 带 get/all/run/iterate', () => {
  const db = openSqliteDb({ dbPath: ':memory:' });
  try {
    db.exec('CREATE TABLE t (a INTEGER)');
    const stmt = db.prepare('INSERT INTO t (a) VALUES (?)');
    assert.equal(stmt.run(1).changes, 1);
    stmt.run(2);
    assert.equal(db.prepare('SELECT count(*) AS n FROM t').get().n, 2);
    assert.equal(db.prepare('SELECT a FROM t ORDER BY a').all().length, 2);
    assert.deepEqual([...db.prepare('SELECT a FROM t ORDER BY a').iterate()].map((r) => r.a), [1, 2]);
  } finally {
    db.close();
  }
});

test('sqlite 适配器：库文件不存在时报错，不建空库', () => {
  const dir = `${process.env.TMPDIR || '/tmp'}/dsh-memory-db-adapter-missing`;
  const dbPath = `${dir}/nope.db`;
  assert.throws(() => openSqliteDb({ dbPath }), /记忆库不存在/);
});

/* ─────────────────────── 批 1：json_each / GLOB ─────────────────────── */

test('json_each 无路径翻成 jsonb_array_elements，裸 value 转 text', () => {
  const out = translateSql('SELECT j.value AS dst FROM memories m, json_each(m.supersedes) j', ctx);
  assert.match(out, /jsonb_array_elements\(\(m\.supersedes\)::jsonb\) j/);
  assert.match(out, /j\.value #>> '\{\}' AS dst/);
});

test('json_each 带 $.path 翻成 #> 路径，->> 的 $.k 改成键名', () => {
  const sql = "SELECT j.value ->> '$.memory_id' AS mid FROM m, json_each(m.evidence, '$.mounts') j";
  const out = translateSql(sql, ctx);
  assert.match(out, /jsonb_array_elements\(\(m\.evidence\)::jsonb #> '\{mounts\}'\) j/);
  assert.match(out, /j\.value ->> 'memory_id' AS mid/);
  assert.doesNotMatch(out, /\$\.memory_id/);
});

test('json_each 翻译幂等：连跑两遍结果不变', () => {
  const once = translateSql('SELECT j.value AS dst FROM m, json_each(m.supersedes) j', ctx);
  assert.equal(translateSql(once, ctx), once);
});

test('GLOB 模式转正则：* → .*、? → .、正则元字符转义', () => {
  assert.equal(globToRegex('*|*: *'), '.*\\|.*: .*');
  assert.equal(globToRegex('a?c'), 'a.c');
  assert.equal(globToRegex('[abc]*'), '[abc].*');
});

test('GLOB 谓词翻成 ~ 正则，NOT GLOB 的 NOT 原样保留', () => {
  assert.equal(translateSql("SELECT 1 FROM t WHERE x GLOB '*a?b*'", ctx), "SELECT 1 FROM t WHERE x ~ '.*a.b.*'");
  assert.equal(translateSql("SELECT 1 FROM t WHERE x NOT GLOB 'a*'", ctx), "SELECT 1 FROM t WHERE x NOT ~ 'a.*'");
});

/* ─────────────────────── 批 1：pg readOnly / int8 ─────────────────────── */

const PG_SCHEMA_PREFIX = `db_adapter_test_${process.pid}`;
const pgSkip = readPasswordFile(DEFAULT_PG_MIRROR.passwordFile) === null
  ? `连不上 pg：${DEFAULT_PG_MIRROR.passwordFile} 没有 POSTGRES_PASSWORD`
  : false;

/** 建一个临时 schema（带一张 t 表），返回连接参数；pg 连不上返回 null。 */
function pgCase(name) {
  const schema = `${PG_SCHEMA_PREFIX}_${name}`;
  const pg = { ...pgOptionsOf(), schema };
  let admin;
  try {
    admin = openPgDb({ pg });
  } catch {
    return null;
  }
  try {
    admin.exec(`DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}; CREATE TABLE t (a text)`);
  } finally {
    admin.close();
  }
  return { pg, schema };
}

function dropPg(schema) {
  try {
    const admin = openPgDb({ pg: { ...pgOptionsOf(), schema } });
    try { admin.exec(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); } finally { admin.close(); }
  } catch { /* pg 已不可用，临时 schema 留给人工清 */ }
}

test('pg readOnly：compat 建完后 SET default_transaction_read_only，写操作报错', { skip: pgSkip }, (t) => {
  const c = pgCase('ro');
  if (!c) { t.skip('pg 连不上'); return; }
  try {
    const ro = openPgDb({ pg: c.pg, readOnly: true });
    try {
      assert.throws(() => ro.prepare('INSERT INTO t (a) VALUES (?)').run('x'), /read-only transaction/);
      assert.equal(Number(ro.prepare('SELECT count(*) AS n FROM t').get().n), 0, '只读连接看得到空表');
      assert.throws(
        () => ro.transaction(() => { ro.prepare('INSERT INTO t (a) VALUES (?)').run('y'); }),
        /read-only transaction/,
        '事务内写也被拦',
      );
    } finally {
      ro.close();
    }
    // 同一 schema 的普通连接仍可写：只读是会话级，不串场
    const rw = openPgDb({ pg: c.pg });
    try {
      rw.prepare('INSERT INTO t (a) VALUES (?)').run('ok');
      assert.equal(Number(rw.prepare('SELECT count(*) AS n FROM t').get().n), 1);
    } finally {
      rw.close();
    }
  } finally {
    dropPg(c.schema);
  }
});

test('pg int8：超过 2^53 回退字符串，安全范围仍是 number', { skip: pgSkip }, (t) => {
  const c = pgCase('int8');
  if (!c) { t.skip('pg 连不上'); return; }
  try {
    const db = openPgDb({ pg: c.pg });
    try {
      const row = db.prepare('SELECT 42::bigint AS small, 9007199254740993::bigint AS big').get();
      assert.equal(row.small, 42);
      assert.equal(typeof row.small, 'number');
      assert.equal(row.big, '9007199254740993', '超 2^53 不失真，按字符串返回');
      assert.equal(typeof row.big, 'string');
    } finally {
      db.close();
    }
  } finally {
    dropPg(c.schema);
  }
});
