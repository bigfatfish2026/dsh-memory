#!/usr/bin/env node
/**
 * sqlite → pg 全量迁移（2026-12-03，t-mx7fkfyq-3tms，重构第 8 步）。
 *
 * 做的事：
 *   1. 源库正被 qqbot 写，先走 node:sqlite 的 backup()（= sqlite3 online backup API，
 *      不是 cp 文件）导出一致性快照到 /tmp；后面所有读都只读这份快照。
 *   2. 按 pg-mirror.ts 的 MIRROR_TABLES（28 张表）TRUNCATE CASCADE 主库业务表。
 *   3. 单事务逐表全量灌入：vector 列按 pgvector 文本写（$n::vector），
 *      vec0 虚表与辅助表的 BLOB 原样写 bytea；pg text 不收 NUL，遇到换成空格并记账
 *      （保 JS 码点长度；sqlite length() 在 NUL 处截断，不能拿它当长度口径）。
 *   4. 提交前对账：28 表行数、向量条数与抽样向量、memories / pending_ops（含
 *      kind='merge_batch'）/ entities 等关键表首尾抽样逐列比、vec 辅助表字节比。
 *      有任何差异就 ROLLBACK 并以退出码 1 报失败，不留下半套数据。
 *
 * 用法：
 *   node scripts/migrate-sqlite-to-pg.mjs [选项]
 *
 * 选项：
 *   --sqlite <路径>      源库；默认 ~/fatfish/memory/memory.db
 *   --snapshot <路径>    快照库；默认 /tmp/dsh-memory-pg-migrate-<时间戳>/memory.db
 *   --schema <名字>      pg schema；默认 memory（只允许字母数字下划线）
 *   --password-file <p>  密码文件；默认 ~/pg.env，只读 POSTGRES_PASSWORD
 *   --dry-run            只做快照与计划，不连 pg、不写数据
 *   --help, -h           打印这段
 *
 * 退出码：0 迁移且对账全过；1 数据/对账失败（事务已回滚）；2 参数或环境不对。
 *
 * 连接参数默认值全部复用 src/store/pg-mirror.ts 的 DEFAULT_PG_MIRROR；
 * 密码值不打印、不进日志/报告。
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync, backup as sqliteBackup } from 'node:sqlite';
import pg from 'pg';
import { DEFAULT_PG_MIRROR, MIRROR_TABLES, readPasswordFile } from '../lib/store/pg-mirror.js';

const REPO = path.resolve(import.meta.dirname, '..');
const VEC_EXT = path.join(REPO, 'node_modules/sqlite-vec-linux-arm64/vec0.so');
const REPORT_PATH = '/tmp/dsh-memory-pg-migrate-report.json';

const USAGE = `用法：node scripts/migrate-sqlite-to-pg.mjs [选项]

选项：
  --sqlite <路径>       源库；默认 ~/fatfish/memory/memory.db
  --snapshot <路径>     快照库；默认 /tmp/dsh-memory-pg-migrate-<时间戳>/memory.db
  --schema <名字>       pg schema；默认 memory
  --password-file <p>   密码文件；默认 ~/pg.env
  --dry-run             只做快照与计划，不连 pg、不写数据
  --help, -h            打印这段

退出码：0 成功；1 数据/对账失败（已回滚）；2 参数或环境不对。`;

class UsageError extends Error {}

function parseArgs(argv) {
  const stamp = new Date().toISOString().replace(/[-:.TZ]/g, '').slice(0, 14);
  const options = {
    sqlite: path.join(os.homedir(), 'fatfish/memory/memory.db'),
    snapshot: `/tmp/dsh-memory-pg-migrate-${stamp}/memory.db`,
    schema: DEFAULT_PG_MIRROR.schema,
    passwordFile: DEFAULT_PG_MIRROR.passwordFile,
    dryRun: false,
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') options.help = true;
    else if (arg === '--dry-run') options.dryRun = true;
    else if (['--sqlite', '--snapshot', '--schema', '--password-file'].includes(arg)) {
      const value = argv[i + 1];
      if (!value) throw new UsageError(`${arg} 后面要跟值`);
      options[arg.slice(2).replace(/-([a-z])/g, (_, c) => c.toUpperCase())] = value;
      i += 1;
    } else if (arg.startsWith('--')) throw new UsageError(`不认识的选项：${arg}`);
    else throw new UsageError(`多余的参数：${arg}`);
  }
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(options.schema)) throw new UsageError(`非法 schema：${options.schema}`);
  return options;
}

const options = parseArgs(process.argv.slice(2));
if (options.help) {
  console.log(USAGE);
  process.exit(0);
}

const TABLE_SPECS = MIRROR_TABLES;
const TABLE_NAMES = TABLE_SPECS.map((spec) => spec.name);
const SPEC_BY_NAME = new Map(TABLE_SPECS.map((spec) => [spec.name, spec]));
/** 单页行数：向量主表每行 4KB raw / ~13KB 文本，辅助表单行可到 4MB。 */
const PAGE_SIZE = {
  vec_items: 100,
  vec_items_chunks: 4,
  vec_items_vector_chunks00: 1,
  vec_items_rowids: 500,
  memory_entity: 1000,
  pending_ops: 500,
};
const DEFAULT_PAGE = 500;

const q = (name) => {
  const text = String(name);
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(text)) throw new Error(`非法标识符：${text}`);
  return `"${text}"`;
};
const tbl = (name) => `${q(options.schema)}.${q(name)}`;
const log = (line = '') => console.log(line);

const report = {
  at: new Date().toISOString(),
  source: options.sqlite,
  snapshot: options.snapshot,
  schema: options.schema,
  status: 'running',
  tables: {},
  totals: { sqlite: 0, pg: 0 },
  vectors: {},
  samples: {},
  normalized: {},
  diffs: [],
};

function fail(message) {
  report.status = 'failed';
  report.error = String(message);
  writeReport();
  console.error(`[migrate] 失败：${message}`);
  process.exit(1);
}

function writeReport() {
  try {
    fs.writeFileSync(REPORT_PATH, `${JSON.stringify(report, null, 2)}\n`);
  } catch (error) {
    console.error(`[migrate] 报告写不出去：${error.message}`);
  }
}

/* ────────────────────────────── 1. 快照 ────────────────────────────── */

if (!fs.existsSync(options.sqlite)) fail(`源库不存在：${options.sqlite}`);
fs.mkdirSync(path.dirname(options.snapshot), { recursive: true });
if (fs.existsSync(options.snapshot)) {
  for (const suffix of ['', '-wal', '-shm']) {
    const file = `${options.snapshot}${suffix}`;
    if (fs.existsSync(file)) fs.rmSync(file);
  }
}
{
  // 一次性迁移脚本，保留 raw DatabaseSync：源库必须是 sqlite 文件（node:sqlite backup API 一致快照），
  // 迁移完成后本脚本只在「从老 sqlite 备份重灌 pg」时用，不走 memory 适配器。
  const source = new DatabaseSync(options.sqlite, { readOnly: true });
  await sqliteBackup(source, options.snapshot);
  source.close();
}
const snapSize = fs.statSync(options.snapshot).size;
log(`[snapshot] ${options.snapshot} （${(snapSize / 1024 / 1024).toFixed(1)} MB，sqlite backup API）`);

// 同上：快照也是 sqlite 文件，后面要 loadExtension（vec0）读向量，只有 raw DatabaseSync 认。
const sqlite = new DatabaseSync(options.snapshot, { readOnly: true, allowExtension: true });
sqlite.exec('PRAGMA busy_timeout = 5000;');
if (!fs.existsSync(VEC_EXT)) fail(`找不到 vec0 扩展：${VEC_EXT}`);
sqlite.loadExtension(VEC_EXT);

const sqliteTables = new Set(
  sqlite.prepare("select name from sqlite_master where type='table'").all().map((row) => String(row.name)),
);
const missingSqlite = TABLE_NAMES.filter((name) => !sqliteTables.has(name));
if (missingSqlite.length) fail(`快照缺表：${missingSqlite.join(', ')}`);

const sqliteCount = (name) => Number(sqlite.prepare(`select count(*) as c from ${q(name)}`).get().c) || 0;
const sqliteColumns = new Map();
for (const name of TABLE_NAMES) {
  sqliteColumns.set(name, sqlite.prepare(`pragma table_info(${q(name)})`).all().map((row) => String(row.name)));
}

if (options.dryRun) {
  for (const name of TABLE_NAMES) report.tables[name] = { sqlite: sqliteCount(name) };
  report.totals.sqlite = Object.values(report.tables).reduce((n, item) => n + item.sqlite, 0);
  report.status = 'dry-run';
  writeReport();
  log(`[dry-run] 28 表，sqlite 共 ${report.totals.sqlite} 行；报告 ${REPORT_PATH}`);
  process.exit(0);
}

/* ────────────────────────────── 2. 连 pg ────────────────────────────── */

const password = readPasswordFile(options.passwordFile);
if (!password) fail(`pg 密码文件读不到 POSTGRES_PASSWORD：${options.passwordFile}`);
const client = new pg.Client({
  host: DEFAULT_PG_MIRROR.host,
  port: DEFAULT_PG_MIRROR.port,
  database: DEFAULT_PG_MIRROR.database,
  user: DEFAULT_PG_MIRROR.user,
  password,
  options: `-c search_path=${options.schema},public`,
});
await client.connect();

const pgColumnRows = await client.query(
  'select table_name, column_name, udt_name from information_schema.columns where table_schema = $1',
  [options.schema],
);
const pgColumns = new Map();
for (const row of pgColumnRows.rows) {
  let map = pgColumns.get(row.table_name);
  if (!map) {
    map = new Map();
    pgColumns.set(row.table_name, map);
  }
  map.set(String(row.column_name), String(row.udt_name));
}
const missingPg = TABLE_NAMES.filter((name) => !pgColumns.has(name));
if (missingPg.length) fail(`pg schema ${options.schema} 缺表：${missingPg.join(', ')}`);
log(`[pg] ${DEFAULT_PG_MIRROR.host}:${DEFAULT_PG_MIRROR.port}/${DEFAULT_PG_MIRROR.database} schema=${options.schema}，28 表结构就绪`);

/* ────────────────────────────── 3. 转换与灌入 ────────────────────────────── */

function blobToFloats(value) {
  const view = new DataView(value.buffer, value.byteOffset, value.byteLength);
  const n = Math.floor(value.byteLength / 4);
  const out = new Float32Array(n);
  for (let i = 0; i < n; i += 1) out[i] = view.getFloat32(i * 4, true);
  return out;
}

function vectorText(value) {
  const arr = value instanceof Uint8Array ? blobToFloats(value) : Float32Array.from(value);
  return `[${Array.from(arr).join(',')}]`;
}

function parseVectorText(value) {
  const raw = String(value ?? '').trim();
  const body = raw.startsWith('[') ? raw.slice(1, -1) : raw;
  return Float32Array.from(body ? body.split(',').map(Number) : []);
}

function normalizeSqliteValue(value, udt, where) {
  if (value === undefined || value === null) return null;
  if (udt === 'vector') return vectorText(value);
  if (value instanceof Uint8Array) return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  if (typeof value === 'string' && value.includes('\u0000')) {
    const n = (value.match(/\u0000/g) || []).length;
    report.normalized[where] = (report.normalized[where] || 0) + n;
    // pg 的 text 不收 U+0000。换成一个空格而不是删掉，保长度：JS 码点数（chars）不变。
    // 口径（2026-12-10 实测 m_mwy2je9z_d7hl）：sqlite length() 在第一个 NUL 处截断报 98，
    // 真实长度 JS 码点 195；删掉两个 NUL 是 193（差 2），换成空格是 195，与 sqlite 侧 JS 口径一致。
    return value.replace(/\u0000/g, ' ');
  }
  if (udt === 'text' && typeof value === 'number') return String(value);
  return value;
}

function pgPlaceholder(udt) {
  return udt === 'vector' ? '::vector' : '';
}

async function insertRows(name, cols, rows) {
  if (!rows.length) return;
  const udts = pgColumns.get(name);
  const params = [];
  const tuples = [];
  for (const row of rows) {
    const marks = cols.map((col) => {
      const udt = udts.get(col);
      params.push(normalizeSqliteValue(row[col], udt, `${name}.${col}`));
      return `$${params.length}${pgPlaceholder(udt)}`;
    });
    tuples.push(`(${marks.join(', ')})`);
  }
  await client.query(
    `insert into ${tbl(name)} (${cols.map(q).join(', ')}) values ${tuples.join(', ')}`,
    params,
  );
}

async function copyTable(name) {
  const spec = SPEC_BY_NAME.get(name);
  const target = pgColumns.get(name);
  const cols = sqliteColumns.get(name).filter((col) => target.has(col));
  if (!cols.length) throw new Error(`${name}：sqlite 与 pg 没有同名列`);
  const order = (spec.pk || []).filter((col) => cols.includes(col));
  if (!order.length) order.push(cols[0]);
  const pageSize = PAGE_SIZE[name] || DEFAULT_PAGE;
  const started = Date.now();
  let offset = 0;
  let last = null;
  let total = 0;
  const colSql = cols.map(q).join(', ');
  const orderSql = order.map(q).join(', ');
  // 单列主键走 keyset：vec0 虚表上 OFFSET 是 O(offset)，2.4 万条向量会把
  // 总扫描量放大到 O(n²)（实测 13 分钟还没跑完 vec_items）；keyset 每页只扫一页。
  // 复合主键（memory_entity）行小、页数少，继续用 OFFSET。
  const keyset = order.length === 1;
  for (;;) {
    let rows;
    if (keyset) {
      const where = last === null ? '' : ` where ${q(order[0])} > ?`;
      const stmt = sqlite.prepare(`select ${colSql} from ${q(name)}${where} order by ${orderSql} limit ${pageSize}`);
      rows = last === null ? stmt.all() : stmt.all(last);
    } else {
      rows = sqlite
        .prepare(`select ${colSql} from ${q(name)} order by ${orderSql} limit ${pageSize} offset ${offset}`)
        .all();
    }
    if (!rows.length) break;
    await insertRows(name, cols, rows);
    total += rows.length;
    offset += rows.length;
    if (keyset) last = rows[rows.length - 1][order[0]];
    if (total % 5000 === 0) log(`[copy] ${name.padEnd(24)} ${total} 行 …`);
    if (rows.length < pageSize) break;
  }
  const elapsed = Date.now() - started;
  report.tables[name] = { sqlite: total, pg: null, diff: null, ms: elapsed, columns: cols.length };
  log(`[copy] ${name.padEnd(24)} ${String(total).padStart(7)} 行  ${elapsed}ms`);
  return total;
}

/** 外键要求 relation_kinds / entities 先落；其余表互不依赖。 */
const COPY_ORDER = [
  'relation_kinds',
  'entities',
  ...TABLE_NAMES.filter((name) => name !== 'relation_kinds' && name !== 'entities'),
];

log(`[truncate] ${TABLE_NAMES.length} 张表 CASCADE`);
await client.query('BEGIN');
try {
  await client.query(`truncate table ${TABLE_NAMES.map(tbl).join(', ')} cascade`);

  for (const name of COPY_ORDER) await copyTable(name);

  /* ────────────────────────── 4. 对账（提交前） ────────────────────────── */

  const pgCount = async (name) => {
    const row = await client.query(`select count(*)::int as c from ${tbl(name)}`);
    return Number(row.rows[0].c) || 0;
  };

  let totalSqlite = 0;
  let totalPg = 0;
  for (const name of TABLE_NAMES) {
    const before = sqliteCount(name);
    const after = await pgCount(name);
    totalSqlite += before;
    totalPg += after;
    const entry = report.tables[name] || {};
    entry.sqlite = before;
    entry.pg = after;
    entry.diff = after - before;
    report.tables[name] = entry;
    if (entry.diff !== 0) report.diffs.push(`行数 ${name}: sqlite=${before} pg=${after} diff=${entry.diff}`);
  }
  report.totals = { sqlite: totalSqlite, pg: totalPg, diff: totalPg - totalSqlite };

  const vecItems = await client.query(`select count(*)::int as total, count(embedding)::int as with_vec from ${tbl('vec_items')}`);
  const vecMap = await pgCount('vec_map');
  report.vectors = {
    sqlite: { vec_items: sqliteCount('vec_items'), vec_map: sqliteCount('vec_map') },
    pg: { vec_items: Number(vecItems.rows[0].total) || 0, with_embedding: Number(vecItems.rows[0].with_vec) || 0, vec_map: vecMap },
  };
  if (report.vectors.sqlite.vec_items !== report.vectors.pg.vec_items) {
    report.diffs.push(`向量条数 vec_items: sqlite=${report.vectors.sqlite.vec_items} pg=${report.vectors.pg.vec_items}`);
  }
  if (report.vectors.sqlite.vec_map !== report.vectors.pg.vec_map) {
    report.diffs.push(`向量映射 vec_map: sqlite=${report.vectors.sqlite.vec_map} pg=${report.vectors.pg.vec_map}`);
  }
  if (report.vectors.pg.with_embedding !== report.vectors.pg.vec_items) {
    report.diffs.push(`pg vec_items 空向量：${report.vectors.pg.vec_items - report.vectors.pg.with_embedding}`);
  }

  /**
   * 首尾抽样：按主键正序取前 N、倒序取后 N，两边逐列比。
   * 不 JOIN 抽样键，避免 sqlite/pg 排序差异；快照冻结，重复行不会漂。
   */
  async function sampleRows(name, limit = 10, where = '', reportKey = name) {
    const spec = SPEC_BY_NAME.get(name);
    const target = pgColumns.get(name);
    const cols = sqliteColumns.get(name).filter((col) => target.has(col));
    const order = (spec.pk || []).filter((col) => cols.includes(col));
    if (!order.length) order.push(cols[0]);
    const orderSql = order.map(q).join(', ');
    const whereSql = where ? ` where ${where}` : '';
    const base = `select ${cols.map(q).join(', ')} from ${q(name)}${whereSql} order by ${orderSql}`;
    const headSql = `${base} limit ${limit}`;
    const tailSql = `${base} desc limit ${limit}`;
    const sqliteHead = sqlite.prepare(headSql).all();
    const sqliteTail = sqlite.prepare(tailSql).all();
    const pgHead = (await client.query(`select ${cols.map(q).join(', ')} from ${tbl(name)}${whereSql} order by ${orderSql} limit ${limit}`)).rows;
    const pgTail = (await client.query(`select ${cols.map(q).join(', ')} from ${tbl(name)}${whereSql} order by ${orderSql} desc limit ${limit}`)).rows;
    const normalizePg = (row) => {
      const out = {};
      for (const col of cols) {
        const udt = target.get(col);
        const value = row[col];
        if (value === null || value === undefined) out[col] = null;
        else if (value instanceof Buffer) out[col] = value.toString('hex');
        else if (udt === 'vector') out[col] = String(value);
        else if (udt === 'int8' || udt === 'float8') out[col] = Number(value);
        else out[col] = value;
      }
      return out;
    };
    const normalizeSqlite = (row) => {
      const out = {};
      for (const col of cols) {
        const udt = target.get(col);
        const value = row[col];
        if (value instanceof Uint8Array) out[col] = Buffer.from(value).toString('hex');
        else if (udt === 'vector') out[col] = '__vector__';
        else out[col] = value === undefined ? null : value;
      }
      return out;
    };
    const pairs = [
      ...sqliteHead.map((row, i) => ['head', i, row, pgHead[i]]),
      ...sqliteTail.map((row, i) => ['tail', i, row, pgTail[i]]),
    ];
    let checked = 0;
    for (const [side, index, left, right] of pairs) {
      if (!right) {
        report.diffs.push(`抽样 ${name} ${side}#${index}: pg 缺行`);
        continue;
      }
      const a = normalizeSqlite(left);
      const b = normalizePg(right);
      for (const col of cols) {
        if (JSON.stringify(a[col]) !== JSON.stringify(b[col])) {
          report.diffs.push(`抽样 ${name} ${side}#${index} ${col}: sqlite=${JSON.stringify(a[col])} pg=${JSON.stringify(b[col])}`);
        }
      }
      checked += 1;
    }
    report.samples[reportKey] = { checked, where: where || null };
    log(`[sample] ${reportKey.padEnd(24)} ${checked} 行 × ${cols.length} 列`);
    return checked;
  }

  for (const name of ['memories', 'pending_ops', 'entities', 'memory_entity', 'person_relations', 'discards', 'meta', 'relation_kinds']) {
    await sampleRows(name, name === 'meta' || name === 'relation_kinds' ? 20 : 10);
  }
  const mergeBatchCount = Number(
    sqlite.prepare("select count(*) as c from pending_ops where kind='merge_batch'").get().c,
  );
  report.samples['pending_ops.merge_batch'] = { sqlite: mergeBatchCount, checked: 0 };
  if (mergeBatchCount > 0) {
    report.samples['pending_ops.merge_batch'].checked = await sampleRows('pending_ops', 10, "kind = 'merge_batch'", 'pending_ops.merge_batch');
  }

  // 向量抽样：同一 rowid 的 float32 逐元素比 + cosine；vec 辅助表字节比。
  const vecRowids = sqlite
    .prepare('select rowid from vec_items order by rowid limit 1')
    .all()
    .map((row) => Number(row.rowid));
  const vecCount = report.vectors.sqlite.vec_items;
  if (vecCount > 0) {
    for (const offset of [0, Math.floor(vecCount / 2), vecCount - 1]) {
      const row = sqlite.prepare('select rowid from vec_items order by rowid limit 1 offset ?').get(offset);
      if (row) vecRowids.push(Number(row.rowid));
    }
  }
  const vecChecked = [];
  for (const rowid of [...new Set(vecRowids)]) {
    const left = sqlite.prepare('select rowid, embedding from vec_items where rowid = ?').get(rowid);
    const right = await client.query(`select rowid, embedding::text as embedding from ${tbl('vec_items')} where rowid = $1`, [rowid]);
    if (!left || !right.rows.length) {
      report.diffs.push(`向量抽样 rowid=${rowid}: 一侧缺行`);
      continue;
    }
    const a = blobToFloats(left.embedding);
    const b = parseVectorText(right.rows[0].embedding);
    if (a.length !== b.length) {
      report.diffs.push(`向量抽样 rowid=${rowid}: 维度 sqlite=${a.length} pg=${b.length}`);
      continue;
    }
    let maxAbs = 0;
    let dot = 0;
    let na = 0;
    let nb = 0;
    for (let i = 0; i < a.length; i += 1) {
      maxAbs = Math.max(maxAbs, Math.abs(a[i] - b[i]));
      dot += a[i] * b[i];
      na += a[i] * a[i];
      nb += b[i] * b[i];
    }
    const cosine = dot / (Math.sqrt(na) * Math.sqrt(nb) || 1);
    vecChecked.push({ rowid, dim: a.length, maxAbs, cosine: Number(cosine.toFixed(9)) });
    if (maxAbs > 1e-7) report.diffs.push(`向量抽样 rowid=${rowid}: maxAbs=${maxAbs}`);
  }
  report.vectors.sampled = vecChecked;

  async function sampleBytes(name, keyCol, limit = 2) {
    const left = sqlite.prepare(`select * from ${q(name)} order by ${q(keyCol)} limit ${limit}`).all();
    const right = await client.query(`select * from ${tbl(name)} order by ${q(keyCol)} limit ${limit}`);
    const cols = left.length ? Object.keys(left[0]) : [];
    let checked = 0;
    for (let i = 0; i < left.length; i += 1) {
      const a = left[i];
      const b = right.rows[i];
      if (!b) {
        report.diffs.push(`字节抽样 ${name}#${i}: pg 缺行`);
        continue;
      }
      for (const col of cols) {
        const av = a[col];
        const bv = b[col];
        if (av instanceof Uint8Array) {
          const ab = Buffer.from(av.buffer, av.byteOffset, av.byteLength);
          const bb = Buffer.isBuffer(bv) ? bv : Buffer.from(bv || []);
          if (Buffer.compare(ab, bb) !== 0) report.diffs.push(`字节抽样 ${name}#${i} ${col}: 不一致`);
        } else if (String(av) !== String(bv)) {
          if (!(av === null && bv === null)) report.diffs.push(`字节抽样 ${name}#${i} ${col}: ${JSON.stringify(av)} != ${JSON.stringify(bv)}`);
        }
      }
      checked += 1;
    }
    report.samples[name] = { ...(report.samples[name] || {}), bytesChecked: checked };
    log(`[bytes] ${name.padEnd(24)} ${checked} 行`);
  }
  await sampleBytes('vec_items_chunks', 'chunk_id', 2);
  await sampleBytes('vec_items_info', 'key', 10);
  await sampleBytes('vec_items_rowids', 'rowid', 2);
  await sampleBytes('vec_items_vector_chunks00', 'rowid', 2);

  if (report.diffs.length) {
    await client.query('ROLLBACK');
    report.status = 'failed';
    log(`[reconcile] 差异 ${report.diffs.length} 条，已回滚：`);
    for (const line of report.diffs.slice(0, 80)) log(`  - ${line}`);
    writeReport();
    log(`[report] ${REPORT_PATH}`);
    process.exitCode = 1;
  } else {
    await client.query('COMMIT');
    report.status = 'ok';
    log(`[reconcile] 28 表行数一致：sqlite=${totalSqlite} pg=${totalPg}，差异 0`);
    log(`[reconcile] 向量 ${report.vectors.pg.vec_items} 条（vec_map ${report.vectors.pg.vec_map}），抽样 ${vecChecked.length} 条余弦/逐元素一致`);
    const normalized = Object.entries(report.normalized);
    if (normalized.length) log(`[normalize] pg text 不收 NUL，已换成空格保长度：${normalized.map(([key, n]) => `${key}×${n}`).join('，')}`);
    log(`[report] ${REPORT_PATH}`);
  }
} catch (error) {
  try { await client.query('ROLLBACK'); } catch { /* 事务可能已结束 */ }
  await client.end().catch(() => {});
  fail(error instanceof Error ? error.message : String(error));
}

await client.end();
sqlite.close();
writeReport();
