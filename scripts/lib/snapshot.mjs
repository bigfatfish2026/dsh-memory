/**
 * pg 事实源 → sqlite 快照（2026-12-10，t-mxhelkb9-vyb7 批次 2）。
 *
 * 背景：memory.db 文件已删，replay / bench / check 这些「先拷一份副本再开」的脚本
 * 再去 fs.copyFileSync(生产库) 会直接 ENOENT。这里补一条快照链，副本来源换成 pg：
 *
 *   exportPgSnapshot(outPath, { vectors })  pg 整表导出成 sqlite 文件（28 张表，见 MIRROR_TABLES）
 *   materializeReplica(src, dst, opts)       src 文件存在就照旧拷（连带 -wal/-shm），
 *                                            不存在就从 pg 导一份。
 *
 * 表清单与主键跟镜像链共用 MIRROR_TABLES 一份，别在这里另写表名。
 * 列类型按 pg 的 data_type 粗映射（脚本只用读，精度够）：
 *   bigint / integer / smallint / boolean → INTEGER
 *   double precision / real / numeric     → REAL
 *   bytea / USER-DEFINED（pgvector vector）→ BLOB
 *   其余（text / json …）                 → TEXT
 *
 * vec_items.embedding 在 pg 是 pgvector 文本（`[0.1,…]`），落到 sqlite 时转 float32 小端 BLOB。
 * sqlite 侧 vec_items 必须建成 vec0 虚拟表（src/store/kysely-sqlite.ts 的向量搜索用
 * `WHERE embedding MATCH ? AND k = ?` + `v.distance`，普通表没有这两样）；vec0 的 shadow 表
 * 由模块自己维护，不再从 pg 抄（pg 侧镜像的是 sqlite 的 shadow 结构，照抄会与新建虚拟表打架）。
 */
import fs from 'node:fs';
import path from 'node:path';
import { MIRROR_TABLES } from '../../lib/store/pg-mirror.js';
import { openDb, resolveDbPath } from './db.mjs';

/** vec0 虚拟表自己维护的 shadow 表（导出时跳过，别和模块打架）。 */
const VEC0_SHADOW = new Set(['vec_items_chunks', 'vec_items_info', 'vec_items_rowids', 'vec_items_vector_chunks00']);

/** vec0 扩展路径：与 src/store/sqlite-backend.ts 的 findVecExtension 同口径（仓库根 / cwd 两处）。 */
function findVecExtension() {
  const candidates = [
    path.join(import.meta.dirname, '../../node_modules/sqlite-vec-linux-arm64/vec0.so'),
    path.join(process.cwd(), 'node_modules/sqlite-vec-linux-arm64/vec0.so'),
  ];
  return candidates.find((candidate) => fs.existsSync(candidate)) || '';
}

/** 向量相关表：--no-vectors / { vectors:false } 时跳过（replay 脚本大多用不到，省 100+MB）。 */
const VECTOR_TABLES = new Set([
  'vec_items',
  'vec_map',
  'vec_items_chunks',
  'vec_items_info',
  'vec_items_rowids',
  'vec_items_vector_chunks00',
]);

const ident = (name) => `"${String(name).replace(/"/g, '""')}"`;

function sqliteTypeOf(pgType) {
  const type = String(pgType || '').toLowerCase();
  if (/^(bigint|integer|smallint|boolean)$/.test(type)) return 'INTEGER';
  if (/^(double precision|real|numeric|decimal)/.test(type)) return 'REAL';
  if (type === 'bytea' || type === 'user-defined') return 'BLOB';
  return 'TEXT';
}

/** pgvector 文本 / Buffer → float32 小端 BLOB（sqlite vec0 的 embedding 口径）。 */
function embeddingBlob(value) {
  if (value instanceof Uint8Array) return value;
  const text = String(value ?? '').trim();
  if (!text) return null;
  const nums = JSON.parse(text);
  const floats = new Float32Array(nums);
  return Buffer.from(floats.buffer, floats.byteOffset, floats.byteLength);
}

/** pg 侧向量的维度：取第一行 embedding 的文本长度（pgvector 文本 `[a,b,…]`）。 */
function vectorDimOf(pg) {
  try {
    const row = pg.prepare('SELECT "embedding" AS embedding FROM "vec_items" LIMIT 1').get();
    if (!row) return 0;
    const text = String(row.embedding ?? '').trim();
    return text ? JSON.parse(text).length : 0;
  } catch {
    return 0;
  }
}

/** sqlite 侧绑定值：boolean 折 0/1，其余原样（Buffer/Uint8Array 直接当 BLOB）。 */
function bindValue(value) {
  if (typeof value === 'boolean') return value ? 1 : 0;
  return value ?? null;
}

function removeDbFiles(file) {
  for (const suffix of ['', '-wal', '-shm']) {
    const target = `${file}${suffix}`;
    if (fs.existsSync(target)) fs.rmSync(target);
  }
}

/** 只清 -wal/-shm（库文件本身留着）。 */
function removeSidecars(file) {
  for (const suffix of ['-wal', '-shm']) {
    const target = `${file}${suffix}`;
    if (fs.existsSync(target)) fs.rmSync(target);
  }
}

/**
 * pg 侧带 WHERE 的部分索引（PRAGMA 映射的 index_list 不返回 predicate 文本，只能查 pg_indexes）。
 * 部分唯一索引不能照搬成整表 UNIQUE：pg 里同一组列可以有旧 status 的多行历史，
 * 搬成整表唯一会把导出直接撞死（person_relations 的 uq_rel_live 就是这种）。
 */
function partialIndexNamesOf(pg, table) {
  try {
    const rows = pg.prepare(
      'SELECT indexname AS name, indexdef AS def FROM pg_indexes WHERE schemaname = current_schema() AND tablename = ?',
    ).all(table);
    return new Set(rows.filter((row) => /\bWHERE\b/i.test(String(row.def))).map((row) => String(row.name)));
  } catch {
    return new Set();
  }
}

/**
 * pg 侧带 WHERE 的部分唯一索引，pg 的 indexdef 是 pg 方言（USING btree / ::text / ARRAY[…]），
 * 照抄进 sqlite 语法不通；按 sqlite 侧建索引的原句各写一份。源头：
 *   scripts/apply-entity-surface.mjs:65（uq_entity_merge_src）
 *   scripts/apply-person-schema.mjs:114（uq_rel_live）
 * 只在 pg 里确实存在同名索引时才建，pg 侧删了索引这里不凭空补。
 */
const PARTIAL_UNIQUE_INDEXES = {
  entity_merge: [
    {
      name: 'uq_entity_merge_src',
      sql: 'CREATE UNIQUE INDEX "uq_entity_merge_src" ON "entity_merge"("src_entity") WHERE "undone_at" = \'\'',
    },
  ],
  person_relations: [
    {
      name: 'uq_rel_live',
      sql: 'CREATE UNIQUE INDEX "uq_rel_live" ON "person_relations"'
        + '("src_entity_id", COALESCE("dst_entity_id", -1), COALESCE("dst_label", \'\'), "kind", "scope")'
        + ' WHERE "valid_to" = \'\' AND "status" IN (\'active\', \'pending\')',
    },
  ],
};

/** pg 里这个索引在不在（部分索引没搬进快照就是因为之前整表唯一会把历史行撞死）。 */
function pgHasIndex(pg, name) {
  try {
    return Boolean(pg.prepare('SELECT 1 AS ok FROM pg_indexes WHERE schemaname = current_schema() AND indexname = ? LIMIT 1').get(name));
  } catch {
    return false;
  }
}

/** pg 侧某表的唯一索引列组合（PRAGMA 映射已把 index_list/index_info 翻成 pg_catalog 查询）。 */
function uniqueIndexesOf(pg, table, names) {
  const out = [];
  const partial = partialIndexNamesOf(pg, table);
  try {
    const list = pg.prepare(`PRAGMA index_list(${table})`).all();
    for (const index of list) {
      if (Number(index.unique) !== 1) continue;
      if (String(index.origin || '') === 'pk') continue;
      if (partial.has(String(index.name))) continue;
      // PRAGMA index_info → pg_catalog 的翻译会按 indkey 展开，同一列可能重复出现，去重保序。
      const cols = [...new Set(pg.prepare(`PRAGMA index_info(${index.name})`).all().map((row) => String(row.name)))];
      if (cols.length && cols.every((col) => names.includes(col))) out.push(cols);
    }
  } catch {
    /* 拿不到唯一索引就只建主键；脚本能读，写侧 upsert 可能退化，导出日志里看得出来 */
  }
  return out;
}

/**
 * 把 pg（openDb 的默认事实源，schema 同 DSH_MEMORY_PG_SCHEMA）整表导出成一个 sqlite 文件。
 * @param {string} outPath 目标 sqlite 路径（覆盖写）
 * @param {{vectors?: boolean, log?: Function}} [options] vectors 默认 true
 * @returns {{path:string, tables:number, rows:number, vectors:boolean}}
 */
export function exportPgSnapshot(outPath, options = {}) {
  const includeVectors = options.vectors !== false;
  const log = options.log ?? (() => {});
  const target = path.resolve(outPath);
  fs.mkdirSync(path.dirname(target), { recursive: true });
  removeDbFiles(target);
  // 先落一个空文件：openDb 的 sqlite 分支对不存在的库直接抛「记忆库不存在」，不静默建空库，
  // 这里的空文件是本函数自己的产物，语义上不是「空库当真库」。
  fs.writeFileSync(target, '');

  const pg = openDb(null, { backend: 'pg', readOnly: true });
  const out = openDb(target, { backend: 'sqlite', allowExtension: true });
  let tables = 0;
  let rowsTotal = 0;
  try {
    out.exec('PRAGMA journal_mode = WAL');
    out.exec('PRAGMA synchronous = NORMAL');
    const vecDim = includeVectors ? vectorDimOf(pg) : 0;
    if (includeVectors) {
      const ext = findVecExtension();
      if (!ext || typeof out.loadExtension !== 'function') throw new Error('找不到 vec0 扩展，导不了向量表');
      out.loadExtension(ext);
    }
    for (const spec of MIRROR_TABLES) {
      if (!includeVectors && VECTOR_TABLES.has(spec.name)) continue;
      if (includeVectors && VEC0_SHADOW.has(spec.name)) continue;
      let cols;
      try {
        cols = pg.prepare(`PRAGMA table_info(${spec.name})`).all();
      } catch (error) {
        log(`[snapshot] 跳过 ${spec.name}：读列失败（${error?.message || error}）`);
        continue;
      }
      if (!cols.length) {
        log(`[snapshot] 跳过 ${spec.name}：pg 侧没有这张表`);
        continue;
      }
      const names = cols.map((c) => String(c.name));
      const types = new Map(cols.map((c) => [String(c.name), String(c.type || '')]));
      if (spec.name === 'vec_items') {
        // 距离度量跟生产 sqlite 一致（老库 DDL：vec0(embedding float[1024] distance_metric=cosine)），
        // 否则 sqlite 侧 similarity 是 1-L2、pg 侧是 1-cosine，check-kysely 的向量对照会假报差异。
        out.exec(`CREATE VIRTUAL TABLE "vec_items" USING vec0(embedding float[${vecDim}] distance_metric=cosine)`);
        const rows = pg.prepare('SELECT "rowid" AS rowid, "embedding" AS embedding FROM "vec_items"').all();
        const insert = out.prepare('INSERT INTO "vec_items" ("rowid", "embedding") VALUES (?, ?)');
        out.transaction(() => {
          // vec0 只认 BigInt 绑定的 rowid（src/store/sqlite-backend.ts:1601 同口径），number 会报
          // 「Only integers are allows for primary key values on vec_items」。
          for (const row of rows) insert.run(BigInt(row.rowid), embeddingBlob(row.embedding));
        });
        tables += 1;
        rowsTotal += rows.length;
        log(`[snapshot] ${spec.name.padEnd(28)} ${rows.length}（vec0 dim=${vecDim}）`);
        continue;
      }
      const pk = spec.pk.filter((key) => names.includes(key));
      const defs = names.map((name) => (name === 'embedding'
        ? `${ident(name)} BLOB`
        : `${ident(name)} ${sqliteTypeOf(types.get(name))}`));
      const singleIntPk = pk.length === 1 && sqliteTypeOf(types.get(pk[0])) === 'INTEGER';
      if (singleIntPk) {
        const at = names.indexOf(pk[0]);
        defs[at] += ' PRIMARY KEY';
      } else if (pk.length) {
        defs.push(`PRIMARY KEY (${pk.map(ident).join(', ')})`);
      }
      // 唯一约束要跟着搬：写侧脚本用 ON CONFLICT(列) 做 upsert，缺了唯一索引会报
      // 「ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint」。
      for (const cols of uniqueIndexesOf(pg, spec.name, names)) {
        if (cols.length === pk.length && cols.every((c, i) => c === pk[i])) continue;
        defs.push(`UNIQUE (${cols.map(ident).join(', ')})`);
      }
      out.exec(`CREATE TABLE ${ident(spec.name)} (${defs.join(', ')})`);

      const rows = pg.prepare(`SELECT ${names.map(ident).join(', ')} FROM ${ident(spec.name)}`).all();
      if (rows.length) {
        const insert = out.prepare(
          `INSERT INTO ${ident(spec.name)} (${names.map(ident).join(', ')}) VALUES (${names.map(() => '?').join(', ')})`,
        );
        out.transaction(() => {
          for (const row of rows) {
            insert.run(...names.map((name) => (name === 'embedding'
              ? embeddingBlob(row[name])
              : bindValue(row[name]))));
          }
        });
      }
      // 部分唯一索引（WHERE …）单独补：建在数据落完之后，存量行不满足约束会当场报错，
      // 不静默产出一份「看着像生产其实缺约束」的副本。
      for (const index of PARTIAL_UNIQUE_INDEXES[spec.name] || []) {
        if (!pgHasIndex(pg, index.name)) continue;
        out.exec(index.sql);
      }
      tables += 1;
      rowsTotal += rows.length;
      log(`[snapshot] ${spec.name.padEnd(28)} ${rows.length}`);
    }
    out.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    out.exec('PRAGMA journal_mode = delete');
    const integrity = String(out.prepare('PRAGMA integrity_check').get()?.integrity_check ?? '');
    if (integrity !== 'ok') throw new Error(`快照 integrity_check=${integrity}`);
  } finally {
    out.close();
    pg.close();
  }
  removeSidecars(target);
  if (!fs.existsSync(target)) throw new Error(`快照文件没落盘：${target}`);
  log(`[snapshot] ${target} 完成：${tables} 表 ${rowsTotal} 行（vectors=${includeVectors}）`);
  return { path: target, tables, rows: rowsTotal, vectors: includeVectors };
}

const DEFAULT_SCHEMA_LABEL = String(process.env.DSH_MEMORY_PG_SCHEMA || '').trim() || 'memory';

/**
 * 造一份 sqlite 副本：
 *   - src 是现存文件（老 sqlite 备份 / --db 指定）→ 照旧 copyFileSync，连带 -wal/-shm；
 *   - src 不存在（memory.db 已删）→ 从 pg 导一份快照到 dst。
 * @param {string} sourcePath 生产库路径；空则取 resolveDbPath()
 * @param {string} targetPath 副本路径
 */
export function materializeReplica(sourcePath, targetPath, options = {}) {
  const src = path.resolve(String(sourcePath || '').trim() || resolveDbPath());
  const dst = path.resolve(String(targetPath));
  fs.mkdirSync(path.dirname(dst), { recursive: true });
  removeDbFiles(dst);
  if (fs.existsSync(src) && src !== dst) {
    fs.copyFileSync(src, dst);
    for (const suffix of ['-wal', '-shm']) {
      if (fs.existsSync(`${src}${suffix}`)) fs.copyFileSync(`${src}${suffix}`, `${dst}${suffix}`);
    }
    return { from: 'sqlite', source: src, path: dst };
  }
  const info = exportPgSnapshot(dst, options);
  return { from: 'pg', source: `pg:${DEFAULT_SCHEMA_LABEL}`, path: dst, ...info };
}
