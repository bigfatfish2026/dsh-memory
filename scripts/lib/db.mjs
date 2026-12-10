/**
 * scripts/ 的 sqlite 与路径收口。
 *
 * 原来 30 个脚本各写一份 `new DatabaseSync(...)`，默认库路径也各自写死本机绝对路径。
 * 统一到这里：
 *   openDb(path?, opts?)      开库；path 省略时按环境变量/默认解析
 *   resolveDbPath(p?)         显式参数 → DSH_MEMORY_DB → 默认真库
 *   resolveMemoryRoot()       DSH_MEMORY_ROOT → cwd/memory
 *   resolveMemoryFile(name)   数据根目录下的文件
 *   resolveLogDir()           DSH_MEMORY_LOG_DIR → cwd/logs
 *   resolveLogFile(name)      日志目录下的文件
 *   resolveSessionsRoot()     DSH_SESSIONS_DIR → $DSH_HOME/sessions
 *   withTx(db, fn)            写事务（实现与 lib/shared/tx.js 同一份，不复制）
 *
 * 读脚本的护栏（rehearse / migrate-jsonl / split-path）要拿「默认真库」做比较时，
 * 用 DEFAULT_DB_PATH，不要用 resolveDbPath()——环境变量可以把它指到别处。
 *
 * 2026-12-02（t-mx5l0t0n-o5si）：开库改走 src/store/sqlite-backend.ts 的 sqlite 后端，
 * 脚本仍拿到裸 DatabaseSync（自己的 SQL 不动）。
 *
 * 2026-12-10（t-mxhbvp9q-4p9l）：openDb 改走 src/db/ 封装层，后端按 opts.backend /
 * DSH_MEMORY_BACKEND / auto 选（auto = pg.env 可读且能连 127.0.0.1:5433/dsh 就走 pg，
 * 否则回退 sqlite）。返回 Db 形状（prepare/exec/close/transaction/isTransaction，
 * statement 带 get/all/run/iterate），43 个调用点一行不改。方言差异全在
 * src/db/sql-translate.ts + pragma.ts + compat.ts，见 plans 的批次 0 方言表。
 */
import { openDb as openDbOf, locationOf } from '../../lib/db/factory.js';
import { createSqliteBackend } from '../../lib/store/sqlite-backend.js';
import { createPgBackend } from '../../lib/store/pg-backend.js';
import { DEFAULT_PG_MIRROR } from '../../lib/store/pg-mirror.js';
import os from 'node:os';
import path from 'node:path';

export { withTransaction as withTx } from '../../lib/shared/tx.js';
export { locationOf };

const trimmed = (value) => String(value ?? '').trim();

/** 数据根目录：DSH_MEMORY_ROOT，缺省 cwd/memory。 */
export function resolveMemoryRoot() {
  return trimmed(process.env.DSH_MEMORY_ROOT) || path.resolve(process.cwd(), 'memory');
}

/** 数据根目录下的一个文件。 */
export function resolveMemoryFile(name) {
  return path.join(resolveMemoryRoot(), name);
}

/** 日志目录：DSH_MEMORY_LOG_DIR，缺省 cwd/logs。 */
export function resolveLogDir() {
  return trimmed(process.env.DSH_MEMORY_LOG_DIR) || path.resolve(process.cwd(), 'logs');
}

/** 日志目录下的一个文件。 */
export function resolveLogFile(name) {
  return path.join(resolveLogDir(), name);
}

/** 会话记录根目录：DSH_SESSIONS_DIR，缺省 $DSH_HOME/sessions。 */
export function resolveSessionsRoot() {
  const home = trimmed(process.env.DSH_HOME) || path.join(os.homedir(), '.dsh');
  return trimmed(process.env.DSH_SESSIONS_DIR) || path.join(home, 'sessions');
}

/**
 * 护栏用的「默认真库」：只认 DSH_MEMORY_ROOT，不认 DSH_MEMORY_DB，
 * 免得环境变量把护栏比较的两边指成同一个路径。
 */
export const DEFAULT_DB_PATH = path.join(
  trimmed(process.env.DSH_MEMORY_ROOT) || path.resolve(process.cwd(), 'memory'),
  'memory.db',
);

/** 库路径：显式参数优先，其次 DSH_MEMORY_DB，最后默认真库。 */
export function resolveDbPath(p = null) {
  const explicit = p === undefined || p === null ? '' : String(p).trim();
  if (explicit) return explicit;
  const fromEnv = String(process.env.DSH_MEMORY_DB || '').trim();
  return fromEnv || DEFAULT_DB_PATH;
}

/**
 * 开库：opts 原样透传（readOnly / allowExtension / timeout / backend / pg）。
 * 后端选路在 src/db/factory.ts：auto 探测 pg，失败回退 sqlite；sqlite 文件不存在
 * 直接抛「记忆库不存在」，不建空库。
 */
export function openDb(p = null, opts = {}) {
  return openDbOf(p, opts);
}

const SQL_IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

/**
 * 按存储后端开库（2026-12-03，t-mx7jduly-g1nv）：事实源已切 pg，维护脚本不能再默认 sqlite。
 *
 *   openMemoryBackend({ backend: 'sqlite' })  旧行为，等价 openDb(resolveDbPath())
 *   openMemoryBackend({ backend: 'pg' })      createPgBackend().connect()，拿到 DatabaseSync 形状的同步壳
 *
 * 返回 { kind, location, db, columnNames(table), integrity(), close() }：
 * 把「后端差异」收在这一处，脚本里的 SQL 仍按 sqlite 的 ? 占位符写
 * （pg 同步壳自己换 $n，见 src/store/pg-backend.ts:95-109）。
 * 连接参数默认复用 pg-mirror 的 DEFAULT_PG_MIRROR（与 profile 的 memory.pg 段同值）。
 */
export function openMemoryBackend(options = {}) {
  const kind = String(options.backend ?? 'sqlite').trim().toLowerCase();
  if (kind === 'pg') {
    const pgOptions = options.pg ?? {};
    const schema = String(pgOptions.schema ?? DEFAULT_PG_MIRROR.schema);
    const backend = createPgBackend({
      host: pgOptions.host ?? DEFAULT_PG_MIRROR.host,
      port: pgOptions.port ?? DEFAULT_PG_MIRROR.port,
      database: pgOptions.database ?? DEFAULT_PG_MIRROR.database,
      user: pgOptions.user ?? DEFAULT_PG_MIRROR.user,
      schema,
      passwordFile: pgOptions.passwordFile ?? DEFAULT_PG_MIRROR.passwordFile,
      timeoutMs: pgOptions.timeoutMs,
    });
    const db = backend.connect();
    return {
      kind: 'pg',
      location: backend.location,
      db,
      /** pg 连接不带 search_path（pg-worker 建 Client 时没设），SQL 里的表名一律过这里。 */
      table: (table) => {
        if (!SQL_IDENT.test(String(table)) || !SQL_IDENT.test(schema)) throw new Error(`非法表名：${table}`);
        return `"${schema}"."${table}"`;
      },
      columnNames: (table) => backend.columnNames(table),
      integrity: () => backend.integrityCheck(),
      close: () => backend.close(),
    };
  }
  if (kind !== 'sqlite') throw new Error(`未知存储后端：${kind}（只认 sqlite / pg）`);
  const dbPath = resolveDbPath(options.dbPath ?? null);
  const db = openDb(dbPath);
  return {
    kind: 'sqlite',
    location: dbPath,
    db,
    table: (table) => {
      if (!SQL_IDENT.test(String(table))) throw new Error(`非法表名：${table}`);
      return table;
    },
    columnNames: (table) => {
      if (!SQL_IDENT.test(String(table))) throw new Error(`非法表名：${table}`);
      return db.prepare(`PRAGMA table_info(${table})`).all().map((c) => String(c.name));
    },
    integrity: () => String(db.prepare('PRAGMA integrity_check').get()?.integrity_check || ''),
    close: () => db.close(),
  };
}
