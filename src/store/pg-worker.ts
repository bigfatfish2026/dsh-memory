/**
 * pg 同步桥的 worker 侧：持一条 pg 连接，按主线程请求执行，结果写回共享内存。
 * 单独成文件是因为 tsdown 是逐文件 unbundle，lib/store/pg-worker.js 会原样产出。
 */
import fs from 'node:fs';
import v8 from 'node:v8';
import { parentPort, workerData } from 'node:worker_threads';
import pg from 'pg';

interface WorkerBoot {
  config: { host: string; port: number; database: string; user: string; password: string; schema: string };
  sab: SharedArrayBuffer;
}

const { config, sab } = workerData as WorkerBoot;
const ctrl = new Int32Array(sab, 0, 8);
const data = new Uint8Array(sab, 32);
const CAP = data.byteLength;

// int8 在 pg 读回字符串，sqlite 侧是 number；这里统一成 number，调用方不用关心后端。
// 超过 2^53 的整数转 number 会静默失真（9007199254740993 → …992），超界保留字符串原样：
// 调用方要精确比较时按字符串比，要算术时自己转 BigInt（当前数据最大 rowSeq 26383、ts 1.7e12，不触发）。
pg.types.setTypeParser(20, (value: string) => {
  const n = Number(value);
  return Number.isSafeInteger(n) ? n : value;
});

let client: pg.Client | null = null;
let closing = false;

function toParam(value: unknown): unknown {
  if (value instanceof Uint8Array && !Buffer.isBuffer(value)) return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  return value;
}

function toParams(params: unknown[]): unknown[] {
  return params.map(toParam);
}

async function ensure(): Promise<pg.Client> {
  if (client) return client;
  const next = new pg.Client({
    host: config.host,
    port: config.port,
    database: config.database,
    user: config.user,
    password: config.password,
    // 同步壳里还有未迁移的裸 SQL（split_item / merge_op 入队、实体粗路径），表名不带 schema；
    // 连接级 search_path 指到配置的 schema，末尾保留 public 供 pgvector 类型/运算符解析。
    // 与 store/kysely-pg.ts 的连接池配置同口径（2026-12-03：pending_ops relation 不存在）。
    options: `-c search_path=${identifier(config.schema)},public`,
  });
  await next.connect();
  client = next;
  return next;
}

function identifier(name: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) throw new Error(`非法标识符：${name}`);
  return `"${name}"`;
}

async function run(method: string, params: unknown): Promise<unknown> {
  const input = (params ?? {}) as Record<string, unknown>;
  switch (method) {
    case 'ping':
      return input;
    case 'sleep':
      await new Promise((resolve) => setTimeout(resolve, Number(input.ms) || 0));
      return true;
    case 'crash':
      process.exit(7);
      return null;
    case 'close':
      closing = true;
      if (client) { await client.end().catch(() => undefined); client = null; }
      return true;
    case 'connect': {
      const c = await ensure();
      return { ok: true, database: config.database, schema: config.schema, pid: (c as unknown as { processID?: number }).processID ?? null };
    }
    case 'query': {
      const c = await ensure();
      const sql = String(input.sql);
      const values = toParams(Array.isArray(input.params) ? input.params as unknown[] : []);
      const result = await c.query(sql, values);
      const mode = String(input.mode || 'all');
      if (mode === 'run') {
        return { changes: result.rowCount ?? 0, lastInsertRowid: null };
      }
      if (mode === 'get') return { rows: result.rows[0] ?? null };
      return { rows: result.rows };
    }
    case 'exec': {
      const c = await ensure();
      await c.query(String(input.sql));
      return true;
    }
    case 'tx': {
      const c = await ensure();
      const op = String(input.op);
      const name = input.name === undefined ? '' : String(input.name);
      if (op === 'begin') await c.query('BEGIN');
      else if (op === 'commit') await c.query('COMMIT');
      else if (op === 'rollback') await c.query('ROLLBACK');
      else if (op === 'savepoint') await c.query(`SAVEPOINT ${identifier(name)}`);
      else if (op === 'release') await c.query(`RELEASE SAVEPOINT ${identifier(name)}`);
      else if (op === 'rollbackTo') await c.query(`ROLLBACK TO SAVEPOINT ${identifier(name)}`);
      else throw new Error(`未知事务操作：${op}`);
      return true;
    }
    case 'introspect': {
      const c = await ensure();
      const kind = String(input.kind);
      const name = String(input.name);
      const schema = identifier(config.schema);
      if (kind === 'table') {
        const r = await c.query(
          'select 1 as ok from information_schema.tables where table_schema=$1 and table_name=$2 limit 1',
          [config.schema, name],
        );
        return { ok: (r.rowCount ?? 0) > 0 };
      }
      if (kind === 'columns') {
        const r = await c.query(
          'select column_name from information_schema.columns where table_schema=$1 and table_name=$2 order by ordinal_position',
          [config.schema, name],
        );
        return { rows: r.rows.map((row: { column_name: string }) => ({ name: row.column_name })) };
      }
      if (kind === 'table_sql') {
        return { value: null, schema };
      }
      throw new Error(`未知 introspect：${kind}`);
    }
    default:
      throw new Error(`未知 worker 方法：${method}`);
  }
}

function respond(id: number, ok: boolean, value: unknown): void {
  const buf = v8.serialize(ok ? { ok: true, value } : { ok: false, error: String(value) });
  if (buf.length <= CAP) {
    data.set(buf);
    Atomics.store(ctrl, 2, buf.length);
    Atomics.store(ctrl, 3, 0);
  } else {
    const file = `/tmp/pg-bridge-${process.pid}-${id}.bin`;
    fs.writeFileSync(file, buf);
    const pathBuf = Buffer.from(file, 'utf8');
    data.set(pathBuf);
    Atomics.store(ctrl, 2, pathBuf.length);
    Atomics.store(ctrl, 3, 1);
  }
  Atomics.store(ctrl, 1, ok ? 0 : 1);
  Atomics.store(ctrl, 0, id);
  Atomics.notify(ctrl, 0);
}

parentPort?.on('message', (msg: { id: number; method: string; params?: unknown }) => {
  void (async () => {
    try {
      const value = await run(msg.method, msg.params);
      if (msg.method === 'close' || closing) {
        respond(msg.id, true, value);
        setTimeout(() => process.exit(0), 20);
        return;
      }
      respond(msg.id, true, value);
    } catch (error) {
      respond(msg.id, false, (error as { message?: string })?.message || String(error));
    }
  })();
});
