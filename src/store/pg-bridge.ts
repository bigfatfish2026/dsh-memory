/**
 * pg 同步桥（2026-12-03，t-mx6yige1-mj9f）。
 *
 * 问题：DatabaseBackend 的方法全是同步的，pg 驱动是异步的。
 * 做法：worker_threads 里持一条 pg 连接；主线程把请求 postMessage 过去，
 * 然后用 SharedArrayBuffer + Atomics.wait 阻塞等结果。结果用 v8.serialize 编码，
 * 放得下就进共享内存，放不下（超过 CAP）就 worker 落临时文件、主线程读回并删掉。
 *
 * 约定：
 *   - 同一实例的调用天然串行（主线程一次只有一个同步调用在等），事务区间内
 *     所有语句都走 worker 里同一条连接，所以 BEGIN/COMMIT 能把它们包住；
 *   - 超时 = 杀掉当前 worker 重建（事务状态丢弃，调用方收到超时错误）；
 *   - worker 崩了没有回执，下一次调用等到超时才发现；`dead` 标志在进程退出后置位。
 */
import fs from 'node:fs';
import { Worker } from 'node:worker_threads';
import v8 from 'node:v8';

export interface PgBridgeConfig {
  host: string;
  port: number;
  database: string;
  user: string;
  password: string;
  schema: string;
}

export interface PgBridgeOptions {
  /** 单次调用等待上限（ms）。超时即杀 worker 重建。 */
  timeoutMs?: number;
  /** 共享内存容量；结果超过就走临时文件。 */
  capacity?: number;
}

const HEADER = 32;
const DEFAULT_TIMEOUT = 15000;
const DEFAULT_CAPACITY = 2 * 1024 * 1024;

export interface PgQueryResult {
  rows?: unknown[];
  changes?: number;
  lastInsertRowid?: number | null;
}

export class PgBridge {
  #config: PgBridgeConfig;
  #timeoutMs: number;
  #capacity: number;
  #worker: Worker | null = null;
  #sab: SharedArrayBuffer | null = null;
  #ctrl: Int32Array | null = null;
  #data: Uint8Array | null = null;
  #seq = 0;
  #dead = false;
  #closed = false;

  constructor(config: PgBridgeConfig, options: PgBridgeOptions = {}) {
    this.#config = config;
    this.#timeoutMs = Math.max(50, Number(options.timeoutMs) || DEFAULT_TIMEOUT);
    this.#capacity = Math.max(64 * 1024, Number(options.capacity) || DEFAULT_CAPACITY);
    this.#spawn();
  }

  get dead(): boolean { return this.#dead; }

  #spawn(): void {
    this.#sab = new SharedArrayBuffer(HEADER + this.#capacity);
    this.#ctrl = new Int32Array(this.#sab, 0, 8);
    this.#data = new Uint8Array(this.#sab, HEADER);
    const worker = new Worker(new URL('./pg-worker.js', import.meta.url), {
      workerData: { config: this.#config, sab: this.#sab },
    });
    worker.unref();
    worker.on('error', () => { this.#dead = true; });
    worker.on('exit', () => { this.#dead = true; });
    this.#worker = worker;
    this.#dead = false;
  }

  /** 杀掉当前 worker 重开一个：超时/卡死后自愈用。 */
  #respawn(): void {
    try { void this.#worker?.terminate(); } catch { /* 已退出 */ }
    this.#worker = null;
    this.#spawn();
  }

  /** 一次同步调用：method + params 发给 worker，等结果。 */
  call<T = unknown>(method: string, params?: unknown): T {
    if (this.#closed) throw new Error('pg bridge 已关闭');
    if (this.#dead || !this.#worker) throw new Error('pg worker 已退出');
    const ctrl = this.#ctrl!;
    const data = this.#data!;
    const id = ++this.#seq;
    const before = Atomics.load(ctrl, 0);
    this.#worker.postMessage({ id, method, params });
    const waited = Atomics.wait(ctrl, 0, before, this.#timeoutMs);
    if (waited === 'timed-out') {
      const dead = this.#dead;
      this.#respawn();
      throw new Error(`pg 调用超时（${method}，${this.#timeoutMs}ms${dead ? '，worker 已退出' : ''}）`);
    }
    const status = Atomics.load(ctrl, 1);
    const bytes = Atomics.load(ctrl, 2);
    const spilled = Atomics.load(ctrl, 3);
    let raw: Buffer;
    if (spilled) {
      const file = Buffer.from(data.subarray(0, bytes)).toString('utf8');
      try {
        raw = fs.readFileSync(file);
      } finally {
        try { fs.rmSync(file, { force: true }); } catch { /* 忽略 */ }
      }
    } else {
      raw = Buffer.from(data.subarray(0, bytes));
    }
    const payload = v8.deserialize(raw) as { ok: boolean; value?: unknown; error?: string };
    if (status !== 0 || !payload.ok) {
      throw new Error(payload.error || `pg 调用失败（${method}）`);
    }
    return payload.value as T;
  }

  query(sql: string, params: unknown[] = [], mode: 'all' | 'get' | 'run' = 'all'): PgQueryResult {
    return this.call<PgQueryResult>('query', { sql, params, mode });
  }

  exec(sql: string): void {
    this.call('exec', { sql });
  }

  tx(op: string, name?: string): void {
    this.call('tx', { op, name });
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    try { this.call('close'); } catch { /* worker 已经不在就算了 */ }
    try { void this.#worker?.terminate(); } catch { /* 忽略 */ }
    this.#worker = null;
  }
}

export function createPgBridge(config: PgBridgeConfig, options: PgBridgeOptions = {}): PgBridge {
  return new PgBridge(config, options);
}
