/**
 * pg 事实源 → sqlite 快照文件（2026-12-10，t-mxhgfx00-6i60 批次 3b）。
 *
 * pg 没有 sqlite 在线备份那一套；每日备份（src/sleep/backup.ts）与分片快照
 * （src/split-pass.ts）要的是一份「拿 sqlite 能直接打开」的落盘产物，所以统一调
 * `scripts/export-pg-snapshot.mjs`（实现在 scripts/lib/snapshot.mjs，批次 2 建的，
 * 表清单/主键/唯一索引/vec0 都在那边维护）。这里不复制导出逻辑，只负责三件事：
 *   1. 定位脚本（lib/store → 插件根 scripts/）；
 *   2. 清掉同名旧产物（.db / -wal / -shm）再导；
 *   3. 等子进程退出，校验文件非空，失败把 stderr 尾巴带回去。
 *
 * 为什么走子进程而不是在本进程里导：导出要用 sqlite-vec 扩展和一张张表的游标，
 * 放在 sleep 链路里会跟写库抢同一个事件循环；子进程导完就退，进程内不留第二个
 * sqlite 连接。产物是 sqlite 文件（含 vec0 向量表），恢复口径与切 pg 前的备份一致。
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

/** 一次快照的产物信息：路径、字节数、耗时（ms）。 */
export interface PgSnapshotResult {
  path: string;
  bytes: number;
  ms: number;
}

/** 快照 CLI：lib/store → ../../scripts，src 下跑也是同一相对位置。 */
export function pgSnapshotScriptPath(): string {
  return path.join(import.meta.dirname, '../../scripts/export-pg-snapshot.mjs');
}

/** 清掉目标文件与 sqlite sidecar，别让上一次的 -wal 混进新快照。 */
function removeDbFiles(file: string): void {
  for (const suffix of ['', '-wal', '-shm']) {
    const target = `${file}${suffix}`;
    try { if (fs.existsSync(target)) fs.rmSync(target); } catch { /* 产物目录不可写会在后面报 */ }
  }
}

/**
 * 导一份 pg 快照到 dstPath。
 * @param dstPath sqlite 产物路径（会覆盖同名文件）
 * @param options vectors 默认 true（备份要能恢复向量）；timeoutMs 默认 10 分钟
 */
export async function writePgSnapshot(dstPath: string, options: { vectors?: boolean; timeoutMs?: number } = {}): Promise<PgSnapshotResult> {
  const script = pgSnapshotScriptPath();
  if (!fs.existsSync(script)) throw new Error(`pg 快照脚本不在：${script}`);
  const target = path.resolve(dstPath);
  fs.mkdirSync(path.dirname(target), { recursive: true });
  removeDbFiles(target);
  const args = [script, '--out', target];
  if (options.vectors === false) args.push('--no-vectors');
  const timeoutMs = Math.max(1000, Number(options.timeoutMs) || 10 * 60 * 1000);
  const started = Date.now();
  const stderr: string[] = [];
  const child = spawn(process.execPath, args, { stdio: ['ignore', 'ignore', 'pipe'], env: process.env });
  child.stderr?.on('data', (chunk) => {
    stderr.push(String(chunk));
    if (stderr.length > 40) stderr.shift();
  });
  const timer = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* 已经退了 */ } }, timeoutMs);
  let code: number | null = null;
  try {
    code = await new Promise<number | null>((resolve, reject) => {
      child.on('error', reject);
      child.on('close', (value) => resolve(value));
    });
  } finally {
    clearTimeout(timer);
  }
  if (code !== 0) {
    const tail = stderr.join('').trim().split('\n').slice(-3).join(' / ');
    throw new Error(`pg 快照失败 rc=${code}：${tail || '无输出'}`);
  }
  if (!fs.existsSync(target)) throw new Error(`pg 快照没落盘：${target}`);
  const bytes = fs.statSync(target).size;
  if (!bytes) throw new Error(`pg 快照是空文件：${target}`);
  return { path: target, bytes, ms: Date.now() - started };
}
