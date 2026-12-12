/**
 * 真库"有没有被写"的逻辑指纹（2026-11-05 t-fix-first-run）。
 *
 * 为什么不看文件 sha：sqlite 库是 WAL 模式（新写先落 memory.db-wal，主文件可以一动不动；
 * TRUNCATE checkpoint 抢不到锁，拷出来的 sha 也不代表「这一刻没人写」），而事实源切 pg 之后
 * 根本没有库文件可哈希。两种后端都只认逻辑数字：READONLY 连接里开一个读事务，一次取完
 * memories 行数 / vec_map 行数 / max(rowSeq) / ingest_files / pending_ops / discards 行数
 * （pg 用同一组 SQL，脚本传 sqlite 快照时也走这里）。
 *
 * 注意：数字变了不一定是我们写的——常驻 qqbot 也在写同一个库。diff 要把变了哪几个
 * 字段打出来，操作者自己判断是谁的手笔。
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import { createSqliteBackend } from './store/sqlite-backend.js';

/** 要比的计数列；缺表记 null，别把"表不存在"当成"0 行"糊过去。 */
export const LOGICAL_COUNTS: ReadonlyArray<readonly [string, string | null]> = [
  // memories 行数走仓储（SQL 在 src/repository/memory/sql.ts），null = 不用通用 rowCount。
  ['memories', null],
  ['vec_map', 'SELECT count(*) AS n FROM vec_map'],
  ['ingest_files', 'SELECT count(*) AS n FROM ingest_files'],
  ['pending_ops', 'SELECT count(*) AS n FROM pending_ops'],
  ['discards', 'SELECT count(*) AS n FROM discards'],
];

const DIFF_KEYS = ['memories', 'vec_map', 'maxRowSeq', 'ingest_files', 'pending_ops', 'discards'];

/** 一次逻辑指纹的产物：计数列为 number，表不存在为 null，打不开时只有 path + error。 */
export interface LogicalFingerprint {
  path: string;
  error?: string;
  memories?: number | null;
  vec_map?: number | null;
  ingest_files?: number | null;
  pending_ops?: number | null;
  discards?: number | null;
  maxRowSeq?: number | null;
  canonical?: string;
  digest?: string;
  [key: string]: unknown;
}

/** 单个文件层的参考信息（只打印、不判定）。 */
export interface FileInfo {
  path: string;
  [key: string]: unknown;
}

/**
 * 取一次逻辑指纹。打不开就返回 {error}，绝不退回文件 sha 假装成功。
 * @param file 库路径
 */
export function logicalFingerprint(file: string): LogicalFingerprint {
  const backend = createSqliteBackend({ dbPath: file, readOnly: true, pragmas: false });
  try {
    const out: LogicalFingerprint = { path: file };
    // 一个读事务里取完几个数，避免"取到一半有人写了"取成拼接货
    backend.readTransaction(() => {
      for (const [key, sql] of LOGICAL_COUNTS) {
        try {
          out[key] = sql === null ? backend.memories.count() : backend.meta.rowCount(key);
        } catch {
          out[key] = null;
        }
      }
      try {
        out.maxRowSeq = backend.tableExists('memories') && backend.memories.count() > 0 ? backend.meta.maxRowSeq() : null;
      } catch {
        out.maxRowSeq = null;
      }
    });
    out.canonical = `${LOGICAL_COUNTS.map(([key]) => `${key}=${out[key]}`).join(' ')} maxRowSeq=${out.maxRowSeq}`;
    out.digest = crypto.createHash('sha256').update(out.canonical).digest('hex').slice(0, 16);
    return out;
  } catch (error) {
    return { path: file, error: String((error as { message?: unknown })?.message || error) };
  } finally {
    backend.close();
  }
}

/**
 * 逐字段列出差异；空数组 = 逻辑上没动。取不到指纹时返回一条说明，调用方据此判失败。
 */
export function diffFingerprint(before: LogicalFingerprint, after: LogicalFingerprint): string[] {
  if (before?.error || after?.error) return [`无法比对：${before?.error || after?.error}`];
  return DIFF_KEYS.filter((key) => before[key] !== after[key]).map((key) => `${key}: ${before[key]} → ${after[key]}`);
}

/**
 * 文件层面的参考信息（主库 / -wal / -shm 的大小和 mtime），只打印、不判定。
 * sqlite 专有：pg 下没有这三个文件，取不到就是 null。
 * @param file
 */
export function fileInfo(file: string): FileInfo {
  const info: FileInfo = { path: file };
  for (const [key, target] of [['db', file], ['wal', `${file}-wal`], ['shm', `${file}-shm`]]) {
    try {
      const st = fs.statSync(target);
      info[key] = { size: st.size, mtimeMs: Math.round(st.mtimeMs) };
    } catch {
      info[key] = null;
    }
  }
  return info;
}
