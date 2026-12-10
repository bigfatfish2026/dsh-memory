/**
 * 备份记忆到 cfg.backupDir（2026-12-10 批次 3b 按后端分流）。
 *
 *   - sqlite：memory.db 走 SQLite 在线备份 API（store.backupTo），memories.jsonl 冻结副本一起拷；
 *   - pg：storePath/memory.db 文件本来就不存在（事实源已切 pg），不能再按「源文件在不在」
 *     跳过——store.backupTo 在 pg 下产一份 sqlite 快照（含正文 + 向量），落到
 *     <stamp>-memory.pg.db，恢复口径与切 pg 前的 -memory.db 一致。
 *
 * 产物名跟着后端走，别让 pg 的 sqlite 快照冒充 memory.db；日志固定一行带文件名与大小。
 */
import fs from 'node:fs';
import path from 'node:path';
import { ensureDir } from '../shared/fs.js';
import { log } from './log.js';

/** 本文件只读备份目录与库目录（以及日志文件）。 */
interface BackupCfg {
  backupDir: string;
  storePath: string;
  sleepLogFile?: string | null;
  [key: string]: unknown;
}

/** store 只用到 backupTo 与后端种类；没有 backupTo 就不备份库（与原来一致）。 */
interface BackupStore {
  backupTo?: (dst: string) => Promise<unknown> | unknown;
  /** MemoryStore 上有；假 store 省掉时按 sqlite 处理。 */
  backend?: { kind?: 'sqlite' | 'pg' };
  [key: string]: unknown;
}

export async function snapshot(cfg: BackupCfg, store: BackupStore | null | undefined): Promise<string> {
  try {
    const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
    ensureDir(cfg.backupDir);
    const pg = store?.backend?.kind === 'pg';
    const dbName = pg ? 'memory.pg.db' : 'memory.db';

    // memories.jsonl 是冻结副本（2026-11-05 起退出运行时），在就拷一份留档
    const jsonlSrc = path.join(cfg.storePath, 'memories.jsonl');
    if (fs.existsSync(jsonlSrc)) {
      const dst = path.join(cfg.backupDir, `${stamp}-memories.jsonl`);
      const tmp = `${dst}.tmp`;
      fs.copyFileSync(jsonlSrc, tmp);
      fs.renameSync(tmp, dst);
    }

    // 库本体：sqlite 走在线备份，pg 走 sqlite 快照；都先写 .tmp 再 rename，
    // 拷到一半断电只会留下 .tmp，不会有半截的快照冒充完整备份
    if (typeof store?.backupTo !== 'function') {
      log(cfg, `备份跳过 ${dbName}：store 没有 backupTo（不想再裸拷活库）`);
    } else {
      const dst = path.join(cfg.backupDir, `${stamp}-${dbName}`);
      const tmp = `${dst}.tmp`;
      try { if (fs.existsSync(tmp)) fs.rmSync(tmp); } catch { /* 忽略 */ }
      const started = Date.now();
      await (store as BackupStore).backupTo!(tmp);
      if (!fs.existsSync(tmp)) throw new Error(`备份产物没落盘：${tmp}`);
      fs.renameSync(tmp, dst);
      const sizeMb = (fs.statSync(dst).size / 1024 / 1024).toFixed(1);
      log(cfg, `[sleep] 备份完成 backend=${pg ? 'pg' : 'sqlite'} file=${path.basename(dst)} size=${sizeMb}MB ms=${Date.now() - started}`);
    }

    // 上次拷到一半就断掉留下的 .tmp，顺手清掉
    const files = fs.readdirSync(cfg.backupDir).sort();
    for (const f of files) {
      if (f.endsWith('.tmp')) {
        try {
          fs.unlinkSync(path.join(cfg.backupDir, f));
        } catch {}
      }
    }
    // 只留最近 30 份快照（成对算，.tmp 不计入）
    const kept = fs.readdirSync(cfg.backupDir).filter((f) => !f.endsWith('.tmp')).sort();
    const cutoff = kept.length - 60;
    if (cutoff > 0) for (const f of kept.slice(0, cutoff)) fs.unlinkSync(path.join(cfg.backupDir, f));
    return stamp;
  } catch (err) {
    log(cfg, `[sleep] 备份失败：${(err as Error)?.message || String(err)}`);
    return '';
  }
}
