/**
 * S5 观测：人物索引的方向盘（稿 §8 S5 / §十 验收）。
 *
 * 每周落一行到 memory_person_metrics.log，四个数：
 *   ambiguous        —— memory_entity.attrs.resolve='ambiguous' 的挂载行数；
 *   needs_confirm    —— resolve='hit_name' 且 resolve_confidence<=0.5（跨 scope 唯一命中那条口径）；
 *   person_issue     —— entity_issue 里 reason in ('person_unresolved','person_ambiguous')；
 *   unresolved_rate  —— person_issue / (已解析 person 挂载行 + person_issue)。
 * 口径只认结构化字段（attrs.resolve / reason），不数正文里的词（AGENTS「统计口径」）。
 *
 * 文件：$DSH_MEMORY_LOG_DIR/memory_person_metrics.log（缺省 cwd/logs）。
 * 行格式：`[ISO 时间] [person-metrics] week=<ISO 周> ambiguous=<n> ...`。
 * 自轮转，与检索日志同档：写前超 5MB 就滚 .1/.2/.3，只留 3 份（store/log.ts 的 rotateIfNeeded）。
 */
import fs from 'node:fs';
import path from 'node:path';
import * as paths from './shared/paths.js';
import type { DatabaseSync } from 'node:sqlite';
import { backendOf } from './store/sqlite-backend.js';
import { rotateIfNeeded, RECALL_LOG_KEEP, RECALL_LOG_MAX_BYTES } from './store/log.js';

/** 一周的指标。 */
export interface PersonMetrics {
  week: string;
  ambiguous: number;
  needs_confirm: number;
  person_issue: number;
  /** 已解析的 person 挂载行数（未解析率的分母之一）。 */
  resolved: number;
  unresolved_rate: number;
  pending_names: number;
  persons: number;
}

/** ISO 周键（2026-W48）。按本地日期算，与夜间 slot 同一时区口径。 */
export function weekKeyOf(d: Date = new Date()): string {
  const t = new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()));
  const day = t.getUTCDay() || 7; // 周一=1 … 周日=7
  t.setUTCDate(t.getUTCDate() + 4 - day);
  const yearStart = new Date(Date.UTC(t.getUTCFullYear(), 0, 1));
  const week = Math.ceil((((t.getTime() - yearStart.getTime()) / 86400000) + 1) / 7);
  return `${t.getUTCFullYear()}-W${String(week).padStart(2, '0')}`;
}

/** 读四个指标。只读；表不在的项按 0 处理（老库不该因为观测写不出去）。 */
export function computePersonMetrics(db: DatabaseSync, now: Date = new Date()): PersonMetrics {
  const m = backendOf(db).people.metrics();
  const ambiguous = m.ambiguous;
  const needsConfirm = m.needsConfirm;
  const personIssue = m.personIssue;
  const resolved = m.resolved;
  const pendingNames = m.pendingNames;
  const persons = m.persons;
  const denom = resolved + personIssue;
  return {
    week: weekKeyOf(now),
    ambiguous,
    needs_confirm: needsConfirm,
    person_issue: personIssue,
    resolved,
    unresolved_rate: denom ? Number((personIssue / denom).toFixed(4)) : 0,
    pending_names: pendingNames,
    persons,
  };
}

/** 一行日志正文（不含时间前缀）。 */
export function formatPersonMetrics(m: PersonMetrics): string {
  return (
    `[person-metrics] week=${m.week} ambiguous=${m.ambiguous} needs_confirm=${m.needs_confirm} ` +
    `person_issue=${m.person_issue} unresolved_rate=${m.unresolved_rate} ` +
    `(${m.person_issue}/${m.resolved + m.person_issue}) pending_names=${m.pending_names} persons=${m.persons}`
  );
}

/** 默认指标文件。 */
export function personMetricsFile(): string {
  return paths.logFile('memory_person_metrics.log');
}

/** 追加一行；返回写到的文件路径（写失败返回空串，不抛）。
 * 写前自轮转，跟检索日志同档：超 RECALL_LOG_MAX_BYTES（5MB）滚成 .1/.2/.3，只留 RECALL_LOG_KEEP（3）份。 */
export function writePersonMetrics(metrics: PersonMetrics, file: string = personMetricsFile(), at: Date = new Date()): string {
  const target = String(file || '');
  if (!target) return '';
  try {
    fs.mkdirSync(path.dirname(target), { recursive: true });
    try {
      rotateIfNeeded(target, RECALL_LOG_MAX_BYTES, RECALL_LOG_KEEP);
    } catch {
      /* 文件还不存在或滚动失败——直接往下写 */
    }
    fs.appendFileSync(target, `[${at.toISOString()}] ${formatPersonMetrics(metrics)}\n`, 'utf8');
    return target;
  } catch {
    return '';
  }
}
