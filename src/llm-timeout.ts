/**
 * LLM 流的超时包装（2026-12-01，t-mx445iwq-lonb F2）。
 *
 * 线上两类卡死：
 *   - 流一直出字但总时长没上限（merge 有过 ms=9632451 才返回的调用）；
 *   - 流中途彻底卡住（ms=7468933 但只出了 652 token，socket 半开）。
 * 所以两个阈值都要：
 *   - idleMs：连续这么久没收到任何 chunk 判空闲超时（默认 300s，出字会重置）；
 *   - totalMs：单次调用总时长兜底（默认 1800s，长输出也不能无限跑）。
 *
 * 超时统一抛 code='LLM_TIMEOUT'，并调 it.return?.() 放掉流（不 await：流卡在 next()
 * 里时 async generator 的 return() 会跟着卡，见 lint-review 老注释）。
 * lint-review 的 collectStreamWithIdle 也复用这一份，行为与原实现一致（只多了总时长兜底）。
 */
export const DEFAULT_LLM_IDLE_TIMEOUT_MS = 300000;
export const DEFAULT_LLM_CALL_TIMEOUT_MS = 1800000;
export const LLM_TIMEOUT = 'LLM_TIMEOUT';

export interface StreamTimeoutOptions {
  /** 连续多久没收到 chunk 算超时；<=0 = 不判。 */
  idleMs?: number;
  /** 整次调用总时长上限；<=0 = 不判。 */
  totalMs?: number;
  /** 报错前缀（merge / split / dedupe / 复核）。 */
  label?: string;
}

export interface LlmTimeoutError extends Error {
  code: typeof LLM_TIMEOUT;
  timeout: 'idle' | 'total';
}

function timeoutError(label: string, timeout: 'idle' | 'total', ms: number): LlmTimeoutError {
  const message = timeout === 'idle'
    ? `${label} 空闲超时：${ms}ms 没有收到任何数据`
    : `${label} 总时长超时：${ms}ms`;
  const error = new Error(message) as LlmTimeoutError;
  error.code = LLM_TIMEOUT;
  error.timeout = timeout;
  return error;
}

function raceTimeout<T>(promise: Promise<T>, ms: number, label: string, timeout: 'idle' | 'total', reportMs: number): Promise<T> {
  let timer: NodeJS.Timeout | null = null;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(timeoutError(label, timeout, reportMs)), Math.max(1, Math.floor(ms)));
    if (typeof timer.unref === 'function') timer.unref();
  });
  return Promise.race([promise, expired]).finally(() => { if (timer) clearTimeout(timer); });
}

/**
 * 把一条异步流包成「空闲 + 总时长」双阈值流；块原样透传。
 * 取不到流直接抛（与各 agent 原有「llm 不可用」口径一致）。
 */
export async function* withStreamTimeout<T = unknown>(
  stream: unknown,
  { idleMs = 0, totalMs = 0, label = 'LLM' }: StreamTimeoutOptions = {},
): AsyncGenerator<T> {
  const idle = Math.max(0, Number(idleMs) || 0);
  const total = Math.max(0, Number(totalMs) || 0);
  const iteratorOf = stream as { [Symbol.asyncIterator]?: () => AsyncIterator<T> } | null | undefined;
  const it = typeof iteratorOf?.[Symbol.asyncIterator] === 'function' ? iteratorOf[Symbol.asyncIterator]!() : null;
  if (!it) throw new Error(`${label} 调用拿不到流`);
  const started = Date.now();
  try {
    for (;;) {
      const remaining = total > 0 ? total - (Date.now() - started) : Number.POSITIVE_INFINITY;
      if (remaining <= 0) throw timeoutError(label, 'total', total);
      const step = it.next();
      // 哪个阈值先到就按哪个报：总时长兜底优先，其次才是空闲。
      const useTotal = Number.isFinite(remaining) && (idle <= 0 || remaining <= idle);
      const waitMs = idle > 0 ? Math.min(idle, remaining) : remaining;
      const got = Number.isFinite(waitMs) && waitMs > 0
        // 报错用配置值（总长 70ms），不报剩余 8ms —— 日志里要能对上阈值。
        ? await raceTimeout(step, waitMs, label, useTotal ? 'total' : 'idle', useTotal ? total : waitMs)
        : await step;
      if (got?.done) break;
      yield got.value as T;
    }
  } finally {
    // 超时/抛错/正常收尾都主动关流，别把上游连接晾着。不能 await：卡在 next() 时 return()
    // 会跟着一起卡死，超时判定就失去意义。
    try { void it.return?.(); } catch { /* 关不掉不影响结果 */ }
  }
}
