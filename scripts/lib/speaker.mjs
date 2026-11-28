/**
 * 正文 speaker 解析：`角色|玩家: 台词`。
 *
 * 原来 seed-person-index / backfill-person-s3 / apply-memory-scope 三处各写一份
 * 同一个正则，只认 ASCII 竖线+冒号、角色名限 12 字，而且从行中间任意位置起匹配，
 * 会把名字切碎（西尔薇娅→尔薇娅→娅）。这里收口成一份：
 *   - 分隔符同时认半角 `|` `:` 与全角 `｜` `：`，冒号后空格可省；
 *   - 名字上限放宽到 64 字，超长整行跳过，不做截尾当真名；
 *   - 只认行首或句末标点之后起的 speaker，避免从名字中间起匹配。
 */

/** 名字长度上限（码点）；超长的按整行不认，不截断。 */
export const MAX_SPEAKER_NAME = 64;

const LINE_RE = /(?:^|[。！？…!?]\s*)([^|｜:：\n]{1,64}?)\s*[|｜]\s*([^|｜:：\n]{1,64}?)\s*[:：]\s*/gu;

/**
 * 解析一段正文里的全部 speaker。
 * @param {unknown} text
 * @returns {Array<{role: string, player: string, line: number, index: number}>}
 */
export function parseSpeakers(text) {
  const out = [];
  const lines = String(text ?? '').split('\n');
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i];
    const re = new RegExp(LINE_RE.source, 'gu');
    let m;
    while ((m = re.exec(line))) {
      const role = m[1].trim();
      const player = m[2].trim();
      if (!role || !player) continue;
      if ([...role].length > MAX_SPEAKER_NAME || [...player].length > MAX_SPEAKER_NAME) continue;
      out.push({ role, player, line: i, index: m.index });
    }
  }
  return out;
}

/** 一行里的第一个 speaker；没有返回 null。 */
export function parseSpeakerLine(line) {
  const hit = parseSpeakers(String(line ?? '')).find((s) => s.line === 0);
  return hit ? { role: hit.role, player: hit.player } : null;
}
