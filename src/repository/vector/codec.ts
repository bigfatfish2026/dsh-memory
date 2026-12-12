/**
 * 向量的两种存储编解码（2026-12-12，repository 层第三步）。
 *
 * sqlite-vec 的 embedding 是 float32 字节，pgvector 的是文本 `[a,b,c]`；
 * 本文件只有纯函数，不碰连接，端口按自己的存储形态各取一个。
 */

/** Float32Array → sqlite-vec 绑定的字节视图（不拷贝）。 */
export function vectorBytes(vec: Float32Array): Uint8Array {
  return new Uint8Array(vec.buffer, vec.byteOffset, vec.byteLength);
}

/** 驱动读回的字节 → Float32Array（非 4 字节对齐的尾巴丢掉）。 */
export function vectorFromBytes(value: unknown): Float32Array {
  const view = ArrayBuffer.isView(value)
    ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    : new Uint8Array(0);
  const bytes = view.slice();
  return new Float32Array(bytes.buffer, 0, Math.floor(bytes.byteLength / 4));
}

/** number[]/Float32Array → pgvector 文本；不给 pg 驱动猜类型。 */
export function vectorText(vec: Float32Array | number[]): string {
  const arr = vec instanceof Float32Array ? vec : Float32Array.from(vec);
  return `[${Array.from(arr).join(',')}]`;
}

/** pgvector 文本 → Float32Array。 */
export function vectorFromText(text: unknown): Float32Array {
  const raw = String(text ?? '').trim();
  const body = raw.startsWith('[') ? raw.slice(1, -1) : raw;
  const parts = body ? body.split(',') : [];
  return Float32Array.from(parts.map((n) => Number(n)));
}
