/**
 * sqlite → pg 的 SQL 文本改写（2026-12-10，t-mxhbvp9q-4p9l）。
 *
 * 只改「脚本手写 SQL」里 pg 不认的写法，占位符 ?→$n 交给 pg-backend 的同步壳
 * （src/store/pg-backend.ts:96-99 dollarSql），这里不重复换。
 *
 * 规则与依据（2026-12-10 对 scripts/ 全目录 grep，43 个 openDb 调用点 + 20 处内联；
 * 计数为命中行数，含注释，见 plans/backlog-bl-mxhb96yn-df5b.md 的方言表）：
 *
 *   PRAGMA …                       102 行 → src/db/pragma.ts 映射成 information_schema 查询
 *   INSERT OR IGNORE …              24 行 → INSERT … ON CONFLICT DO NOTHING
 *   INSERT OR REPLACE …              1 行 → INSERT … ON CONFLICT (pk) DO UPDATE SET 非主键列
 *   ON CONFLICT …                   13 行 → sqlite 与 pg 同语法，不动
 *   BEGIN IMMEDIATE …               54 行 → pg-backend 同步壳已折成 BEGIN
 *   sqlite_master …                 23 行 → pg-adapter 建同名视图（见 compat.ts）
 *   VACUUM INTO …                   16 行 → pg 无等价物，exec 里跳过（批 1 定备份语义）
 *   json_valid / json_array_length / json_extract / json_set
 *                                   16 行 → pg-adapter 建同名兼容函数（见 compat.ts）
 *   AUTOINCREMENT                    7 行 → BIGSERIAL PRIMARY KEY
 *   last_insert_rowid()              0 行 → run() 的 lastInsertRowid 已覆盖
 *   datetime('now') / strftime       0 行 → 暂无，保留规则备用
 *   标识符大小写                     5 列 → memories 表 validFrom/updatedAt/supersededBy/validTo/rowSeq
 *                                     （PG 建表时带引号，裸写会被折成小写而找不到列）
 */

/** INSERT OR REPLACE 需要知道冲突键；只收会走到这条的表。 */
export interface TranslateContext {
  /** PG 里保留大小写的列名（memories 的 5 个）。 */
  camelColumns: readonly string[];
  /** 表名 → 主键列；缺省不翻译 INSERT OR REPLACE（保守起见原样抛给 pg）。 */
  primaryKeys: Readonly<Record<string, readonly string[]>>;
}

const EMPTY_CONTEXT: TranslateContext = { camelColumns: [], primaryKeys: {} };

/** 单引号字符串原样保留，其余片段交给 fn。 */
function mapUnquoted(sql: string, fn: (segment: string) => string): string {
  let out = '';
  let i = 0;
  while (i < sql.length) {
    if (sql[i] !== "'") {
      const next = sql.indexOf("'", i);
      const end = next < 0 ? sql.length : next;
      out += fn(sql.slice(i, end));
      i = end;
      continue;
    }
    // 单引号串：'' 是转义的单引号
    let j = i + 1;
    while (j < sql.length) {
      if (sql[j] === "'") {
        if (sql[j + 1] === "'") { j += 2; continue; }
        j += 1;
        break;
      }
      j += 1;
    }
    out += sql.slice(i, j);
    i = j;
  }
  return out;
}

function quoteCamel(sql: string, columns: readonly string[]): string {
  if (!columns.length) return sql;
  const names = [...columns].sort((a, b) => b.length - a.length);
  const re = new RegExp(`(?<!["\\w])(${names.join('|')})(?!["\\w])`, 'g');
  return mapUnquoted(sql, (segment) => segment.replace(re, '"$1"'));
}

/** INSERT OR IGNORE → INSERT … ON CONFLICT DO NOTHING（已有 ON CONFLICT 就不动）。 */
function ignoreToConflict(sql: string): string {
  const m = /^(\s*)INSERT\s+OR\s+IGNORE\s+INTO\b/i.exec(sql);
  if (!m) return sql;
  if (/\bON\s+CONFLICT\b/i.test(sql)) return sql.replace(/INSERT\s+OR\s+IGNORE\s+INTO/i, 'INSERT INTO');
  return `${sql.replace(/INSERT\s+OR\s+IGNORE\s+INTO/i, 'INSERT INTO').trimEnd()} ON CONFLICT DO NOTHING`;
}

/**
 * INSERT OR REPLACE → INSERT … ON CONFLICT (pk) DO UPDATE SET 非主键列=excluded.非主键列。
 * 主键列从 context 拿；不认识的表原样返回（让 pg 报错，不猜）。
 */
function replaceToUpsert(sql: string, ctx: TranslateContext): string {
  const m = /INSERT\s+OR\s+REPLACE\s+INTO\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]*)\)/i.exec(sql);
  if (!m) return sql;
  const table = m[1];
  const pk = ctx.primaryKeys[table];
  if (!pk?.length) return sql;
  const cols = m[2].split(',').map((c) => c.trim().replace(/^["`]|["`]$/g, '')).filter(Boolean);
  const updates = cols.filter((c) => !pk.includes(c));
  const conflict = updates.length
    ? `ON CONFLICT (${pk.join(', ')}) DO UPDATE SET ${updates.map((c) => `${c}=excluded.${c}`).join(', ')}`
    : `ON CONFLICT (${pk.join(', ')}) DO NOTHING`;
  const head = `INSERT INTO ${table} (${m[2]})`;
  const rest = sql.slice(m.index + m[0].length);
  return `${sql.slice(0, m.index)}${head}${rest.trimEnd()} ${conflict}`;
}

/** DDL 类型名：只在建表语句里出现，改写不影响查询。 */
function ddlTypes(sql: string): string {
  return sql
    .replace(/\bINTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b/gi, 'BIGSERIAL PRIMARY KEY')
    .replace(/\bAUTOINCREMENT\b/gi, '')
    .replace(/\bBLOB\b/g, 'BYTEA')
    .replace(/\bREAL\b/g, 'DOUBLE PRECISION')
    .replace(/\bDATETIME\b/g, 'TIMESTAMPTZ');
}

/**
 * 把脚本手写的 sqlite SQL 改成 pg 能跑的文本。
 * 纯函数，可单测；幂等（对已翻译的 SQL 再跑一遍结果不变）。
 */
export function translateSql(sql: string, context: Partial<TranslateContext> = {}): string {
  const ctx: TranslateContext = {
    camelColumns: context.camelColumns ?? EMPTY_CONTEXT.camelColumns,
    primaryKeys: context.primaryKeys ?? EMPTY_CONTEXT.primaryKeys,
  };
  let out = String(sql);
  out = ddlTypes(out);
  out = replaceToUpsert(out, ctx);
  out = ignoreToConflict(out);
  out = quoteCamel(out, ctx.camelColumns);
  out = globToRegexSql(out);
  out = jsonEachToElements(out);
  return out;
}

/* ─────────────────────────── json_each ─────────────────────────── */

/** `$.a.b` → `{a,b}`（jsonb #> 的数组字面量）；不是路径就返回 null。 */
function pgPathOf(path: string): string | null {
  const raw = String(path).trim();
  if (!raw.startsWith('$')) return null;
  const rest = raw.slice(1).replace(/^\./, '');
  if (!rest) return '$';
  return `{${rest.split('.').map((part) => part.replace(/"/g, '')).join(',')}}`;
}

/**
 * sqlite 的表值函数 json_each → pg 的 jsonb_array_elements。
 *
 *   json_each(x)              → jsonb_array_elements((x)::jsonb)
 *   json_each(x, '$.mounts')  → jsonb_array_elements((x)::jsonb #> '{mounts}')
 *
 * 两边的 value 类型不同：sqlite 的 json_each.value 是 text（元素是对象时是 JSON 文本），
 * pg 的 jsonb_array_elements.value 是 jsonb。所以同一句里出现过的别名，`j.value` 的用法跟着改：
 *   j.value ->> '$.k'  → j.value ->> 'k'      （pg 的 ->> 只认键名，不认 $. 路径）
 *   j.value（裸列/比较）→ j.value #>> '{}'     （jsonb → 不带引号的 text，与 sqlite 一致）
 *
 * 只处理字面量别名；别名缺失（FROM 里直接调用）时只换函数，不动列引用。
 */
function jsonEachToElements(sql: string): string {
  const aliases: string[] = [];
  const callRe = /json_each\s*\(\s*([^,()]+?)\s*(?:,\s*'((?:[^']|'')*)'\s*)?\)(\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*))?/gi;
  let out = sql.replace(callRe, (
    _match: string, expr: string, path: string | undefined, aliasClause: string | undefined, alias: string | undefined,
  ) => {
    const target = path
      ? `jsonb_array_elements((${String(expr).trim()})::jsonb #> ${quoteLiteral(pgPathOf(path) ?? '$')})`
      : `jsonb_array_elements((${String(expr).trim()})::jsonb)`;
    if (!alias) return target;
    aliases.push(alias);
    return `${target} ${String(aliasClause).trim()}`;
  });
  if (!aliases.length) return out;
  for (const alias of aliases) {
    const name = alias.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    // 1) j.value ->> '$.k' → j.value ->> 'k'
    out = out.replace(
      new RegExp(`(\\b${name}\\.value\\s*->>\\s*)'\\$(?:\\.([^']*))?'`, 'g'),
      (_match, head: string, key: string | undefined) => `${head}'${key ?? ''}'`,
    );
    // 2) 剩下的裸 j.value → text（jsonb #>> '{}'）；已经带 ->> / -> / #> 的不碰
    out = out.replace(
      new RegExp(`\\b${name}\\.value\\b(?!\\s*(?:->>|->|#>>|#>))`, 'g'),
      `${alias}.value #>> '{}'`,
    );
  }
  return out;
}

/* ─────────────────────────── GLOB ─────────────────────────── */

/**
 * sqlite GLOB 模式 → POSIX 正则（pg 的 ~ 运算符）。
 * 语义对照：`*`→`.*`、`?`→`.`、`[abc]`/`[^abc]` 原样（两边取反都用 ^）、大小写敏感。
 */
export function globToRegex(pattern: string): string {
  let out = '';
  const raw = String(pattern);
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i];
    if (ch === '*') { out += '.*'; continue; }
    if (ch === '?') { out += '.'; continue; }
    if (ch === '[') {
      const end = raw.indexOf(']', i + 1);
      if (end > i) { out += raw.slice(i, end + 1); i = end; continue; }
      out += '\\[';
      continue;
    }
    if ('\\^$.|+(){}'.includes(ch)) { out += `\\${ch}`; continue; }
    out += ch;
  }
  return out;
}

/**
 * `<expr> GLOB '<pattern>'` → `<expr> ~ '<regex>'`（NOT GLOB 里的 NOT 原样留在前面，
 * `NOT x ~ 'p'` 与 `NOT (x GLOB 'p')` 等价）。
 */
function globToRegexSql(sql: string): string {
  if (!/\bGLOB\b/i.test(sql)) return sql;
  return sql.replace(
    /(\b[A-Za-z_][A-Za-z0-9_.]*(?:\s*\([^)]*\))?)\s+GLOB\s+'((?:[^']|'')*)'/gi,
    (_match, expr: string, pattern: string) => `${expr} ~ ${quoteLiteral(globToRegex(pattern.replace(/''/g, "'")))}`,
  );
}

/** SQL 单引号字面量。 */
function quoteLiteral(text: string): string {
  return `'${String(text).replace(/'/g, "''")}'`;
}

/** pg 没有 sqlite 的 VACUUM INTO；exec 里识别并跳过。 */
export function isVacuumInto(sql: string): boolean {
  return /^\s*VACUUM\s+INTO\b/i.test(sql);
}
