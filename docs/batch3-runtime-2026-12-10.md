# 批次 3 实做证据：运行时十处收口 + 批 2 遗留（2026-12-10）

票 t-mxhgfx00-6i60。方案：`/home/julia/fatfish/plans/backlog-bl-mxhb96yn-df5b.md` 批次 3。
事实源：`storage.backend: pg`（profile `~/.dsh/profiles/qqbot/cordis.patch.yml:1809-1810`），
`/home/julia/fatfish/memory/memory.db` 12-03 已删。

## 结论

- 批 2 遗留两条部分唯一索引已搬进快照（`uq_entity_merge_src` / `uq_rel_live`），`check-kysely-pg` 复跑 146 项差异 0。
- `.gitignore:15` 的 `lib/` 改 `/lib/`，`git check-ignore scripts/lib/snapshot.mjs` 不再命中；批 2 三个新文件已随批 2 commit 入库。
- 十处运行时全部改完：启动快照报真实后端、只读接口走 pg 不再 ENOENT、每日备份与分片快照在 pg 下落真 sqlite 文件、五处文案/判断不再把 pg 当 sqlite。
- 验收：`npm test` 1087 tests / 1086 pass / 0 fail / 1 skip；`npx tsc --noEmit` 0 error；`npm run build` 通过。
- **pg 每日备份真跑一次**：`/home/julia/memory/backup/2026-12-10T11-21-36-memory.pg.db`，211881984 B（202.1 MB），
  26383 条 memories、26386 条 vec_items、integrity_check=ok、两条部分唯一索引都在。

## 一、批 2 遗留

### 1. 快照补两条部分唯一索引

`scripts/lib/snapshot.mjs`：pg 的 `indexdef` 是 pg 方言（`USING btree` / `::text` / `ARRAY[…]`），
照抄进 sqlite 语法不通；按 sqlite 侧建索引原句补 `PARTIAL_UNIQUE_INDEXES`，只在 pg 里存在同名索引时才建，
建在数据落完之后（存量行不满足约束当场报错，不静默产出缺约束的副本）。

```
$ node scripts/export-pg-snapshot.mjs --out /tmp/snap-b3-novec.db --no-vectors
[snapshot] /tmp/snap-b3-novec.db 完成：22 表 212999 行（vectors=false）
[snapshot] 落盘 /tmp/snap-b3-novec.db（96.1 MB，5671 ms）
$ sqlite 里查 sqlite_master：
uq_entity_merge_src :: CREATE UNIQUE INDEX "uq_entity_merge_src" ON "entity_merge"("src_entity") WHERE "undone_at" = ''
uq_rel_live :: CREATE UNIQUE INDEX "uq_rel_live" ON "person_relations"("src_entity_id", COALESCE("dst_entity_id", -1), COALESCE("dst_label", ''), "kind", "scope") WHERE "valid_to" = '' AND "status" IN ('active', 'pending')
$ node scripts/check-kysely-pg.mjs
[loop] sqlite 回环…
[loop] pg 回环…
[result] 对照项 146，差异 0（另有已知差异 1）
```

### 2. `.gitignore` 与批 2 提交

```
$ git check-ignore -v scripts/lib/snapshot.mjs      # 改前：.gitignore:15:lib/
$ git check-ignore -v scripts/lib/snapshot.mjs      # 改后：无输出，rc=1
```

`.gitignore:15` `lib/` → `/lib/`（只忽略仓库根产物，不吞 `scripts/lib/`）。commit 见文末。

## 二、运行时十处逐条（改前 → 改后）

### 3a-1 `src/index.ts:742` 启动快照恒 store=jsonl

改前：
```ts
/** 存储后端：memory.db 在就是 sqlite（2026-11-05 起唯一运行时），否则仍按旧 jsonl 库报。 */
function storeBackend(cfg: MemoryConfig | null | undefined): string {
  try {
    return fs.existsSync(path.join(String(cfg?.storePath || ''), 'memory.db')) ? 'sqlite' : 'jsonl';
  } catch { return 'jsonl'; }
}
```
改后：
```ts
/** 存储后端：按配置的 storage.backend（旧别名 pg.backend）报；只有裸配置没给时才看库文件。 */
function storeBackend(cfg: MemoryConfig | null | undefined): string {
  const configured = cfg?.storage?.backend ?? cfg?.pg?.backend;
  if (configured === 'pg' || configured === 'sqlite') return configured;
  try {
    return fs.existsSync(path.join(String(cfg?.storePath || ''), 'memory.db')) ? 'sqlite' : 'jsonl';
  } catch { return 'jsonl'; }
}
```
证据：`test/pipeline-snapshot.test.mjs` 新增两条（`storage.backend=pg` → `store=pg`；`sqlite` → `store=sqlite`），
`npm test` 里通过。文件头 `src/index.ts:12` 同步改成「默认 sqlite，storage.backend=pg 时走 pg」。

### 3a-2 `src/public.ts:185` 只读接口恒 ENOENT

改前：
```ts
const dbPath = path.resolve(options.dbPath || options.db || process.env.DSH_MEMORY_DB || DEFAULT_DB_PATH);
function open() {
  if (!fs.existsSync(dbPath)) throw new MemoryReaderError(`记忆库不存在：${dbPath}`, 'ENOENT');
  backend = createSqliteBackend({ dbPath, readOnly: true, allowExtension: true });
  backend.connect();
}
```
改后：新增 `openMemoryBackend` 语义（选路口径复用 `src/db/factory.ts` 的 `isExplicitSqlitePath` 与 `pgOptionsOf`）：
```
显式非默认库路径（--db 副本）→ sqlite（auto 不探 pg）
否则 auto → 先探 pg（~/pg.env 有 POSTGRES_PASSWORD 且连得上），探不到再落 sqlite
```
新增 `MemoryReaderOptions.backend?: 'sqlite' | 'pg' | 'auto'` 与 `pg?: PgConnectOptions`；
`dbPath` 改成 getter（open 前是 sqlite 回退路径，open 后是真实位置 `pg://…`）；
`MemoryNotMigratedError` 对 `pg://` 位置给 pg 文案。

证据（`cd /home/julia`，默认 reader）：
```
$ node -e "import('/home/julia/fatfish/plugins/dsh-memory/lib/public.js').then(m=>{const r=m.createMemoryReader();console.log('count =',r.count());r.close();})"
count = 26383
```
`test/public-reader.test.mjs` 三条：显式副本仍读 sqlite、显式 sqlite 缺文件仍 ENOENT、pg 后端能返回条数（本机真连 pg）。

### 3b-1 `src/sleep/backup.ts:28` pg 下每日备份不落

改前：
```ts
const targets = ['memories.jsonl', 'memory.db'];
for (const f of targets) {
  const src = path.join(cfg.storePath, f);
  if (!fs.existsSync(src)) continue;          // pg 下 memory.db 不存在 → 直接跳过，连日志都没有
  ...
}
```
改后：按 `store.backend.kind` 分流，pg 不再看「源文件在不在」：
```ts
const pg = store?.backend?.kind === 'pg';
const dbName = pg ? 'memory.pg.db' : 'memory.db';
...
await store.backupTo!(tmp);                   // pg 下这是 sqlite 快照（含正文 + vec0 向量）
fs.renameSync(tmp, dst);
log(cfg, `[sleep] 备份完成 backend=${pg ? 'pg' : 'sqlite'} file=${path.basename(dst)} size=${sizeMb}MB ms=${...}`);
```

证据（真跑一次，cwd=/home/julia，`Config({storage:{backend:'pg'}})` + 真 store）：
```
[run] backupDir = /home/julia/memory/backup
[run] backend = pg count = 17842
[run] snapshot returned "2026-12-10T11-21-36"
$ ls -l /home/julia/memory/backup/2026-12-10T11-21-36-memory.pg.db
-rw-rw-r-- 1 julia julia 211881984 Dec 10 19:22 …-memory.pg.db        # 202.1 MB
$ node … 打开这份快照
{"memories":26383,"vecItems":26386,"indexes":["uq_entity_merge_src","uq_rel_live"],"integrity":{"integrity_check":"ok"}}
$ tail -1 /home/julia/logs/memory_sleep.log
[2026-12-10T11:22:12.867Z] [sleep] 备份完成 backend=pg file=2026-12-10T11-21-36-memory.pg.db size=202.1MB ms=36821
```

### 3b-2 `src/split-pass.ts:666` 分片快照写 JSON

改前：
```ts
await store.backupTo(path.join(dir, `${stamp}-split-memory.db`));   // pg 下 backupTo 写 {backend:'pg'} JSON 占位
appendLog(logFile, `已拍快照 ${stamp}（拆到第 ${split} 条）`);
```
改后：
```ts
const pg = store.backend?.kind === 'pg';
const name = pg ? `${stamp}-split-memory.pg.db` : `${stamp}-split-memory.db`;
await store.backupTo(path.join(dir, name));                          // pg 下是 sqlite 快照，不再写 JSON
appendLog(logFile, `已拍快照 ${stamp}（backend=${pg ? 'pg' : 'sqlite'} file=${name} 拆到第 ${split} 条）`);
```
`SplitStore` 补 `backend?: { kind?: 'sqlite' | 'pg' }`（MemoryStore 本来就有这个 getter）。

### 3b-3 `src/store/pg-backend.ts:263`、`src/store/kysely-pg.ts:656` backupTo 产物不可恢复

改前（两处同形）：
```ts
async function backupTo(dstPath: string): Promise<void> {
  fs.writeFileSync(dstPath, JSON.stringify({ backend: 'pg', location, at: new Date().toISOString() }));
}
```
改后（两处同形）：
```ts
async function backupTo(dstPath: string): Promise<void> {
  await writePgSnapshot(dstPath);              // src/store/pg-snapshot.ts：子进程跑 scripts/export-pg-snapshot.mjs
}
```
新增 `src/store/pg-snapshot.ts`：定位 CLI（`lib/store → ../../scripts/export-pg-snapshot.mjs`）、清旧产物（.db/-wal/-shm）、
spawn 导出、校验非空、失败带 stderr 尾巴；导出逻辑仍只在 `scripts/lib/snapshot.mjs` 一份，不复制表清单。
`memory-store.backupTo` 的日志按后端写「pg 快照 / memory.db」（3c 第 4 条）。

### 3c 文案与判断

| 文件:行 | 改前 | 改后 |
|---|---|---|
| `src/store/state.ts:57` | `const dbPath = path.join(dir, 'memory.db');` 无说明 | 加注释：sqlite 分支的库文件路径，pg 下不打开它，真位置看 `state.backend.location` |
| `src/shared/paths.ts:37` | `/** 默认库文件：DSH_MEMORY_DB 优先，其次 $DSH_MEMORY_ROOT/memory.db。 */` | 「sqlite 回退路径」+ 明确 pg 下不是事实源位置，别拿 `fs.existsSync` 判「库在不在」 |
| `src/store/schema.ts:16`、`:54` | 「迁移前的整组副本：memory.db + -wal + -shm」；报错「memory.db 里没有 memories 表，也找不到导入源」 | 标「sqlite 分支的整组副本」；报错补「（sqlite 分支；pg 由后端自己建表）」 |
| `src/store/memory-store.ts:185` | 恒 `memory.db 备份完成/失败` | `backend.kind === 'pg' ? 'pg 快照' : 'memory.db'` |
| `src/db-fingerprint.ts:4` | 「真库是 WAL 模式，新写全先落 memory.db-wal…所以只认逻辑数字」 | 补 sqlite 限定 + 「事实源切 pg 后没有库文件可哈希」，两种后端都只认逻辑数字；`fileInfo` 标 sqlite 专有 |

顺带：`src/store.ts:2`、`src/index.ts:12` 的「正文在 memory.db」改成「默认 sqlite，pg 时在 pg schema」；
`src/store/kysely-pg.ts:47` 的「backupTo 没有等价物，写 JSON 标记占位」改成导出 sqlite 快照。

## 三、验收

```
$ cd /home/julia/fatfish/plugins/dsh-memory && npm run build
✔ Build complete in 6400ms
$ npx tsc --noEmit
（无输出，0 error）
$ npm test
ℹ tests 1087
ℹ pass 1086
ℹ fail 0
ℹ cancelled 0
ℹ skipped 1
$ node scripts/check-kysely-pg.mjs
[result] 对照项 146，差异 0（另有已知差异 1）
```

全仓 `memory.db` 残留（排除 node_modules/.git/lib/dist，`grep -rn --include=*.ts --include=*.mjs …`）：
- `src/` 剩余 20+ 处全是必须留项：sqlite 回退路径（`paths.dbPath` / `factory.resolveSqlitePath`）、
  sqlite 分支的迁移副本/表不存在的报错、备份产物命名（`memory.pg.db` / `-memory.db`）、历史注释；
- `scripts/` 剩余是各脚本的默认副本路径与备份文件名（批次 2 收口时已核过），没有「pg 下还去 fs.statSync 主库」的玩法；
- `fatfish/memory/*.json` 的命中是历史审计文本（非代码），`fatfish/docs|plans` 按设计保留。

## 四、提交

- 批 2 遗留：`.gitignore`、`scripts/lib/snapshot.mjs`、`scripts/export-pg-snapshot.mjs`、`docs/batch2-inline-dbsync-2026-12-10.md` + 批次 2 的脚本改动。
- 批 3：运行时十处 + `src/store/pg-snapshot.ts` + 测试 + 本文档（同一 commit 带上批 0/1 之前未提交的 `src/db/**`、pg 适配器改动，否则该提交不可构建）。

## 五、遗留 / 注意

1. pg 每日备份 202.1 MB/天、保留 60 个文件（约 30 天）≈ 6 GB，与切 pg 前 179 MB 的 sqlite 备份同量级；根分区当前 23% 已用。
2. pg 备份走子进程导出，睡链路里 await 约 37 s（含 spawn + 24 表 26.5 万行 + 向量），不阻塞事件循环；失败只记 `[sleep] 备份失败`，不影响主流程。
3. `createMemoryReader().dbPath` 在 open 之前仍是 sqlite 回退路径（getter 不主动连库），要位置就调一次 `count()`/`list()` 后再读。
4. 生产 profile 的 `storage.backend: pg` 没动；重启由主会话定。
