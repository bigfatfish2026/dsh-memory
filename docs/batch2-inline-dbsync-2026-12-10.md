# 批次 2 实做证据：scripts 里 17 处内联 `new DatabaseSync` 收口 + clean-role pg --apply

2026-12-10，票 t-mxhelkb9-vyb7。方案：`/home/julia/fatfish/plans/backlog-bl-mxhb96yn-df5b.md` 批次 2。

## 结论

- `grep -rn "new DatabaseSync" scripts/`：17 处 → **5 处保留**（都带注释），另有 `scripts/lib/db.mjs:4` 一行注释里的历史说明，不算。
- 12 处改走 `scripts/lib/db.mjs` 的 `openDb`（显式副本路径 auto→sqlite，默认路径→pg）。
- 副本来源从 `copyFileSync(memory.db)` 换成 **pg 快照**：新增 `scripts/lib/snapshot.mjs` + CLI `scripts/export-pg-snapshot.mjs`。
- `clean-role-name-aliases.mjs --apply` 在 pg 上真跑：生产库 290→290（两遍都是 0 改动）；另建测试 schema 塞 3 条候选实测删 3、第二遍 0。
- `npm test`：1082 tests / 1081 pass / 0 fail / 1 skip；`npx tsc --noEmit`：0 error。

## 一、17 处定性表

| # | 文件:行 | 开的是什么 | 处置 |
|---|---|---|---|
| 1 | scripts/backfill-person-s3.mjs:222 | VACUUM INTO 产出的 sqlite 备份副本（当场校验 integrity/行数） | **保留**：校验对象就是 sqlite 文件；pg 下 VACUUM INTO 被适配器跳过，备份语义归批次 3b。已加注释。 |
| 2 | scripts/backfill-person-s3.mjs:280 | SBI 知识库 sqlite（`chunks` 表） | **保留**：独立 sqlite 事实源，不经 memory 的 pg 适配器。已加注释。 |
| 3 | scripts/bench-person-resolve.mjs:48 | 主库只读句柄（默认 `resolveDbPath()`） | 改 `openDb`：默认路径走 pg，`--db` 副本走 sqlite。 |
| 4 | scripts/bench-person-resolve.mjs:88 | /tmp 可写副本（失效测试要在副本上插一行） | 改 `materializeReplica` + `openDb`（副本来源：现成 sqlite 就拷，否则 pg 快照）。 |
| 5 | scripts/check-kysely-pg.mjs:87 | 主库（原来给 `sqlite backup()` 做一致快照） | 并入 `materializeReplica(mainDb, copyPath, {vectors:true})`。 |
| 6 | scripts/check-kysely-pg.mjs:91 | /tmp 副本（要 loadExtension(vec0) 做向量回环） | 改 `openDb(copy, {allowExtension:true})` + 判断后再 loadExtension。 |
| 7 | scripts/memory-recall-coverage.mjs:68 | `--db` 指定副本或默认库，只读 | 改 `openDb`（读向量时 loadExtension 前判函数存在）。 |
| 8 | scripts/migrate-sqlite-to-pg.mjs:154 | 一次性迁移的源库（sqlite backup API 出快照） | **保留**：源库必须是 sqlite 文件。已加注释。 |
| 9 | scripts/migrate-sqlite-to-pg.mjs:162 | 迁移快照（loadExtension 读 vec0） | **保留**：同上，且 raw 连接才认 loadExtension。已加注释。 |
| 10 | scripts/replay-candidate-k.mjs:61 | 只读库（`--db` 副本或默认库，读 vec_items） | 改 `openDb`。 |
| 11 | scripts/replay-candidate-positives.mjs:61 | 只读库（同上） | 改 `openDb`。 |
| 12 | scripts/replay-item-review-962.mjs:59 | 只读库（默认 `DEFAULT_DB_PATH` 或 `--db`） | 改 `openDb`（本地包装改成 openSnapshot）。 |
| 13 | scripts/replay-observation-bindings.mjs:51 | /tmp 副本（prod 拷一份再开） | 改 `materializeReplica` + `openDb`。 |
| 14 | scripts/replay-split-gates.mjs:57 | /tmp 副本 | 改 `materializeReplica` + `openDb`。 |
| 15 | scripts/replay-split-signals.mjs:82 | /tmp 副本 | 改 `materializeReplica` + `openDb`。 |
| 16 | scripts/replay-undo-mounts.mjs:51 | /tmp 副本（要 ATTACH pre 备份） | 改 `materializeReplica` + `openDb`；pre 备份仍走严格拷贝。 |
| 17 | scripts/seed-person-index.mjs:273 | SBI 知识库 sqlite（`chunks` 表） | **保留**：独立 sqlite 库。已加注释。 |

改 12 / 留 5。保留项复核：

```
$ grep -rn "new DatabaseSync" scripts/ | grep -v "lib/db.mjs"
scripts/migrate-sqlite-to-pg.mjs:154:  const source = new DatabaseSync(options.sqlite, { readOnly: true });
scripts/migrate-sqlite-to-pg.mjs:162:const sqlite = new DatabaseSync(options.snapshot, { readOnly: true, allowExtension: true });
scripts/seed-person-index.mjs:273:  const kb = new DatabaseSync(kbPath, { readOnly: true });
scripts/backfill-person-s3.mjs:222:  const check = new DatabaseSync(dst, { readOnly: true });
scripts/backfill-person-s3.mjs:280:  const kb = new DatabaseSync(kbPath, { readOnly: true });
```

## 二、改动文件

- 新增 `scripts/lib/snapshot.mjs`：`exportPgSnapshot(outPath,{vectors})` / `materializeReplica(src,dst,opts)`。
  - 表清单与主键复用 `lib/store/pg-mirror.js` 的 `MIRROR_TABLES`（28 张）；
  - 列类型按 information_schema `data_type` 映射：bigint/integer/boolean→INTEGER、double precision/real/numeric→REAL、bytea/vector→BLOB、其余 TEXT；
  - 唯一索引一并搬（`ON CONFLICT` upsert 要它）；**部分唯一索引**（`pg_indexes.indexdef` 含 WHERE）跳过；
  - `vec_items` 建成 `vec0(embedding float[1024] distance_metric=cosine)`（与老 sqlite 库 DDL 一致），embedding 由 pgvector 文本转 float32 小端 BLOB，rowid 用 BigInt 绑定；vec0 的 4 张 shadow 表交给模块自己建，不从 pg 抄。
- 新增 `scripts/export-pg-snapshot.mjs`：`--out <path> [--no-vectors]` CLI。
- `src/db/types.ts` 给 `Db` 加可选 `loadExtension?(file)`；`src/db/sqlite-adapter.ts` 转发 raw；`src/db/pg-adapter.ts` 空实现。
- 改 12 处脚本（见上表）；`scripts/bench-person-resolve.mjs` 顺手修了 `loadIndex/resolve/profile/entityIdsForQuery/memoryIdsOf` 没 await 的老 bug（改前 sqlite/pg 都在收尾崩 `database is not open`，`--probe` 输出 undefined）。
- 方案回填：`/home/julia/fatfish/plans/backlog-bl-mxhb96yn-df5b.md` 批次 2 段 + 验收段。

实测（快照）：

```
$ node scripts/export-pg-snapshot.mjs --out /tmp/snap-novec.db --no-vectors
[snapshot] /tmp/snap-novec.db 完成：22 表 212996 行（vectors=false）   # 6.4s，111 MB
$ node scripts/export-pg-snapshot.mjs --out /tmp/snap-vec0.db
[snapshot] /tmp/snap-vec0.db 完成：24 表 265770 行（vectors=true）     # 21.4s，202 MB
```

## 三、12 处脚本真跑（pg 默认库 / pg 快照副本）

```
$ node scripts/replay-item-review-962.mjs        # pg 默认
目标批：cea5887ebdaf5b14 行=64770 成员 3286 条
旧（整批）      3286  0     115697  31134
新（增量复审）   914  2372   32181   8660
# 同一份逻辑在 /tmp/snap-vec0.db 上复跑：3286/914/2372/32181/8660 逐项相同（快照保真）

$ node scripts/replay-candidate-k.mjs --k 80
active=17842 向量：vec_items：dim=1024，对齐 active 17842 条
K=80：旧 300 条基线 → 传入 80 条，拿回 10 条 = 3.3%

$ node scripts/memory-recall-coverage.mjs --log /home/julia/logs/memory_sleep.log --k 80
正例 1856 条，落在 165 批；K=80 A1=4.1% A2=4.2% A3=98.4%

$ node scripts/replay-observation-bindings.mjs
旧放行 447 条，其中新口径仍放行 445 条、新降级 2 条

$ node scripts/replay-undo-mounts.mjs
本 run 撤回 23/33（另先撤 run 外 2 步），丢挂载 490，复活 389，覆盖人工编辑 0，origin 漂移 141

$ node scripts/replay-split-signals.mjs <memory.db> 20
done 样本扫描=800；原条存在=20；命中至少一条信号的样本=0/20

$ node scripts/replay-split-gates.mjs <memory.db>
（输出完整 JSON：pendingVersion / 四类样本 / 覆盖闸统计）

$ node scripts/bench-person-resolve.mjs --rounds 5 --probe
冷加载索引 3.48ms；热路径 p50=1.46ms；--probe 三条 query 都带出 entityId/名字/角色/挂载数

$ node scripts/check-kysely-pg.mjs
[result] 对照项 146，差异 0（另有已知差异 1）；[result] 向量 top5 sim=[0.031,0.024,0.018,0.014,0.013]
# 已知差异：people_metrics needsConfirm（kysely-sqlite.ts:2506 的 eb.lit JSON path 编译期抛错被吞成 0）
```

## 四、clean-role pg --apply

生产库（`cd /home/julia && node fatfish/plugins/dsh-memory/scripts/clean-role-name-aliases.mjs`，默认库走 pg）：

```
干跑：person_names 共 290 行；待清角色名 0 行
apply 第一遍：已删 0 行：person_names 290 → 290   integrity_check：ok
apply 第二遍：已删 0 行：person_names 290 → 290   integrity_check：ok
```

另建 `memory_cleanrole_t`（4 张表最小集 + 3 条候选），`DSH_MEMORY_PG_SCHEMA=memory_cleanrole_t`：

```
干跑：person_names 共 4 行；待清角色名 3 行
  id=9001 詹妮（实体 9001 詹妮，置信 0.9）
  id=9002 瑞秋（实体 9002 瑞秋，置信 0.9）
  id=9003 吉诺（实体 9003 吉诺，置信 0.9）
apply 第一遍：已删 3 行：person_names 4 → 1   （manual evidence 的 8001 保留）
apply 第二遍：已删 0 行：person_names 1 → 1
deleted.json：第一遍 809 B（3 行），第二遍 2 B（[]）
```

前后对比（抽 3 条候选）：

| id | 前 | 后 |
|---|---|---|
| 9001 | 詹妮 / 实体 9001 / alias / entities:9001 / 0.9 | 已删 |
| 9002 | 瑞秋 / 实体 9002 / alias / entities:9002 / 0.9 | 已删 |
| 9003 | 吉诺 / 实体 9003 / alias / entities:9003 / 0.9 | 已删 |
| 8001 | 演员甲 / alias / evidence=manual | 保留 |

## 五、验收

```
$ cd /home/julia/fatfish/plugins/dsh-memory
$ npm test
ℹ tests 1082 / pass 1081 / fail 0 / cancelled 0 / skipped 1 / todo 0
$ npx tsc --noEmit
（无输出，0 error）
$ npm run build
✔ Build complete in 8285ms   # tsc --noEmit && tsdown
```

## 六、遗留 / 注意

1. ~~部分唯一索引未搬进快照~~（2026-12-10 批 3 已补）：`uq_entity_merge_src` / `uq_rel_live` 两条
   按 sqlite 侧原句在快照里 `CREATE UNIQUE INDEX … WHERE`（`scripts/lib/snapshot.mjs` 的 `PARTIAL_UNIQUE_INDEXES`），
   `check-kysely-pg` 复跑 146 项差异 0。详见 docs/batch3-runtime-2026-12-10.md §一。
2. pg 下 `VACUUM INTO` 备份语义仍缺（批次 3b）：clean-role / backfill 打印的「备份：…db」在 pg 下没有文件，只有 `deleted.json` 落盘。
3. ~~`scripts/lib/` 被 `.gitignore:15:lib/` 匹配~~（2026-12-10 批 3 已修）：`.gitignore:15` 改成 `/lib/`，
   `git check-ignore -v scripts/lib/snapshot.mjs` 不再命中，不需要 `git add -f`。
4. 生产 pg 上执行过 clean-role `--apply`（0 行删除，仅写 `~/memory/backup/*.deleted.json`），测试 schema `memory_cleanrole_t` 留在库中（未删，方便复核；要清可 `DROP SCHEMA memory_cleanrole_t CASCADE`）。

## 七、复核问答（2026-12-10 主会话追问，追加）

### 1. 三个数字是行数变化还是判定差异？为什么变

都是**脚本判定的计数**，不是库表行数；脚本回放逻辑一行未改，差异全部来自「数据源不同 → 输入不同」。同一个脚本换数据源各跑一次：

| 脚本 | 当前 pg（快照/默认库） | 12-03 sqlite 备份（`/home/julia/fatfish/backups/sqlite/memory-20261203-0420.db`） | 数字含义 |
|---|---|---|---|
| replay-item-review-962 | 目标批 cea5887 行=64770 成员 **3286** → 新口径送 **914**（复用 2372）、token **32181/8660** | 目标批 ec12e1 行=62555 成员 **2881** → 新口径送 **412**（复用 2469）、token **16545/4452** | 「送审条数」（送模型的条目数）与估算 token |
| memory-recall-coverage | **165 批**、正例 **1856**、A1 **4.1%**、A2 4.2% | **119 批**、正例 **1272**、A1 **4.5%**、A2 5.0% | 判定出来的批数/正例数/覆盖率 |
| replay-undo-mounts | 撤回 **23/33**、丢挂载 **490**、复活 **389** | 撤回 **29/33**、丢挂载 **222**、复活 **185** | 撤回时丢失/复活的 (entity_id, memory_id, role) 挂载键计数 |

- item-review：脚本按 `updated_ts` 取「最新 merge_batch」当目标批。12-03 时最新是 ec12e1（2881 条），现在 pg 里已长到 cea5887（3286 条）；该批内容更多，所以新口径送 914 而不是 412。`115697/31134` 是脚本里写死的 962 那条历史常量（`replay-item-review-962.mjs:271-272`），两个数据源都打同一组，不是本轮回放值。
- 快照保真验证：同一份数据（pg）经快照再用 sqlite 打开，item-review 输出与直连 pg 逐项相同（3286/914/2372/32181/8660）。
- mrc：正例来自「整理动作实际改过的旧条目」，12-03 之后的条目只会进当前库的分母/分子，所以批数 119→165、正例 1272→1856，覆盖率随之从 4.5% 变 4.1%（分母涨得更快）。
- undo：撤回的是固定的 S3 run（`s3_mx04hsm1`），但 12-03 之后 person/entity 有新的合并与人工编辑，合后状态变了：pg 上 10 步因 `mount_conflict/undo_newer_first` 撤不动（23/33），12-03 时只 4 步撤不动（29/33），丢失/复活计数也因此放大。

### 2. 没搬的部分唯一索引（2 条）

```
entity_merge     uq_entity_merge_src  UNIQUE (src_entity) WHERE undone_at = ''
person_relations uq_rel_live          UNIQUE (src_entity_id, COALESCE(dst_entity_id,-1), COALESCE(dst_label,''), kind, scope)
                                      WHERE valid_to = '' AND status IN ('active','pending')
```

- 快照里这两条只按整表唯一处理时会把存量历史行（已撤回的 merge、superseded 的关系）撞死，所以直接跳过；现在快照没有这两条约束。
- 影响范围：只有「在副本上写」的场景——`kysely-sqlite.ts:2646 insertRelation` 是裸 INSERT（不依赖约束），`kysely-sqlite.ts:3284 recordMerge` 也是裸 INSERT；生产 sqlite 走的不是快照，不受影响。缺约束 = 副本上不拦「同一 src 多条未撤回 merge」「同键多条 live 关系」的重复写入，读查询只看 WHERE，不受影响。check-kysely 146 项对照差异 0 可佐证当前无行为差。
- 排期：**批次 3**（3c 收尾时一起补 `CREATE UNIQUE INDEX … WHERE`），不单独开票——只影响副本保真，不阻塞任何现跑脚本。
- 2026-12-10 已补：两条索引都进了快照（建在数据落完之后，存量行撞约束会当场报错），`check-kysely-pg` 差异仍 0。

### 3. scripts/lib 需要 `git add -f` 的原因

`.gitignore:15` 的 `lib/` 没有前导斜杠，git 按「任意层级叫 lib 的目录」匹配，于是 `scripts/lib/` 也被忽略：

```
$ git check-ignore -v scripts/lib/snapshot.mjs
.gitignore:15:lib/	scripts/lib/snapshot.mjs
$ git ls-files scripts/lib        # 4 个老文件早已 tracked，ignore 只挡未跟踪文件
scripts/lib/db.mjs
scripts/lib/path-split.mjs
scripts/lib/speaker.mjs
scripts/lib/surface-invariants.mjs
```

- 已处理（2026-12-10 批 3）：`.gitignore` 改 `/lib/` 后三者一起入库：
  `scripts/lib/snapshot.mjs`、`scripts/export-pg-snapshot.mjs`、`docs/batch2-inline-dbsync-2026-12-10.md`，
  同 commit 带上批次 2 的脚本改动，commit message 见 `git log --oneline`。
