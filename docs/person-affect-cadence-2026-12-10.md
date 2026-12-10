# person_affect 的同步周期：设计口径与落地实况（2026-12-10）

票：t-mxho88wb-0q24。只读查证 + 落档，不改代码、不改库。

## 一、结论

- 设计口径：**周级整表刷，别走增量**——`/home/julia/fatfish/docs/dsh-memory-person-index-2026.md:588`（§9.5）：
  「recalc_affect 周级整表刷，别增量，规则一改增量就全错。」
- 同稿另两处同口径：`:544`「情感重算周级就够」、`:412`「不实时算：derived 离线每天/每周刷一次，whois 只读表。」
  即：设计上 derived 类（co-player / attitude）都不实时算，粒度只到「周」，没有写死星期几。
- co-player 的周级节奏与 affect 同档：`:515`（attitude 由 recalc_affect 投影）、`:544`/`:588` 把两者放在 identity 段。
- 半衰：设计稿只写了关系排序的「180 天半衰期」（`:399`）；**态度打分的 30 天半衰只在源码**——
  `src/person-affect.ts:34` `AFFECT_HALF_LIFE_DAYS = 30`，注释 `:12`「按事件时间做指数衰减，半衰期 30 天」，
  算法 `:250-253` `0.5^(Δt/半衰期)`。设计稿正文没有这条数字；`docs/`、`plans/` 里 grep「半衰」另只有两处：
  上述 `:399`，以及 `/home/julia/fatfish/plans/backlog-bl-mxhb96yn-df5b.md:346`「衰减只用于算权重，不删 evidence」（讲 evidence 口径，不是周期）。
- 落地缺的：**affect 没有任何定时调度**。co-player 有周级入队，affect 只有手动脚本。

## 二、设计稿原文（更新节奏相关）

| 位置 | 原文 |
| --- | --- |
| `docs/dsh-memory-person-index-2026.md:412` | 「不实时算：derived 离线每天/每周刷一次，whois 只读表。」 |
| `:544`（§9.1） | 「节奏也混在一个槽里：记忆整理每天必须，实体合并每天，identifier 全量校验是月级的，情感重算周级就够。现在它们共享同一个 slot，快慢互相拖。」 |
| `:564`（§9.3 注册表） | 「cadence：daily / weekly / monthly，或一条 cron；」 |
| `:588`（§9.5） | 「派生数据重算：identity 段里拆两条 task。resolve_pending_names 每天跑……recalc_affect 周级整表刷，别增量，规则一改增量就全错。」 |
| `:515`（S8 派生边） | 「attitude：`recalc_affect` 刷完 `person_affect` 后，按行投影 `(src, dst, 'attitude', 'global', 'derived')` 边，只写边不写数值」 |

- 没有写「手动」：`:412` 明说离线刷；`:588` 明说别增量。设计稿只给了节奏，没给调度位置；实际观测到的手动跑法是 2026-11-29 的验收记录（`/home/julia/fatfish/docs/person-relations-eval-2026-11-29-rerun.md:74-81` 连着手跑 `node scripts/recalc-affect.mjs`）。
- 没有写「随落库增量」：反着写的——`:588`「别增量」；写入侧唯一写 `person_affect` 的是 `upsertAffect`（`src/person-affect.ts:674/957`），只在 `recalcAffect` 里调。
- 没有写具体星期几/时点：粒度只到「周」。

## 三、源码落地实况

### 3.1 co-player：周级，硬编码在 planPoolQueues

- `src/sleep/pool.ts:434` `const week = weekKeyOf(new Date());`
- `src/sleep/pool.ts:439-442` 原文：

  ```ts
  // S8：co-player 也是周级整表重算，ISO 周做 dedupe key；跟 person_metrics 同一档节奏。
  await enqueue(target, 'co_player_recalc', `co_player_recalc:${week}`, { week }, {
    dryRun, reviveDead: true, reviveKeys: ['week'], log: (line: string) => log(cfg, line),
  });
  ```
- `src/sleep/pool.ts:270-288` 消费：`op.kind === 'co_player_recalc'` → `recalcCoPlayer(db, { sbiDbPath, storePath, dryRun, log })`。
- `src/kind-handlers.ts:47`：`{ kind: 'co_player_recalc', channel: 'compact', pool: 'compact', maxAttempts: 5 }`。
- 节奏**没有配置项**：`src/index.ts:310-314` 二期读侧只加了 `whoisAttitude`、`sbiDbPath`，没有 cadence / 周期间隔；
  周级完全由 `weekKeyOf()` 的 ISO 周 dedupe key 决定（`src/person-metrics.ts:35`）。

### 3.2 affect：没有调度入口，只有手动脚本

- `src/kind-handlers.ts:29-50` 的 kind 清单里没有 `recalc_affect`（有 `resolve_pending_names` / `person_metrics` / `co_player_recalc`，没有 affect）。
- `src/sleep/pool.ts` 的 `planPoolQueues` 入队点：`:331` ingest_file、`:366` merge_batch、`:397` split_item、`:417` revocation_sweep、`:424` resolve_pending_names、`:429` entity_tidy、`:435` person_metrics、`:440` co_player_recalc ——**没有 affect**。
- `src/person-affect.ts:762` 的 `recalcAffect` 全仓调用方：
  ```
  $ grep -rln "recalcAffect" src scripts test
  scripts/recalc-affect.mjs
  src/person-affect.ts
  test/person-affect.test.mjs
  ```
  `src/` 内除定义文件外零调用（`grep -rn "recalcAffect" src/ | grep -v "^src/person-affect.ts"` 空输出）。
- 也就是说 `person_affect` 的 valence 只在有人跑 `node scripts/recalc-affect.mjs` 时更新；
  设计稿 `:588` 的「周级整表刷」没有落地成夜间任务，也没有 `affect.cadence` 之类的配置口子。

## 四、差在哪（一句话）

设计写的是「recalc_affect 周级整表刷」（`docs/dsh-memory-person-index-2026.md:588`），落地只把同档的 co-player 接进了 compact 池的 ISO 周入队（`src/sleep/pool.ts:439-442` + `src/kind-handlers.ts:47`），
affect 既没有 kind 注册、没有入队、也没有配置项，只能手动跑脚本；半衰 30 天（`src/person-affect.ts:34`）只存在于代码，设计稿未落笔。

## 五、2026-12-10 落地：周级自动重算（票 t-mxhogf0r-xrxt）

- **kind 注册**：`src/kind-handlers.ts` 加 `{ kind: 'recalc_affect', channel: 'compact', pool: 'compact', maxAttempts: 5 }`，紧挨 `co_player_recalc`。
- **入队**：`src/sleep/pool.ts` 的 `planPoolQueues` 周级分支，`enqueue(target, 'recalc_affect', \`recalc_affect:${week}\`, { week }, { dryRun, reviveDead: true, reviveKeys: ['week'] })`。
  与 co-player 同一个 `weekKeyOf()` ISO 周 key、同一套 dedupe / 复活口径；**没有新配置项**。
- **消费**：`src/sleep/pool.ts` 的 `startCompactPool` commit 分支 `op.kind === 'recalc_affect'` → `recalcAffect({ db, dryRun, llm: llmOf(ctx, { site: 'affect:pool' }), provider: cfg.provider, model: cfg.model })`。
  失败口径跟 co-player 一样：打 `[affect] 重算失败 op=<id>：<原因>`，把这条放回 pending（attempts+1），不拖整轮。
- **为什么加 kind + handler，而不是在周级分支里直接调**：队列是唯一的取活 / 记账 / 判死口子，直接调会绕过 attempts、lease、done 收口与 `[compact]` 计数；加 kind 后与 co-player 完全同形，测试也能覆盖到池这一段。
- **耗时实测**（pg 事实源；122 actor、475 候选、54 批、108 次模型调用）：dry-run 331.39s，真跑 268.04s。
  周级睡池的单任务预算 = `LEASE_MS` 600s（`src/ingest-queue.ts:59`），占 45%~55%。
  若候选涨到约 1000 条（批次翻倍）就会撞线：compact 池 concurrency=1、领下后不续租，超 600s 会被 reap 捞回 pending，同一周重跑一次（幂等，但白烧 token）。先看 `[affect] 汇总` 里的「截断后 / 批」数，过 800 条再考虑给池加续租。
- **pg 约束**：pg 没有 `sqlite_master`，`ensurePendingKinds` 在 pg 上是 noop，新 kind 必须单独补 `pending_ops_kind_check`。
  脚本 `scripts/migrate-pg-pending-kinds.mjs`（读 `KIND_DEFS`、DROP/ADD CHECK、幂等、支持 `--dry-run`）；2026-12-10 已执行，CHECK 现有 12 个 kind。
- **触发方式与频率**：不用手动。每轮 sleep 的 `planPoolQueues` 都会入队，ISO 周 dedupe key 保证一周只入队一次，由 compact 池串行执行。手动等价物是 `node scripts/recalc-affect.mjs`（全量、带 pg 快照备份；`--entity 102` 只算一人）。
- **本周凭据**：2026-W50 已在 2026-12-10 手工真跑过，`pending_ops` 里留了一行 `status=done` 的 `recalc_affect:2026-W50`。

验收数字（`person_affect`）：Anri#102 valence −0.7966 → −0.8006，evidence 23 → 24 条，updated_at `2026-12-10T11:44:31Z` → `2026-12-10T15:06:38Z`；表内行数 2 → 3（新增 七叶咕咕#6590，valence −1.0、low）。
