# 还在用 pg 同步壳的引用清单（2026-12-03，t-mx7l849r-n95c）

pg 模式下 `state.connect()` / `store.db()` 返回 `pg-backend.ts` 的 `DatabaseSync` 形状同步壳
（worker 里一条独立 pg 连接）；`state.backend` 是 `kysely-pg.ts` 的异步后端。两边连同一个
schema，但**事务各自独立**。本清单只列生产代码里仍拿同步壳的地方，标注能否直接切异步、
以及是否在启动 / 整理关键路径上。

## 一、整理（sleep）关键路径

| 位置 | 用途 | 能否直接切异步 |
| --- | --- | --- |
| `src/sleep/ledger-glue.ts:48-52` `pendingDb()` | 返回 `store.db()`，供 merge_batch 记账、split_item / merge_op 入队 | 能。`enqueue()` 已收 `BackendTarget`；同批要改 `actions/organize-agent/pool/replay/lint/merge-groups/pool-pass` 的 `pendingDb: () => DatabaseSync` 类型，`agents/merge.ts:1190 recordInvalidOps` 需补异步形（当前只收 DatabaseSync） |
| `src/sleep/actions.ts:29,88,119` | 超长正文转 split_item | 同上 |
| `src/sleep/organize-agent.ts:78,218,303,411` | 无效 merge op 落 merge_op、重放段取库 | 同上 |
| `src/sleep/pool.ts:52,179` `startCompactPool` | compact 池 claim / reap / channelStats，以及 person 同步族 | 部分能。claim/reap/stats 已收 `BackendTarget`；`scanPendingNameIssues` / `resolvePendingNames` / `computePersonMetrics` / `recalcCoPlayer` 仍是同步 DatabaseSync，需先异步化 |
| `src/sleep/pool-pass.ts:93,129,303` | 池调度取 db 给 compact 池/清算 | 部分能，同上 |
| `src/sleep/replay.ts:37,84,198,257` | 重放 pending_ops；`enqueueReplans(target)` 已走异步后端 | 能（只剩 split 入队这一处） |
| `src/sleep/lint.ts:27,97` | lint 段领待办 / 入队 | 能 |
| `src/sleep/merge-groups.ts:34,51` | 降级单对重排入队 | 能 |
| `src/split-pass.ts:77,482,546` | 超长子段入队 | 能。直接传 `store.backend` 即可 |
| `src/consolidate.ts:70,996` | add 候选超长入队 | 能 |
| `src/sleep/observation-pass.ts:96,565` | observe_task 领活与观察落库，默认 `store.db()` | 能。`observe-queue.ts` 的入口已收 `BackendTarget`，只剩 `deps.db` 这个测试覆盖口子 |
| `src/pipeline-split.ts:115,466,643` | 拆分流水线读写、running 重试 | 能，但面大（整段同步 SQL），单独一批迁 |
| `src/agents/split.ts:158-177,213,854,874`、`src/agents/merge.ts:139-194,1190` | 拆分/合并 agent 的账本写入 | 能，但面大；merge_op 入队这一处优先级最高（本轮已由 search_path 兜住） |

## 二、实体 / 人员关键路径

| 位置 | 用途 | 能否直接切异步 |
| --- | --- | --- |
| `src/entity-worker.ts:289` | `hasMemoryLinkTable(syncDbOf(target))` 判 memory_link 在不在 | 能。`backend.links.hasTable()` 现成 |
| `src/entity-worker.ts:576` | 实体写第二笔事务里 `writeSupersedesLink(syncDbOf(target)!)` | 能，但要把 `memory-link.ts` 的护栏（target active / 不覆盖 queue 边）搬成异步版；否则边写到另一条连接、与 `markDone` 不同事务 |
| `src/entity-worker.ts:656,767` | 入口 `store.backend ?? store.db()` | 已是异步优先，无需改 |
| `src/store/tools.ts:162,438` | memory_save / memory_merge 超长转 split 拿 `store.db()` | 能。`createStore` 有 `state.backend`，直接传 |
| `src/store/tools.ts:845,856,890` | whois 关系、观察证据、关系回读 | 能（读路径，优先级低） |
| `src/write-gate.ts:41,76-80` | 写入闸，裸连接用 `backendTarget` 包成异步面 | 已适配，无需改 |
| `src/entity-coarse.ts:81,111,188` | 粗实体字典 `buildCoarseDict(db)` | 能，需把签名改 `BackendTarget`；写记忆热路径，优先级中 |
| `src/person-relation.ts`、`src/person-affect.ts`、`src/person-maintain.ts`、`src/person-co-player.ts`、`src/person-metrics.ts` | 人员关系/态度/共演/指标，全部同步 DatabaseSync | 能，但面大；目前靠 search_path 正常跑 |
| `src/memory-link.ts:66,115,139,178` | supersedes 边读写，`withNestedTransaction` 判 isTransaction | 能，和 entity-worker:576 一起迁 |
| `src/entity-tidy.ts:1171,1665` | 合/撤事务用 `syncDbOf(target)?.isTransaction` 判外层 | 需异步事务能暴露「在事务里」；或改由调用方传标志。整理关键 |
| `src/lint-reject.ts:18-19`、`src/split-exit.ts:47` | 打回/退出记账 | 能，面小 |

## 三、只读 / 启动

| 位置 | 用途 | 结论 |
| --- | --- | --- |
| `src/store/memory-store.ts:87,123` | `ReadStore.db()` 暴露 `state.connect()` | 只读工具面；可切异步，但读路径不是本轮瓶颈 |
| `src/store/state.ts:223-228` | 装配：`state.backend = kysely-pg`，同步壳只给未迁移模块 | 设计口径；等上面清单清空后删 `pg-backend/pg-bridge/pg-worker` |
| `src/store/pg-mirror.ts:168,633` | 镜像链读 sqlite 连接 | pg 模式下不启动（`state.pgMirror` 仅 sqlite 后端创建），与同步壳无关 |

## 结论

- 本轮修完 search_path（`pg-worker.ts` 连接 options）后，同步壳里的裸 SQL 全部能落到配置
  schema，split_item / merge_op 入队不再报 relation 不存在。
- 真正该优先切的只有两处：`sleep/ledger-glue.ts` 的 `pendingDb()`（整条账本入队链）和
  `entity-worker.ts:576` 的取代边（事务一致性）。其余按面大小排后续批次。
