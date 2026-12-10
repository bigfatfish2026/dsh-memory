/**
 * store 的共享状态与基础设施。
 *
 * createStore 的原实现是一整段闭包：db 连接、metas、snapshotVersion、rowSeq 映射、
 * 向量句柄、粗实体匹配器、llm 句柄、分词缓存全都关在里面。拆模块时这些必须是**同一份**
 * 按引用共享——多一条连接、多一份 metas 就等于把行为和事务边界改了。所以这里统一成
 * 一个 state 对象，各模块只拿 state，不另开库、不另存副本。
 *
 * state 上挂的东西分两类：
 *   - 数据：db（内部兼容面）/ metas / snapshotVersion / maxRowSeq / rowSeqById / dim /
 *     vecIndex / coarseMatcher / pendingEnqueues / tokenCache / dfCache / 计数；
 *   - 基础设施：connect / tableExists / embedTexts / currentLlm / writeTx /
 *     enqueueEntityLater / attachLlm / flushEntityQueue。
 *
 * coarseMatcher 的创建留在 store.js：它必须在 ensureSchema 之后开，
 * 顺序写在一处比藏在 state 构造函数里好查；向量视图由 ready() 异步填 state.vecIndex。
 */
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { ensureDir } from '../shared/fs.js';
import { createKyselySqliteBackend, nodeSqliteDriver } from './kysely-sqlite.js';
import { createKyselyPgBackend } from './kysely-pg.js';
import { createPgBackend } from './pg-backend.js';
import { createPgMirror } from './pg-mirror.js';
import { enqueueEntityExtract } from '../entity-queue.js';
import { logStore } from './log.js';
import type { MemoryRecord, StoreConfig, StoreLlm, StoreState, StoreStateBase } from './types.js';

/**
 * 同一库文件的写事务排队：Kysely 走单连接，两个并发 save 不能同时 BEGIN；
 * 同进程多实例（测试、CLI 同时开库）也必须按库串行，否则后一个 BEGIN 会同步等锁、
 * 把前一个的 await 续体堵死（事件循环被 busy_timeout 卡住）。
 */
const TX_CHAINS = new Map<string, Promise<unknown>>();

/** 远端 BGE-M3 的 /embed。超时控制在中止器上，别在调用方另加计时。 */
async function embedRemote(apiUrl: string, texts: string[], timeoutMs: number): Promise<number[][]> {
  if (!apiUrl) throw new Error('dsh-memory: apiUrl 未配置，无法调用嵌入服务');
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const resp = await fetch(`${apiUrl.replace(/\/$/, '')}/embed`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ inputs: texts }),
      signal: ctrl.signal,
    });
    if (!resp.ok) throw new Error(`embed failed: HTTP ${resp.status}`);
    const data = await resp.json() as { embeddings: number[][] };
    return data.embeddings;
  } finally {
    clearTimeout(timer);
  }
}

function createInitialState(cfg: StoreConfig): StoreStateBase {
  const dir: string = cfg.storePath as string;
  // sqlite 分支的库文件路径（pg 下不打开它，真位置看 state.backend.location）；
  // 只有 schema.ts 的迁移副本 / 日志这类 sqlite 专有路径读它，别再当「事实源就在这」用。
  const dbPath = path.join(dir, 'memory.db');
  // 只作为「库里还没迁移时」的导入源存在，运行时不读不写
  const jsonlSource = path.join(dir, 'memories.jsonl');
  const rrfK = Math.max(1, Number(cfg.rrfK) || 60);
  ensureDir(dir);

  return {
    cfg,
    pgMirror: null,
    dir,
    dbPath,
    jsonlSource,
    rrfK,
    db: null,
    metas: [],
    /** 活跃视图版本：每次写事务提交 +1，快照据此失效（写后一定读到新数据）。 */
    snapshotVersion: 0,
    /** 写入闸计数：calls = 过闸次数，llm = 闸里真正发出的模型调用次数（compact 用它单独量闸成本）。 */
    gateCalls: 0,
    gateLlm: 0,
    maxRowSeq: 0,
    rowSeqById: new Map<string, number>(),
    dim: 0,
    vecIndex: new Map<string, Float32Array>(),
    coarseMatcher: null,
    /** 等异步入队落地（测试与关机前收尾用；正常写路径不 await 它）。 */
    pendingEnqueues: [],
    // 检索缓存（2026-11-15，审计存储中-4）：
    // 分词按记录对象缓存，df 跟着 snapshotVersion 走。
    tokenCache: new WeakMap<MemoryRecord, string[]>(),
    tokenBuilds: 0,
    dfBuilds: 0,
    dfCache: null,
    /** DedupeAgent 用的模型客户端：测试里可直接给假 llm；插件运行时只存 getter，每次现取。 */
    llmClient: null,
    llmGetter: null,
  };
}

/** 连接、取表、写事务：全部落在 state 上，任何模块拿到的都是同一条连接。 */
function installDb(state: StoreState, openSync: () => DatabaseSync): void {
  const { cfg } = state;

  /** 同步连接（向量层 / entity-graph / 写闸用）：sqlite 在 createStoreState 已开好，pg 懒开。 */
  function connect(): DatabaseSync {
    if (!state.db) state.db = openSync();
    return state.db;
  }

  function tableExists(name: string): Promise<boolean> {
    return state.backend.tableExists(name);
  }

  /**
   * 写事务：正文与向量同一条连接，同一事务；失败整笔回滚。
   * 事务体是 async（仓储都是 Promise），提交/回滚由后端驱动；同步模块照旧在
   * 同一条连接上写，SQL 天然落在这一笔里。
   */
  /**
   * 写事务串行化：按库排队（同进程多实例共享一条链），一次只让一个事务 BEGIN。
   * 以前事务体全同步，天然串行；改 await 之后必须自己排队。
   */
  async function writeTx<T>(label: string, fn: () => Promise<T> | T): Promise<T> {
    // 不再先 connect()：pg 没有同步连接；sqlite 的连接在 createStoreState 已开好，
    // 事务由 backend.transaction 自己保证连接可用。
    const run = async (): Promise<T> => {
      try {
        const out = await state.backend.transaction(async () => fn());
        state.snapshotVersion += 1;
        return out;
      } catch (error) {
        logStore(cfg, 'ERROR', `${label} 写入失败，已回滚`, String((error && (error as { message?: unknown }).message) || error));
        throw error;
      }
    };
    const key = state.backend.location;
    const prev = TX_CHAINS.get(key) ?? Promise.resolve();
    const out = prev.then(run, run);
    TX_CHAINS.set(key, out.then(() => undefined, () => undefined));
    return out;
  }

  Object.assign(state, { connect, tableExists, writeTx });
}

/** 模型/向量/异步入队：句柄一律现取（getter），绝不在 setup 期存 ctx 里的值。 */
function installRuntime(state: StoreState): void {
  const { cfg } = state;

  /** 每次用 llm 时现取：注入的是 ` => llmOf(ctx)`，重载后仍能拿到在线的 llm。 */
  function currentLlm(): StoreLlm | null {
    return typeof state.llmGetter === 'function' ? state.llmGetter() : state.llmClient;
  }

  /** 向量化入口：默认走远端 BGE-M3；测试/离线可传 cfg.embed 覆盖，别在写路径里另开一条。 */
  async function embedTexts(texts: string[]): Promise<number[][]> {
    if (typeof cfg.embed === 'function') return cfg.embed(texts);
    return embedRemote(cfg.apiUrl as string, texts, cfg.timeoutMs as number);
  }

  function enqueueEntityLater(memoryId: string): void {
    const p: Promise<void> = new Promise((resolve) => {
      // 不用 unref：这一拍只是把 INSERT 挪出写事务，unref 掉会在进程空闲时把入队直接丢给 GC
      setImmediate(async () => {
        try {
          if (cfg.entityQueue?.enqueue !== false) {
            await enqueueEntityExtract(state.backend, {
              memoryId,
              log: (line: string) => logStore(cfg, 'WARN', '实体队列', line),
            });
          }
        } catch (error) {
          logStore(cfg, 'WARN', '实体队列入队异常', String((error && (error as { message?: unknown }).message) || error));
        } finally {
          const i = state.pendingEnqueues.indexOf(p);
          if (i >= 0) state.pendingEnqueues.splice(i, 1);
          resolve();
        }
      });
    });
    state.pendingEnqueues.push(p);
  }

  /**
   * 注入模型客户端。传对象 = 测试/CLI 的固定假 llm；传函数 = 插件运行时每次现取
   * （` => llmOf(ctx)`，见 AGENTS「长任务：不持 setup ctx」）——setup 期绝不存 ctx.llm 的值。
   */
  function attachLlm(llm: StoreLlm | (() => StoreLlm | null) | null | undefined): boolean {
    if (typeof llm === 'function') {
      state.llmGetter = llm;
      state.llmClient = null;
      return true;
    }
    state.llmGetter = null;
    state.llmClient = llm || null;
    return Boolean(state.llmClient);
  }

  Object.assign(state, {
    currentLlm,
    embedTexts,
    enqueueEntityLater,
    attachLlm,
    /** 等异步入队落地（测试、关机收尾用；写路径不 await）。 */
    flushEntityQueue: () => Promise.all(state.pendingEnqueues.slice()),
  });
}

export function createStoreState(cfg: StoreConfig): StoreState {
  const state = createInitialState(cfg) as StoreState;
  const pgCfg = cfg.pg;
  // 存储后端开关：storage.backend 为准，pg.backend 是兼容旧配置的别名；默认 sqlite。
  // 两个键都给时 storage.backend 优先；值由 Config 的 Schema 收窄成 'sqlite' | 'pg'。
  const backendKind = cfg.storage?.backend ?? pgCfg?.backend ?? 'sqlite';
  const usePg = backendKind === 'pg';
  if (usePg) {
    const connection = {
      host: pgCfg?.host as string | undefined,
      port: pgCfg?.port as number | undefined,
      database: pgCfg?.database as string | undefined,
      user: pgCfg?.user as string | undefined,
      schema: pgCfg?.schema as string | undefined,
      passwordFile: pgCfg?.passwordFile as string | undefined,
    };
    // 主路径是 Kysely 的纯异步后端；state.backend 的所有仓储方法都走它。
    state.backend = createKyselyPgBackend(connection) as unknown as StoreState['backend'];
    // 同步壳只给还没迁完的同步模块（粗实体、whois、少数队列入口）用：它们手里要
    // DatabaseSync 形状的 prepare/exec。壳和异步后端连同一个 schema，但事务各自独立；
    // 新增写路径要么走 state.backend，要么尽快把对应同步模块迁过来，别在壳里写业务事务。
    const syncPg = createPgBackend({ ...connection, timeoutMs: pgCfg?.timeoutMs as number | undefined });
    installDb(state, () => syncPg.connect());
  } else {
    // 同一条 node:sqlite 连接供两用：Kysely 的异步仓储 + 向量层/同步模块。事务不会分家。
    const db = new DatabaseSync(state.dbPath, { allowExtension: true });
    try {
      db.exec('PRAGMA journal_mode = WAL;');
      db.exec('PRAGMA busy_timeout = 5000;');
      db.exec('PRAGMA synchronous = NORMAL;');
    } catch { /* PRAGMA 起不来也继续，库照样能读 */ }
    state.db = db;
    const backend = createKyselySqliteBackend({
      dbPath: state.dbPath,
      driver: nodeSqliteDriver(db),
      missingMessage: (missing: string) => {
        const message = `记忆库不存在：${missing}（先跑 scripts/migrate-jsonl-to-sqlite.mjs）`;
        logStore(cfg, 'ERROR', '打不开记忆库', message);
        return message;
      },
    }) as unknown as StoreState['backend'];
    (backend as { syncDb?: () => DatabaseSync }).syncDb = () => db;
    state.backend = backend;
    installDb(state, () => state.db as DatabaseSync);
  }
  installRuntime(state);
  // pg 镜像：挂在同一个后端旁边，默认关；start/stop 由插件装配处（index.ts）管。
  // 构造不连库、不读密码文件——第一次 tick 才懒连接，连不上只退避，不影响 store 启动。
  state.pgMirror = !usePg && cfg.pg?.enabled === true
    ? createPgMirror({
      db: () => state.connect(),
      pg: cfg.pg,
      intervalMs: Number(cfg.pg?.intervalMs),
      batchSize: Number(cfg.pg?.batchSize),
      reconcileMinutes: Number(cfg.pg?.reconcileMinutes),
      log: (level, message, detail) => logStore(
        cfg,
        level,
        `pg-mirror ${message}`,
        detail === undefined || detail === null || detail === '' ? undefined : detail,
      ),
    })
    : null;
  return state;
}
