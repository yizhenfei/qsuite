# 策略回测加速（因子信号缓存、共享紧凑行情底座）与运行期进度/分阶段耗时遥测设计

> **原交付流程已被替代**。工单仅推同仓独立分支，由独立 QA 验证合并。发布与风险审批见[持续部署与长任务恢复](continuous-release.md)。

- **关联工单**：`#56`（挂载因子信号缓存、单飞去重与多核并行推理）、`#57`（共享不可变 `MarketView` 行情底座与紧凑定点布局）、`#58`（回测运行中进度心跳与分阶段耗时遥测）
- **基线提交**：`fad3b57`
- **姊妹设计**：[backtest.md](backtest.md)、[backtest-data.md](backtest-data.md)、[qworker.md](qworker.md)、[compute-accounting-and-scheduler.md](compute-accounting-and-scheduler.md)、[snapshot-isolation-and-equivalence.md](snapshot-isolation-and-equivalence.md)

---

## 0. 既有设计对齐、本质差异与待拍板决策点

### 0.1 与同仓既有设计的对齐矩阵

| 维度 | 与既有设计保持一致的部分 | 因回测业务本质差异需新增/区分的部分 |
| --- | --- | --- |
| **控制面与算力面分工** | 保持 `qworker` 100% 无状态（零 SQLite、零外网凭证），`qsuited` 单 `SqlitePool` 独占落库与任务状态机；延续 `QSW1` 协议与 `PROTOCOL_VERSION` 握手强校验（`426 Upgrade Required`） | `RunBacktest` 阶段拆分为「挂载因子信号生成（多核受控租赁）」与「策略撮合循环（单核独占租赁）」，并回传三段结构化耗时与缓存命中态 |
| **快照隔离与缓存模式** | 复用 `SharedDataEngine` 的 `ManifestId`（`manifest.json` SHA-256）强隔离、Weak 注册表 + 有界 LRU 保活池 + `IncrementalMemoryGuard` 高压驱逐范式 | 因子信号缓存与行情底座缓存均为**跨任务不可变读视图**，新增 `BacktestSignalCache`（内容寻址摘要键）与 `MarketSnapshotCache`（快照+区间键），并通过 `ChunkAdmission` 单飞驻留防死锁机制接入统一内存准入 |
| **线程预算与算力计量** | 严格遵守 `ExecutionBroker` 全局守恒 $N_{\text{pool\_busy}} + N_{\text{external\_leased}} \le C_{\text{eff}}$ 与 `ExternalThreadLease` 自动核秒计量，严禁在 `ComputePool` 内嵌套多线程 LightGBM | 将挂载 LGBM/GRU 推理移出 `ComputePool` 外层执行并在 `DataEngine::prepare` I/O 完成后租赁空闲核；LGBM 预测由逐日 FFI 循环改为同折分块批量预测，GRU CPU 推理按折并行 |
| **零二进制浮点红线** | 交易撮合、账户账本、分红除权、滑点与复权折算 100% 维持定点整数/`Decimal`（`PRICE_SCALE=4`、`ADJ_FACTOR_SCALE=10`、`i128` 中间精度） | 淘汰 `MarketView` 内冗余的 `Vec<DailyBar>`（每行 8 个 16B `Decimal`），以 `HistoryBar`（`#[repr(C)]` ABI v2 零拷贝切片）搭配 SoA 定点侧表 `limit_up`/`limit_down`/`rule_flags` 无损还原 `DailyBar` |
| **任务进度与单事务落库** | 复用 `WorkerToMaster::Progress` 通道、`tasks`（`stage`/`progress_done`/`progress_total`/`progress_unit`/`updated_at`）及 `task_stats`（`stage_durations_json`/`biz_counters_json`），维持 `save_and_complete_backtest_task` 单 `write_tx` | 为 `KernelProgress` 与 `WorkerToMaster::Progress` 新增可选 `stage` 字段；为 `backtest_runs` 新增可空列 `timing_json`（Migration v5），与 `metrics_json` 解耦并 100% 兼容历史无该字段记录 |

### 0.2 已拍板设计决策（确认定稿）

1. **挂载因子信号缓存作用域（`#56`）**：已确认 — 仅在 `qworker` 内存维护有界 LRU + 同节点并发 Single-Flight，同时补齐 `qsuited` 调度层对 `RunBacktest` 的 `warm_scopes` 软亲和路由（将同因子/同区间消融任务优先路由至已热节点）。**首期不做**跨节点持久化信号落盘（CAS/SQLite）。
2. **挂载重型因子多核租赁策略（`#56`）**：已确认 — 突发吃满空闲核（`desired = C_eff`，按可用余量自动截断），单因子与同因子多并发单飞 Leader 最快算完释放；不同因子串行接力，特征网格峰值内存仅 1 份。
3. **共享行情底座的区间复用粒度（`#57`）**：已确认 — 缓存键剥离 `benchmark`，支持同 `manifest_id` 下的**覆盖超集命中**（若已缓存底座满足 `loaded_first <= req_first && req_last <= loaded_last`，直接复用最小覆盖底座；每任务 `MarketView` 维护 `window_first` 严格裁切回看下界与当日阶段可见性，确保与精确区间加载逐笔一致），未命中时精确区间 Single-Flight 装载。
4. **跨负载统一共享缓存总池与两级驱逐（`#56` + `#57`）**：已确认 — 废弃各缓存互不连通的静态小配额，改为**共享 65% 总缓存池**（默认等于 `field_cache_limit_mb + dedup_cache_limit_mb` = `memory_limit_mb * 65%`，高压减半；显式配置的 `field_cache_mb` / `dedup_panel_cache_mb` 作为可选单类上限兼容保留）：
   - 超出共享总上限时，按跨缓存单调 `Instant` 执行**全局跨缓存 LRU** 淘汰最久未用空闲项（覆盖 `field_cache`、`dedup_panel_cache`、`curation`、`market_cache`、`signal_cache`）；
   - 真正触发 `IncrementalMemoryGuard` 准入内存紧张时采用两级驱逐：普通 `evict` 先释放大块、重读快的空闲 `field_cache` / `stash` / `panel_cache` / `market_cache`；体积小但重算昂贵的空闲 `signal_cache` 与 `curation` 放 `last_resort` 兜底驱逐。
5. **分阶段耗时遥测的持久化载体（`#58`）**：已确认 — `backtest_runs` 新增可空列 `timing_json TEXT`（Backtest Migration v5，`ALTER TABLE` O(1) 无损升级），同步在 `save_and_complete_backtest_task` 同事务内回写 `task_stats.stage_durations_json` 与 `biz_counters_json`，在任务详情、回测详情与 `qsuite backtest show --json` 对称暴露。
6. **前端 Web 界面范围（`#58`）**：已确认 — 本次聚焦后端、协议、HTTP API 与 CLI（`TaskCenter` 已自动渲染实时 `stage` 与交易日进度），仅同步 `web/src/api/types.ts` 可选类型定义，不改前端界面布局。
7. **代码交付策略**：已确认 — 按依赖顺序分 3 个独立提交直接合入 `origin/main`（`SKIP_DEPLOY=1` 不发布生产）：**`#57` → `#56` → `#58`**，每单全量质量门禁通过后独立 `ready-for-qa` 移交 QA。

---

## 1. 总体分层架构

```mermaid
flowchart TB
    subgraph Control["qsuited 控制面 (单 SqlitePool, 原子 write_tx)"]
        API["HTTP API & CLI 入口"]
        BtMgr["JobManager::run_backtest (进度节流 + 归档编排)"]
        Cluster["WorkerCluster + ComputeScheduler (Backtest warm_scopes 软亲和)"]
        DB["SQLite: tasks / task_stats / backtest_runs(timing_json)"]
        API --> BtMgr
        BtMgr --> Cluster
        BtMgr --> DB
    end

    subgraph Worker["qworker 无状态算力节点"]
        WS["WS Frame Dispatcher (QSW1 v9)"]
        Guard["IncrementalMemoryGuard + ChunkAdmission (FlightParkGuard)"]
        Broker["ExecutionBroker (N_pool_busy + N_external_leased <= C_eff)"]
        SigCache["BacktestSignalCache (Weak + LRU + Single-Flight)"]
        MktCache["MarketSnapshotCache (Weak + LRU + Single-Flight + 超集匹配)"]
        DataEng["SharedDataEngine + CasMarketStore"]
        Engine["BacktestEngine (MarketView 轻量游标 + 进度回调)"]

        WS --> Guard
        WS --> SigCache
        WS --> MktCache
        SigCache --> Broker
        SigCache --> DataEng
        MktCache --> DataEng
        SigCache --> Engine
        MktCache --> Engine
        Engine --> Broker
    end

    Cluster <-->|"RunBacktestRequest / Progress(stage,done,total) / RunBacktestOutput(timing)"| WS
```

单次回测在 `qworker` 内的执行流水线严格划分为三个无重叠计时的阶段：

1. **阶段 A — 因子信号生成（`因子信号生成`）**：对挂载因子逐个计算内容摘要键 → 查 `BacktestSignalCache`（命中直接 `Arc::clone`；并发同键加入 Single-Flight 零线程等待；未命中则由 Leader 在 `DataEngine::prepare` 后向 `ExecutionBroker` 动态租赁空闲核执行多核并行计算并发布 `Arc<DailyFactorTable>`）→ 释放多核租约。
2. **阶段 B — 行情数据装载（`行情数据装载`）**：查询 `MarketSnapshotCache`（命中或超集匹配直接 `Arc::clone`；并发同区间加入 Single-Flight 等待；未命中则由 Leader 通过 `ChunkAdmission` 预留紧凑底座峰值内存后一次性读盘构建不可变 `Arc<MarketSnapshotBase>`）→ 构造每任务独占的轻量 `MarketView` 游标（< 100 KiB）。
3. **阶段 C — 策略回测循环（`策略回测循环`）**：向 `ExecutionBroker` 租赁 `1` 个外部线程 → 加载原生策略动态库 → 驱动 `BacktestEngine::run_with_market_view` 逐日执行盘前结算、回调、撮合与绩效统计，期间按节流策略经 `WorkerToMaster::Progress` 上报交易日进度与心跳 → 返回含 `BacktestTiming` 的 `RunBacktestOutput`。

---

## 2. 挂载因子信号缓存、单飞去重与多核并行推理（`#56`）

### 2.1 `DailyFactorTable` 紧凑共享信号容器与热路径零分配转换

当前 `crates/qsuite-worker-proto/src/kernel/backtest.rs` 在因子求值完成后，对每条 `(SecurityId, f64)` 逐条执行 `id.to_string().parse()`（约 534 万次堆分配与字符串解析）并排序；随后多槽位绑定时整表 `.clone()`，进入 `BacktestEngine::run_with_options` 后又对全部日期重复排序一次。

重构为 `qsuite-backtest` 公开的不可变、构造即有序、零拷贝共享容器 `DailyFactorTable`：

```rust
/// 不可变、按 (trade_date ASC, symbol ASC) 严格有序的日频挂载因子信号表。
/// 内部使用单块连续 Vec<FactorView> 消除按日 Vec 堆碎片，跨槽位与跨并发任务通过 Arc 零拷贝共享。
#[derive(Debug, Clone, PartialEq)]
pub struct DailyFactorTable {
    dates: Box<[TradeDate]>,
    offsets: Box<[usize]>,       // len == dates.len() + 1
    entries: Box<[FactorView]>,  // size_of::<FactorView>() == 24 B
}

impl DailyFactorTable {
    pub fn from_daily_rows(rows: BTreeMap<TradeDate, Vec<(SecurityId, f64)>>) -> Self;
    pub fn from_factor_map(map: BTreeMap<TradeDate, Vec<FactorView>>) -> Self;
    pub fn slice_on(&self, date: TradeDate) -> &[FactorView]; // O(log D) 二分查 dates
    pub fn heap_bytes(&self) -> usize;
}
```

- **结构化直接转换**：将 `qsuite-backtest/src/lib.rs` 中既有的栈上 12 字节拷贝函数 `fn symbol(id: SecurityId) -> Symbol` 公开为 `pub fn symbol_from_security_id(id: SecurityId) -> Symbol`，彻底消除 534 万次 `to_string().parse()` 堆分配。
- **单次排序不变量**：`DailyFactorTable` 构造时对每日切片执行 `is_sorted_by_key(|v| v.symbol)` 线性检查（由于 `SecurityId` 内部按 `(code: [u8; 6], exchange)` 排序且 `Sse("SH") < Szse("SZ")`，与 `Symbol` 字典序天然一致，常规路径 O(N) 跳过排序；仅未有序输入执行一次 `sort_unstable_by_key`）。`BacktestConfig::factors` 类型演进为 `BTreeMap<String, Arc<DailyFactorTable>>`（并提供 `insert_factor_map` 便捷方法供测试使用），`BacktestEngine` 入口直接消费已保证有序的 `&[FactorView]`，彻底移除重复排序与多槽位深拷贝。
- **内存收益**：534 万单元单份精确占用 `5.34M * 24 B ≈ 128 MiB`（零 `Vec` 扩容冗余、零每日期 `Vec` 指针与 BTreeMap 节点开销）；4 并发同因子回测总信号内存由 ~600 MiB 降至 **128 MiB**。

### 2.2 内容寻址隔离键 `BacktestSignalKey`

所有可能影响挂载因子每日 `FactorView` 输出的维度均强制纳入隔离键，通过 SHA-256 生成定长摘要：

```rust
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BacktestSignalKey {
    pub manifest_id: ManifestId,   // manifest.json 全文 SHA-256；行情更新 100% 失效
    pub start_date: TradeDate,     // 具体起始交易日
    pub end_date: TradeDate,       // 已解析的具体结束交易日（禁止存 Option）
    pub source_digest: [u8; 32],   // 下述规范化内容的 SHA-256
}
```

`source_digest` 按因子类别包含全部确定性维度（带域分隔前缀标签，杜绝跨类碰撞）：

| 因子类型 | `source_digest` 涵盖字段（严格有序编码） |
| --- | --- |
| `Expr` | `"expr:v1"`, `checked.expr_hash`, `expr_toml`（规范化原文）, `study_universe`, `study_benchmark`, `study_min_list_days` |
| `Lgbm` | `"lgbm:v1"`, `preprocess`, `train_universe`, `train_benchmark`, `train_min_list_days`, 有序 `input_exprs`（每个含 `checked.expr_hash`）, 有序 `fold_models`（每折 `fold_index`, `pred_start`, `pred_end`, `best_iteration`, `sha256(model_str)`） |
| `Gru` | `"gru:v1"`, `spec_hash`, `train_universe`, `train_benchmark`, `train_min_list_days`, 解析后的运行设备类别（`Cpu`/`Metal`/`Cuda`）, 规范化 `gru_config`（不含未解析 `Auto`）, 有序 `extra_factors`（`expr_toml`）, `sha256(model_blob_bytes)` |

> **Design Rationale（为何使用内容摘要键而非数据库 `factor_id`）**：`qworker` 定位为无状态纯函数计算节点，输入即真源。采用内容摘要键天然保证两重安全：① 因子表达式、预处理参数或折模型内容发生任意微小变更时自动产生新键，绝不命中过期信号，也无需依赖易漏发的跨节点失效广播；② 不同课题或不同命名引用同一不可变表达式/模型时可直接安全复用。

### 2.3 同节点并发 Single-Flight 状态机与取消隔离

`BacktestSignalCache`（以及第 3 节的 `MarketSnapshotCache`）共享同一套通用有界 `SharedArtifactCache<K, V>` 引擎，组合三类结构：
- `weak: HashMap<K, Weak<V>>`：记录当前仍在被活跃任务持有的共享产物（即使 LRU 预算因高压降为 0，在途活跃产物仍可被后续并发任务共享）；
- `lru: LruPool<K, Arc<V>>`：受 `target_bytes` 管控的空闲保活池，按 `manifest_id` 分世代；`manifest_id` 切换时自动清空旧世代；
- `flights: HashMap<K, Arc<InFlight<V>>>`：同节点并发单飞协调槽。

```mermaid
stateDiagram-v2
    [*] --> Lookup: 请求 Key
    Lookup --> CacheHit: 命中 LRU 或 Weak 强升级成功
    Lookup --> FollowerWait: 命中现有 InFlight
    Lookup --> LeaderCompute: 未命中，原子插入 InFlight 并成为 Leader

    LeaderCompute --> PublishReady: 计算成功，写入 Weak+LRU，标记 Ready 并 notify_all
    LeaderCompute --> LeaderCancelled: Leader 被取消或 panic，Drop 守卫移除 Flight 并 notify_all
    LeaderCompute --> LeaderFailed: 确定性错误，标记 Failed(msg) 移除 Flight 并 notify_all

    FollowerWait --> CacheHit: 收到 Ready(Arc)
    FollowerWait --> Lookup: 收到 LeaderCancelled，未取消的 Follower 重新竞选 Leader
    FollowerWait --> ErrorOut: 收到 Failed(msg) 或自身 stop 置位

    CacheHit --> [*]
    PublishReady --> [*]
    ErrorOut --> [*]
```

**关键并发安全不变量**：
1. **Leader 取消不波及 Follower**：并发 4 个回测共享同一 `InFlight` 时，若仅取消第 1 个（Leader）任务，Leader 退出时其 RAII `FlightGuard` 将状态置为 `Aborted`、从 `flights` 移除并 `notify_all()`；仍在等待且自身 `stop == false` 的 Follower 醒来后重新执行 Lookup，由其中一个无缝接替成为新 Leader 完成计算，绝不因单个任务取消导致其余 3 个正常任务误取消。
2. **Follower 零线程占位 + 内存准入防死锁**：Follower 在等待 `InFlight` 的 `Condvar` 期间，**不持有**任何 `ExecutionBroker` 线程租约与 `ComputePool` 槽位，且必须通过 `ChunkAdmission::park_for_flight()` 临时递减 `IncrementalMemoryGuard.executing` 并唤醒 `guard.wake`（详见第 5.1 节），防止 Leader 需要触发 `last_resort` 驱逐时因 Follower 计入 `executing` 而死锁。
3. **锁外释放大对象**：LRU 淘汰、`retain_manifest` 与 `evict_idle` 均先在锁内将待释放 `Arc<V>` 移入局部 `Vec`，释放 `Mutex` 后再 `drop`，彻底避免释放数百 MiB 堆内存时阻塞其他任务查表。

### 2.4 多核并行推理与 LGBM 按折批量预测

1. **解除单核锁死与线程守恒（`Lgbm` / `Gru` / `Expr` 分治）**：
   - 将 `KernelSession::run_backtest` 中原 `self.pool.evaluate_cancellable(req.mounted_factors, ...)` 拆分为两阶段：
     - **阶段 1（缓存与单飞分发）**：对所有 `req.mounted_factors` 先查 `BacktestSignalCache`；所有命中项直接取得 `Arc<DailyFactorTable>`，单飞跟随项先等待或按需并发等待。
     - **阶段 2（未命中项按算子类型调度）**：
       - 多个未命中 `Expr` 因子：批量提交至 `self.pool.evaluate_cancellable(...)`，复用全局 `ComputePool` 多核并行求值；
       - 未命中 `Lgbm` 因子：在 `ComputePool` **外部**执行（杜绝嵌套超卖）。先调用 `DataEngine::prepare` 完成行情/CAS 读取（此阶段持有 **0** 外部线程，不虚占核心），再向 `self.broker` 调用 `lease_external(self.pool.num_threads(), stop)` 动态租赁当前全部可用空闲核心（例如空闲 16 核机授出 16 核；若已有 1 个回测在策略循环占 1 核，则授出 15 核），将 `Some(lease.threads())` 传入 `predict_on_view_with_runtime`。计算结束立即 `drop(lease)` 归还多核，随后策略主循环仅租赁 `1` 核；
       - 未命中 `Gru` 因子：先 `DataEngine::prepare`。若解析为 GPU（`Metal`/`Cuda`），租赁 `1` 核由 GPU 硬件并行完成推理；若解析为 CPU，租赁 `min(fold_count, self.pool.num_threads())` 核，在 `FeatureGrid::build_from` 阶段使用 `evaluate_batch` 并行计算多条 `extra_factors`，并在 `predict_gru_signals_on_view` 阶段通过 `std::thread::scope` 按折并行执行各折独立 `GruModel` 前向推理（每折内部仍为单线程确定性 Candle CPU 运算，零 BLAS 依赖）。
   - **线程守恒验证**：`qsuite_eval::evaluate_batch` 使用独立 `std::thread::scope`（不经 `ComputePool`），LightGBM C API 显式传入 `num_threads = lease.threads()`，且 `ExecutionBroker` 在授出 `external_leased` 时同步收紧 `ComputePool` 上限至 `max(C_eff - external_leased, 1)`，与既有 `RunCombine` / `EvalLgbm` 完全一致，严格保证无多层嵌套超卖。
2. **`predict_on_view_with_runtime` 按折连续批量预测（`crates/qsuite-combine/src/engine.rs`）**：
   - 当前实现在每个 `FeatureBlock`（最多 64 交易日）内对每一天单独构造 `block.matrix(row_samples)` 并调用一次 `booster.predict_row_major_f32_with_threads`（1212 日产生 1212 次 C FFI 调用与 OpenMP 线程池启动屏障）。
   - 优化为**块内按折连续分批**：遍历 `block.rows`，将连续映射到同一 `fold_idx` 的行区间 `r_start..r_end` 合并为一次 `batch_samples = features.layout.samples(r_start..r_end)` 调用（`row_offsets` 单调前缀和保证样本行连续），一次 `booster.predict_row_major_f32_with_threads(&block.matrix(batch_samples), batch_samples.len(), checked.len(), snapshot.best_iteration, Some(threads))` 产出整段预测值，再按每日 `samples(row..row+1).len()` 切片回填 `signals[date]`（空样本日原样写入 `Vec::new()`）。
   - **Bit-Exact 数值等价保证**：LightGBM GBDT 推理中每一样本行独立遍历相同的决策树集合并按相同树序累加，跨样本行无任何浮点归约；OpenMP 多线程仅沿行维度静态分片。因此无论按单日、按折批量还是改变 `num_threads`，每个 `(date, security_id)` 输出的 `f64` 均满足**逐位一致（bit-exact）**。
   - **兼顾进度回调与取消响应**：在 `predict_on_view_with_runtime` 入口增加可选进度钩子（或保留原签名、新增 `predict_on_view_with_progress`），每完成一个折批即检查 `stopped()` 并触发进度心跳回调，确保长周期冷算不静默。

### 2.5 控制面 `RunBacktest` 暖缓存软亲和路由

当前 `crates/qsuite-jobs/src/cluster/backend.rs` 仅对 `ExactDedup` 在下发前设置 `self.dispatch.scope`，`RunBacktest` 下发前 `batch.scope` 为空串，导致多节点集群下连续回测无法利用 `WorkerTelemetry::warm_scopes` 命中同一热节点。

本次补齐对称亲和键：在 `ComputeRequest::RunBacktest` 进入调度前与 `qworker` 返回 `RunBacktestOutput::panel_scope` 时，使用同一纯函数计算规范化亲和域：
```text
bt:{start_date}:{end_date}:{lookback_days}:{primary_factor_digest_16_or_none}
```
- 单节点场景下无额外影响；多节点弹性算力池下，围绕同一组合因子与回测区间发起的消融网格会优先软亲和路由至已有热信号与热行情底座的节点（节点满载时由 EFT 调度器自动溢流至空闲节点，不形成单点瓶颈）。

---

## 3. 共享不可变行情底座与紧凑定点布局（`#57`）

### 3.1 现网内存账单拆解与紧凑 SoA 定点设计

当前 `MarketView`（`crates/qsuite-backtest/src/market_view.rs`）中每只证券的 `SecurityHistory` 同时保存两份完整日线数组：
- `raw: Vec<DailyBar>`：含 8 个 16B `rust_decimal::Decimal` + `SecurityId` + `TradeDate` + `volume` + 状态字段 ≈ **160 B/行**；
- `history: Vec<HistoryBar>`：`#[repr(C)]` ABI v2 结构体 = **80 B/行**；
- 加上 `Vec` 25%–50% 扩容余量与每证券 `BTreeMap` 节点，单份 6 年期（1462 日 × ~5000 标的 ≈ 6.5–7.0M 单元）实测净增 **1.56–1.90 GiB**，且每次回测独立读盘构建一份。

审视 `DailyBar` 全部字段与 `HistoryBar` 的差集：
- `security_id`：同一证券所有行恒等，仅需在 `SecurityBase.info` 存 1 份；
- `trade_date`、`pre_close`、`open`、`high`、`low`、`close`、`volume`、`amount`、`trade_status`：已全部以精确定点 `DateInt(i32)` / `Price(i64, PRICE_SCALE=4)` / `Money(i64, PRICE_SCALE=4)` / `Qty(i64)` / `TradeStatus(u8)` 存于 `HistoryBar`，与 Parquet 物理存储 `DECIMAL(18, 4)`（`INT64`）一一无损双射；
- 唯一未含于 `HistoryBar` 的仅 3 个交易制度字段：`limit_up`（`DECIMAL(18, 4)`）、`limit_down`（`DECIMAL(18, 4)`）以及 `has_price_limit`（1 bit）+ `risk_status`（2 bits）。

据此将每只证券的不可变数据收敛为 **SoA 紧凑定长切片**（`Box<[T]>` 消除 100% `Vec` 扩容余量）：

```rust
/// 规则标志位编码（1 字节）:
/// bit 0: has_price_limit (0/1)
/// bits 1..3: risk_status (0=Normal, 1=ST, 2=Delisting)
#[derive(Debug)]
struct SecurityBase {
    info: SecurityInfo,
    history: Box<[HistoryBar]>,       // 80 B/行（ABI v2 零拷贝切片，Exact i64 PRICE_SCALE=4）
    limit_up: Box<[i64]>,             //  8 B/行（Exact i64 PRICE_SCALE=4，无涨跌停为 0）
    limit_down: Box<[i64]>,           //  8 B/行（Exact i64 PRICE_SCALE=4，无涨跌停为 0）
    rule_flags: Box<[u8]>,            //  1 B/行
    factors: Box<[(DateInt, i64)]>,   // 稀疏累计后复权因子（Exact i64 ADJ_FACTOR_SCALE=10）
    industry: Box<[SecurityIndustry]>,
    capital: Box<[ShareCapital]>,
}
```

**精确内存收益测算（以 Study 3 约 6.8M 证券-交易日单元为例）**：

| 指标 | 优化前（独立 `MarketView`） | 优化后（紧凑 `Arc<MarketSnapshotBase>`） | 降幅 |
| --- | --- | --- | --- |
| 每单元行情内存 | ~280 B（`160B DailyBar + 80B HistoryBar + Vec slack`） | **97 B**（`80 + 8 + 8 + 1`，零 `Vec` slack） | **-65.4%** |
| 单次回测底座内存 | ~1.85 GiB | **~0.66 GiB** | **-64.3%** |
| 4 并发同区间回测总行情内存 | ~7.40 GiB（4 份独立读盘） | **~0.66 GiB**（1 份共享底座 + 4 × <0.1 MiB 游标） | **-91.1%** |
| 热路径 `visible_bar` 构造 | 每次对 `limit_up/limit_down` 做 `Decimal -> i64` 转换 | 直接读取 `Price(limit_up[row])` / `Price(limit_down[row])` | 零转换开销 |

> **Design Rationale（为何 `limit_up`/`limit_down` 采用 `i64` 而非 `i32`）**：Parquet 规范（[backtest-data.md](backtest-data.md)）将价格定义为 `DECIMAL(18, 4)` 物理 `INT64`。使用 `i64` 可 100% 无损承载任意合法 `DECIMAL(18, 4)`（无 `i32` 在 21.4 万元处的溢出隐患），相较 `i32` 每单元仅多 8 B（全市场 6 年约 54 MiB），换取零精度风险与零异常分支，严格守住零浮点与精确记账红线。

- **`raw_bar_on` 语义无损还原**：`MarketView::raw_bar_on(&self, sym: Symbol, date: TradeDate) -> Option<DailyBar>` 改为按值返回 `DailyBar`（`DailyBar` 全为栈上 `Copy` 字段，仅在订单撮合 `broker.rs` 与除权 `corporate_action.rs` 等低频路径调用），由 `HistoryBar` 与 `limit_up`/`limit_down`/`rule_flags` 通过 `Decimal::new(raw, PRICE_SCALE)` 无损还原，账本与撮合路径逐分逐厘完全等价。

### 3.2 不可变底座 `MarketSnapshotBase` 与每任务轻量游标 `MarketView` 解耦

```rust
/// 跨并发回测任务安全共享的只读行情底座（100% 不可变，Send + Sync，零 OnceCell）。
pub struct MarketSnapshotBase {
    manifest_id: String,
    latest_date: TradeDate,
    calendar: TradingCalendar,
    loaded_first: TradeDate,
    loaded_last: TradeDate,
    securities: Box<[(Symbol, SecurityBase)]>, // 按 Symbol 升序，二分查找 O(log N) + 顺序扫描缓存友好
    indexes: Box<[(Symbol, IndexBase)]>,       // 按 Symbol 升序
    actions: BTreeMap<TradeDate, Box<[CorporateAction]>>,
    heap_bytes: usize,                         // 构造时一次性精确汇总，供 LRU 与遥测计量
}

/// 每场回测独占的轻量游标视图（< 0.1 MiB）。
pub struct MarketView {
    base: Arc<MarketSnapshotBase>,
    range: Range<usize>,                        // 本次回测 [start, end) 在 calendar 中的下标范围
    window_first: DateInt,                      // dates[start.saturating_sub(lookback_days)]，超集复用硬裁切下界
    day: usize,                                 // 当前交易日游标
    phase: TradingPhase,                        // 当前交易阶段游标
    benchmark_prior: Option<BenchmarkPrior>,    // 仅当 prev_trade_date(start) 早于 loaded_first 或停牌时按需解析的 32B 标量
    filtered: OnceCell<Box<FilteredMarket>>,    // 单日单阶段筛选缓存
    forward_slots: Vec<OnceCell<Box<ForwardHistory>>>, // 按证券下标索引，保持 &[HistoryBar] 借用生命周期
    touched_forward: RefCell<Vec<usize>>,       // 仅记录当日实际初始化过的下标，set_day_phase O(touched) 清理
    constituents_slots: Vec<OnceCell<Vec<Symbol>>>,    // 按指数下标索引（~10 项）
}
```

**关键设计与边界保证**：
1. **消除每阶段 O(N) 全量清缓存开销**：原 `set_day_phase` 在每个交易日的 4 个阶段均遍历全部 ~5,500 只证券清空 `forward` 槽位（4,848 × 5,500 ≈ 2,660 万次迭代）；引入 `touched_forward` 脏下标表后，每阶段仅清理策略实际访问过的证券，时间复杂度由 $O(N_{\text{all}})$ 降至 $O(N_{\text{touched}})$，且完全保持 `unsafe_code = "forbid"` 下的 `&[HistoryBar]` 零拷贝安全借用。
2. **严格阶段可见性与超集复用防越界（Zero Lookahead & Zero Lookback Leakage）**：
   - `MarketSnapshotCache` 查找时，在同 `manifest_id` 下优先匹配精确键 `(manifest_id, req_first, req_last)`，其次选择满足 `loaded_first <= req_first && req_last <= loaded_last` 且日期跨度最小的已驻留覆盖底座；
   - `MarketView` 对 `history(sym, count, adj)`、`index_history(index_id, count)`、`last_known_close(sym, up_to)` 统一以 `self.window_first` 裁切下界（`start = start.max(first_idx_ge_window_first)`），并严格以 `self.date()` 与 `self.phase`（`includes_today(self.phase)`）裁切上界；
   - 因此，即使策略请求 `count > lookback_days` 或复用了一个起止范围更宽的共享底座，所有查询结果（日线、前复权、基准净值、停牌最近收盘、公司行为、行业、股本）与精确区间独立读盘的结果 **100% 逐字段完全一致**。
3. **基准剥离与零冗余读盘**：`MarketSnapshotBase` 不绑定 `benchmark`，全量 `IndexDailyBar` 已按 `[loaded_first, loaded_last]` 载入。构造 `MarketView::from_base(base, store, start_date, end_date, lookback_days, benchmark)` 时，仅在极少数 `lookback_days == 0` 或非指数基准在整个 `[loaded_first, start)` 停牌的场景下才回查 `store` 解析单日 `BenchmarkPrior`，99.9% 的常规回测（`lookback_days = 250`）零额外磁盘 I/O。
4. **快照原子一致性校验**：`MarketSnapshotBase::load` 开始前读取 `manifest.json` 原始字节并计算 `ManifestId`（同时支持与 `RunBacktest` 传入的 `pinned_manifest` 核对），读完所有 Parquet 分片后再次校验 `manifest` 未漂移，杜绝跨快照混合读盘。

---

## 4. 运行中进度心跳与分阶段耗时遥测（`#58`）

### 4.1 运行中进度心跳与子阶段状态流转

1. **协议扩展（`crates/qsuite-worker-proto/src/protocol.rs`）**：
   - 推进 `PROTOCOL_VERSION: 8 -> 9`（遵循 `compute-accounting-and-scheduler.md §3`，版本不匹配时握手返回 `426` 自动热升级）；
   - `KernelProgress` 与 `WorkerToMaster::Progress` 新增字段：
     ```rust
     #[serde(default, skip_serializing_if = "Option::is_none")]
     pub stage: Option<String>,
     ```
   - 既有 `RunCombine` 继续填充 `stage: None`（保持 100% 行为不变）。
2. **`qworker` 侧子阶段与节流发射**：
   - 进入 `KernelSession::run_backtest` 后，首先通过 `TradingCalendar` 在 O(1) 内算出本次回测总交易日数 `total_days`（`progress_unit` 全程固定为 `"交易日"`，与归档阶段完全一致且 `progress_done` 严格单调不回退）；
   - 三个明确子阶段（中文直白业务名，不暴露工程内部代号）：
     - **`因子信号生成`**（仅当 `!req.mounted_factors.is_empty()`）：进入时立即上报 `(stage: "因子信号生成", done: 0, total: total_days)`；长周期 LGBM/GRU 推理期间每折批完成且距上次上报 `>= 2s` 发射保活心跳（`done: 0, total: total_days, line: "因子信号生成（k/N 折）"`）；
     - **`行情数据装载`**：进入时立即上报 `(stage: "行情数据装载", done: 0, total: total_days)`；
     - **`策略回测循环`**：进入时立即上报 `(stage: "策略回测循环", done: 0, total: total_days)`；`BacktestEngine::run_with_market_view` 接收 `on_progress: Option<&mut dyn FnMut(usize, usize)>`，每日循环结束触发。Worker 侧在以下任一条件满足时发射帧（热循环内仅一次整型比较与按步长抽样时钟读取，零显著开销）：
       1. `done == 1` 或 `done == total`（首日与末日必发，确保短回测也能观测到递增进度）；
       2. `done - last_sent_done >= 50` 且 `elapsed >= 500ms`；
       3. 距上次上报 `elapsed >= 2s`（慢策略保底心跳）。
3. **`qsuited` 控制面节流落库与防 `task_stalled` 误告警**：
   - `JobManager::dispatch_backtest` 改用 `backend.execute_request_with_progress(..., Some(&mut on_progress))`；
   - 节流规则：
     - **阶段变更**（`stage != last_stage`）：立即执行单条主键索引更新：
       ```sql
       UPDATE tasks
       SET stage = ?1, progress_done = ?2, progress_total = ?3, progress_unit = '交易日', updated_at = ?4
       WHERE task_id = ?5 AND status = 'running';
       ```
       该更新自动触发既有 `task_display_event` 触发器向 `task_events` 写入 1 条 `'stage'` 事件（全场回测仅 4–5 条阶段事件，零事件表膨胀），并通知 `bt_changes`；
     - **同阶段进度推进**：距上次落库 `>= 2s` 或 `done == total` 时才刷新 `progress_done`、`progress_total` 与 `updated_at`（因 `NEW.stage IS OLD.stage`，**不**触发 `task_events` 插入，16 并发下总写频 < 8 次/秒）。
   - 因运行期持续刷新 `tasks.updated_at`，即便长周期回测超过 15 分钟亦绝不触发 `monitor.rs` 的 `task_stalled` 误告警。

### 4.2 结构化分阶段耗时遥测契约与单事务无损持久化

1. **纯数据契约（`crates/qsuite-factor-types/src/backtest.rs`）**：

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheLookupStatus {
    #[default]
    Miss,
    Hit,
    SingleFlightShared,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactorSignalTiming {
    pub slots: Vec<String>,
    pub kind: String, // "expr" | "lgbm" | "gru"
    pub duration_ms: u64,
    pub cache_status: CacheLookupStatus,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestTiming {
    pub worker_total_ms: u64,
    pub factor_signal_ms: u64,
    pub market_load_ms: u64,
    pub engine_exec_ms: u64,
    pub mounted_factor_count: usize,
    pub factor_cache_hits: usize,
    pub factor_single_flight_waits: usize,
    pub market_cache_status: CacheLookupStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_details: Vec<FactorSignalTiming>,
}
```

- 在 `BacktestRunInput` 与 `BacktestRunSummary` 上均新增：
  ```rust
  #[serde(default)]
  pub timing: Option<BacktestTiming>,
  ```
- 计时口径保证：
  - `factor_signal_ms`：自进入挂载因子阶段至全部 `DailyFactorTable` 就绪（含单飞等待；未挂载因子时为 `0`）；
  - `market_load_ms`：自获取 `Arc<MarketSnapshotBase>` 至构造完成 `MarketView`；
  - `engine_exec_ms`：自加载动态库插件起至 `BacktestEngine::run_with_market_view`（含 `init`、全部交易日回调/撮合、`on_finish`、`metrics::calculate`）结束；
  - `worker_total_ms`：整个 `run_backtest` 执行墙钟耗时，严格满足 `factor_signal_ms + market_load_ms + engine_exec_ms <= worker_total_ms` 且三段之和与 `worker_total_ms` 量级吻合（差值仅为毫秒级参数校验与结果转换）。

2. **逻辑 DDL 与生产零丢失迁移（`crates/qsuite-backtest-store`）**：

```sql
-- BacktestStore Migration v5 (namespace = 'backtest', version = 5, name = 'backtest_run_timing')
ALTER TABLE backtest_runs ADD COLUMN timing_json TEXT;
```

- **无损演进**：SQLite `ALTER TABLE ... ADD COLUMN` 为纯元数据 O(1) 操作，历史已归档记录的 `timing_json` 为 `NULL`，读取时 `BacktestRunSummary::from_row` 将 `NULL` 解析为 `timing: None`，历史回测查询、对比与导出 100% 兼容零报错。
- **单事务归档闭环**：在既有 `BacktestStore::save_and_complete_backtest_task` 单次 `write_tx` 内（零额外数据库往返）：
  1. `save_run_with_lineage_in` 将 `result.timing` 序列化写入 `backtest_runs.timing_json`；
  2. 若 `task_stats` 表存在且 `timing` 为 `Some(t)`，在同一事务内 `UPSERT task_stats` 写入：
     - `stage_durations_json`：`{"factor_signal_ms": ..., "market_load_ms": ..., "engine_exec_ms": ..., "worker_total_ms": ...}`
     - `biz_counters_json`：`{"mounted_factor_count": ..., "factor_cache_hits": ..., "factor_single_flight_waits": ..., "market_cache_status": ...}`

3. **对外接口对称暴露（HTTP API & CLI）**：
   - **`GET /api/studies/{target}/backtests/{run_id}`** 与 **`qsuite backtest show <run_id> --json`**（含 `qsuite backtest run --wait --json` 与 `export`）：`BacktestRunDetail.summary.timing` 直接输出结构化 `BacktestTiming`（老数据为 `null`）；
   - **`GET /api/tasks/{task_id}`**（`crates/qsuite-jobs/src/manager/control.rs`）：在 `TASK` 查询补齐 `s.stage_durations_json` 与 `s.biz_counters_json`，于 `decorate()` 解析为结构化对象字段 `stage_durations` 与 `biz_counters`（空/老数据优雅返回 `{}`）；运行中实时返回最新 `stage` 与 `progress: { done, total, unit: "交易日" }`；
   - **`GET /api/studies/{target}/backtest-tasks/{task_id}`**（同族对称收敛）：`BacktestTaskRecord` 通过 `LEFT JOIN tasks` 与 `LEFT JOIN backtest_runs` 补充可选只读字段 `stage: Option<String>`、`progress_done: Option<i64>`、`progress_total: Option<i64>`、`timing: Option<BacktestTiming>`（均为 `#[serde(default)]` 增量字段，向后兼容）。

---

## 5. 跨模块内存准入、驱逐协同与算力调度边界

### 5.1 解决 Single-Flight 与 `IncrementalMemoryGuard` 的潜在死锁

`IncrementalMemoryGuard`（`crates/qsuite-worker-proto/src/memory.rs`）在内存紧张时依赖条件 `state.executing == 1 && (state.waiting == 0 || waited)` 决定是否触发 `last_resort` 驱逐或拒绝超额请求。若并发 4 个回测任务中 3 个 Follower 阻塞在外部 Single-Flight `Condvar` 上且仍计入 `state.executing`，则 Leader 申请内存时会看到 `state.executing == 4` 而无限等待 Follower，形成**循环死锁**。

**根治机制（`ChunkAdmission::park_for_flight`）**：
- 为 `ChunkAdmission` 提供 RAII 守卫 `FlightParkGuard<'_>`，并在 `AdmissionState` 引入独立计数器 `flight_waiting`（**不**复用 `state.waiting`，确保 `IncrementalMemoryGuard::report` 绝不因 Single-Flight 等待而误报 `wait_reason = "memory"`）：
  - 进入 Single-Flight `Condvar::wait_timeout` 前调用 `admission.park_for_flight()`：`state.executing -= 1; state.flight_waiting += 1; guard.wake.notify_all();`
  - 离开等待（唤醒/超时/取消/unwind）时 `Drop` 自动恢复：`state.flight_waiting -= 1; state.executing += 1; guard.wake.notify_all();`
  - `report()` 汇总 `t.inflight_chunks = state.executing + state.waiting + state.flight_waiting;`。
- 由此保证：在任意并发度下，当全部 Follower 都在等待 Leader 时，Leader 视角下的 `state.executing` 精确等于 `1`，可正常触发缓存驱逐或快速返回 `InsufficientMemory`，数学上彻底杜绝准入死锁且不产生伪内存等待信号。

### 5.2 分阶段精确内存预留与统一共享 65% 总缓存池

1. **`estimate_private_bytes(RunBacktest)` 下调至真实私有基线**：
   - 因共享信号表与共享行情底座不再按任务 N 倍拷贝，入口 `execute_chunk` 仅预留真正按任务私有的内存：`blobs.len() + per_task_scratch`（固定下界 64 MiB，覆盖账本、订单簿、单日阶段缓存与插件镜像）。
2. **仅缓存未命中的 Single-Flight Leader 按需预留**：
   - **信号缓存 Miss（仅 Leader）**：计算前通过 `admission.reserve_private(estimated_signal_gen_bytes)` 预留本次特征构建 + 信号结果峰值内存，发布入缓存后立即释放预留；Hit 与 Follower 预留 **0 B**；
   - **行情底座缓存 Miss（仅 Leader）**：读盘前通过 `admission.reserve_private(days * sec * 112)`（对应 97 B/cell 紧凑布局 + 读盘瞬态缓冲，约 0.72 GiB 替代原 1.85 GiB）预留内存，构建完成入缓存后立即释放预留；Hit 与 Follower 预留 **0 B**。
3. **统一共享 65% 总缓存池与全局跨缓存 LRU**：
   - `ComputeKernel` 默认以 `shared_cache_budget_bytes = field_cache_limit_mb + dedup_cache_limit_mb`（约 `memory_limit_mb * 65%`，高压 `memory_pressure == true` 时减半）统一纳管 `field_cache`、`dedup_panel_cache`、`curation`、`market_cache`、`signal_cache`；显式配置的 `field_cache_mb` / `dedup_panel_cache_mb` 作为可选单类上限兼容保留，未显式限制时各缓存可弹性借用共享总池。
   - 任一缓存新增或 `rebalance_caches` 触发超限时，跨缓存比较单调 `Instant` 调用 `evict_one_oldest_idle()`（全部在释放锁后 `drop`），直至总常驻体积回到预算内或无可驱逐空闲项。
4. **准入内存紧张两级驱逐链**：
   - `ComputeKernel::memory_guard` 的普通 `evict` 闭包释放大块、重读快的空闲 `field_cache`、`stash`、`panel_cache`、`market_cache`；
   - 体积小但重算昂贵的空闲 `signal_cache` 与 `curation` 放入 `last_resort` 兜底驱逐；
   - `ComputeKernel::telemetry` 汇总报告缓存命中统计并维持既有指标单调性。

### 5.3 调度器 EMA 与 `cost_version` 影响评估

开启信号缓存与多核推理后，同参数消融回测单次耗时将从 ~70s 降至 ~2–8s（下降约 10 倍）。为防止历史低速 EMA 长期高估回测需求导致 `CloudAutoscaler` 过度扩容：
- 推进 `crates/qsuite-jobs/src/cluster/scheduler.rs` 中 `RunBacktest` 关联的 `cost_version`（或复用全局 `VERSION: 2 -> 3`），冷启动按既有 `cold(RunBacktest) = 0.05 core_secs / trading_day` 快速收敛至新真实基线，避免旧版历史统计污染。

---

## 6. 改动范围与离线自动化验证计划

### 6.1 涉及文件清单

| 模块 / 路径 | 核心变更 |
| --- | --- |
| `crates/qsuite-factor-types/src/backtest.rs` | 新增 `CacheLookupStatus`、`FactorSignalTiming`、`BacktestTiming`；`BacktestRunInput` 新增 `timing: Option<BacktestTiming>` |
| `crates/qsuite-backtest/src/lib.rs` | 公开 `symbol_from_security_id(id: SecurityId) -> Symbol`；导出 `DailyFactorTable`、`MarketSnapshotBase` |
| `crates/qsuite-backtest/src/config.rs` | 新增 `DailyFactorTable`；`BacktestConfig::factors` 升级为 `BTreeMap<String, Arc<DailyFactorTable>>` |
| `crates/qsuite-backtest/src/market_view.rs` | 拆分为不可变紧凑 SoA `MarketSnapshotBase` + 轻量 `MarketView`（`window_first` 裁切、`touched_forward` 增量清理、按值还原 `raw_bar_on`） |
| `crates/qsuite-backtest/src/engine.rs`、`broker.rs`、`corporate_action.rs`、`report.rs` | `BacktestEngine::run_with_market_view` 支持外部传入 `MarketView` 与交易日进度回调；移除重复因子排序；适配按值 `raw_bar_on` |
| `crates/qsuite-combine/src/engine.rs` | `predict_on_view_with_runtime` 改为块内按折连续批量预测，并新增进度回调变体 `predict_on_view_with_progress` |
| `crates/qsuite-gru/src/features.rs`、`train.rs` | 支持 `compute_threads` 透传：`FeatureGrid` 多余特征并行求值，CPU 推理按折并发（GPU 保持单流） |
| `crates/qsuite-data-engine/src/shared.rs`、`crates/qsuite-eval/src/dedup.rs`、`crates/qsuite-worker-proto/src/kernel/curation.rs` | 为 `field_cache`、`dedup_panel_cache`、`curation` 补充单调 `last_used: Instant` 与 `oldest_idle_instant()` / `evict_one_oldest_idle()`（锁外释放）原语，支撑跨缓存共享 65% 总池 |
| `crates/qsuite-worker-proto/src/lib.rs`、`protocol.rs`、`memory.rs` | `PROTOCOL_VERSION = 9`；`KernelProgress`/`WorkerToMaster::Progress` 新增 `stage`；`ChunkAdmission::park_for_flight`（独立 `flight_waiting` 计数）防死锁守卫 |
| `crates/qsuite-worker-proto/src/kernel.rs`、`kernel/backtest.rs`、`kernel/backtest_cache.rs`（新）、`kernel/gru.rs` | 实现通用 `SharedArtifactCache`、`BacktestSignalCache`、`MarketSnapshotCache`；重构 `run_backtest` 为三阶段流（缓存/单飞/多核租赁/心跳/耗时采样）；接入共享 65% 总缓存池与两级驱逐 |
| `bins/qworker/src/config.rs`、`main.rs` | 按 `field_cache_limit_mb + dedup_cache_limit_mb`（默认 65%）初始化共享缓存总池并保留显式上限配置；转发 `WorkerToMaster::Progress.stage` |
| `crates/qsuite-backtest-store/src/store.rs`、`types.rs`、`workbench.rs`、`store/tasks.rs` | 新增 Migration v5（`backtest_runs.timing_json`）；单事务写入 `timing_json` 与 `task_stats`；兼容老记录 `NULL`；对称补充 `BacktestTaskRecord` 进度与耗时 |
| `crates/qsuite-jobs/src/manager/backtests.rs`、`manager/control.rs`、`cluster/backend.rs`、`cluster/scheduler.rs` | `dispatch_backtest` 接入进度回调与节流写库；`TASK` 查询暴露 `stage_durations`/`biz_counters`；补齐 `RunBacktest` 暖缓存亲和 `scope`；推进 `scheduler` `VERSION` |
| `web/src/api/types.ts` | 同步可选 `timing` / `stage_durations` / `biz_counters` TypeScript 类型定义（不改前端布局） |

### 6.2 离线自动化验证计划（完整覆盖 `#56` / `#57` / `#58` 最小验收样例）

所有测试均离线、无外网依赖、可重复通过 `cargo nextest run` 执行：

1. **对应 `#56` 最小验收与数值等价测试**：
   - `combine::tests::batched_fold_prediction_is_bit_exact_with_daily_and_single_thread`：构造 ≥20 输入因子 × 多折滚动 LightGBM 模型，断言按折批量 + 多线程（`threads=4`）预测结果与单线程逐日基线对每个 `(date, security_id)` 逐位一致（`to_bits()` 相等）。
   - `gru::tests::cpu_parallel_fold_prediction_is_bit_exact`：验证 CPU 按折并发推理与串行推理逐位一致。
   - `worker_proto::kernel::backtest::tests::signal_cache_single_flight_hit_and_manifest_invalidation`：模拟 4 并发同组合因子 + 第 5 次热缓存回测，断言：① 首批 4 并发仅触发 **1 次**底层因子计算（1 `Miss` + 3 `SingleFlightShared`），第 5 次为 `Hit` 且跳过计算；② 5 次回测成交明细、逐日净值、手续费与核心指标与关闭缓存单线程基线逐笔一致；③ 修改 `manifest.json` 变更 `manifest_id` 后自动失效并基于新快照重算；④ Leader 被取消时其余 Follower 自动接管完成，不误取消且不与 `IncrementalMemoryGuard` 死锁；⑤ `ExecutionBroker` 任意时刻满足 `pool_busy + external_leased <= C_eff`。
2. **对应 `#57` 最小验收与紧凑底座测试**：
   - `backtest::tests::compact_market_base_matches_reference_and_enforces_phase_and_window_bounds`：覆盖停牌、涨跌停、分红除权、配股、退市与动态前复权，断言紧凑 SoA 底座 + 超集复用（含策略请求 `count > lookback_days`）在全部 4 个交易阶段产出与精确独立加载 100% 逐字段一致，且 `heap_bytes` 严格符合紧凑上界（≤ 110 B/cell）。
   - `worker_proto::kernel::backtest::tests::market_cache_single_flight_sharing_and_eviction`：并发 4 个同区间不同策略参数回测，断言底层 Parquet 读盘/底座构建计数精确为 **1**，4 并发结果与串行基线完全一致；更新 `manifest_id` 后自动切换新底座；触发内存压力时自动驱逐空闲底座。
3. **对应 `#58` 最小验收与无损迁移测试**：
   - `backtest_store::tests::migration_v5_preserves_legacy_runs_and_persists_timing`：在包含预置历史 v4 `backtest_runs` 记录（无 `timing_json` 列）的 SQLite 库上执行升级，断言老记录查询/对比/导出全部正常（`timing: None`），新完成任务在单事务内同时落盘 `backtest_runs.timing_json` 与 `task_stats.stage_durations_json` / `biz_counters_json`。
   - `qsuited::tests::strategy_workbench::backtest_progress_heartbeat_and_phased_timing_api`：端到端启动本地 `qsuited` + `qworker` 跑挂载组合因子的策略回测，断言：① 运行期轮询 `GET /api/tasks/{task_id}` 与 `GET /api/tasks/{task_id}/events` 观测到子阶段切换（`因子信号生成` → `行情数据装载` → `策略回测循环` → `保存报告`）及递增 `progress.done / progress.total`；② 完成后 `GET /api/studies/{target}/backtests/{run_id}`（即 `qsuite backtest show --json` 底层接口）与 `GET /api/tasks/{task_id}` 返回结构化三段毫秒耗时及缓存命中态，三段之和与 `worker_total_ms` 吻合。
4. **交付实施阶段质量门禁**（待用户确认方案进入轨道二后执行）：
   - `cargo fmt --check`、`scripts/qa-check.sh guards`、`cargo clippy --all-targets -- -D warnings`、`cargo nextest run`（隔离构建目录同步 `CARGO_BUILD_BUILD_DIR` 与 `CARGO_TARGET_DIR` 并预编译 `qworker`）。
