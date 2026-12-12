# `qworker` 统一计算工作进程架构设计

## 1. 背景与设计目标

在完成 `qsuite-data-engine` 声明式列裁剪与结构化性能日志后，单个 `qfactor mine` 进程的内存峰值已从 16.5 GiB 降至 ~2.0~3.6 GiB。但在 `qsuited` 多任务生产运行（如阿里云 8 vCPU / 30 GiB 环境同时运行多个挖掘任务）下，现有的**「每个任务独立拉起一个 `qfactor` 子进程 + 静态划分线程数」**模型仍存在四个核心瓶颈：

1. **多任务静态切核导致大量 CPU 空转**：每轮挖掘约有 50% 时间处于等待 LLM API 响应的纯网络 I/O 阶段。为防止多进程同时计算时超卖抢核，只能将单进程的 `max_eval_concurrency` 静态设为 `4`；一旦某个任务在等 LLM，另一半 CPU 核心就处于闲置状态。
2. **跨进程无法共享已加载市场数据**：多个 `qfactor` 子进程各自维护独立的 `DataEngine`，相同分片与字段的 Parquet 被重复校验、解压并在内存中驻留多份。

### 核心目标

引入全机唯一的后台计算工作进程 **`qworker`**，与控制面 **`qsuited`** 解耦，同时实现：
1. **CPU 利用率最大化**：LLM 等待走异步非阻塞 I/O（0 占用计算核）；所有活跃任务共享同一个固定大小为 `compute_threads`（默认 `CPU核数 - 1`）的全局计算线程池——单任务计算时吃满全部计算核，多任务同时计算时按因子粒度公平共享线程、绝不超卖抢核；同时记录批次尾声长尾空等日志，为后续是否需要算子级工作窃取提供真实数据依据。
2. **内存占用最小化**：跨任务、跨股票池、跨时间窗在 `SharedDataEngine` 内按「统一标的轴 + 时间分区块 `(TimePartition, Field)`」零拷贝共享，静态特征数据全机只存一份；同时由全局固定大小的 `ComputePool`（`compute_threads`）天然约束同一时刻并发执行的线程上限，避免多进程重复分配中间态内存。
3. **控制面高可用与零额外运维负担**：由 `qsuited` 按需拉起并托管单个 `qworker` 子进程，无需额外部署第二个系统服务；单任务异常不拖垮其他任务，`qworker` 极端崩溃或重启不影响 `qsuited` Web/API 在线且可自动断点续跑。
4. **100% 数值无损（bit-exact）**：所有因子计算、回测指标、去重指纹与单进程 `qfactor` 逐位一致。

---

## 2. 总体架构

### 2.1 控制面与计算面分离拓扑

```mermaid
flowchart LR
    subgraph Control["控制面: qsuited (轻量常驻)"]
        HTTP["HTTP API / Web UI / Auth"]
        JM["JobManager + WorkerSupervisor"]
        JDB["SQLite (jobs / pricing / logs)"]
        HTTP --> JM
        JM --> JDB
    end

    subgraph Compute["计算面: qworker (由 qsuited 按需托管的单例进程)"]
        IPC["IPC 编排层 (tokio: stdin/stdout JSON Lines)"]
        LLM["异步 LLM 客户端 (等待期 0 占核)"]
        subgraph Pool["ComputePool (全局固定 compute_threads 线程池)"]
            Queue["跨任务共享因子级作业队列"]
            Workers["常驻计算线程 (默认 CPU核数 - 1)"]
            Queue --> Workers
        end
        subgraph SDE["SharedDataEngine (跨任务三维增量共享)"]
            Sess["JobDataSession (每任务活跃工作集 Diff)"]
            Reg["全局块注册表 (ManifestId, Partition, Field) -> Weak"]
            SF["按 (Dataset, TimePartition) Single-Flight 加载锁"]
            Sess --> Reg --> SF
        end
        IPC --> LLM
        IPC --> Pool
        Pool --> SDE
    end

    Store["qsuite-store (只读 Parquet)"]
    FDB["qsuite-factor-store (SQLite WAL)"]

    JM <-->|"双向匿名管道 JSON Lines"| IPC
    SF --> Store
    IPC --> FDB
```

### 2.2 为什么采用「`qsuited` 托管单例 `qworker` 子进程」
- **运维极简**：无需在 Linux `systemd` 或 macOS `launchd` 新增守护服务、端口或 socket 权限配置；`qsuited` 启动或收到首个任务时自动 `spawn` 唯一一个 `qworker`，通过私密 `stdin/stdout` 管道通信。
- **故障边界清晰**：
  - Web 服务与重计算物理隔离在两个 OS 进程中；即使 `qworker` 遭遇极端外部 `SIGKILL` 或 OOM，`qsuited` 毫发无损，立即感知管道 EOF，将活跃任务按既有退避策略重新入队，拉起新 `qworker` 通过 `--resume` 自动续跑。
  - 所有任务完成后若空闲超过 `idle_timeout_secs`（默认 300s），`qworker` 可主动优雅退出，将全部物理内存归还 OS，下次有任务时秒级唤醒。
- **挖掘入口唯一收口，`qfactor` 回归纯粹的研究 CLI**：移除 `qfactor mine` 子命令与 CLI 挖掘入口（`bins/qfactor` 剥离 `qsuite-llm` / `ctrlc` 依赖，仅保留 `check` / `create` / `eval` / `combine` / `dedup` / `list` / `show` / `status` / `capabilities` 等同步研究管理命令）；后台因子挖掘统一收口至 `qsuited` → `qworker`。

---

## 3. `SharedDataEngine`：跨任务三维增量共享设计

单进程 `DataEngine` 采用 `&mut self` 单槽位原地替换，无法同时服务多个时间窗、股票池或字段集不同的并行任务。在 `crates/qsuite-data-engine` 中新增线程安全的 **`SharedDataEngine`**。

### 基本共享单元：`TimePartition` 与 `FieldBlock`（单分区单字段数据块）

过去把“全时间窗 × 全字段”拼成整块大矩阵，只要起止时间或股票池稍有不同就无法共享。同时考虑到系统未来除日频外还会接入分钟级甚至 Tick 级数据（不同频率下物理 Parquet 分区粒度不同，单年 1 分钟线全市场单列高达 ~2.4 GiB，不可能按年做整块缓存），`SharedDataEngine` 将时间分片抽象为**与数据频率解耦的 `TimePartition`**，将内存共享的最小原子单元定义为 **`FieldBlock`（单个时间分区 × 单个字段 × 标准标的轴）**：

```rust
pub enum TimePartition {
    Year(i32),              // 日频/低频数据 (全市场股票单列 ~243 行 × 5568 股 ≈ 10.3 MiB)
    YearMonth(i32, u8),     // 5m/15m 等中频数据
    TradeDate(TradeDate),   // 1m/Tick 高频数据 (如 1m 线单日 240 行 × 5568 股 ≈ 10.2 MiB)
}

pub struct BlockKey {
    pub manifest_id: ManifestId,   // latest_trade_date + manifest 文件指纹
    pub asset_axis: AssetAxis,     // Stock 或 Etf 标准标的轴
    pub partition: TimePartition,  // 对齐存储层物理分区，使单块体积稳定在 ~10~32 MiB 量级
    pub field: BuiltinField,       // 单个因子字段（如 close、turnover_rate）
}

pub enum FieldBlock {
    Numeric(Arc<[f64]>),     // partition_rows * axis_cols
    Boolean(Arc<[BoolVal]>), // partition_rows * axis_cols
    Series(Arc<[f64]>),      // 指数基准序列 (bench_*，Key 中含 benchmark_id)
}
```

> 通过 `TimePartition` 抽象，日频按年切块（~10.3 MiB/块）与未来 1 分钟线按交易日切块（~10.2 MiB/块）天然落在同一个 ~10 MiB 最佳内存粒度上，底层的引用计数注册表、Single-Flight 加载锁以及上层行切片视图无需为高频数据重写。

基于这个最小原子块，三个维度的动态变化都可以做到零浪费共享：

### 3.1 维度一：字段增删 ——「每任务会话工作集 + 全局 `Weak` 注册表 + 延迟释放 LRU 保活池」

结合精确引用计数与有界延迟释放队列，兼顾内存安全上限与高频特征列零读盘复用：
1. **全局块注册表**：`RwLock<HashMap<BlockKey, Weak<FieldBlock>>>`（锁仅保护微秒级哈希查表，**绝不在锁内读盘**）。
2. **每任务会话（`JobDataSession`）**：每个运行中的任务持有一个自己的 `JobDataSession`（内部保存该任务当前阶段所需的 `Arc<FieldBlock>` 集合）：
   - **同轮跨阶段列保留**：单轮内 `window_probe` 窗口探测阶段保留当轮初始候选已加载的 `FieldSet`，避免同轮内刚读即卸；
   - **跨阶段 / 跨轮次精确 Diff**：请求新 `FieldSet` 时，`JobDataSession` 释放当前任务不再引用的旧列 `Arc`；
   - **跨任务 100% 物理页共享**：任务 A 和任务 B 请求同一列时，通过 `Weak::upgrade()` 直接拿到同一份 `Arc<FieldBlock>`。
3. **进程级有界延迟释放保活池（`field_cache_mb`）**：`SharedDataEngine` 维护字节级强引用 LRU 保活队列（在 `qworker` 中默认 `2048` MiB；单次 CLI 调用与设为 `0` 时关闭保活、即用即放）：
   - 当所有活跃任务松开某列引用后，其 `FieldBlock` 留在保活池中延迟释放，后续轮次或其他任务再次访问时 $O(1)$ 内存命中、零磁盘 I/O；
   - 保活池超过 `field_cache_mb` 上限时按 LRU 淘汰最久未访问的数据块；日终行情 `ManifestId` 更新时旧世代保活块自动清空。

### 3.2 维度二：时间范围与 `warmup` 变化 ——「按分区增量拼接 + 零拷贝时间步切片」

- **时间窗扩展零浪费**：例如日频下任务 A 已加载 `2018..=2026`，任务 B 请求 `2015..=2026`（或更大的 `warmup` 跨入更早分区）时，重叠的 `FieldBlock` 直接 `Arc::clone` 复用，**仅增量读取缺失的时间分区**（未来分钟线跨日/跨月扩展同理）。
- **求值引擎零拷贝寻址（`RowTableView`）**：
  - 在 `qsuite-factor` 中，输入特征列不再要求跨分区拼成一块连续 `Vec<f64>`（避免拼接拷贝整列），而是构建一张极轻量的**时间步行切片表** `Vec<&'a [f64]>`（例如 2,220 个时间步仅占 **35 KB**），第 `t` 项直接指向对应 `FieldBlock` 中该时间步的那一行 `&[f64]`（首尾 warmup 边界直接截取子范围）；
  - 计算引擎完全不感知底层 `FieldBlock` 是按年、按月还是按日分片的：横截面算子按时间步取 `row(t)` 连续切片计算，时序算子通过 `row_slices[t][i]` 直接 $O(1)$ 访问；
  - AST 中间节点输出仍复用现有的连续内存池 `Pool`，算子实现改动极小且 100% bit-exact。

### 3.3 维度三：标的池切换 ——「统一标准标的轴 + 窄视图按需投影」

- **底层共享统一标准轴**：在一个 `ManifestId` 世代内，全市场 `Stock`（~5,568 只）和 `Etf`（~900 只）的排序列表完全固定。所有 Parquet 读取统一加载到标准轴 `FieldBlock` 中，从而让 `all_stock`、`000300.SH`、`000905.SH` 在缓存层 **100% 共享同一套数据块，绝不重复读盘**。
- **计算视图兼顾速度与指纹兼容**：
  - 对 `UniverseSpec::AllStock` / `AllEtf`：计算轴与标准轴完全一致，直接零拷贝构建 `RowTableView`；
  - 对 `UniverseSpec::Index(id)`（如沪深 300，仅 ~500 只历史成分股）：从已缓存的标准轴 `FieldBlock` 内存投影出仅包含这 ~500 列的窄视图（仅几 MiB，毫秒级内存拷贝，0 磁盘 I/O）——既保证了 `000300.SH` 求值速度比跑 5,500 列快 10 倍，又保证 `FactorFingerprint.security_count` 与现有 SQLite 因子库 **100% 向后兼容**。
- **日终行情热更新（Manifest 世代平滑切换）**：收盘后 `qdata` 发布新 `manifest.json` 时，`SharedDataEngine` 检测到 `ManifestId` 变更，新启动的轮次/任务自动绑定新一代 `ManifestId`；正在跑的旧轮次继续用完手里的旧世代 `Arc` 后自动释放，**无需重启 `qworker`**。

### 3.4 写路径并发去重：按 `(Dataset, TimePartition)` 的 Single-Flight 锁

当多个任务同时未命中缓存时，按 `(ManifestId, Dataset, TimePartition)` 粒度加 Single-Flight 协调锁：
- 任务 A 加载 `daily_basic`，任务 B 加载 `money_flow`（或同一数据集的不同时间分区）→ **完全并行读盘，互不阻塞**；
- 任务 A 和任务 B 同一时刻都需要同一个 `(Dataset, TimePartition)` → 首个线程执行一次 Parquet 列裁剪流式读取，合并双方请求的字段集，其余线程等待该分区块完成后直接共享 `Arc`。

---

## 4. `ComputePool`：按 `compute_threads` 全局共享任务并发与拖尾日志

### 4.1 全局固定大小因子级工作池（零第三方并行库依赖）

本次不做算子内部拆分与工作窃取（保持算子求值代码完全不动），直接在标准库之上建立全进程共享的 **`ComputePool`**：
- **线程规模**：常驻 `compute_threads` 个工作线程，默认 `available_parallelism().saturating_sub(1).max(1)`（预留 1 个核心给 `qsuited` Web/API、SSH 等交互式与异步 I/O 进程）。
- **跨任务因子级并发调度**：
  - 每个挖掘任务的批次工作（如一批 50 个候选因子评测、指纹批量补算、Gate 2 历史因子面板提取）拆分为独立的**单因子级工作项（Work Item）**投入全局 `ComputePool` 队列；
  - 当只有任务 A 处于计算阶段（任务 B 在等 LLM）时，任务 A 的工作项立即占满全部 `compute_threads` 个核心；
  - 当任务 A 与任务 B 同时进入计算阶段时，两边的工作项在同一个池中公平排队交替执行，全机总活跃计算线程严格恒等于 `compute_threads`（既无静态切核闲置，也无多进程超卖抢核，同时锁死全机中间态缓冲最多只有 `compute_threads` 份）。

### 4.2 预留批次拖尾观测日志（用数据决定后续是否引入工作窃取）

为量化评估“因子级粗粒度并行是否存在明显的尾声单核长尾”，在 `RoundTiming.eval_breakdown` 中补充两个零开销统计字段：
- `worker_busy_sum_ms`：本批所有候选因子实际占用的线程墙钟耗时总和；
- `tail_idle_ms`：本批评测阶段因长尾因子不均衡导致的线程等待空转时间（即 `eval_wall_ms * active_workers - worker_busy_sum_ms`，下限为 `0`）。

上线后直接观察生产环境 `tail_idle_ms / (eval_wall_ms * active_workers)` 比例：若空转占比很低说明因子级并发已完全够用；若后续确实观察到显著长尾，再按需开启算子级工作窃取（已记入 `TODO.md`）。

### 4.3 异步 LLM 等待与 CPU 计算流水线交错

- 在 `qworker` 中，每个挖掘任务作为一个轻量异步控制流运行在 `tokio` 上：
  - **LLM 生成阶段**：发起 HTTP 请求等待模型输出时，完全不占用任何 `ComputePool` 线程；
  - **本地计算阶段（`prepare` / `eval` / `dedup`）**：将批次工作项提交到全局 `ComputePool`，异步等待本批完成通知（`oneshot` / `Notify`）。
- 多个并发任务自然形成**「A 等网络时 B 吃满 `compute_threads`，B 等网络时 A 吃满 `compute_threads`，同时算时公平分核且共享同一份内存数据」**的流水线。

---

## 5. `qsuited` ↔ `qworker` 协议与可靠性设计

### 5.1 双向管道 IPC 协议（JSON Lines）

`qsuited` 启动 `qworker --config <path>`，通过 `stdin` 下发指令、`stdout` 接收事件（每行一个紧凑 JSON 对象）：

- **控制指令（`qsuited` → `qworker`）**
  - `StartMiningWave`：`{ "cmd": "start_mining_wave", "task_id": 1, "job_id": 18, "mine_config": "...", "model": "...", "endpoint": "...", "api_key": "...", "resume_run_id": 111, "supports_temperature": true, "supports_json_object": true }`
  - `CancelTask`：`{ "cmd": "cancel_task", "task_id": 1 }`（触发该任务的 `stop_flag`，中断正在等待的 LLM 请求或在当前因子边界立即退出）
  - `Drain`：`{ "cmd": "drain", "grace_secs": 60 }`（`qsuited` 停机/发版时通知所有运行中任务在当前轮次完成后停止）
- **上报事件（`qworker` → `qsuited`）**
  - `WorkerReady`：`{ "event": "worker_ready", "pid": 41020, "compute_threads": 7, "field_cache_mb": 2048, "dedup_panel_cache_mb": 2048 }`
  - `TaskProgress`：封装既有 `run_started` 与 `round_completed`（含完整 `RoundTiming` 结构化遥测），`qsuited` 现有的计费、成本风控止损、`mining_round_metrics` 落库代码**零改动直接复用**；
  - `TaskLog`：`{ "event": "task_log", "task_id": 1, "line": "..." }`，由 `qsuited` 经既有密钥脱敏后写入对应任务的 `RollingLog`（`/data/qsuite/jobs/<id>/run.log`）；
  - `TaskFinished`：`{ "event": "task_finished", "task_id": 1, "exit_code": 0, "stop_reason": "...", "error": null }`（保持与原 `qfactor` 退出码 `0 / 1 / 2 / 3` 完全一致的错误分类语义）。

### 5.2 故障隔离、SQLite 协调与配置

1. **单任务 Panic 隔离**：每个提交到 `ComputePool` 的工作项与任务主循环均由 `std::panic::catch_unwind` 包裹；单个任务若触发意外 panic，仅将该 `task_id` 以 `exit_code = 3` 上报失败，不影响同进程其他任务及 `SharedDataEngine`。
2. **进程内 `FactorStore` 协调**：`qworker` 内所有任务共享协调的 `FactorStore` 访问，写事务（创建因子、保存评估、更新指纹）经短互斥锁串行提交，彻底消除多进程争抢 SQLite WAL 写锁的 `SQLITE_BUSY` 抖动。
3. **Gate 2 去重历史因子面板进程级共享缓存（`DedupPanelCache`）**：`NeutralizedPanel` 采用扁平连续 CSR 数组存储，并在 `qworker` 进程内由所有并发任务按评测作用域哈希共享 `Arc<NeutralizedPanel>`，总内存受 `dedup_panel_cache_mb` 字节级 LRU 上限约束（因子替换或下线时自动失效清理），避免单任务无界驻留历史面板。
4. **系统配置收口（`qsuited.toml`）**：
   ```toml
   [worker]
   # 全局计算线程池大小（默认 = max(CPU 核心数 - 1, 1)，预留 1 核给交互式进程与控制面）
   compute_threads = 7
   # 所有任务结束后的空闲自动休眠秒数（默认 300，设为 0 则常驻不退出）
   idle_timeout_secs = 300
   # 行情与特征列 FieldBlock 的进程级延迟释放 LRU 保活上限（默认 2048 MiB，设为 0 则无空闲保活）
   field_cache_mb = 2048
   # Gate 2 去重历史因子中性化面板的进程级公共 LRU 缓存上限（默认 2048 MiB，设为 0 则仅当轮内复用）
   dedup_panel_cache_mb = 2048
   ```
   同时移除过渡性的 `[factor].max_eval_concurrency` 配置段；`[binaries]` 中的可执行路径覆写项由 `qfactor` 切换为 `qworker`（`ServiceStatus` 对应更新为 `qworker_available`）。

---

## 6. 分阶段实施与验收计划

收敛后的方案零新第三方并行库依赖、完全不改动算子内部计算代码，拆分为两个清晰阶段落地：

### Phase 1：`SharedDataEngine` 三维增量共享与时间分片块（`qsuite-data-engine` + `qsuite-factor`）
- 实现按 `BlockKey(ManifestId, AssetAxis, TimePartition, BuiltinField)` 分块的 `SharedDataEngine`、`JobDataSession`（先释后载 Diff + `Weak` 跨会话共享）、Single-Flight `(Dataset, TimePartition)` 加载锁、以及 `Index` 股票池窄视图内存投影；
- `qsuite-factor` 接入与分区粒度解耦的零拷贝时间步行切片表 `RowTableView`；
- **验收**：
  - 并发多会话单测验证：同字段跨会话物理共享（`Arc::ptr_eq`）、时间窗扩展仅增量读缺失分区、`Index` 与 `AllStock` 交叉运行 0 重复读盘、会话释放后独占块引用归零回收、`ManifestId` 变更平滑切换；
  - 8 个全路径真实行情因子 Golden Diff **100% bit-exact**。

### Phase 2：全局 `ComputePool`（含拖尾日志）、`bins/qworker` 与 `qsuited` 托管集成
- 实现固定 `compute_threads` 线程数的跨任务因子级 `ComputePool`，并在 `RoundTiming.eval_breakdown` 补齐 `worker_busy_sum_ms` 与 `tail_idle_ms` 拖尾观测指标；
- 新增 `bins/qworker` 可执行程序，实现双向 JSON Lines IPC、异步 LLM 调度 + 共享 `SharedDataEngine` & `ComputePool`、`catch_unwind` 隔离、任务级协作取消、优雅 `Drain` 与空闲自动休眠；
- `qsuite-jobs::JobManager` 切换为通过 `WorkerSupervisor` 复用单例 `qworker` 执行挖掘波次，`deploy-local.sh` 纳入 `qworker` 构建发布；同步从 `bins/qfactor` 中移除 `mine` 子命令与相关过渡配置；
- **验收**：
  - 端到端集成测试覆盖：双任务并发共享数据与 `ComputePool`（单任务等 LLM 时同伴任务吃满 `compute_threads`）、单任务取消不影响同伴任务、单任务模拟 panic 隔离、`qworker` 进程被强杀后 `qsuited` 自动拉起新进程并 `--resume` 恢复、停机 `Drain` 优雅收尾；
  - 全量通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`。
