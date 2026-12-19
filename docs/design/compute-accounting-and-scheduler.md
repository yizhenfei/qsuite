# 统一算力计量、执行预算、调度防死锁与弹性扩缩容修正设计

- **基线版本**：`7300da50f879`
- **关联文档**：[task-compute-model.md](task-compute-model.md)、[qworker.md](qworker.md)、[gru-mining.md](gru-mining.md)

---

## 0. 既有设计对齐与核心决策

| 维度 | 与既有设计保持一致的部分 | 本次结构性补齐 / 修正的部分 |
| --- | --- | --- |
| **单一算力货币与六层抽象** | 保留 `Task → Stage → WorkItem → ComputeBatch → Chunk → Attempt` 与核秒（core-seconds）统一度量 | 补齐外部执行引擎（Candle GRU / LightGBM OpenMP / BacktestEngine）的统一线程租赁、核秒采样、遥测与超时建模 |
| **WFQ + EFT 公平调度** | 保留 `High=4 / Normal=2 / Low=1` 权重与 5～10s 储备窗口 | 解除流式背压叠加按 `WorkloadId` 单批占位引发的自死锁；支持跨任务聚合 `FlowKey` 防止批量 `FactorEval` 放大权重；校准冷节点 `T_fetch` |
| **Worker 无状态定位** | 保留 `qworker` 零 SQLite、零凭证、QSW1 双通道与 `active_batches == 0` 缩容门禁 | 补齐空闲高压解除遥测、`Draining` 显式拒绝帧、消除持锁编帧与锁内 `fork` |
| **CloudAutoscaler** | 保留串行决策、60s 防抖、300s 目标窗口、600s 空闲归零与四重删除护栏 | 补齐 `DemandSlice` 的硬件设备偏好与 `min_memory_mb`；5s 去抖节流与状态变更审计；降 `max_instances` 改用无超时优雅 `retire` |

> **核心拍板决策**：CPU 环境下单次 GRU 训练（`RunGruTrain`）保持严格单核执行（`max_parallelism = 1, serial = true`），不开启 `candle` BLAS/Accelerate/MKL，确保零外部数值库依赖与跨平台确定性；依靠多 trial 无栅栏滑动窗口并发铺满 CPU 集群多核，仅在 GPU（CUDA / Metal）节点上对单 trial 进行硬件加速。

---

## 1. 目标分层架构与 `ExecutionBroker` 统一执行预算

```mermaid
flowchart TB
    subgraph Master["qsuited 控制面"]
        Sched["ComputeScheduler<br/>(FlowKey WFQ + 嵌套子批放行 + 两级超时)"]
        Auto["CloudAutoscaler<br/>(能力/内存感知 Solver + 5s 节流 + 变更审计)"]
        Cluster["WorkerCluster<br/>(Monotonic Telemetry + Retire/Drain 状态机)"]
        Sched <--> Cluster
        Sched -.-> Auto
        Auto -.-> Cluster
    end

    subgraph Worker["qworker 无状态算力节点"]
        WS["WS Frame Dispatcher<br/>(Draining 显式 DrainingRejected 帧 + 锁外编码)"]
        Broker["ExecutionBroker<br/>(总线程配额 C_eff = Pool + External Leases)"]
        Pool["ComputePool<br/>(表达式 / 指纹 / 粗筛 / 精算 / 挂载因子)"]
        Ext["ExternalThreadLease (RAII)<br/>(GRU / LightGBM / Backtest 主循环)"]
        Mem["IncrementalMemoryGuard<br/>(锁外驱逐 + 异步 RSS 采样 + 空闲恢复通知)"]

        WS --> Broker
        Broker --> Pool
        Broker --> Ext
        Pool --> Mem
        Ext --> Mem
    end

    Cluster <-->|"QSW1 RPC + Telemetry"| WS
```

---

## 2. 核心设计规范

### 2.1 `ExecutionBroker` 与外部引擎统一线程预算
1. **全局预算守恒**：单台 `qworker` 上任意时刻满足 $N_{\text{pool\_busy}} + N_{\text{external\_leased}} \le C_{\text{eff}}$。外部多线程引擎（`RunCombine` / `EvalLgbm`）通过 `ExecutionBroker::lease_external(desired)` 租赁线程，Drop 时自动归还并结算 `leased_threads * wall_secs` 核秒；串行外部引擎（CPU `RunGruTrain`、`EvalGru::Evaluate`、`RunBacktest` 主循环、`EvalSingleFactor`）固定租赁 `1` 线程。
2. **杜绝 LightGBM 嵌套超卖**：`qsuite-lgbm::Booster::predict_matrix_with_threads` 向 `LGBM_BoosterPredictForMat` 显式透传 `num_threads=<N>`（替代空字符串 `c""`）；`RunBacktest` 挂载因子与 `EvalGru(Screen/Exact)` 在 `ComputePool` 工作线程内调用 LGBM 推理与特征计算时固定传 `Some(1)`。
3. **统一遥测真相源**：
   - `ComputeKernel::report()` 汇报 `busy_threads = min(C_eff, pool.busy_threads() + broker.external_leased_threads())`；
   - `MasterToWorker::Request` 携带 `estimated_core_secs: Option<f64>`，`qworker` 据此与实际并行度递减估算剩余核秒，彻底废弃 `estimated_units * 100ms` 硬编码；
   - `WorkerNodeSnapshot` 新增 `active_task_ids: Vec<i64>` 覆盖全部任务类型（保留 `active_jobs` 兼容挖掘任务）。

### 2.2 全任务统一 `work_units`、并行度、核秒与两级超时
- `RunCombine`：`estimated_units()` 按 `planned_folds` 返回预估折数（对齐 `completed_units() = fold_models.len()`）；`RunGruTrain` 按预估折×种子数估算且 `max_parallelism = 1, serial = true`；`EvalGru(Evaluate)`、`EvalSingleFactor`、`RunBacktest` 均为 `max_parallelism = 1, serial = true`。
- 递增对应 `compute_cost_stats.cost_version` 防止旧版本低估历史 EMA 污染新统计。
- 废除 300s 统一钳位误杀：心跳保活超时（45s 无单调遥测即判断线）与按计算类型分级的有界绝对执行上限解耦（`RunGruTrain >= 7200s`、`RunCombine >= 3600s`、`RunBacktest >= 3600s`），同时 `RunGruTrain` 与 `RunBacktest` 周期回报进度心跳帧。

### 2.3 流式嵌套批次防死锁、无栅栏 GRU 滑动窗口与 WFQ `FlowKey`
1. **流式背压隐身与嵌套批次放行**：`Dispatch::run` 在 `tx.send().await` 阻塞前通过 RAII 守卫置 `Batch.backpressure_paused = true` 并唤醒 `updates`，发送完成后复位 `false`；`ComputeScheduler::next` 跳过所有 `backpressure_paused` 批次，且同一 `WorkloadId` 下优先选中最新内层依赖批次（`batch_id DESC`），从调度图上根治 `CurateInspect -> CurateScreen` 永久自死锁与全集群队头阻塞。
2. **GRU 无栅栏滑动窗口与早停取消**：废弃 `trials.chunks(16)` 硬栅栏，改用动态补槽滑动窗口；作用域内引入批次级 `local_stop: AtomicBool`，满足 `accepted >= target` 或不可恢复错误时立即置位并取消同窗其余在途 `RunGruTrain`；`SupplyForecast` 上报全部剩余待试次数。
3. **WFQ `FlowKey` 公平收敛与全任务 `SupplyForecast`**：`ComputeScheduler::flows` 改以 `FlowKey::{Task(i64), FactorEvalPool, SegmentEval(i64)}` 为键，并发 `FactorEval` 共享单一 WFQ Flow 杜绝权重放大；为 `ComputeBackend` 增加 `report_supply` 并在 `Mining` / `Seed` / `Combine` / `Curation` 全路径补齐预测上报。

### 2.4 `CloudAutoscaler` 能力/内存感知、节流审计与无损排空
1. **`DemandSlice` 补齐 `required_gru_backend` 与 `min_memory_mb`**：云候选机按实例规格推导 `gru_backend`；无任何在线节点或云规格可承接时直接快速失败报 `NoCapableWorker`，禁止任务挂死或 CPU 云机循环烧钱；`memory_retry` 将 `min_memory_mb` 抬升至 `ceil(failed_memory_mb * 1.25)` 驱动选择大内存规格。
2. **`autoscaler_loop` 5s 最小间隔合并节流 + 状态变更审计**：高频 `scale_wake` 合并为不高于每 5s 一次 `reconcile`；`journal.audit` 跳过连续重复的 `action == "hold"` 写入，根治阿里云 API 风暴与 `autoscaler_events` 表膨胀。
3. **调低 `max_instances` 改用优雅 `retire_worker`**：复用 `Node::retire`（先停接新单、待 `pending` 清空再发 `Drain`），防止超时强杀在途长任务；`qworker` 在 `Draining` 态收到并发在途 `Request` 立即回发 `ComputeErrorWire::DrainingRejected`（控制面零退避重派且不计入失败次数）。
4. **运行期细节加固**：`qworker` 空闲但上次报过高压/半核降级时维持 5s 周期上报直至恢复全核；`IncrementalMemoryGuard::evict()` 移出互斥锁且二次准入校验 `executing == 1 && waiting == 0 && reserved == 0`；macOS `hw.rs` 脱离锁内 `fork` 采样；`SessionReports` 锁外编帧；`scheduler.rs` 校准冷节点 `T_fetch`；`aliyun.rs` 用 `saw_stock_shortage` 保留按量付费兜底资格。

---

## 3. 协议与版本演进

- `qsuite-worker-proto::PROTOCOL_VERSION += 1`
- `MasterToWorker::Request` 新增 `estimated_core_secs: Option<f64>`（`#[serde(default)]`）
- `ComputeErrorWire` 新增 `DrainingRejected`
- `compute_cost_stats` 对口径变更原语推进 `cost_version`

---

## 4. 关键架构取舍（Design Rationale）

- **统一配额层 `ExecutionBroker` 而非强塞 `ComputePool`**：LightGBM C++ OpenMP 与回测主循环属于长周期外部执行，强塞进 `ComputePool` 会饿死细粒度表达式轮转；独立配额层兼顾不超卖与低延迟。
- **背压显式隐身而非调大通道容量**：调大 `mpsc` 容量只会延后死锁且线性放大控制面内存；背压态从可调度集合隐身在任意通道容量（含容量 1）下数学保证无死锁。
- **`Node::retire` 与有界 `Node::drain` 语义分离**：降 `max_instances` 属于计划内收缩，应无损等在途长任务完成；仅紧急 `release-all` / 进程停机才使用有界 `grace_secs` 强退。
