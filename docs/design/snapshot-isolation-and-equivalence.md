# 专题设计 2：跨节点快照锁定、缓存/内存隔离、异构 ABI 与数值等价性设计

- **文档性质**：基于 [task-compute-model.md](./task-compute-model.md) §5.3–5.4、[qworker.md](./qworker.md) §5 与 [gru-mining.md](./gru-mining.md) §2–4 的分布式正确性与数据隔离根治设计
- **覆盖缺陷**：`F-05`、`F-06`、`F-07`、`F-08`、`F-09`、`F-24`、`F-30`
- **关联文档**：
  - [compute-accounting-and-scheduler.md](./compute-accounting-and-scheduler.md)（专题设计 1）

---

## 0. 既有设计对齐与核心不变量

[task-compute-model.md](./task-compute-model.md) §5.3 与 [qworker.md](./qworker.md) §1 已确立“按任务/轮次锁定行情快照、CAS 按内容寻址落盘、全路径受增量内存闸门管控、多机与单机/训练与归档推理数值等价”的顶层目标。本设计针对破坏上述不变量的 7 处根因，建立**可由编译期类型系统与自动化回归门禁强制守卫**的硬契约：

| 正确性不变量 | 原有漂移与漏洞 | 本设计目标契约 |
| --- | --- | --- |
| **快照不可变性（`I-1`）** | 每次 RPC 及递归拆流重读 `manifest.json` 覆写 `manifest_id`，CAS 仅提供最新 manifest（`F-06`） | 引入 `ManifestPin` 在任务/轮次入口一次锁定并登记活跃引用；CAS 增设按 `manifest_id` 拉取历史 manifest 端点与活跃引用 GC 保护 |
| **内容寻址物理隔离（`I-2`）** | `CasMarketStore` 按可变逻辑路径落盘却以 `sha` 键控单飞锁与 LRU（`F-24a`） | 严格回归 `blobs/<sha[..2]>/<sha>.parquet` 不可变内容寻址物理落盘，消除逻辑路径覆写与旧 `sha` 驱逐误删 |
| **缓存键全维度隔离（`I-3`）** | `panel_cache_scope` / `fingerprint_config_hash` / `EphemeralPanelStash` / `CurationRepCache` 均缺 `manifest_id` 且 L1 跳过来源校验；`CurateScreen` 计算前改写 `revision`（`F-07`、`F-24b`） | `manifest_id` 与 `warmup_days` 强制进入面板/指纹/代表库缓存键；L1 命中强制校验来源；`CurateScreen` 改为两阶段提交（计算成功后原子发布新 `revision`） |
| **零无准入数据旁路（`I-4`）** | `RunBacktest` 全程、`RunGruTrain` 指纹对齐、`EvalGru(Screen/Exact)` 调用 `shared.new_session()` 丢弃 `ChunkAdmission`；私有内存预留为 `0`（`F-05`） | 类型层提供 `DataEngine::fork_admitted_session()` 继承 `ChunkAdmission`，CI 守卫封禁 `qsuite-worker-proto` 内裸调 `new_session()`；为 `RunGruTrain`/`RunCombine`/`RunBacktest` 建立私有峰值内存估算 |
| **异构集群 ABI 安全（`I-5`）** | 协议缺 OS/Arch/ABI 声明，异构节点加载 cdylib 失败判 `DeterministicInput`（`F-08`） | `WorkerCapabilities` 上报 `target_abi: WorkerTargetAbi`；`RunBacktestRequest` 携带 `plugin_target_abi` 并在调度/求解器层强匹配；不兼容加载映射 `ErrorKind::AbiMismatch` |
| **训练 ≡ 推理 ≡ 回测等价（`I-6`）** | GRU `extra_factors` 含 `ts_sma` 从 `row 0` 求值导致起点漂移；GRU/Combine 训练评估传 `total_warmup` 破坏 `Sample::price` 停牌掩码等价；`curate_inspect` 缺 `.is_finite()`（`F-09`、`F-30`） | 统一 `extra_factors` OOS 求值起点隔离与训练/归档评估 `inference_warmup` 一致性；补齐 `curate_inspect` 有限性守卫 |

---

## 1. 快照锁定与内容寻址全链路架构

```mermaid
sequenceDiagram
    participant Exec as "业务执行器 (qsuited)"
    participant Pin as "ManifestPinRegistry (控制面)"
    participant Sched as "ComputeScheduler"
    participant CAS as "HTTP CAS Server (:7879)"
    participant Worker as "qworker (CasMarketStore + SharedDataEngine)"

    Exec->>Pin: "pin_current_manifest(workload) -> ManifestPin { manifest_id }"
    Note over Pin: "登记内存活跃引用计数 + 阻塞市场数据 GC 回收被锁定历史 manifest 与分片"
    Exec->>Sched: "submit(ComputeBatch { manifest_id: pin.id })"
    Note over Sched: "拆分、流式递归、故障重派全程冻结同一 manifest_id，严禁再读磁盘 manifest.json"
    Sched->>Worker: "MasterToWorker::Request { manifest_id, payload }"
    alt "Worker 本地尚未缓存该 manifest_id"
        Worker->>CAS: "GET /internal/v1/cas/manifests/{manifest_id}"
        CAS-->>Worker: "manifest.json 字节流 (SHA-256 严格等于 manifest_id)"
    end
    Worker->>CAS: "GET /internal/v1/cas/blobs/{sha256} (缺失分片 Single-Flight)"
    CAS-->>Worker: "不可变 Parquet 流"
    Note over Worker: "流式校验 SHA-256 -> tmp 文件 fsync -> 原子 rename 至<br/>cas_root/blobs/{sha[..2]}/{sha}.parquet"
    Worker->>Worker: "DataEngine::with_admission(ChunkAdmission { manifest_id, guard })"
    Worker-->>Sched: "WorkerToMaster::Response"
    Exec->>Pin: "drop(ManifestPin) (任务/轮次结束释放快照锁)"
```

---

## 2. 核心设计规范

### 2.1 `ManifestPin` 全链路快照锁定与历史 CAS 分发（`F-06`）

- **锁定粒度**：
  - `ClusterComputeBackend` 在构造后首次执行（或显式轮次边界 `FinalizeRound` 完成后新一轮开始时）通过 `WorkerCluster::pin_current_manifest` 一次性锁定 `ManifestPin`，全程冻结 `dispatch.manifest`，移除 `execute_on` / `execute_exact_stream` / `execute_request_stream` 中每次 RPC 及递归拆流隐式覆写 `manifest` 的行为。
  - `WorkerCluster` 维护内存 `ManifestPinRegistry`（`HashMap<String, usize>` 引用计数），提供 `active_pinned_manifests()` 查询接口，供行情 GC（`gc_unreferenced_parquet_with_pins`）在清理旧 `manifest.history/*.json` 及独享分片时跳过仍在引用中的历史快照。
- **历史 Manifest 分发端点**：
  - 在 `crates/qsuite-jobs/src/cluster/server.rs` 中新增内部端点 `GET /internal/v1/cas/manifests/{manifest_id}`：从当前 `manifest.json` 或 `manifest.history/*.json` 中按内容 SHA-256 匹配返回精确历史 manifest 字节流；保留 `GET /internal/v1/cas/manifest` 作为当前最新指针。
  - 远端 `CasMarketStore::sync_manifest(expected: Option<&str>)` 当 `expected = Some(id)` 时直接请求 `/internal/v1/cas/manifests/{id}`，验证响应 SHA-256 严格等于 `id` 后再落盘，彻底解决边同步行情边派发远端历史快照时的 `ManifestMismatch` 死循环。

### 2.2 `CasMarketStore` 严格内容寻址改造（`F-24a`）

1. **物理存储布局**：
   - 分片文件一律落盘于 `cas_root/blobs/<sha[..2]>/<sha>.parquet`（不可变内容寻址，同一 `sha` 永不被改写）。
   - `MarketFileResolver::ensure_file` 升级为 `resolve_file(&self, root, rel_path, expected_size, expected_sha256) -> Result<PathBuf, StoreError>`，`DataStore` 读取已校验的物理路径，默认实现保持 `root.join(rel_path)` 零侵入兼容。
2. **单飞锁、引用保护与原子落盘**：
   - `flights` 与 `Index::blobs` 均以不可变 `sha256` 为唯一主键，与物理路径 `blobs/<sha[..2]>/<sha>.parquet` 1:1 严格对应，数学上彻底消除逻辑路径覆写、旧 `sha` 驱逐误删新文件以及同 `sha` 多路径记账泄漏。
   - 下载写入同目录临时文件，流式校验 SHA-256 与字节数后执行 `fsync` + 原子 `rename` 至不可变路径。
   - 保留 `Batch` 读租约保护：活跃批次期间已触达的 blob 不会被 LRU 驱逐。

### 2.3 全维度缓存隔离与 `CurationRepCache` 两阶段提交（`F-07`、`F-24b`）

1. **全链路缓存键纳入 `manifest_id` 与 `warmup_days`**：
   - `DataView` 新增 `pub manifest_id: ManifestId` 字段，在 `JobDataSession::prepare_view` 构造时直接写入当前 `snap.id`。
   - `EvalContext::panel_cache_scope` 与 `EvalContext::fingerprint_config_hash` 哈希输入纳入 `self.manifest_id().as_str()`（保证准备阶段与求值阶段同快照范围一致且回补即刻失效）；
   - `EphemeralPanelStash` 键包含 `(panel_scope, warmup_days, expr_hash)`；
   - `DedupPanelCache` L1 晋升（`FinalizeRound`）不再写入 `source = None`，`DedupPanelCache::get_checked` 强制校验来源（`manifest_id`、`warmup_days`、`expression`）后方可命中。
2. **`CurationRepCache` 取消安全两阶段提交**：
   - 阶段 1：短锁校验 `base_revision`，在不修改 `bucket.reps` 与 `bucket.revision` 的前提下构造只读增量视图（基于 `Arc<PreparedFingerprint>` 共享底层数据，零矩阵拷贝）并释放锁；
   - 阶段 2：锁外执行 `pool.evaluate_cancellable(...)`，取消/错误直接返回，原 `bucket.revision` 保持完好；
   - 阶段 3：计算成功且通过 `check_stop(stop)?` 后重加短锁，若 `base_revision == 0 || bucket.revision == base_revision` 则原子合入增量并推进 `bucket.revision = new_revision`。

### 2.4 封禁无准入旁路与私有内存估算（`F-05`）

- `DataEngine` 新增 `fork_admitted_session(&self) -> Self`（完整继承父会话的 `Option<Arc<dyn LoadAdmission>>`）与 `verify_pinned_manifest(&self) -> Result<(), DataEngineError>`。
- `kernel/backtest.rs` 入口调用 `self.data.verify_pinned_manifest()` 并改用 `fork_admitted_session()`；`kernel/gru.rs` 的 5 处 `shared.new_session()` 全部改为 `self.data.fork_admitted_session()`。
- `kernel.rs::execute_chunk` 为 `RunGruTrain`、`RunCombine`、`RunBacktest`、`EvalLgbm` 补齐显式私有峰值内存估算进入 `admission.reserve_private(...)`。
- `scripts/check-invariants.py` 新增离线守卫：禁止 `crates/qsuite-worker-proto/src/**` 中除 `kernel.rs` 显式入口外出现 `.new_session(` 调用。

### 2.5 异构集群策略回测 ABI 协商（`F-08`）

- 线协议升级 `PROTOCOL_VERSION = 8`：
  - 新增 `WorkerTargetAbi { os: String, arch: String, strategy_abi_key: String }`；
  - `WorkerCapabilities` 新增 `target_abi: WorkerTargetAbi`；
  - `RunBacktestRequest` 新增 `plugin_target_abi: WorkerTargetAbi`；
  - `ErrorKind` 新增 `AbiMismatch`，`ProtoError` 新增 `AbiMismatch(String)`；
  - `WorkerCapabilities::supports` 对 `RunBacktest(r)` 强制校验 `self.target_abi == r.plugin_target_abi`；
  - `DemandSlice` 新增 `required_target_abi: Option<WorkerTargetAbi>`，`Capacity::supports` 同步强匹配；
  - `kernel/backtest.rs` 加载策略动态库出现 ABI / 架构不兼容时映射为 `ProtoError::AbiMismatch`。

### 2.6 训练 ≡ 归档推理 ≡ 回测严格数值等价与防御性校验（`F-09`、`F-30`）

1. **GRU 含路径依赖算子（`ts_sma`）的 OOS 特征网格隔离（`F-09a`）**：
   - 在 `qsuite-gru/src/features.rs` 中提供 `FeatureGrid::build_from_row(panel, mask, extras, config, eval_start_row)`，支持从指定起始行独立求值 `extra_factors`（与归档推理 `predict_gru_signals_cancellable` 从 `eval_start_idx - inference_warmup` 切片求值逐行一致）。
   - 在 `qsuite-gru/src/train.rs` 中检测 `extras` 是否含 `ts_sma`，若有则在计算 `oos_signals` 时基于 `oos_grid`（起始行 `oos_start - inference_warmup`）生成 OOS 序列窗口。
2. **统一训练期 OOS 评估的停牌前向填充价掩码（`F-09b`）**：
   - 在 `crates/qsuite-gru/src/train.rs` 与 `crates/qsuite-combine/src/engine.rs` 中，调用 `ctx.evaluate_signal_matrix`（及 `fingerprint_from_signal`）时统一传入 `inference_warmup`（不再传 `total_warmup`），确保训练期评估与归档重评/回测的 `Sample::price` 停牌掩码完全一致。
3. **治理健康检查 `.is_finite()` 守卫（`F-30`）**：
   - 在 `crates/qsuite-worker-proto/src/kernel/curation.rs` 中，对 `coverage_ratio`、`max_tie_ratio`、`max_abs_rank_ic`、`max_abs_rank_ic_t_stat` 补齐 `!metric.is_finite() || ...` 守卫。

---

## 3. 验收矩阵

| 编号 | 验收场景 | 通过标准 |
| --- | --- | --- |
| **AC-2.1** | 多块任务执行中更新 `manifest.json` 写入新快照 | 同任务/轮次全程冻结初始 `manifest_id`；远端从 `/internal/v1/cas/manifests/{old_id}` 拉取成功；GC 跳过活跃锁定快照 |
| **AC-2.2** | `CasMarketStore` 两代不同 `manifest_id` 并发读写同逻辑分区 + LRU 驱逐 | 物理落盘于不同 `blobs/<sha[..2]>/<sha>.parquet`，旧 `sha` 淘汰绝不误删活跃新文件 |
| **AC-2.3** | 同 `latest_trade_date` 与 `security_count` 的历史复权回补 | `panel_cache_scope` 与 `fp_config_hash` 随 `manifest_id` 变化，缓存 100% 失效重算 |
| **AC-2.4** | `CurateScreen` 执行中途取消后以原 `base_revision` 重试 | `CurationRepCache.revision` 保持原值，重试零 `NeedsFullSync` |
| **AC-2.5** | 本地 Worker 传入过期 `manifest_id` 执行 `RunBacktest` / `RunGruTrain` / `EvalGru` | 100% 返回 `ManifestMismatch`；重型任务私有内存预留受 `IncrementalMemoryGuard` 管控 |
| **AC-2.6** | 异构节点提交 `RunBacktest` | 调度器与求解器自动过滤不兼容节点；无兼容节点返回清晰错误而非 `Config` |
| **AC-2.7** | GRU 含 `ts_sma(close, 20, 1)` + 停牌样本，对比训练 OOS 与归档 `EvalGru` / `EvalLgbm` | 预测信号矩阵与组合指标容差 `< 1e-12` |
| **AC-2.8** | `curate_inspect` 注入 `f64::NAN` 覆盖率/重值率/IC/t-stat | 100% 拒绝，绝不穿透为 `Keep` |
