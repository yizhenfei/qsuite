# GRU 并行折训练、融合前向内核与跨 Worker 分布式折分片设计

## 1. 背景与线上实测基线

线上生产节点（`ecs.g8a.4xlarge`，AMD EPYC Genoa 16 vCPU / 8 物理核 / 64 GiB RAM，纯 CPU 镜像）运行 GRU 任务的实测数据显示，当前 `qsuite-gru` 与集群调度层存在严重的算力浪费：

- **`#497 r12_gru_pv20_ic`**（`H=32, T=20, 2 seeds, 20 epochs, 21 folds`）：仅第 0 折耗时 **9m53s**，预计总耗时 ~3.5 小时而被迫取消。
- **`#498 r12_gru_pv10_fast`**（23 维特征，`H=16, T=10, 1 seed, 12 epochs, days_per_batch=16, 11 folds`）：
  - 干净单次全跑（Epoch 3）耗时 **812.2s（13m32s）**：`gru_preparing` 9.5s（1.2%）、`gru_training` **764.1s（94.1%）**、`gru_predicting` 37.1s（4.6%）、`gru_evaluating` 0.92s（0.1%）。
  - 全部 11 折理论计算量仅约 **~10 GFLOP**（单折 <1 GFLOP），实测等效吞吐仅 **~13 MFLOP/s**；节点内存峰值仅 2.5~3.3 GiB / 57.9 GiB，`worker_metrics` 全程记录 `busy_thread_secs = 60 / 960`（6.25%）。

根因归纳为四层叠加瓶颈：

1. **串行调度与单体 RPC**：`GruTrialSource` 写死 `max_parallelism = 1`，单 Trial 全 11 折作为不可拆分的单个 `RunGruTrain` RPC 下发；引擎内逐折、逐种子、特征推进（`advance_to(..., 1)`）与 OOS 预测全程单线程；`kernel/gru.rs` 仅 `lease_external(1)`，调度账面与实际线程需求错位。
2. **Candle CPU 线程模型与微张量同步失配**：`candle-core 0.11.1` 在未设 `CANDLE_NUM_THREADS` / `RAYON_NUM_THREADS` 时默认按物理核数初始化 `BarrierPool`（带全局 `call_lock: Mutex<usize>`，**并发调用会互斥串行化**）并向 `gemm` 传入 `Parallelism::Rayon(8)`。对单日微张量（`N×H ≈ 2700×16 = 43,200 < PAR_ELEMWISE_MIN = 65,536`），逐元素门控全走单线程，小矩阵 GEMM 多线程同步开销极高；若直接外层并发多折，还会触发 `BarrierPool::call_lock` 锁竞争与 Rayon 抖动。
3. **按天拆分前向与重复特征搬运**：一个 batch（`days_per_batch = 16`）内逐日调用 `candle_nn::GRU::seq`，每步 `input.i((.., t, ..))?.contiguous()?` 复制并构造 ~18 个张量算子，单 batch 堆积 ~2,880 个前向 DAG 节点；同时每个 epoch 对 280 天重复调用 `RollingFeatureWindow::window_filter`，11 折累计重复扫描与拷贝 **~92 GB** 静态序列数据。
4. **验证与推理未脱离 Autograd**：`GruModel` 权重均为 `Var`（`is_variable = true`），导致验证循环与 OOS 推理全程构建 `BackpropOp` 图并持有中间激活，使纯推理（`7.34 µs/pred`）几乎与完整训练（`7.6 µs/sample-epoch`）同速。

---

## 2. 与姊妹设计（LGBM PR `#111`）的对齐与差异

本设计与 [combine-parallel-and-sharded-training.md](combine-parallel-and-sharded-training.md) 保持领域抽象、协议风格与运维边界高度一致，并针对神经网络计算特征做必要区分：

| 维度 | 与 LGBM PR `#111` 保持一致 | 因 GRU 本质差异所做的专门设计 |
| --- | --- | --- |
| **物理核探测与有界并发** | 复用 `qsuite_combine::detect_physical_cores()`；采用 `(fold_concurrency, seed_concurrency)` 两级有界并发 + 主线程有序提交（`BTreeMap<fold_index, _>`） | 底层 `candle-core` 无每调用线程参数，改为在进程启动边界注入 `CANDLE_NUM_THREADS=1`、`RAYON_NUM_THREADS=1` 消除 `BarrierPool::call_lock` 锁与 Rayon 争抢，将全部并发上提至折/种子级；GPU 设备（`Cuda`/`Metal`）自动退化为 `(1, 1)` |
| **折内共享数据与内存门禁** | 多种子共享只读 `Arc<...>` 避免内存翻倍；基于 `guard.safe_limit_bytes()` 自适应推导内存预算 | 用 `Arc<FoldTensorCache>`（预缓存折内训练/验证日序列）替代 LGBM `Arc<Dataset>`；无需 512 MiB 磁盘 spill，改用 `est_fold_bytes` 硬限 `fold_concurrency` 防止大窗口/大 `seq_len` OOM |
| **核心计算内核** | 保持原模型归档二进制格式（`.safetensors` CAS Blob）100% 兼容 | P1 自建 `GruLayer` 实现多日合批前向 + 跨时间步融合 `W_ih @ X` GEMM + `r/z` 门合并，并提供基于 `Tensor::detach()` 的零计算图推理视图 `GruInferenceView` |
| **跨 Worker 分布式分片** | 三段式协议 `PrepareGru` → `RunGruShard`（`RequestStream::Ordered`）→ `FinalizeGru`；复用 `encode_signals_blob`/`decode_signals_blob` 与 `FINALIZE_BLOB_BUDGET`；**不做跨 `qsuited` 重启断点**、**不改 SQLite Schema** | GRU 存在「单 Trial 训练」与「多 Trial 批量搜索」两种模式：仅在待执行非重复 Trial 数为 1 且 `total_folds >= 8` 时启用跨机折分片；多 Trial 搜索直接跨 Trial 并发，每个 Trial 享受单机多核加速 |

---

## 3. 分批发布路线（P0 → P1 → P2）

1. **Batch 1 — P0（不升协议版本，保持 `PROTOCOL_VERSION = 25`）**：
   - Candle 无锁单线程隔离（`Dockerfile`、`deploy/run-remote-worker.sh`、`LocalWorker::spawn` 注入 `CANDLE_NUM_THREADS=1` 与 `RAYON_NUM_THREADS=1`，`qworker` 启动检测告警）。
   - 折内特征张量预缓存 `Arc<FoldTensorCache>`（消除每 epoch 重复 `window_filter` 扫描与拷贝，多种子零拷贝共享）。
   - 自适应内存预算 `adaptive_gru_memory_limit_bytes` + `plan_gru_parallelism` 有界折/种子并发管线（含 `train_crypto_gru` 与特征推进多线程）。
   - `ExecutionBroker` 全核租约、`InflightEstimate` / `Batch` / `Scheduler` / `GruTrialSource` 账面并行度与 `serial` 标记对齐。
2. **Batch 2 — P1（融合前向内核 + 零 Autograd 推理视图）**：
   - 自建 `GruLayerVars`（100% 兼容 `.safetensors` 权重键名）。
   - 多日合批 `[T, B, F]` + 跨时间步一次性 `W_ih @ X` GEMM + `t == 0` 跳过 `h_0 @ W_hh^T` + `r/z` 门合并 + 快速 `u32` Dropout。
   - 基于 `Var::as_tensor().detach()` 的 `GruInferenceView` 用于验证与 OOS 推理。
3. **Batch 3 — P2（跨 Worker 分布式折分片，`PROTOCOL_VERSION = 26`）**：
   - 新增 `PrepareGru` / `RunGruShard` / `FinalizeGru` 三段式协议与 `RollingFeatureWindow::new_for_range`。
   - 仅当非重复 Trial 数为 1 且 `total_folds >= 8` 时启用跨机折分片。

---

## 4. P0 核心设计与关键取舍（Design Rationale）

### 4.1 进程边界单线程隔离（`unsafe_code = "forbid"`）

`candle-core 0.11.1` 中 `BarrierPool::execute` 在 `self.threads.is_empty()`（即 `CANDLE_NUM_THREADS=1`）时直接内联执行 `f(0)`、**绕过全局 `call_lock: Mutex<usize>`**；`MatMul::f` 在 `RAYON_NUM_THREADS=1` 时走 `gemm::Parallelism::None`、**零 Rayon 线程池调度**。经全仓审计，QSuite 自身不直接依赖 `rayon`，仅 `candle-core` 使用。

因 Rust 2024 `std::env::set_var` 为 `unsafe` 且本仓强制 `unsafe_code = "forbid"`，故在全部 Worker 启动边界显式注入环境变量（调用方显式指定时尊重外部覆盖），不引入 `unsafe` 也不分叉 `candle-core`。

### 4.2 折内张量预缓存 `FoldTensorCache`

```rust
pub(crate) struct CachedDaySection {
    pub(crate) securities: usize,
    /// Flat `[securities, steps, features]` row-major buffer (bit-exact with `GruModel::input`).
    pub(crate) values: Vec<f32>,
    /// Flat `[securities]` target values.
    pub(crate) targets: Vec<f32>,
}

pub(crate) struct FoldTensorCache {
    pub(crate) steps: usize,
    pub(crate) features: usize,
    pub(crate) train_days: Vec<CachedDaySection>,
    pub(crate) valid_days: Vec<CachedDaySection>,
}
```

- P0 保持 `[N_d, T, F]` 布局以确保与现有 `GruModel::input` **100% 逐位一致**（Batch 2 P1 再切换至 `[T, B, F]` 合批布局）。
- `RollingFeatureWindow::extract_labeled_day_section` 单次遍历 `0..securities` 完成成员、有限标签与有效步数筛选并预分配容量，消除 `usable_days` + `window_filter` 双重扫描与动态扩容拷贝。

### 4.3 自适应内存预算与并发规划

- `adaptive_gru_memory_limit_bytes(worker_memory_limit_bytes)`:
  - `0` → `1 GiB`
  - `< 2 GiB` → `max(limit / 4, 128 MiB)`（保护 512 MiB 紧凑测试节点）
  - `>= 2 GiB` → `clamp(limit / 4, 1 GiB, 16 GiB)`
- 单折估算：
  $$\text{est\_fold\_bytes} = (\text{train\_window} + \text{valid\_window}) \cdot N_{\text{sec}} \cdot T \cdot F \cdot 4 + \text{days\_per\_batch} \cdot N_{\text{sec}} \cdot T \cdot \max(3H, F) \cdot 16$$
- 并发度规划 `plan_gru_parallelism`:
  - GPU（`!is_cpu`）直接返回 `(1, 1)`。
  - `worker_budget = effective_threads.min(physical_cores).max(1)`。
  - `max_folds_by_mem = (budget_bytes / est_fold_bytes.max(1)).max(1)`。
  - `fold_concurrency = folds_in_range.max(1).min(worker_budget).min(max_folds_by_mem).max(1)`。
  - `seed_concurrency = seeds.max(1).min(worker_budget / fold_concurrency).max(1)`。

### 4.4 流式有界并发与有序提交

主线程独占 `RollingFeatureWindow` 按折顺序推进特征窗口（附加因子求值启用 `feature_threads = min(worker_budget, extras.len().max(1))`）、构建新增标签行、抽取 `Arc<FoldTensorCache>` 与 `pred_batches` 后立即 `release_before`，再经容量为 `fold_concurrency` 的有界队列投递给工作线程；工作结果经 `BTreeMap<fold_index, FoldOutput>` 重排，严格按升序写回 `oos_signals`、`folds` 与 `fold_models`。

---

## 5. P0 数值等价性保证

- 同一 `CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1` 环境下，P0 单线程（`compute_threads = Some(1)`）与多线程折/种子并发（`compute_threads = Some(4)`）在 `folds`、`fold_models`、`oos_signals.to_bits()` 与 `eval` 上 **100% 逐位一致**（含 `ts_sma` 等递推附加因子与 `train_crypto_gru`）。
- P0/P1 均不修改 `PROTOCOL_VERSION`（合入时主线为 `26`）、SQLite Schema 与 CAS 模型格式；P2 跨节点折分片合入前主线已先后因 PR `#128`（`27`）与 PR `#132`（`28`）递增，故 P2 将 `PROTOCOL_VERSION` 递增至 **`29`**。

---

## 6. P0 离线 Benchmark 实测记录

测试环境：本机 Debian 13，`Intel(R) Xeon(R) 6982P-C`（8 物理核 / 16 逻辑线程），Release 模式运行 `bench_gru_p0_fold_scaling`（`#498` 量级：`N=2700, T=10, F=23, H=16, train=240d, valid=40d, days_per_batch=16, 8 folds × 2 epochs`，线性折算至 `11 folds × 12 epochs`）：

| Candle 线程环境变量 | `conc=1` | `conc=4` | `conc=8` | 8 核扩展比 | 折算 `#498`（11f × 12ep） |
| --- | --- | --- | --- | --- | --- |
| 默认未设置（`candle_cpu_threads=8`） | `68.19s` (`8.52s/fold/2ep`) | `22.83s` (`2.85s`) | `13.87s` (`1.73s`) | `4.92×` | `562.6s` → `114.4s` |
| **`CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1`** | **`38.04s` (`4.75s/fold/2ep`)** | **`10.19s` (`1.27s`)** | **`6.07s` (`0.76s`)** | **`6.27×`** | `313.8s` → **`50.0s`** |

关键结论：
- 仅注入 `CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1` 消除微矩阵多线程同步与 `BarrierPool` 争抢，即带来 **`1.79×`**（`conc=1`）~ **`2.28×`**（`conc=8`）额外收益；
- 叠加 8 物理核折级并发与 `FoldTensorCache` 后，相对默认单折训练实现 **`11.23×`** 加速（`68.19s → 6.07s`）；
- 对比线上 `#498` 实测纯训练 `764.1s`（`12m44s`），预计仅 Batch 1（P0）即可压缩至约 **`50s`（~15×）**（实际线上 AMD EPYC Genoa 8 物理核表现待部署验证）。

---

## 7. P1 融合 CPU GRU 门控核与零 Autograd 推理

### 7.1 核心设计取舍（Design Rationale）

- **为何从 `[T, B, F]` 改为零跨步 `[T, F, B]` / `[H, B]`**：`[T, B, F]` 下 `narrow(1, ...)` 产生的门控视图非连续，会触发 Candle 逐元素标量跨步 fallback；且 16 日打包（`B ≈ 43,200`）单步激活超过单核 L2 缓存，在 8 核并发下反而比 P0 慢 `40%–51%`（`conc=1: 54.33s`、`conc=8: 8.49s`）。改为 `[T, F, B]` 并将 CPU 训练/验证/预测 micro-batch 收敛到 `1`（逻辑 `days_per_batch` 经 `GradStore` 分块梯度累积精确保持不变）后，权重 `w_ih: [3*H, F]` 与 `w_hh: [3*H, H]` 左侧直乘零转置，所有门控切片沿 dim 0 完全连续且工作集常驻单核 L2。
- **为何接入 `pulp` + 纯安全 Rust 融合 `CustomOp`**：`qsuite` 工作区启用 `unsafe_code = "forbid"`，且构建未设 `RUSTFLAGS="-C target-cpu=native"`（默认仅 SSE2）。复用 `Cargo.lock` 已有传递依赖 `pulp = "0.22"`（默认开启 `x86-v3` 运行时 AVX2+FMA 分发），配合等长切片边界检查与可自动向量化 `fast_exp_f32`/`fast_sigmoid_f32`/`fast_tanh_f32`，消除逐时间步 9–11 次堆分配与标量 `libm` `expf`/`tanhf` 调用；推理路径（`GruInferenceView`）进一步将 `b_ih`/`b_hh` 融合进 `CustomOp1`/`CustomOp3`（`apply_op*_no_bwd`），完全跳过 `broadcast_add`。
- **保持零契约破坏**：safetensors 键名（`gru_{layer}.weight_ih_l0` 等）与权重形状 100% 不变；GPU 分支回退标准 Candle 张量算子；不修改 `PROTOCOL_VERSION` 与 SQLite Schema。

### 7.2 P1 离线 Benchmark 实测对比

同一台 Debian 13（`Intel Xeon 6982P-C`，8 物理核，`CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1`）空闲 CPU 下对比（`N=2700, T=10, F=23, H=16, train=240d, valid=40d, days_per_batch=16, 8 folds × 2 epochs`）：

| 实现版本 | `conc=1` (8f) | `conc=4` (8f) | `conc=8` (8f) | 8 核扩展比 | 折算 `#498`（11f × 12ep） | 相对 P0（`conc=8`） |
| --- | --- | --- | --- | --- | --- | --- |
| P0 基线（`2d1ecf6`） | `38.04s` | `10.19s` | `6.07s` | `6.27×` | `50.0s` | `1.00×` |
| P1 `[T, B, F]`，`batch=16` | `54.33s` | `15.40s` | `8.49s` | `6.40×` | `70.0s` | `0.71×`（L2/L3 抖动 + 非连续） |
| P1 `[T, F, B]` 纯 Candle，`micro=1` | `~36.97s` | — | `5.12s` | — | `42.2s` | `1.19×` |
| **P1 `[T, F, B]` + `pulp` AVX2 `CustomOp`，`micro=1`** | **`27.47s`** (`3.43s/f`) | **`6.90s`** (`0.86s/f`) | **`3.71s`** (`0.46s/f`) | **`7.40×`** | **`30.6s`**（相对原 `764.1s` **`25.0×`**） | **`1.64×`（`-38.9%`）** |

子项计时分解（`40d × 10 passes`，`b=1`）：
- `matmul` 仅占 **`162.2 ms/pass`**（推理总耗时 `215.5 ms/pass` 的 **`75.3%`**）；
- `broadcast_add` 独立耗时 `60.3 ms/pass`（`GruInferenceView` 中已完全融合消除）；
- `val detached=true, b=1`：**`216.6 ms/pass`**（对比纯 Candle `269.8 ms/pass` **`-19.7%`**，`detached=false` `239.2 ms/pass`）；
- `predict, b=1`：**`215.5 ms/pass`**（对比纯 Candle `267.1 ms/pass` **`-19.3%`**）。

数值等价验证：
- `fast_exp_f32` 相对误差 `< 1e-6`，`fast_sigmoid_f32` / `fast_tanh_f32` 绝对误差 `< 1e-6`；
- 1/2 层 × LayerNorm `false/true` 前向及 `GruInferenceView` 与 `candle_nn::GRU` 误差 `< 1e-5`，全参数反向梯度误差 `< 1e-4`；
- `Mse` 分块梯度累积（`micro=1/2`）与单批（`4`）经 `AdamW` 步进后全参数误差 `< 1e-5`。

---

## 8. P2 跨节点分布式折分片（`PROTOCOL_VERSION = 29`）

### 8.1 架构与协议对齐（复用 LGBM PR `#111` 三段式原语）

- **协议演进**：`PROTOCOL_VERSION` 由 `28` 递增至 **`29`**（因主线 PR `#128` 与 PR `#132` 先行占用 `27` / `28`），新增 `ComputeKind::{PrepareGru, FinalizeGru}`（默认内置，无需 LightGBM）、`ComputeRequest::{PrepareGru, RunGruShard, FinalizeGru}` 与 `ComputeResponse::{GruPrepared, GruShardCompleted}`（`FinalizeGru` 直接复用 `ComputeResponse::RunGruTrain`）。大载荷二进制附件（`model_blob` / `signal_blob`）统一走 `#[serde(skip)] pub blobs: Vec<u8>` + 帧尾附件与 `SHA-256` 校验，复用 `qsuite_combine::{encode_signals_blob, decode_signals_blob}` 与 `FINALIZE_BLOB_BUDGET = MAX_MESSAGE_BYTES - 4 MiB`。
- **弹性扩缩容复用**：`RunGruShard` 归入 `ComputeKind::RunGruTrain`，直接复用既有 CPU Spot Autoscaler 与 `SupplyForecast` 记账；`PrepareGru` / `FinalizeGru` 在调度层标记为 `serial`、`max_parallelism = 1`，避免占满算力槽。
- **范围限定**：仅对单 trial CPU 训练（`non_dup_indices.len() == 1` 且非 CUDA/Metal）且预计折数 `>= MIN_GRU_SHARD_FOLDS (8)` 启用三段式分片。跨 `qsuited` 重启与瞬态重试的自动断点续训见 [sharded-training-checkpoint-resume.md](sharded-training-checkpoint-resume.md)。

### 8.2 分片规划与窗口快进

- `plan_gru_shards(total_folds, seeds, epochs)`：折数 `< 8` 返回 `[0..total_folds]`；否则按 `epoch_weight = ceil(epochs / 10)`、`effective_work = total_folds * seeds * epoch_weight`、`shard_count = clamp(effective_work / 16, 2, 12).min(total_folds / 4).max(1)` 将 `0..total_folds` 均分为连续区间。
- `RollingFeatureWindow::new_for_range(..., origin, start_row, pool, stop)`：分片起点 `> origin` 时，对 `FactorStream::depends_on_start()` 为真的递推附加因子从 `origin` 分块快进并丢弃输出，其余因子直接从 `start_row` 启动，同时保留 `origin` 零填充语义与全局行号索引，确保跨节点分片与单机全量在 `folds`、`fold_models`、`oos_signals.to_bits()` 与 `eval` 上 **100% 逐位一致**。

### 8.3 校验矩阵

- 协议层：`gru_shard_messages_round_trip_with_binary_attachments`（帧尾二进制附件编解码与 `BlobRef` 校验）。
- 引擎层：`p2_sharded_gru_train_and_finalize_is_bit_exact_with_recursive_extra_and_filter`（含 `ts_sma(close, 3, 1)`、`sample_filter`、双种子与乱序分片汇总逐位一致）。
- 编排层：`plan_gru_shards_partitions_evenly_and_respects_threshold`。
- 分布式集群层：`sharded_gru_across_two_workers_matches_single_worker_bit_for_bit`（真实双 `qworker` 进程与单 `qworker` 对比指标与模型哈希逐位一致）。
