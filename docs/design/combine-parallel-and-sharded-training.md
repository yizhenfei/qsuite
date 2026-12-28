# LightGBM 并行折训练、跨机折分片与自适应内存窗口设计

## 背景与根因

线上 `ecs.g8a.4xlarge`（16 vCPU = 8 物理核 × 2 SMT，64 GiB 内存）实测显示，LightGBM 因子组合任务（`RunCombine`）97%～98% 的耗时落在滚动训练循环内，且存在三类结构性瓶颈：

1. **单机负扩展（SMT 争抢与 OpenMP 屏障）**：`qworker` 将全部 16 个逻辑线程直接传给单个 `Booster::train_on_datasets`（`force_col_wise=true`），同时逐折、逐种子串行训练。在 19 因子（`feature_fraction=0.7`，实际仅 13 列）和 60 因子画像下出现明显负扩展（线上 `#243` 60 因子 × 16 线程 = 242s，反而慢于 `#242` 64 因子 × 8 线程 = 213s）。
2. **单机单体 RPC 无法横向扩展**：`RunCombine` 以 `max_parallelism = 1` 绑定单台 Worker 执行全部 61 折，无法利用弹性集群并发分摊多折训练。
3. **核秒单位错位与固定内存上限**：`estimated_units()` 按 `折数 × 种子数` 计，而 `completed_units()` 与 `batch.rs` 按 `折数` 计，导致 `compute_cost_stats` 对多种子任务的单折核秒高估；`IN_MEMORY_GRID_LIMIT_BYTES` 固定为 512 MiB，在大内存 Spot 节点上对百因子以上任务无谓落盘。

同版 `lib_lightgbm.so` v4.6.0（16 vCPU / 8 物理核）实测数据（保持 `force_col_wise=true deterministic=true`）：

- 19 因子 × 3 种子 × 61 折（125 万行）：1×16t `5.50s/fold`（~336s）→ 16×1t `2.73s/fold`（~166s，**2.02×**）。
- 60 因子 × 1 种子 × 61 折（85 万行）：1×16t `4.24s/fold`（~259s）→ 8×2t `1.08s/fold`（~66s，**3.94×**）。
- 125 因子 × 1 种子 × 61 折（85 万行）：1×16t `2.94s/fold`（~179s）→ 8×2t `2.12s/fold`（~129s，**1.39×**）。

## 方案概览

### P0：单节点折级与种子级有界并发

- **`crates/qsuite-lgbm`**：`Dataset` 句柄由 `Rc<Dataset>` 切换为 `Arc<Dataset>` 并实现 `Send + Sync`。所有变异接口（`dataset_set_field`）要求 `&mut self` 且在包装进 `Arc` 前完成，并发阶段仅进行只读访问。
- **`crates/qsuite-combine`**：
  - `detect_physical_cores()`：Linux 读取 `/sys/devices/system/cpu/cpu*/topology/{physical_package_id,core_id}` 去重统计物理核数；macOS 读取 `sysctl -n hw.physicalcpu`；失败时回退至 `available_parallelism()`。
  - `plan_fold_parallelism(...)`：按物理核上限、单折内存驻留与并发预算计算 `(fold_concurrency, seed_concurrency, booster_threads)`，避免 SMT 超卖与内存膨胀。
  - 特征准备阶段的线程数受特征列数和 16 线程上限约束。`qworker` 临时减少共享池的新工作派发，已有工作正常结束。等待 150 毫秒后，只要有空闲线程即可开始。取消和启动都会撤销临时预留。准备首折特征期间，每个计算块开始前可补充空闲线程。
  - 首折特征就绪时按折数、内存、种子数和模型线程上限重新申请预算。分片内固定单个 Booster 的线程数，新折可以增加并发种子数。主线程独占 `Features` 和 `TrainingWindow`，构造下一折时只使用在途训练之外的线程。每折的种子训练有并发上限，结果按种子顺序汇总。
  - 派发新折和收到折结果时按剩余工作调整租约。若有未派发的折且暂时无空闲线程，每 100 毫秒重新检查。扩租只取当时的空闲线程，收尾时归还多余线程，核秒按每段实际租用的线程数和持续时间累加。特征准备前的等待不计入训练核秒。
  - **严格按折号有序提交**：结果经 `BTreeMap<fold_index, FoldOutput>` 重排后，按升序执行 `SignalEma`、特征重要性累加、模型归档与进度回调。
  - **`run_time_series_combine`**：同步接入折级并发并在合并阶段按折号有序写回。
### 进程内的线程数与排序保护

固定构建的 `LGBM_DEFAULT_NUM_THREADS` 由同一进程中的任务和折共享。创建数据集、创建 Booster 和矩阵预测都会写入它，两个相同宽度的写入也要互斥。训练和验证建集、按种子训练、折内推理使用分配给 Booster 的线程数。归档冷加载和分块预测使用本次推理的预算，保留归档自己的线程配置。

- 取得业务资源租约后，由同一 FIFO 一次授予默认值和排序表权限，再进入原生对象锁。默认值写者独占。设字段、添加验证集、更新、评估、保存和加载共享读权限，允许不同线程数的训练并行。
- 排序目标创建和添加验证集独占 DCG 表。LambdaRank 梯度以及两个排序目标的 NDCG 评估共享读表。等待中的写者优先于后来入队的读者。
- 每次调用保存并设置当前线程的 OpenMP 宽度。写调用退出时先恢复库的自动选择，再还原 OpenMP 设置，最后释放权限。读者发现旧默认值覆盖当前预算时释放读权限，独占复位后再排队复核。动态团队、嵌套或线程上限导致无法满足配置时显式报错。
- 入队后由通知和 10 毫秒超时触发停止检查，取消时撤销队项并唤醒后继。已进入的原生调用到返回时释放，进程停服沿用在途任务排空流程。建集和预测竞争会增加短任务耗时。租约内等待仍按持有宽度和墙钟估算核秒，实际 CPU 时间与估算值分开解释。

### P1：跨 Worker 分布式折分片（`PROTOCOL_VERSION = 25`）

- 仅对预计 `total_folds >= 8` 的任务启用分片；小任务继续走单 RPC `RunCombine` 路径。
- 三段式协议：
  1. **`PrepareCombine` → `CombinePrepared`**：轻量计算精确 `total_folds`、`obs_days` 与解析后日期区间（不占 `combine_slots`）。
  2. **`RunCombineShard` → `CombineShardCompleted`**（经 `RequestStream::Ordered` 并发派发）：
     - `plan_combine_shards(total_folds, seeds, num_factors)` 按工作量均分连续折段（最多 12 片，每片 ≥ 4 折）。
     - `Features::new_for_range` 对非递推因子直接从分片起点构建 `FactorStream`；对 `ts_sma` 等递推因子从原始起点快进（不预处理丢弃行），确保与全量运行逐位一致。
     - 分片内保留 `use_unit_rank = is_ensemble || signal_ema_halflife.is_some()` 但延迟 `SignalEma` 至 `FinalizeCombine`；同时回传逐折 `per_fold_gain` / `per_fold_split` 与 `zstd` 压缩的原始 OOS 信号附件（附 SHA-256 与 `BlobRef`）。
     - 每个 `RunCombineShard` 申请 1 个训练槽。调度器以折数乘种子数估算并行度，通过 `SupplyForecast` 与 `DemandSlice.parallelism` 提供给弹性伸缩器。线程由节点按本地预算分配。等待槽位时允许无需槽位的工作继续使用节点，详见[集群资源准入](cluster-resource-admission.md)。
  3. **`FinalizeCombine` → `CombineCompleted`**：在 Worker 端验签并解压各分片模型包与信号，按严格折序累加特征重要性、跨折连续运行 `SignalEma`、执行 `combo_hash` 与 `evaluate_signal_matrix`，重新打包统一模型 CAS 附件返回（不占 `combine_slots`）。

### P2：自适应内存窗口与 `fold_seed` 核秒对齐

- **`adaptive_combine_memory_limit_bytes(worker_memory_limit_bytes)`**：
  - `0` → 512 MiB；
  - `< 2 GiB` → `max(limit / 4, 64 MiB)`（保护 512 MiB 紧凑测试节点）；
  - `>= 2 GiB` → `clamp(limit / 8, 512 MiB, 4 GiB)`（64 GiB Spot 节点自动获得 4 GiB 内存窗，避免百因子以上任务无谓落盘）。
- **`RunCombine.FoldSeed` 核秒口径**：
  - `CostBucket::CombineFoldSeed`（key `"RunCombine.FoldSeed"`，冷启动 15 core-secs/`fold_seed`，保持 `VERSION = 3` 不影响其他算力统计）。
  - `estimated_units()`、`Input::with_max_chunk_items` 与 `completed_units()` 统一按 `折数 × 种子数` 计费。

## 数值等价性与安全边界

- 固定输入、种子及配置时，模型原文和归档逐字节比较，最佳轮次、实际停止轮次和预测位模式须一致。归档保留原文并按原始字节计算摘要。
- 跨线程数比较时，先验证每份模型参数段恰有一行 `[num_threads: N]` 且值与该次训练宽度相符，再比较该行前后的全部原始字节。任何其他差异、缺行、重复行、最佳轮次、早停或预测变化均失败。各自原始摘要独立保留，不做归一化。OpenMP 验证指标的归约顺序可能改变末位，仍按原有严格比较选择最佳轮次，不调容差。
- `crates/qsuite-combine/tests/lightgbm_threads.rs` 使用固定 64 只证券、232 日和种子 42 的 LambdaRank 样本验证自然早停。隔离及并发的 1、4 线程均须在第 3 轮停止、选中第 2 轮，并命中各自原始模型摘要。该回归覆盖此样本，其他近似平局仍需保留原始数值核查。
- `FinalizeCombine` 附件受 `MAX_MESSAGE_BYTES - 4 MiB` 预算约束，超限时显式返回 `ProtoError::TooLarge` 而非静默截断。

## 升级与回退

- 本次新增协议消息与字段将 `PROTOCOL_VERSION` 递增至 `25`；控制面与 `qworker` 须配套升级发布（不改变 SQLite 表结构，也不影响已有归档模型 CAS 格式）。
- 回退时只需成套回退 `qsuited` 与 `qworker` 镜像至上一健康版本；若仅需临时关闭单机并行折，可在任务配置中显式将 `lgbm.num_threads` 设为物理核数。
- 跨 `qsuited` 重启与瞬态重试的自动分片断点续训见 [sharded-training-checkpoint-resume.md](sharded-training-checkpoint-resume.md)。
