# 分布式分片训练跨重启断点续训设计（GRU + Combine）

## 1. 目标与边界

为所有走三段式跨 Worker 分布式折分片（`Prepare` → `RunShard` → `Finalize`）的长耗时训练任务提供**跨 `qsuited` 重启与瞬态重试的自动断点续训**能力，覆盖：

- **GRU**（`TaskKind::Gru`）：单未完成非重复 CPU trial 且 `shard_ranges.len() > 1` 的 `gru_mining_runs`（多 trial 原本已在 `gru_mining_attempts` 粒度跨重启续训，二者自然衔接）。
- **Combine**（`TaskKind::Combine`）：所有 `shard_ranges.len() > 1` 的 `study_combine_runs`（同时覆盖 **LightGBM** 与 **Linear** 组合模型）。

明确边界：
- **零 SQLite Schema 变更**：复用既有 `task_checkpoints` 表。
- **零 `PROTOCOL_VERSION` 变更**：仅调整控制面调度回调顺序与持久化逻辑，`qworker` 协议与二进制完全不变。
- **保持 `supports_pause: false, supports_resume: false`**：本次不开放任务中心手动暂停/恢复按钮，零前端视图与领域状态枚举改动。
- **小任务不变**：`< 8` 折单 RPC 路径秒级完成，维持原路径不变。

---

## 2. 总体架构与数据流

```text
qworker 完成任意分片 i（deliver_out_of_order = true）
  ──► 控制面校验 model_blob / signal_blob 的 SHA-256
  ──► [事务外] put_blob(blobs_dir, model_bytes) & put_blob(blobs_dir, signal_bytes)
  ──► [短 write_tx, run_epoch 守卫] 更新 task_checkpoints.cursor_json["shard_checkpoint"]
  ──► 全部 M 片齐备
  ──► 按 fold_start 升序从 CAS 读取校验并打包（受 FINALIZE_BLOB_BUDGET 约束）
  ──► 派发 Finalize{Gru,Combine}
  ──► 结果原子落库并移除 cursor_json["shard_checkpoint"]
  ──► 常规 gc_unreferenced_blobs 自动回收不再被引用的中间分片 blob
```

### 2.1 断点结构（`task_checkpoints.cursor_json["shard_checkpoint"]`）

在 `cursor_json` 中保留原有不可变任务输入键（供 `validate_checkpoint` 校验），嵌套 `"shard_checkpoint"` 子对象（延续 `TaskKind::FactorSet` 的 `"orthogonal"` 约定，在 `checkpoint_inputs()` 中剥离后再做输入一致性比对）：

- **`GruShardCheckpoint`**：
  - `version: 1`
  - `trial_index: usize`
  - `spec_hash: String`（锚定训练配置、附加因子、`eval`、`resolved_end`、`data_latest_date` 与 `manifest_id`）
  - `total_folds: usize`、`shard_ranges: Vec<(usize, usize)>`
  - `completed: BTreeMap<usize, SavedGruShard>`（每片仅存折元数据与 `model_sha256` / `signal_sha256`）
- **Combine 训练来源**。`study_combine_runs.training_plan_json` 保存[冻结计划](multifactor-rolling-pipeline.md#linear-与-lightgbm-训练计划)。入队即保存独立来源与配置。首次执行先绑定快照，再按绑定日历确定折。重启沿用已有绑定，验证原列与切片后按分片检查点跳过已完成的折。检查点摘要只能校验已知请求。旧任务若缺少来源，保留已有进度和计量，派发前单独失败。手动重试另建任务，从零开始并独立申请首次绑定。原任务已确定的折须与本次日历一致。
- **`CombineShardCheckpoint`**：
  - `version: 1`
  - `plan_hash: String`（SHA-256 锚定 `segment_start/end`、`eval_template`、`combine_config`、`inputs`、`resolved_start/end`、`total_folds`、`shard_ranges` 与 `snapshot_ref`）
  - `total_folds: usize`、`shard_ranges: Vec<(usize, usize)>`
  - `factors: Option<Vec<CombineFactorMeta>>`（首个完成分片回填）
  - `completed: BTreeMap<usize, SavedCombineShard>`（每片仅存折报告、摘要、特征重要性与 `model_sha256` / `signal_sha256`）

---

## 3. 关键设计取舍（Design Rationale）

1. **乱序即刻落盘（`OrderedRequestSource::deliver_out_of_order`）**：
   - 既有 `execute_ordered_stream` 按 `0, 1, 2...` 严格队头顺序回调。若分片 `2` 已完成而分片 `0` 仍在慢节点上运行，重启会丢失分片 `2`。
   - 新增默认返回 `false` 的 `deliver_out_of_order(&self) -> bool` 钩子（既有调用方行为 100% 不变），仅 `GruShardSource` / `CombineShardSource` 返回 `true`：任一分片完成即弹出回调、释放 `ChunkLease` 内存并立刻落盘 CAS + checkpoint；最终 `Finalize` 统一按分片索引升序打包，结果 **100% 逐位一致**。
2. **复用 `task_checkpoints.snapshot_ref` 锁定跨重启行情快照**：
   - `ClusterComputeBackend::ensure_manifest_pinned` 首次派发时已将 `manifest_id` 写入 `snapshot_ref`，重启后自动重钉同一快照，保证断点前后特征与标签严格一致。
   - `TaskStore::upsert_checkpoint_in` 通过 `COALESCE(task_checkpoints.snapshot_ref, excluded.snapshot_ref)` 保护已锁定快照不被覆盖。
3. **CAS 分离与 GC 闭环**：
   - 遵守「先 `put_blob` 落盘，再短 `write_tx` 写元数据」的事务 I/O 边界，SQLite 仅保存轻量 JSON 与 `sha256`。
   - 在 `qsuite_factor_store::active_blob_hashes_in` 中汇总 `active_shard_checkpoint_blob_hashes_in`（仅扫描 `tasks.kind IN ('gru','combine') AND tasks.status IN ('queued','running','pausing','paused','cancelling')` 的活跃断点），保证常规 GC 与在线热备不会误删活跃断点 blob；任务进入终态或单 trial 完成后立即脱钩，由常规 GC 自动回收。
4. **`run_epoch` 代际防呆**：
   - 所有断点写入均经 `TaskStore::upsert_checkpoint_in(tx, run_epoch, ...)` 校验 `status IN ('running','pausing') AND run_epoch = ?`，杜绝旧 epoch 残留响应污染新一轮执行。
5. **降级自愈而非硬失败**：
   - **计划变更**：`Prepare` 后若 `version`、`spec_hash`/`plan_hash` 或 `shard_ranges` 不一致，清空旧断点从头派发，避免升级分片策略卡死存量任务。
   - **单分片 CAS 损坏/缺失**：恢复时逐片 `read_blob` + `verify_blob_sha256`，仅剔除异常分片重算，其余健康分片继续复用。
   - **仅剩 `Finalize`**：全部 `M/M` 分片均已落盘健康时，跳过分片流直接进入 `Finalize{Gru,Combine}`。
6. **修复两处既有恢复隐患**：
   - 对齐 `GruExecutor::validate_checkpoint` 与 `store/gru.rs` 的 `mining_range_id` 键（同时兼容缺少该键的存量行）。
   - `mark_study_combine_run_running` 在命中已有 `shard_checkpoint` 时不再将 `progress_done` / `progress_total` 强置为 `0`。

---

## 4. 校验矩阵

- **存储与 GC（`qsuite-factor-store`）**：`save_shard_checkpoint` / `load_shard_checkpoint`（`commit_seq` 递增、`snapshot_ref` 保活、旧 `run_epoch` 拦截、清空语义）、`active_blob_hashes_in` 活跃保活与终态回收、`mark_study_combine_run_running` 进度保活与完成清理。
- **调度层（`qsuite-jobs`）**：`deliver_out_of_order` 乱序先达先回调；`GruExecutor` / `CombineExecutor::validate_checkpoint` 剥离 `shard_checkpoint` 与 `mining_range_id` 兼容性。
- **端到端中断续训（真实 `qworker` 进程）**：
  - GRU 中途打断重启仅跑剩余分片、结果逐位一致；全片齐备直达 `FinalizeGru`；单分片 CAS 损坏局部自愈重算。
  - Combine（LightGBM & Linear）中途打断重启仅跑剩余分片、进度不归零、`combo_hash` / `model_blob_sha256` / 评测指标逐位一致，完成后中间分片 blob 自动脱离 GC 活集合。
