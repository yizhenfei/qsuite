# GRU 时序神经网络因子挖掘全栈设计（v2 · 对齐最新 `main` 架构）

> **部分设计已被替代**。旧训练命令与资源调度约定以[GRU 使用指南](../guides/gru-mining.md)、[计量与调度](compute-accounting-and-scheduler.md)、[快照与缓存隔离](snapshot-isolation-and-equivalence.md)为准。历史示例仅供追溯。

本文档定义 QSuite 基于纯 Rust `candle` 的 GRU 时序神经网络因子训练、批量挖掘、分布式算力调度与 Web 控制台全栈接入方案，涵盖：

1. **纯数据契约层（`qsuite-factor-types::gru`）**与核心训练/推理引擎（`qsuite-gru`）；
2. **CAS Blobs 模型归档**（`model_blob_sha256`）与 **`qsuite-data-engine` 按需取数**；
3. **统一因子库 Schema v17**（`SqlitePool` 单池与 `*_in(tx, ...)` 跨表原子事务、Study 课题集成）；
4. **控制面（`qsuited`）与纯无状态算力面（`qworker`）分工**（`qsuite-worker-proto` 扩展与 GPU/CPU 算力路由）；
5. **CLI（`qfactor` / `qbacktest`）与 Web 控制台交互规范**。

单因子表达式求值遵循[因子表达与计算设计](factor-compute.md)，评测与相关性去重遵循[因子评测设计](factor-eval.md)，LightGBM 统一因子抽象与策略 SDK ABI v2 遵循[LightGBM 因子组合设计](factor-combine.md)。

---

## 1. 核心架构原则与 Workspace 分层

严格遵循 QSuite 最新架构治理红线：

- **数据契约与计算解耦**：所有跨存储层、控制面、算力协议与计算引擎共享的配置、折叠摘要、模型包清单与挖掘候选结构体统一置于纯数据契约层 `crates/qsuite-factor-types/src/gru.rs`；`qsuite-factor-store` 仅依赖 `qsuite-factor-types`，严禁反向依赖 `qsuite-gru` 或行情面板。
- **控制面与算力面严格分工**：
  - 所有 GRU 训练、批量挖掘中的 Walk-Forward 滚动训练与 OOS 推理、以及重评/回测推理均由 **`qworker` 算力节点**执行，禁止留在 `qsuited` 控制面硬算；
  - `qworker` 保持纯无状态算力节点定位（不链接 SQLite，不持有出网凭证），仅通过 CAS Blob 协议拉取/上传模型包（`.safetensors` 归档 blob）；
  - 控制面（`qsuited`）负责 Study 阶段权限校验、候选展开与去重调度、数据库单池原子提交（`SqlitePool::write_tx` + `*_in(tx, ...)`）及前端任务/日志聚合。
- **CAS Blobs 统一归档**：废弃历史散文件目录，全折多种子 `.safetensors` 打包为单个归档 blob（`encode_gru_models_blob` / `decode_gru_models_blob`）存入 `<home_dir>/blobs/`，数据库仅存 `model_blob_sha256` 并接入 `active_model_blob_hashes_in`（自动受 Blob GC 保护与增量备份覆盖）。
- **安全与浮点边界**：`crates/qsuite-gru` 保持全 workspace 统一的 `unsafe_code = "forbid"`；浮点运算仅在特征构造、损失函数与张量训练/推理子模块局部 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]`。

### Workspace 模块职责一览

| Crate / 路径 | 职责与改动说明 |
| --- | --- |
| `crates/qsuite-factor-types` | 新增 `gru.rs`：纯数据契约（`BuiltinFeatureSet`、`GruLoss`、`DevicePreference`、`GruHyperParams`、`GruTrainConfig`、`GruFoldSummary`、`GruModelEntry`、`GruModelBlob`、`GruMineConfig`、`GruMineCandidate` 及 `encode_gru_models_blob` / `decode_gru_models_blob`）。 |
| `crates/qsuite-gru` | 纯 Rust `candle-core` + `candle-nn` 引擎（features：`metal` / `cuda`，默认纯 CPU）。通过 `qsuite-data-engine::DataEngine` 按需构造 `FieldSet` 加载行情与可选 `expr` 因子，执行 3D 滑窗 `[N, T, F]` 构建、Walk-Forward 滚动训练、同折多种子集成与按日选折推理。 |
| `crates/qsuite-eval` | 在 `EvalContext` 上提供 `extract_neutralized_panel_from_signals` 与 `extract_fingerprint_from_signals`，与 `expr` / `lgbm` 100% 同口径参与全库两阶段相关性去重。 |
| `crates/qsuite-storage` | `sqlite::Migration` 支持 `disable_foreign_keys` 安全表重建（事务外关闭外键、事务内重建并 `PRAGMA foreign_key_check`、事务外恢复外键）。 |
| `crates/qsuite-factor-store` | 推进 Schema 至 **v17**：放宽 `factors.kind`（`'expr' \| 'lgbm' \| 'gru'`）与 `factors.source`（`'manual' \| 'llm' \| 'gru'`）；新增 1:1 扩展表 `factor_gru_specs`（`PK = FK`，存 `model_blob_sha256` 与可选 `factor_set_id`）及任务审计表 `gru_mining_runs` / `gru_mining_attempts`；所有写操作暴露 `*_in(tx, ...)` 原子原语，并将 `factor_gru_specs.model_blob_sha256` 纳入 CAS Blob GC 与增量备份保护。 |
| `crates/qsuite-worker-proto` | `WorkerCapabilities` 新增 `gru_backend: GruBackendCapability`（`Cpu` / `Metal` / `Cuda`）；`ComputeKind` 新增 `RunGruTrain`、`EvalGru`；`WireBacktestFactorSource` 新增 `Gru { .. }` 变体；`ComputeRequest` 补充对应请求/响应帧。 |
| `bins/qworker` | 透传 `metal` / `cuda` features，启动时自动探测本机 GRU 后端能力并随 `WorkerHello` 上报；执行 `RunGruTrain`、`EvalGru` 及挂载 GRU 因子的 `RunBacktest`，模型 blob 经现有 CAS 通道传输。 |
| `crates/qsuite-research` / `bins/qsuited` | 接入 GRU 训练与批量挖掘调度编排（复用 `ComputeScheduler` 派发至支持对应算力的 `qworker`），提供 Study 作用域的 REST API（创建/查询/取消 GRU 挖掘与训练任务、查询 Trial 明细与日志、查询 GRU 因子详情）。 |
| `bins/qfactor` / `bins/qbacktest` | 透传 `metal` / `cuda` features；`qfactor gru train / mine` 与统一 `list / show / eval / dedup` 适配最新 `DataEngine`、CAS Blobs 与 `--study`；`qbacktest --factor [slot=]<target>` 支持 `FactorKind::Gru`（含 Study 绑定）。 |
| `web/` | 复用既有深色设计系统与单展开手风琴侧栏：在课题「因子挖掘」阶段接入 GRU 挖掘/训练任务创建与详情追踪、研究因子列表支持 `GRU` 类型筛选、`FactorDrawer` 展示 GRU 规格与分折摘要、`NewBacktestModal` 支持挂载 GRU 因子、`Compute` 节点视图展示 GRU 算力标签。 |

---

## 2. 特征工程、Walk-Forward 与 GRU 训练规范

### 2.1 基于 `DataEngine` 的统一时序特征通道

- **按需 `FieldSet` 构造**：根据所选 `BuiltinFeatureSet`（`ohlcv_basic` 8 维 / `price_volume_std` 16 维默认 / `none` 0 维）与可选 `extra_factors`（已注册 `kind = 'expr'` 公式因子）精确推导所需 `FieldSet`，经 `&mut DataEngine` 加载行情面板，避免全字段冗余 IO。
- **逐日截面预处理与缺失值规则**：复用 `FeaturePreprocess`（`none` / `cs_zscore` 默认 $3\times 1.4826\times\text{MAD}$ 缩尾后标准化 / `cs_rank`）逐日截面独立计算；标准化后非有限值统一置 `0.0`；序列有效步数占比低于 `min_valid_steps_ratio`（默认 `0.5`）或当日不在 `UniverseMask` 内时，不参与训练且推理输出 `NaN`。

### 2.2 Walk-Forward 防未来函数、损失函数与多种子集成

- **严格对齐 `qsuite-combine` 时间轴**：`Delay = 1`、远期收益标签 $r^{(H)}_{d,i} = P_{\text{exec}}(d+1+H, i)/P_{\text{exec}}(d+1, i) - 1$、`LabelMode::CsRank`（默认）/ `ExcessReturn`、强制双侧隔离期 $E \ge H + 1$、`rolling`（默认）/ `expanding`、`valid_window` 早停、`retrain_every` 步长。
- **网络与训练**：多层 GRU（默认 `hidden_size = 32`、`num_layers = 1`、`layer_norm = true`、`dropout = 0.1`）+ `Linear(H -> 1)`；按交易日截面 batch（`days_per_batch = 4`）训练，支持 **`ic_loss`（默认，负截面皮尔逊相关）** / `mse` / `huber`、`AdamW` + 全局梯度裁剪 `grad_clip = 1.0`。
- **同折多种子集成**：支持 `--seeds 42,43,44`，同折内多种子独立早停保存最优权重；推理时对各子模型当日预测先做截面 Z-Score 再等权平均。
- **单 CAS Blob 打包**：全折多种子 `.safetensors` 字节流连同 `(fold_index, seed, pred_start, pred_end, best_epoch)` 元数据通过 `encode_gru_models_blob` 打包压缩为单一不可变字节流写入 `<home_dir>/blobs/<sha[..2]>/<sha>`，推理前经 `read_blob` 自动校验 SHA-256。

---

## 3. 数据库 Schema 演进（v17）与单池原子事务

在 `crates/qsuite-factor-store` 中新增迁移 `version = 17`（`schema_v17.sql`，声明 `disable_foreign_keys: true`）：

1. **无损重建 `factors` 表**：完整保留截至 v14 的全部列（含 `source_model`、`canonical_hash`、`kind`）与 `sqlite_sequence` 计数，放宽：
   - `kind IN ('expr', 'lgbm', 'gru')`
   - `source IN ('manual', 'llm', 'gru')`
   重建 `idx_factors_canonical_hash` 局部索引，并在事务内执行 `PRAGMA foreign_key_check` 校验零外键违例。
2. **新增 1:1 扩展表 `factor_gru_specs`（共享主键 `PK = FK`）**：
   ```sql
   CREATE TABLE factor_gru_specs (
       factor_id            INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
       train_universe       TEXT NOT NULL,
       train_benchmark      TEXT NOT NULL,
       train_min_list_days  INTEGER NOT NULL,
       train_start_date     TEXT NOT NULL,
       train_end_date       TEXT NOT NULL,
       gru_config_json      TEXT NOT NULL,
       extra_factors_json   TEXT NOT NULL,
       model_blob_sha256    TEXT NOT NULL,
       folds_json           TEXT NOT NULL,
       oos_predicted_cells  INTEGER NOT NULL,
       factor_set_id        INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL
   );
   ```
   - **设计依据**：遵循 `AGENTS.md` 的 IS-A 共享主键原则与 `factor_lgbm_specs` 保持对称；直接存单一 `model_blob_sha256` 接入 CAS Blob GC 与增量备份；预留 `factor_set_id` 支持在 Study 中直接选用因子集作为额外输入通道。
3. **新增 GRU 挖掘任务表 `gru_mining_runs` 与 `gru_mining_attempts`**：
   ```sql
   CREATE TABLE gru_mining_runs (
       id                INTEGER PRIMARY KEY AUTOINCREMENT,
       study_id          INTEGER REFERENCES studies(id) ON DELETE CASCADE,
       segment_seq       INTEGER,
       config_hash       TEXT NOT NULL,
       config_toml       TEXT NOT NULL,
       status            TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'stopped', 'cancelled', 'failed')),
       trials_total      INTEGER NOT NULL DEFAULT 0,
       trials_completed  INTEGER NOT NULL DEFAULT 0,
       total_accepted    INTEGER NOT NULL DEFAULT 0,
       error_message     TEXT,
       started_at        TEXT NOT NULL,
       updated_at        TEXT NOT NULL,
       finished_at       TEXT
   );
   CREATE INDEX idx_gru_mining_runs_study ON gru_mining_runs(study_id, id DESC);

   CREATE TABLE gru_mining_attempts (
       id                 INTEGER PRIMARY KEY AUTOINCREMENT,
       run_id             INTEGER NOT NULL REFERENCES gru_mining_runs(id) ON DELETE CASCADE,
       trial_index        INTEGER NOT NULL,
       factor_id          INTEGER REFERENCES factors(id) ON DELETE SET NULL,
       spec_hash          TEXT NOT NULL,
       candidate_json     TEXT NOT NULL,
       outcome            TEXT NOT NULL CHECK (outcome IN ('hash_dup', 'train_failed', 'gate1_failed', 'gate2_dup', 'accepted')),
       diagnostic_json    TEXT NOT NULL,
       elapsed_ms         INTEGER NOT NULL DEFAULT 0,
       created_at         TEXT NOT NULL
   );
   CREATE INDEX idx_gru_mining_attempts_run ON gru_mining_attempts(run_id, trial_index);
   ```
   - `study_id` / `segment_seq` 可空：CLI 独立运行 `qfactor gru mine` 时为 `NULL`，在课题工作区发起时绑定对应课题与样本段，实现 CLI 与 Web 控制台统一审计。
4. **单池原子事务**：`store/gru.rs` 所有跨表写入（创建 `gru` 因子 + `factor_gru_specs` + `factor_parents` + `study_factors` + `factor_evals` + `factor_fingerprints` + `gru_mining_attempts`）均暴露 `*_in(tx, ...)` 并在单次 `SqlitePool::write_tx`（`IMMEDIATE`）事务中原子提交。

---

## 4. `qworker` 算力协议与 `qsuited` 调度设计

### 4.1 `qsuite-worker-proto` 扩展

- **`WorkerCapabilities`**：新增 `gru_backend: GruBackendCapability`（`Cpu` / `Metal` / `Cuda`，启动时按编译特性与硬件实际可用性探测；只要编译包含 `qsuite-gru` 即具备 `Cpu` 兜底，启用 `metal` / `cuda` 且检测到 GPU 时上报对应加速后端）。
- **`ComputeKind`**：
  - `RunGruTrain`：接收 `GruTrainRequest`（行情范围、股票池/基准、Walk-Forward 与 GRU 配置、可选 `extra_factors` `expr_toml` 快照、`device_preference`、是否要求返回指纹），在 `qworker` 上执行完整滚动训练与 OOS 评测，返回 `GruTrainResponse`（`FactorEvalReport`、`Vec<GruFoldSummary>`、`model_blob_ref: BlobRef`、`WireFingerprint`、`oos_predicted_cells`）。
  - `EvalGru`：接收 `model_blob_ref`、`GruTrainConfig`、`extra_factors` 与目标评测口径，在 `qworker` 上拉取 CAS blob 并按日选折推理，返回 `FactorEvalReport`。
  - `RunBacktest`：`WireBacktestFactorSource` 新增 `Gru { spec_hash, train_universe, train_benchmark, train_min_list_days, gru_config, extra_factors, model_blob_ref }`，`qworker` 校验拉取 blob 后实时推理注入回测引擎。
- **GPU 优先调度策略**：`ComputeScheduler` 在为 `RunGruTrain` 选择 `qworker` 时：
  - 若请求显式指定 `metal` / `cuda`，仅路由至具备对应 `gru_backend` 的 worker；
  - 若请求为 `auto`，优先路由至具备 `Cuda` / `Metal` 的空闲 worker，无 GPU 节点时自动路由至 CPU worker。

### 4.2 `qsuited` 批量挖掘编排与 REST API

- **控制面编排**：`qsuited` 接收 GRU 挖掘任务后，在本地展开候选清单与 `spec_hash` 查重，将每个待训练候选封装为 `ComputeRequest::RunGruTrain` 提交给 `ComputeScheduler`（多候选可并行派发到集群多个 `qworker`，充分打满多节点/GPU 算力）；收到 `GruTrainResponse` 后，在控制面执行 Gate 1 裁决、向 `qworker` 派发 Gate 2 精确相关性复核（复用 `ExactDedup` 或同口径去重），最终通过单池 `write_tx` 原子入库（未通过 Gate 1/2 的临时 blob 不写入 `factor_gru_specs`，后续由 Blob GC 自动回收）。
- **REST API（均挂在既有鉴权中间件之下）**：
  - `GET /api/studies/:id/gru-runs`：分页/列表查询课题下 GRU 挖掘与训练任务；
  - `POST /api/studies/:id/gru-runs`：在当前活跃 `factor_mining` 阶段发起 GRU 批量挖掘或单次 GRU 训练（严格锁定课题的股票池、基准、中性化、成交价口径与当前样本段起止日期）；
  - `GET /api/studies/:id/gru-runs/:run_id`：查看任务详情、进度与 `gru_mining_attempts` 逐 Trial 明细；
  - `POST /api/studies/:id/gru-runs/:run_id/cancel`：优雅取消排队/运行中的 GRU 任务；
  - `GET /api/factors` / `GET /api/factors/:id`：统一支持 `kind=gru` 筛选与返回 `gru_spec`（特征集、窗口、超参、种子、CAS blob 指纹、分折摘要）。

---

## 5. Web 控制台 UI 与交互设计

严格遵循 QSuite 极简深色控制台规范（复用 `index.css` 设计变量、单展开手风琴侧栏、不造多余顶栏入口、模板/课题契约既定则锁定不可改）：

1. **课题工作区 · 因子挖掘阶段（`factor_mining`）**：
   - **「挖掘任务」视图**：保留现有 LLM 挖掘任务列表，顶部新增轻量类型切换（`全部 / LLM 公式 / GRU 神经`）与「新建 GRU 挖掘」按钮；弹窗顶部以弱化只读信息条锁定展示当前课题的股票池、样本段区间与评测口径（不可修改），表单仅暴露真正需要配置的维度：运行模式（`批量搜索` / `单次训练`）、特征集与可选附加因子集、搜索空间（`seq_len`、`hidden_size`、`num_layers`、`loss`、种子组）、预算（最大尝试数 / 目标入库数）与计算设备偏好（`自动优先 GPU` / `仅 GPU` / `CPU`）。
   - **「研究因子」视图**（原「公式因子」升级）：在现有状态筛选与搜索栏旁增加轻量类型筛选（`全部 / 公式 EXPR / 神经 GRU`），表格统一展示 `EXPR` 与 `GRU` 因子（`GRU` 使用独立青蓝色徽章，来源显示 `GRU 挖掘` 或 `人工`）。
   - **任务详情抽屉 & 因子详情抽屉（`FactorDrawer`）**：
     - GRU 挖掘任务抽屉展示总体进度、四维裁决统计（`已采纳 / Gate 1 未达标 / Gate 2 重复 / 哈希重复`）与逐 Trial 尝试明细表（点击已采纳 Trial 直接打开对应因子详情）；
     - `FactorDrawer` 对 `kind === 'gru'` 展示特征通道、回看窗口、网络结构、损失函数、随机种子、CAS 模型摘要（`sha256` 前 12 位 + 归档折/种子数）及分折早停明细表（与 `LGBM` 详情卡片风格完全一致）。
2. **策略回测与算力集群**：
   - **「策略回测」新建回测弹窗**：因子选择器自动包含课题下已评测/已采纳的 `GRU` 因子，支持与其他 `EXPR` / `LGBM` 因子一起按 `slot=target` 挂载；
   - **「算力集群」Workers 视图**：节点能力列补充 `GRU: CUDA / Metal / CPU` 徽章；`TaskCenter` 统一展示 `GRU 训练` / `GRU 评测` 任务状态与核心秒消耗。

> **交互式界面原型**：详见 [gru-ui-prototype.html](file:///Users/zuoyiwei/.gemini/antigravity/brain/058d7eb2-afd3-476a-93ee-63c2ca397543/gru-ui-prototype.html)，可直接在浏览器中预览并切换 4 个核心视图与弹窗/抽屉交互。

---

## 6. 实施分期规划（待确认后推进）

为保证代码质量与每步可离线回归验证，待设计文档与 UI 原型获确认后，按 3 个原子阶段推进：

1. **Stage 1（底层底座对齐最新 `main`）**：在 `feat/gru-factor-mining` 合并/重放至最新 `main`，落地 `qsuite-factor-types::gru`、CAS Blob 编解码、`qsuite-gru` 适配 `DataEngine`、`qsuite-storage` 外键安全表重建、`qsuite-factor-store` Schema v17（单池 + `*_in(tx, ...)` + CAS Blob GC 保护）。
2. **Stage 2（算力面 + 控制面 + CLI / 回测）**：接入 `qsuite-worker-proto`、`bins/qworker`（含 `metal`/`cuda` 探测与执行器）、`qsuite-research` / `bins/qsuited` 调度与 REST API、以及 `bins/qfactor`（`gru train / mine / list / show / eval / dedup`）与 `bins/qbacktest`（`--factor` + Study 绑定）。
3. **Stage 3（Web 控制台与全量验收）**：按确认后的 UI 原型完成 `web/` 前端组件与 API 对接，同步更新 `docs/guides/gru-mining.md`，运行全量 `cargo fmt`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace` 与 `npm run build` 验收。
