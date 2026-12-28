# LightGBM 因子组合设计

> **部分设计已被替代**。旧本地命令与任务提交方式以[远程 CLI](external-repo-cli.md)、[控制面与恢复](control-plane-and-recovery.md)、[组合使用指南](../guides/factor-combine.md)为准。历史示例仅供追溯。

本文档定义 QSuite 基于 LightGBM C API 的多因子非线性组合模块（`crates/qsuite-lgbm`、`crates/qsuite-combine`）、统一因子表扩展（`factors.kind = 'expr' | 'lgbm'` 与 `factor_lgbm_specs`）、全折模型归档、`qfactor combine` 命令行规范，以及 `qbacktest` 中策略访问因子的统一接口。单因子表达式求值遵循[因子表达与计算设计](factor-compute.md)，样本外评测口径遵循[因子评测设计](factor-eval.md)，因子库与 CLI 基础约定遵循[因子存储与命令行工具 qfactor 设计](factor-store.md)。

## 设计状态与变更约定

本文档记录 LightGBM 因子组合与统一因子抽象的正式工程方案。后续若需扩展其他模型类型（如 `linear`、`mlp`）或调整数据库表结构与策略 SDK 接口，应先更新本文档并与用户确认，再推进代码实现。

## 1. 核心领域抽象与 Workspace 模块划分

从领域模型上看，**公式因子与 LightGBM 组合因子本质上是同一种抽象（`Factor`）**：对外均为“在任意交易区间产出每日截面打分矩阵 `[obs_date × security_id → f64]` 的可复用资产”，共享统一的 ID、名称、状态流转（`draft` / `evaluated` / `accepted` / `rejected`）、演化谱系（`factor_parents` DAG）、评测记录（`factor_evals`）与回测挂载入口；差异仅在于底层实现方式（`kind = 'expr'` 为 DSL 公式求值，`kind = 'lgbm'` 为全折 LightGBM 模型按日推理）。

首期约定：LightGBM 组合因子的输入仅限已注册的**公式因子（`kind = 'expr'`）**，不嵌套组合其他 `lgbm` 因子。

| Crate 路径 | 类型 | `unsafe_code` 策略 | 职责说明 |
| --- | --- | --- | --- |
| `crates/qsuite-factor-types` | Library | `forbid` | 承载 `CombineConfig`、`TrainParams`、`FeatureImportanceRow`（含 `active_folds` / `total_folds`）、`FoldSummary`、`CombineReport` 等纯数据契约，供存储层与计算层共享。 |
| `crates/qsuite-lgbm` | Library | `allow`（唯一豁免） | 通过 `libloading` 运行期动态加载 `lib_lightgbm`，提供零泄漏 RAII Safe API（`Dataset`、`Booster`、早停、批量预测、特征重要性及模型文本序列化/重载）。 |
| `crates/qsuite-combine` | Library | `forbid` | 按线程波次多核并行计算输入公式因子矩阵与每日独立截面预处理（与单线程逐位一致）、构建无未来函数远期收益/排名标签、调度 Walk-Forward 滚动训练（含阶段与逐折进度回调及协作式取消）并导出每折模型文本；同时提供回测/实盘共用的组合选折推理（`predict_combo_signals`）与单因子求值（`compute_factor_signals`）。 |
| `crates/qsuite-eval` | Library | `forbid` | 在 `EvalContext` 上新增 `evaluate_signal_matrix` 入口，将组合推理产出的 `[obs_days × securities]` 矩阵送入标准六步模拟与指标统计链路，确保与公式因子评测 100% 同口径。 |
| `crates/qsuite-factor-store` | Library | `forbid` | 纯 SQLite 持久化层：在统一 `factors` 表维护 `kind` 列（`expr` \| `lgbm`）、1:1 扩展表 `factor_lgbm_specs`（含 `base_factor_id` 与结构化 `CombineDiff`）及后台合成任务表 `study_combine_runs`（Migration `v12`），零重计算引擎依赖。 |
| `crates/qsuite-worker-proto` / `crates/qsuite-research` / `crates/qsuite-jobs` | Library | `forbid` | `qsuite-worker-proto` 提供无状态 `RunCombine` / `EvalLgbm` 计算原语与 `WorkerToMaster::Progress` 实时进度帧；`qsuite-research` 通过 `KernelBackend` 编排模型归档与写库；`qsuite-jobs` 经 `WorkerCluster` 将重计算 100% 派发至 `qworker` 按 FIFO 串行执行，并联动 `CloudAutoscaler` 按需拉起弹性算力机。 |
| `bins/qfactor` | Binary | `forbid` | 新增 `qfactor combine` 命令训练并注册 `kind = 'lgbm'` 因子；`qfactor list / show / status / eval` 统一支持 `expr` 与 `lgbm` 两类因子。 |
| `crates/qsuite-strategy-sdk` / `qsuite-plugin-loader` / `qsuite-backtest` / `bins/qbacktest` | Library + Binary | 保持现有隔离 | SDK 升级至 ABI v2，提供零拷贝、按阶段防未来函数的 `ctx.factors(name)` / `ctx.factor(name, symbol)`；`qbacktest run` 通过 `--factor <id_or_name>` 挂载任意因子（按 `kind` 自动分派公式求值或 LightGBM 选折推理）。 |

**浮点隔离边界**：特征矩阵、标签与 LightGBM 训练/推理天然使用 IEEE-754 浮点数（`f32` / `f64`）。`qsuite-lgbm` 与 `qsuite-combine` 仅在数值/模型子模块局部声明 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]`，不触碰行情存储或回测资金记账路径。

## 2. `crates/qsuite-lgbm`：LightGBM C API 运行期动态加载封装

### 2.1 运行库准入

`qsuite-lgbm` 在 Linux x86_64 GNU 上按需动态加载经过验证的 CPU 构建。进程只接受一对库文件。校验依赖可读的 `/proc/self/fd` 和 `/proc/self/maps`。其他平台、未验证的二进制、缺少符号或符号提供者不符时，节点记录原因并关闭 LightGBM 能力。其他计算及远程 CLI 的使用不需要这些库。

|文件|适用环境|SHA-256|
|---|---|---|
|官方 `lib_lightgbm.so` v4.6.0|发行、CI 与开发| `237f15e1362a5abab4be0fae14aebba7bb278763f3412a82c50ab9d1fc0dc8bd` |
|Debian amd64 `libgomp1` 12.2.0-14+deb12u1 的 `libgomp.so.1`|发行、CI 与开发| `f9a9ad78a8dc39c0e90a265ffa551fae6c92a40f360889b44a7e141f9a2adfb1` |
|Debian amd64 `libgomp1` 14.2.0-19 的 `libgomp.so.1`|开发| `6456b504ac347bd50c419667440b691f6966ad8aff5309d2f06c977fe2f9debe` |

1. `[lightgbm].library_path` 可指向文件或目录。指定后只尝试该位置。省略时按顺序查找 `/usr/local/lib/qsuite-lightgbm`、`/usr/local/lib`、`/usr/lib/x86_64-linux-gnu`、`/usr/lib64`、`/usr/lib` 下的第一个 `lib_lightgbm.so`。优先使用同目录的 `libgomp.so.1`，缺少时使用 `/usr/lib/x86_64-linux-gnu/libgomp.so.1`。同目录的库无效时直接报错。
2. 两份文件均通过 SHA-256 校验后，从同一对打开的文件描述符加载。核对内部函数、全局量和 OpenMP 入口实际映射的设备号与 inode，拒绝全局符号覆盖。再次请求时复核身份、长度和变更时间。运行时禁止原地覆盖库或绕开封装修改共享状态。
3. `qworker check-lightgbm [--library-path 文件或目录]` 不读节点配置、不连接服务。它实际建集、训练、验证、保存、异宽重载，逐位核对 64 个预测值，成功时输出构建标识和两份文件的原始摘要。开发者可用 `scripts/fetch-ci-lightgbm.sh "$dir"` 将 CI 配对下载到独立目录再传入探针。库路径和摘要不进入业务定义、模型或协议。
4. 内部 ABI 依赖 v4.6.0 的 `OMP_SET_NUM_THREADS(0)` 恢复自动选择及 `OMP_NUM_THREADS()` 回退到调用线程的 OpenMP 设置。升级须复核共享变量、符号提供者、原生读写入口和真实团队大小，复跑[并发与逐位回归](combine-parallel-and-sharded-training.md#数值等价性与安全边界)，同时更新构建、加载器和[发布校验](release-model.md#52-scriptsdeploy-prodsh-升级后的执行流程)。

### 2.2 最小化 C API 绑定清单

除上述线程选择接口和 OpenMP 入口外，业务操作使用 `LightGBM/c_api.h` 的 C API。

- `LGBM_GetLastError`
- `LGBM_DatasetCreateFromMat`（`C_API_DTYPE_FLOAT32 = 0`，`is_row_major = 1`）
- `LGBM_DatasetSetField`（设置 `"label"`）
- `LGBM_DatasetGetNumData`、`LGBM_DatasetGetNumFeature`、`LGBM_DatasetFree`
- `LGBM_BoosterCreate`、`LGBM_BoosterAddValidData`、`LGBM_BoosterUpdateOneIter`
- `LGBM_BoosterGetEvalCounts`、`LGBM_BoosterGetEval`
- `LGBM_BoosterPredictForMat`（`C_API_PREDICT_NORMAL = 0`）
- `LGBM_BoosterFeatureImportance`（`C_API_FEATURE_IMPORTANCE_SPLIT = 0`，`C_API_FEATURE_IMPORTANCE_GAIN = 1`）
- `LGBM_BoosterSaveModelToString`、`LGBM_BoosterLoadModelFromString`
- `LGBM_BoosterGetNumFeature`、`LGBM_BoosterFree`

### 2.3 Safe API 与资源管理

- `RawApi` 持有 `libloading::Library` 与全部函数指针，通过 `Arc<RawApi>` 由 `Dataset` 与 `Booster` 共享，确保任意句柄存活期间动态库不会被卸载；
- `Dataset` 与 `Booster` 均在 `Drop` 中释放底层句柄；所有 C API 调用统一检查返回码 `!= 0`，失败时通过 `LGBM_GetLastError()` 转为结构化 `LgbmError::Native(String)`；
- 早停（Early Stopping）在 Rust 侧显式循环 `update_one_iter()` 实现：当提供验证集且 `early_stopping_rounds > 0` 时，每轮读取验证集第一项 metric，记录最小误差与 `best_iteration`（1-based）；连续 `early_stopping_rounds` 轮无严格改善则提前停止，推理与模型导出均显式使用 `best_iteration`。

## 3. `crates/qsuite-combine`：Walk-Forward 训练与推理引擎

### 3.1 时间轴与严格防未来函数（No Look-Ahead Bias）

设用户指定的样本外评测区间为 `[eval_start, eval_end]`，开市交易日共 $M$ 天（$M \ge 2$）。遵循 `qsuite-eval` 的 `Delay = 1` 规则，持仓交易日 $t \in [0, M-2]$ 对应的信号观察日为 $t - 1$（当 `decay > 1` 时，`EvalContext` 向前额外取 `decay - 1` 个观察日作为衰减预热，均纳入样本外预测区间 `oos_obs_dates`）。

对于任意历史观察日 $d$：

1. **特征对齐**：所有输入公式因子在同一 `MarketPanel` 与 `UniverseMask` 上按日期顺序分块求值，在观察日 $d$ 收盘得到特征向量 $x_{d, i} \in \mathbb{R}^F$。
2. **标签对齐（远期收益）**：复用 `qsuite-eval` 一致的执行价口径（`open` 或 `vwap`）与停牌/退市回退规则，观察日 $d$ 的信号在 $d + 1$ 建仓、持有 $H = \text{label\_horizon} \ge 1$ 个交易日至 $d + 1 + H$ 结算：
   $$r^{(H)}_{d, i} = \frac{P_{\text{exec}}(d + 1 + H,\ i)}{P_{\text{exec}}(d + 1,\ i)} - 1.0$$
3. **标签变换（`LabelMode`）**：
   - `cs_rank`（默认）：将当日有效样本的 $r^{(H)}_{d, i}$ 映射为截面百分位排名并居中至 $[-0.5, 0.5]$（样本数 $< 2$ 时跳过当日），天然免疫 A 股极端涨跌停并直接对齐选股排序目标；
   - `excess_return`：在观察日 $d$ 的有效样本集合内减去当日截面等权均值 $\bar{r}^{(H)}_d$（适合配合 `--objective huber` 保留收益幅度信息）。
4. **强制双侧隔离期（Embargo / Purge Gap）**：
   - 观察日 $d$ 的标签在交易日 $d + 1 + H$ 才完全揭晓。设当前滚动折的预测起始观察日为 $d_{\text{pred\_start}}$，强制要求隔离期：
     $$E = \text{embargo\_days} \ge H + 1 \quad (\text{默认取 } H + 1)$$
   - 若 `valid_window` $= V > 0$：
     - 验证集观察日：$[d_{\text{pred\_start}} - E - V + 1,\ d_{\text{pred\_start}} - E]$；
     - 训练集观察日截止于 $d_{\text{train\_end}} = d_{\text{val\_start}} - E$；
   - 若 `valid_window == 0`：
     - 训练集观察日截止于 $d_{\text{train\_end}} = d_{\text{pred\_start}} - E$；
   - 窗口类型（`WindowMode`）：
     - `rolling`（默认）：训练集取 $[d_{\text{train\_end}} - W + 1,\ d_{\text{train\_end}}]$，共 $W = \text{train\_window}$ 个交易日；
     - `expanding`：训练集从面板最早可用观察日起至 $d_{\text{train\_end}}$（至少包含 $W$ 个交易日）；
   - 预测窗口：每折模型预测 $[d_{\text{pred\_start}},\ \min(d_{\text{pred\_start}} + R - 1,\ d_{\text{oos\_end}})]$（步长 $R = \text{retrain\_every}$），并按 `best_iteration` 导出模型文本归档。

### 3.2 特征预处理与缺失值约定

特征预处理（`FeaturePreprocess`）严格在**单个观察日截面内**独立计算，绝不跨时间泄漏：

- `none`：直接使用原始因子值；
- `cs_zscore`（默认）：在当日可投资股票池截面内执行 $3\times 1.4826 \times \text{MAD}$ 缩尾后做截面 Z-Score 标准化（标准差 $\le 10^{-12}$ 时置 `0.0`）；
- `cs_rank`：在当日可投资股票池截面内计算百分位排名并映射至 $[-0.5, 0.5]$。

非有限值（`NaN` / `Inf`）统一转为 `f32::NAN` 交由 LightGBM 原生缺失值分支处理；训练/验证样本仅纳入当日在 `UniverseMask` 内、`risk_status == Normal` 且标签有限的证券。

#### 按折推进特征窗口

样本索引与标签按交易日、证券顺序生成。特征预处理使用当日全部可投资样本，之后才按标签是否有限筛选训练和验证行。训练缓存按行保存，容量取各折从训练起点到预测起点之间所需的最大有效样本数。滚动模式覆盖已过期的行，扩展模式保留后续训练仍要使用的历史。缓存超过 512 MiB 时使用单个匿名临时文件循环读写。预测区间分块计算，重叠的历史行跨折复用。

公式按时间顺序追加输出。有限窗口算子保留原始交易日历上的计算边界，递推算子跨块续用状态，缺失日不重置。训练和归档推理的预热起点不同，只有输出依赖 `ts_sma(x, n, m)` 且 `m < n` 的公式需要独立的预测状态。预测前保留后续训练需要的原始列，再按原列号替换当前块中受影响的列。预测结束即释放该块，归档回放使用同一分块求值路径。

### 3.3 LightGBM 默认超参

首期支持回归目标（`objective`：`regression` / `huber`，默认 `regression`），默认保守防过拟合超参均可由 CLI 覆盖：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `objective` | `regression` | 损失函数：`regression`（L2）或 `huber` |
| `num_boost_round` | `100` | 最大迭代树数（偏保守上限，防低信噪比过拟合） |
| `early_stopping_rounds` | `30` | 验证集早停耐心轮数（`valid_window == 0` 时不启用） |
| `learning_rate` | `0.05` | 学习率 |
| `num_leaves` | `15` | 单棵树最大叶子数 |
| `max_depth` | `5` | 最大树深（`-1` 表示不限） |
| `min_data_in_leaf` | `50` | 叶节点最小样本数 |
| `feature_fraction` | `0.8` | 列采样比例 |
| `bagging_fraction` | `0.8` | 行采样比例 |
| `bagging_freq` | `1` | 行采样频率 |
| `lambda_l1` | `0.0` | L1 正则化系数 |
| `lambda_l2` | `1.0` | L2 正则化系数 |
| `seed` | `42` | 随机种子（配合 `deterministic=true` 保证完全可复现） |
| `num_threads` | `0` | LightGBM 线程数（`0` 自动选择） |

### 3.4 全折模型归档与按日选折推理

为实现**研究、回测与未来实盘共用同一套模型资产与推理路径**（不生成仅用于回测的中间打分 Parquet）：

1. **统一 CAS 归档位置**：`StorageLayout::blobs_dir()` 指向 `<home_dir>/blobs/`。组合因子的全折模型快照（`Vec<FoldModelSnapshot>`）序列化后经 `zstd` 压缩打包为单个不可变内容寻址对象，通过 `qsuite_storage::blobs::put_blob` 原子写入 `<home_dir>/blobs/<sha256[..2]>/<sha256>`，并在 `factor_lgbm_specs.model_blob_sha256` 中仅记录该 64 位小写 SHA-256 指纹（零磁盘路径存储，与未来 GRU 等神经网络权重共用同一套 CAS 增量热备与引用计数 GC 底座）。
2. **按观察日选折规则**（`select_fold_index`）：在任意区间 `[start, end]`（实际加载观察日 `[prev_trade_date(start) ..= end]`）推理时，对每个观察日 `obs_date`：
   - 若 `obs_date < first_fold.pred_start`（更久远的历史）：使用**最旧一折（fold 0）**；
   - 若 `obs_date > last_fold.pred_end`（更新的行情 / 未来实盘）：使用**最新一折（last fold）**；
   - 否则选择满足 `pred_start <= obs_date <= pred_end` 的折（若两折间存在间隔则回退取最近的前一折）。
3. **推理校验**：加载归档模型文件前强制校验 SHA-256，防止磁盘文件损坏或篡改；加载后按折缓存 `Booster` 实例，对当日可投资证券批量预测。

## 4. 数据库存储扩展（SQLite Schema v5）

在 `crates/qsuite-factor-store` 中通过迁移 `version = 5`（`schema_v5.sql`）将 LightGBM 组合因子纳入**统一因子主表体系**，复用 `factors`、`factor_parents` 与 `factor_evals`：

1. **扩展 `factors` 表**：
   - 新增 `kind TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm'))`；
   - 存量公式因子自动保持 `kind = 'expr'`，`expr_toml` 存放 DSL 公式，`expr_hash` 存放规范化公式哈希；
   - `kind = 'lgbm'` 因子：`expr_toml` 为空字符串 `""`，`expr_hash` 存放组合定义指纹 `combo_hash`（由有序输入因子哈希、Walk-Forward 与 LightGBM 配置及训练股票池口径计算的 SHA-256），确保全表唯一约束继续有效。
2. **复用 `factor_parents` 与 `factor_evals`**：
   - `qfactor combine` 注册 `kind = 'lgbm'` 因子时，自动将所有输入公式因子的 `id` 写入 `factor_parents`（作为该组合因子的父节点）；
   - 训练完的样本外评测报告直接通过 `factor_evals` 持久化，状态自动置为 `evaluated`；后续对该组合因子执行 `qfactor eval` 换区间或换评测口径时，新评测记录同样写入 `factor_evals`。
3. **新增 1:1 实现扩展表 `factor_lgbm_specs`**（经 Migration `v14: lgbm_model_blobs` 将原多文件 `model_artifacts_json` 升级为单列 CAS 指纹 `model_blob_sha256`）：
   ```sql
   CREATE TABLE factor_lgbm_specs (
       factor_id               INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
       base_factor_id          INTEGER REFERENCES factors(id), -- 派生来源组合模型 ID（Migration v12 新增）
       factor_set_id           INTEGER,                        -- 输入因子集 ID（Migration v13 新增）
       train_universe          TEXT NOT NULL,
       train_benchmark         TEXT NOT NULL,
       train_min_list_days     INTEGER NOT NULL,
       train_start_date        TEXT NOT NULL,
       train_end_date          TEXT NOT NULL,
       combine_config_json     TEXT NOT NULL,
       input_factors_json      TEXT NOT NULL, -- 输入因子元数据与完整 expr_toml 快照
       model_blob_sha256       TEXT NOT NULL, -- 全折 zstd 压缩模型包在 blobs/ CAS 中的 64 位 SHA-256（Migration v14）
       folds_json              TEXT NOT NULL, -- 每折训练/验证/预测样本数与早停 loss 摘要
       feature_importance_json TEXT NOT NULL, -- 跨折平均 gain / split / active_folds 重要性排名
       oos_predicted_cells     INTEGER NOT NULL
   );
   ```
4. **课题级因子集表 `study_factor_sets` / `study_factor_set_items`（Migration `v13`）、正交建集任务扩展表 `study_factor_set_tasks` 与后台合成任务表 `study_combine_runs`（Migration `v12`）**：
   - **`study_factor_sets` 与「控制面标量预览 / 算力面正交建集」分流设计依据（Design Rationale）**：
     - 一维标量指标过滤（`IR`、`Fitness`、`|RankIC|`、换手、自相关、正收益年份占比及集合并/交/差）复杂度为 $O(N)$ 纯标量 SQL 扫描，在控制面 `qsuited` 同步执行（`< 20 ms`，零大对象读取）即可实时反馈指标达标漏斗；
     - 截面秩相关正交去重（`max_abs_rank_corr`）复杂度为 $O(N \cdot K \cdot T \cdot M)$ 的二维横截面矩阵运算。若塞入控制面同步 HTTP 预览，会导致控制面承受数万个 CAS 指纹解压与高维内积峰值压力并被迫设置人工数量上限。因此，凡未设置 `max_abs_rank_corr` 的因子集在单事务内同步即刻落库就绪；凡设置 `max_abs_rank_corr` 的因子集自动生成 `TaskKind::FactorSet` 任务（写入共享主键扩展表 `study_factor_set_tasks(task_id PK/FK, study_id, set_id, segment_seq)`，运行状态与进度完全由 `tasks` 主表投影），交由 `qworker` 集群自动补齐缺漏采样指纹并以「分布式多核采样筛选 + 临界窄带全样本日截面精确秩相关（`ExactDedup`）」无上限完成构建，就绪前自动拦截下游合成与子集派生引用；
     - 课题原料池同时执行源头净水：除显式 `accepted` 因子外，`evaluated` 因子严格要求满足 `factor_curations` 代表存活条件（排除 `dup_*` 克隆与病态/死水废片）。
   - **`study_combine_runs`**：承载 Web 控制台提交的异步单模型训练任务（`1 个合成任务 = 训练 1 个组合模型`），记录 `study_id`、`segment_seq`、`status`（`queued` / `running` / `completed` / `cancelled` / `failed`）、输入因子集 `factor_set_id`、目标模型 `name` / `description`、派生来源 `base_factor_id`、输入因子 ID 快照 `input_factor_ids_json`、`combine_config_json`、折训练进度（`done_folds` / `total_folds`）、训练日志 `log_text`、产出组合模型 `result_factor_id` 及错误信息（`factor_lgbm_specs` 同步持久化 `factor_set_id`）；
   - `qsuited` 按 FIFO 单并发经 `WorkerCluster` 下发无状态 `RunCombine` 请求至 `qworker`，并将需求计入 `demand_cores`。节点按折推进特征窗口，建完 LightGBM `Dataset` 后释放对应的训练或验证缓冲。节点流式回传阶段与折进度，最终将各折模型文本压缩回传 `qsuited` 统一落盘归档。

## 5. `qfactor` 命令行接口规范

### 5.1 训练并注册组合因子：`qfactor combine`

```bash
qfactor combine [TARGETS...] [OPTIONS]
```

- **输入因子池**（仅限 `kind = 'expr'` 的公式因子；若显式传入 `lgbm` 因子直接报错，按 `--status` 或 `--all` 批量选取时自动仅筛选 `expr` 因子；至少需要 2 个因子）：
  - 位置参数 `TARGETS...`：按因子 ID 或名称指定；
  - `--status <draft|evaluated|accepted|rejected>`：按状态批量选取公式因子；
  - `--all`：选取库中全部公式因子。
- **元数据与保存**：`--name <NAME>`、`--desc <DESC>`、`--no-save`（试跑不入库也不写模型文件）。
- **评测窗口与口径**（与 `qfactor eval` 对齐）：`--start`（必填）、`--end`、`--universe`（默认 `000300.SH`）、`--benchmark`、`--min-list-days`、`--neutralize`、`--exec-price`、`--truncation`、`--decay`、`--booksize`、`--ic-horizon`、`--no-quantiles`。
- **Walk-Forward 与标签参数**：`--window-mode`、`--train-window`、`--valid-window`、`--retrain-every`、`--embargo-days`、`--label-horizon`、`--label-mode`、`--preprocess`。
- **LightGBM 超参**：`--objective`、`--num-boost-round`、`--early-stopping-rounds`、`--learning-rate`、`--num-leaves`、`--max-depth`、`--min-data-in-leaf`、`--feature-fraction`、`--bagging-fraction`、`--bagging-freq`、`--lambda-l1`、`--lambda-l2`、`--seed`、`--num-threads`。
- **报告导出**：`--json <PATH>`、`--daily-csv <PATH>`、`--ic-csv <PATH>`。

### 5.2 统一管理命令（无需独立的 `combine list / show`）

- **`qfactor list [--kind <expr|lgbm>] ...`**：在同一排行榜中展示公式因子与 LightGBM 组合因子（新增 `Kind` 列），支持按 `ir` / `fitness` / `rank_ic_ir` 同台排序。
- **`qfactor show <id_or_name> [--json]`**：统一展示因子元数据、父子谱系与历次 `factor_evals`；若为 `lgbm` 因子，额外展示训练配置、归档折模型数、分折摘要与特征重要性排名。
- **`qfactor status <id_or_name> <status>`**：与公式因子完全一致的生命周期管理。
- **`qfactor eval <id_or_name> ...`**：支持对已注册的 `lgbm` 因子直接发起评测（按归档全折模型在目标区间选折推理，再送入 `EvalContext::evaluate_signal_matrix` 并写入 `factor_evals`）。

## 6. `qbacktest` 与策略 SDK（ABI v2）因子访问集成

### 6.1 策略 SDK 接口（`qsuite-strategy-sdk`）

- `ABI_VERSION` 升级至 `2`（`LAYOUT_HASH` 纳入 `FactorView` 与新增 vtable 条目）。
- 新增零拷贝 `#[repr(C)]` 视图类型：
  ```rust
  #[repr(C)]
  #[derive(Debug, Clone, Copy, PartialEq)]
  pub struct FactorView {
      pub symbol: Symbol,
      pub value: f64,
  }
  ```
  `value` 仅用于策略排序、筛选与权重构造，下单价格与账户账本仍 100% 维持定点零浮点。
- `StrategyContext` 新增两个零拷贝查询方法：
  - `factor(&self, name: &str, symbol: Symbol) -> Option<f64>`：按因子名称（或挂载时传入的 ID 字符串）与证券代码查询当日可见因子值；
  - `factors(&self, name: &str) -> &[FactorView]`：按因子名称（或挂载时传入的 ID 字符串）查询当日可见的全截面因子值只读切片（按 `symbol` 升序排列）。
- **严格防未来函数阶段可见性**：
  - `BeforeTrading` / `OnBarOpen`：返回 `obs_date = prev_trade_date`（$T - 1$ 收盘）的因子值（与 `Delay = 1` 严格一致）；
  - `OnBarClose` / `AfterTrading`：返回 `obs_date = current_date`（$T$ 收盘）的因子值（此时下单由撮合引擎排队至 $T + 1$ 撮合）；
  - `Init` / `Finish`：返回 `None` / `&[]`。

### 6.2 `qbacktest` 命令行挂载

`qbacktest run` 新增可重复选项 `--factor <FACTOR_ID_OR_NAME>`（无需前缀与别名映射）：

```bash
qbacktest run ./libtopn.dylib \
  --start 2023-01-03 --end 2024-12-31 \
  --factor lgbm_hs300_v1 \
  --factor vol_20d
```

引擎在回测启动前从 `qsuite.db` 解析对应因子：
- 若 `factor.kind == 'expr'`：使用 `qsuite-combine::compute_factor_signals` 在回测区间内实时求值；
- 若 `factor.kind == 'lgbm'`：读取 `factor_lgbm_specs` 中的输入因子快照与全折模型文件（校验 SHA-256），按 3.4 节选折规则调用 `predict_combo_signals` 实时推理；
- 将产出的按日因子切片注入 `BacktestConfig.factors`，策略代码通过 `ctx.factors("<id_or_name>")` / `ctx.factor("<id_or_name>", symbol)` 零拷贝访问（若策略需动态切换因子，通过策略自身的 `--param` / `--params-file` 传入因子名即可）。
