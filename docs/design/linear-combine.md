# 正则化线性因子组合设计（Ridge / ElasticNet / Huber Linear）

> 本文档定义 QSuite 在既有 Walk-Forward 组合框架（[LightGBM 因子组合设计](factor-combine.md)、[多头排序与多种子集成](combine-ranking-ensemble.md)、[并行折训练与跨机折分片](combine-parallel-and-sharded-training.md)）上新增纯 Rust 正则化线性组合模型（`kind = 'linear'`）的正式架构设计、数据契约、数据库演进、协议收口、使用手册草案与验收回退方案。

## 设计状态与变更约定

- **状态**：正式设计稿（待用户审阅确认后在独立特性分支 / `git worktree` 中实施编码）。
- **已确认的三项决策**：
  1. **折内验证集自适应正则选参（`alpha_grid`）首期内置**：支持固定单 `alpha`，也支持在 `valid_window > 0` 时传入 `alpha_grid`（降序 Warm Start 复用 Gram 矩阵），默认按验证集日均截面 **Spearman RankIC**（可切加权损失 `loss`）逐折择优。
  2. **首期一并纳入三项低成本增强**：`non_negative`（非负权重投影）、`time_decay_halflife`（训练窗交易日指数时间衰减）与 **Crypto 时序组合**（`run_time_series_combine`）。
  3. **Schema 与协议就地泛化收口**：将 `factor_lgbm_specs` 无损重命名为 `factor_combine_specs`，并将 Worker 协议中 `EvalLgbm` / `WireBacktestFactorSource::Lgbm` 同步泛化为通用 `Combine` 原语，保持极简 Schema 与全链路一致性。
- 后续若需扩展新的线性损失函数、求解器或修改数据库结构/协议版本，应先更新本文档并经用户确认后再改代码。

---

## 1. 背景与设计目标

### 1.1 互补定位

在低信噪比股票与 Crypto 量化多因子场景下，LightGBM（树模型）与 GRU（[GRU 时序神经网络](gru-mining.md)）分别擅长捕捉非单调截面交互与原始量价时序形态，但两者相对容易对局部噪声过拟合或产生较高的信号抖动。正则化线性模型（**Ridge / ElasticNet / Huber Linear**）具备与二者正交的偏差—方差结构：

- **全局平滑线性假设**：避免树模型的阶跃式切分，降低噪声敏感度与无谓换手；
- **稀疏筛选与稳健回归**：ElasticNet（$\rho \in (0, 1]$）可在高共线性因子池中自动归零冗余特征，Huber 损失在极端收益离群值下保持稳健；
- **零外部库依赖与极低算力成本**：纯 Rust `f64` 确定性求解，不依赖 `lib_lightgbm` 或 BLAS/LAPACK 动态库，可在任意 `qworker` 上毫秒级完成单折求解；
- **天然融入多槽位异构融合**：与 `lgbm`、`gru` 同为 `factors` 表的一等资产，直接通过 `qbacktest --factor lgbm=<id1> --factor linear=<id2> --factor gru=<id3>` 组合使用。

### 1.2 与既有设计保持一致的边界

1. **统一因子抽象与谱系**：`kind = 'linear'` 组合因子与 `expr`、`lgbm`、`gru` 共享 `factors` 主表、`factor_parents` 有向无环图、`factor_evals` 标准六步评测口径、相关性去重、`study_factor_sets`（含 `model_prune` 特征剪枝）与 `ExportScores`。
2. **复用 Walk-Forward 与防泄漏管线**：完整复用 `qsuite-combine` 的 `Features` 流式滑窗、`TrainingWindow` 自适应内存窗与匿名临时文件溢写、`schedule` / `schedule_strict`、`rolling` / `expanding`、双侧隔离期 `embargo_days >= label_horizon + 1`、`SampleFilter`、`LabelMode`（`cs_rank` / `excess_return` / `vol_scaled_return`）、`LabelNeutralize`（`none` / `sector` / `sector_size`）、`SampleWeightMode`（`uniform` / `top_heavy`）、跨折连续 `signal_ema_halflife` 与按日选折 `select_fold_index`。
3. **控制面与算力面分工**：沿用 `study_combine_runs`、`tasks` 全局投影、单池原子事务（`SqlitePool::write_tx` + `*_in(tx, ...)`）、三段式分布式折分片（`PrepareCombine` → `RunCombineShard` → `FinalizeCombine`）与 `#[serde(skip)]` CAS 二进制附件传输。

---

## 2. 整体架构与 Workspace 分层

```mermaid
flowchart LR
    T["qsuite-factor-types (CombineConfig / LinearTrainParams / Bundle v3)"]
    L["qsuite-combine::linear (纯 Rust f64 凸优化求解器)"]
    E["qsuite-combine::engine (Walk-Forward / 流式特征 / 折分片 / 归档)"]
    P["qsuite-worker-proto (PROTOCOL_VERSION = 27 / EvalCombine)"]
    J["qsuite-jobs (WorkerCluster 路由与 CostBucket)"]
    S["qsuite-factor-store (factors.kind='linear' + factor_combine_specs)"]

    T --> L
    L --> E
    E --> P
    P --> J
    T --> S
```

### 2.1 Workspace 模块职责与改动总表

| Crate / 路径 | `unsafe_code` | 职责与改动说明 |
| --- | --- | --- |
| `crates/qsuite-factor-types` | `forbid` | 在 `combine.rs` 新增 `CombineModelKind`、`LinearLoss`、`LinearValidMetric`、`LinearTrainParams`、`LinearFoldModel`；扩展 `CombineConfig`、`FoldSummary`、`FeatureImportanceRow`、`FoldModelSnapshot`、`TsFoldModelSnapshot` 及 `MODEL_BUNDLE_VERSION_V3 = 3` 编解码校验。 |
| `crates/qsuite-combine` | `forbid` | 新增 `src/linear.rs` 实现纯 Rust `f64` 确定性加权 Gram / Cholesky / Cyclic Coordinate Descent + Active Set / MM-IRLS 求解器及验证集选参；在 `engine.rs` 按 `CombineConfig::model_kind()` 分派 `Lgbm` / `Linear` 训练、推理与 `run_time_series_combine`，并将 `lgbm` 与 `linear` 的 `combo_hash` / `CombineDiff` 隔离。 |
| `crates/qsuite-factor-store` | `forbid` | `FactorKind` 新增 `Linear`（`"linear"`）；新增 Migration v25（重建 `factors` 放宽 `kind` 约束，将 `factor_lgbm_specs` 无损重命名为 `factor_combine_specs`）；更新全部 SQL 查询与 `active_model_blob_hashes_in`。 |
| `crates/qsuite-worker-proto` | `forbid` | `PROTOCOL_VERSION` 递增至 `27`；将 `EvalLgbm` / `LgbmEvaluated` 泛化为 `EvalCombine` / `CombineEvaluated`，`WireBacktestFactorSource::Lgbm` 泛化为 `WireBacktestFactorSource::Combine`；`ComputeKind::EvalLgbm` 收口为 `EvalCombine`；新增 `has_linear` / 模型类型判别方法，避免线性任务被误绑定至 `lightgbm_available == true` 节点。 |
| `crates/qsuite-research` | `forbid` | 适配 `factor_combine_specs`、`FactorKind::Linear`、`EvalCombine` 与 `CombineDiff` 字段筛选，将线性训练/重评/回测装配接入既有编排管线。 |
| `crates/qsuite-jobs` | `forbid` | `WorkerCluster` 调度层对 `Linear` 组合任务取消 `lightgbm_available` 准入限制；新增独立核秒桶 `CostBucket::CombineLinearFold`（key `"RunCombineLinear.Fold"`）；同步 `SupplyForecast` 与 `tasks` 全局投影。 |
| `bins/qsuited` / `bins/qworker` | `forbid` | `qsuited` 路由与响应字段兼容 `FactorKind::Linear` 与 `factor_combine_specs`；`qworker` 对无 `lib_lightgbm` 的纯 CPU 节点同样开放线性 `PrepareCombine` / `RunCombine` / `RunCombineShard` / `FinalizeCombine` / `EvalCombine` 执行能力。 |
| `bins/qsuite` | `forbid` | `factor list --kind`、`factor eval-backfill --kind` 增加 `linear` 选项；`combine run --overrides` 透传 `linear` 参数配置。 |
| `web/` | — | 更新 `api/types.ts`、`components/ConsoleUI.tsx` 全局词典、`components/combine.ts`；`NewCombineModal` 增加模型类型切换并在选中 `linear` 时按契约隐藏 `lgbm` 树超参；`CombineModelsView` / `FactorDrawer` 展示 `linear` 标签、选中 `alpha`、活跃特征数与系数方向/稳定性。 |

### 2.2 安全与浮点隔离边界

- 全变更严格保持 workspace 级 `unsafe_code = "forbid"`，不新增任何 FFI 或外部数学依赖。
- `crates/qsuite-combine/src/linear.rs` 仅在模块顶部局部声明 `#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]`，不触碰行情存储、回测撮合与资金记账的定点运算路径。

### 2.3 算力路由与独立核秒统计桶

- **零 LightGBM 依赖路由**：`WorkerCapabilities::lightgbm_available` 保持现有语义。调度器按请求负载中的 `CombineConfig::model_kind()` 动态判定：
  - `CombineModelKind::Lgbm`：维持要求 `worker.capabilities.lightgbm_available == true`；
  - `CombineModelKind::Linear`：不要求 `lightgbm_available`，任何具备 `RunCombine` / `EvalCombine` 能力的在线 `qworker` 均可承接。
  - `EvalCombine` / `WireBacktestFactorSource::Combine` 的推理路由遵循同一规则（通过请求内 `model_kind` 或 `combine_config` 判定）。
- **独立核秒计费桶**：线性模型单折求解耗时通常仅为 LGBM 的数十分之一，若复用 `CostBucket::CombineFoldSeed`（冷启动 `15 core-secs/fold_seed`）会严重拉偏 `SupplyForecast` 弹性扩缩容决策。因此在 `qsuite-jobs` 中新增：
  - `CostBucket::CombineLinearFold`，序列化 key 为 `"RunCombineLinear.Fold"`；
  - 计量单位：`"fold"`，冷启动默认值：`1.0` core-sec/fold（运行时由实际 `ChunkExecStats` 动态平滑更新）；
  - `RunCombine` / `RunCombineShard` 在 `model_kind() == Linear` 时自动映射至 `CombineLinearFold`，`Lgbm` 仍映射至 `CombineFoldSeed`。

---

## 3. 数学模型与纯 Rust 确定性求解器

### 3.1 统一加权正则化凸优化目标

给定当前折训练集有效样本 $\{(x_i, y_i)\}_{i=1}^{N}$（特征维度 $F$，样本所属训练观察日距本折训练集末日的交易日滞后为 $\Delta d_i \ge 0$）：

1. **样本权重组合与归一化**：
   - 基础样本权重 $w_{\text{mode}}(i)$ 沿用 `SampleWeightMode`（`uniform` 时为 $1.0$，`top_heavy` 时按中性化后收益降序分位取 `3.0 / 1.5 / 1.0`）；
   - 当配置 `time_decay_halflife = Some(h)`（$h > 0$）时，叠加交易日指数衰减因子：
     $$w_i = w_{\text{mode}}(i) \cdot 2^{-\Delta d_i / h}$$
     否则 $w_i = w_{\text{mode}}(i)$；
   - 归一化为概率权重（确保正则化系数 $\alpha$ 对训练窗长度与股票池规模尺度不变）：
     $$a_i = \frac{w_i}{\sum_{k=1}^{N} w_k}, \qquad \sum_{i=1}^{N} a_i = 1$$

2. **统一目标函数**（截距 $b$ 不受惩罚）：
   $$\min_{b \in \mathbb{R},\ \beta \in \mathbb{R}^{F}} \quad \sum_{i=1}^{N} a_i \, \ell\big(y_i - (b + \tilde{x}_i^\top \beta)\big) \;+\; \alpha \left( \rho \|\beta\|_1 + \frac{1 - \rho}{2} \|\beta\|_2^2 \right)$$
   当 `fit_intercept = false` 时固定 $b = 0$；当 `non_negative = true` 时增加约束 $\beta_j \ge 0\ (\forall j)$。其中 $\rho = \text{l1\_ratio} \in [0, 1]$：
   - `loss = squared` 且 $\rho = 0$：**Ridge**；
   - `loss = squared` 且 $\rho \in (0, 1]$：**ElasticNet**（$\rho = 1$ 为 Lasso）；
   - `loss = huber` 且 $\rho = 0$：**Huber-Ridge**；
   - `loss = huber` 且 $\rho \in (0, 1]$：**Huber-ElasticNet**。

3. **损失函数与折内自适应 Huber 阈值**：
   - 平方损失（`squared`）：
     $$\ell(r) = \frac{1}{2} r^2$$
   - Huber 损失（`huber`）：
     $$\ell_\delta(r) = \begin{cases} \frac{1}{2} r^2, & |r| \le \delta_{\text{eff}} \\ \delta_{\text{eff}} \left(|r| - \frac{1}{2}\delta_{\text{eff}}\right), & |r| > \delta_{\text{eff}} \end{cases}$$
   - $\delta_{\text{eff}}$ **严格仅用当前折训练集标签计算**：取训练集标签稳健尺度 $\hat{s}_y = 1.4826 \times \text{MAD}(y_{\text{train}})$（$\text{MAD}$ 为绝对离差中位数）；若 $\hat{s}_y \le 10^{-12}$，回退至加权标准差 $\sigma_y$（仍 $\le 10^{-12}$ 时置 $\delta_{\text{eff}} = 1.0$ 以避免除零退化）。最终：
     $$\delta_{\text{eff}} = \text{huber\_delta} \times \hat{s}_y$$
     该设计使默认值 `huber_delta = 1.35` 在 `cs_rank`（区间 $[-0.5, 0.5]$）与 `excess_return` / `vol_scaled_return` 等不同量纲标签下均具备一致的离群值鲁棒性。

### 3.2 防泄漏折内缺失值填补与特征标准化

线性模型不支持原生缺失值分支，且 L1/L2 惩罚对特征量纲高度敏感。所有跨行统计量严格仅在**当前折训练集**内拟合，并持久化至折模型快照：

1. **训练集拟合 $(\mu_j, \sigma_j)$**：对第 $j$ 列中所有有限样本 $I_j = \{i \mid x_{ij} \text{ finite}\}$：
   - 记 $W_j = \sum_{i \in I_j} a_i$；若 $W_j \le 0$（整列缺失），则 $\mu_j = 0, \sigma_j = 0$；
   - 否则：
     $$\mu_j = \frac{1}{W_j}\sum_{i \in I_j} a_i x_{ij}, \qquad \sigma_j = \sqrt{\frac{1}{W_j}\sum_{i \in I_j} a_i (x_{ij} - \mu_j)^2}$$
2. **标准化与零方差列保护**：
   - 当 `standardize_features = true`（默认）：
     - 若 $\sigma_j \le 10^{-12}$，标记列 $j$ 失活，固定 $\beta_j = 0$，不进入 Gram 矩阵与优化循环；
     - 否则对有限值计算 $\tilde{x}_{ij} = (x_{ij} - \mu_j) / \sigma_j$，缺失值（`NaN` / `Inf`）映射为 $\tilde{x}_{ij} = 0.0$（等价于训练集加权均值填补；配合 `preprocess = cs_zscore` / `cs_rank` 时 $\mu_j \approx 0$）。
   - 当 `standardize_features = false`：
     - 若 $\sigma_j \le 10^{-12}$，同样标记列 $j$ 失活并固定 $\beta_j = 0$；
     - 否则对有限值执行中心化 $\tilde{x}_{ij} = x_{ij} - \mu_j$，缺失值映射为 $0.0$，并记录 `feature_scales[j] = 1.0`（保留 `feature_means[j] = μ_j` 供推理期统一平移）。
3. **推理期有效特征门禁**：
   - 推理单样本 $x_i$ 时，统计活跃列（$\sigma_j > 10^{-12}$ 且该列未缺失）中有限特征的个数 $v_i$，设活跃列总数为 $F_{\text{act}}$；
   - 若 $F_{\text{act}} == 0$、$v_i == 0$，或 $v_i / F_{\text{act}} < \text{min\_valid\_feature\_ratio}$，**直接输出 `f64::NAN`**，杜绝全缺标的仅凭常数截距 $b$ 混入截面排序；
   - 否则计算：
     $$\hat{y}_i = b + \sum_{j:\, \sigma_j > 10^{-12},\, x_{ij}\text{ finite}} \frac{x_{ij} - \mu_j}{s_j}\,\beta_j$$
     其中 $s_j = \sigma_j$（`standardize_features = true`）或 $1.0$（`standardize_features = false`）。

### 3.3 纯 Rust 确定性求解算法

充分利用量化多因子截面 $F \ll N$（典型 $F \in [2, 500],\ N \in [10^5, 2\times 10^6]$）的维度特征，所有路径均在 $F \times F$ Gram 矩阵上执行，且严格按固定样本行序与特征列序累加 `f64`，无任何随机数或线程归约竞态：

| 损失与约束组合 | 求解算法 | 复杂度与收敛判据 |
| --- | --- | --- |
| `squared`、`l1_ratio == 0`、`!non_negative` | 单次扫描构建加权中心化 Gram 矩阵 $G = \tilde{X}_c^\top A \tilde{X}_c$ 与右端项 $c = \tilde{X}_c^\top A y_c$（`fit_intercept = false` 时不做中心化）；纯 Rust `f64` Cholesky $LL^\top$ 求解 $(G + \alpha I)\beta = c$（主对角线附加 $10^{-15}$ 极小数值稳定保护仅在分解失败时触发显式报错或回退说明） | 构建 $O(NF^2)$、求解 $O(F^3)$；$F = 200$ 时求解耗时 $< 1\text{ ms}$，矩阵仅占 $320\text{ KiB}$ |
| `squared`、`l1_ratio > 0 \|\| non_negative` | 基于同一个 $(G, c)$ 执行 **Cyclic Coordinate Descent（循环坐标下降）+ Active Set**：每轮按 $j = 0 \dots F-1$ 顺序更新 $\beta_j \leftarrow \mathcal{P}\big(S(z_j,\ \alpha\rho) / (G_{jj} + \alpha(1-\rho))\big)$，其中 $z_j = c_j - \sum_{m \ne j} G_{jm}\beta_m$，软阈值 $S(z, \lambda) = \text{sign}(z)\max(|z| - \lambda, 0)$；`non_negative = true` 时投影 $\mathcal{P}(u) = \max(u, 0)$。外层维护非零活跃集加速收敛，每次活跃集收敛后再全量扫描一遍 KKT 违背以保证全局最优 | 每轮仅访问 $F \times F$ 矩阵，天然支持 $\alpha$ 路径 Warm Start；停止条件：$\max_j |\Delta \beta_j| \le \text{tol}$ 或达到 `max_iter`（默认 `1000`） |
| `huber`（任意 `l1_ratio` 与 `non_negative`） | **IRLS / MM-CD（Majorization-Minimization + Coordinate Descent）** 外层循环，每轮固定残差 $r_i^{(k)} = y_i - (b^{(k)} + \tilde{x}_i^\top \beta^{(k)})$ 计算 Huber 权重 $u_i^{(k)} = \min\big(1.0,\ \delta_{\text{eff}} / |r_i^{(k)}|\big)$（$r_i^{(k)} = 0$ 时取 $1.0$），再构建加权 $(G^{(k)}, c^{(k)})$，内层复用 Cholesky（`l1_ratio == 0 && !non_negative`）或热启动 CD。初始值取同参数下 `squared` 闭式/CD 解 | 典型 $5\text{–}15$ 轮外层迭代收敛；外层上限固定为 `max_iter` 与 `50` 的较小值（或独立上限 `50`，当外层 $\max(|\Delta b|, \max_j |\Delta \beta_j|) \le \text{tol}$ 时早停） |

> **关键数学约束（MM-IRLS 权重严禁重归一化）**
>
> Huber 损失的二次上界（Majorizer）在残差 $r^{(k)}$ 处满足：
> $$\ell_\delta(r) \le \ell_\delta(r^{(k)}) + \frac{1}{2} u^{(k)} \big(r^2 - (r^{(k)})^2\big), \qquad u^{(k)} = \min\left(1,\ \frac{\delta_{\text{eff}}}{|r^{(k)}|}\right)$$
> 对应的加权二次子问题为：
> $$\min_{b, \beta} \; \frac{1}{2}\sum_{i=1}^{N} \big(a_i u_i^{(k)}\big) \big(y_i - b - \tilde{x}_i^\top \beta\big)^2 + \alpha\left(\rho\|\beta\|_1 + \frac{1-\rho}{2}\|\beta\|_2^2\right)$$
> 因此，在每轮外层迭代中**严禁将有效权重 $m_i^{(k)} = a_i u_i^{(k)}$ 重新归一化为和 1**：
> - 仅在计算加权中心（`fit_intercept = true` 时消除截距 $b$）处除以 $S^{(k)} = \sum_{i=1}^{N} m_i^{(k)}$：
>   $$\bar{y}^{(k)} = \frac{1}{S^{(k)}}\sum_{i=1}^{N} m_i^{(k)} y_i, \qquad \bar{x}^{(k)} = \frac{1}{S^{(k)}}\sum_{i=1}^{N} m_i^{(k)} \tilde{x}_i$$
> - 构造 $G^{(k)}$ 与 $c^{(k)}$ 时**必须保留原始权重 $m_i^{(k)} = a_i u_i^{(k)}$**：
>   $$G^{(k)} = \sum_{i=1}^{N} m_i^{(k)} (\tilde{x}_i - \bar{x}^{(k)})(\tilde{x}_i - \bar{x}^{(k)})^\top, \qquad c^{(k)} = \sum_{i=1}^{N} m_i^{(k)} (\tilde{x}_i - \bar{x}^{(k)})(y_i - \bar{y}^{(k)})$$
> - 内层求得 $\beta^{(k+1)}$ 后更新截距 $b^{(k+1)} = \bar{y}^{(k)} - (\bar{x}^{(k)})^\top \beta^{(k+1)}$。
> 若错误地将 $m_i^{(k)}$ 除回 $S^{(k)}$，等效于在每轮隐式把正则强度 $\alpha$ 放大了 $1 / S^{(k)}$ 倍，子问题固定点将偏离原 Huber + 正则优化目标的全局最优解。

### 3.4 折内验证集自适应选参（`alpha_grid`）

- 当 `alpha_grid = Some(grid)` 时（要求 `valid_window > 0`）：
  1. 将候选 `alpha` 按**降序排列**（强正则 → 弱正则），对 `squared` 路径只构建**一次** $(G, c)$，按路径顺序对 CD / Huber 执行 **Warm Start**；
  2. 对每个候选 $\alpha$ 在当前折验证集上计算评分指标（遵循 `valid_metric`）：
     - **`rank_ic`（默认）**：
       - **A 股截面组合**：对验证集每个有效交易日计算预测值 $\hat{y}_d$ 与标签 $y_d$ 的截面 Spearman RankIC（当日有效配对样本 $< 2$ 或任一侧方差为 0 时跳过该日），取跨日等权均值；
       - **Crypto 时序组合**：在验证集时间窗内计算预测序列 $\hat{y}$ 与标签序列 $y$ 的时序 Spearman RankIC（有效配对样本 $< 2$ 或任一侧方差为 0 时无效）。
     - **`loss`**：计算验证集加权平均损失 $\sum_{i \in V} a_i^{\text{val}} \ell(y_i - \hat{y}_i)$（最小化；若 `loss == huber` 沿用**训练集**拟合的 $\delta_{\text{eff}}$，严禁窥探验证集尺度）。
  3. **防塌缩与破平规则**：
     - 当 `valid_metric == rank_ic` 时，若某个 $\alpha$ 导致全零权重解（$\max_j |\beta_j| \le 10^{-12}$）或无有效 RankIC，其验证集得分记为 $-\infty$（若全部候选均退化为 $-\infty$，则取网格中最大 $\alpha$ 并记录诊断日志）；
     - 多个候选得分完全相等时，向**更大 $\alpha$**（更强正则、更稳健）破平；
  4. `FoldSummary.best_valid_loss`：沿用现有字段语义，`valid_metric == loss` 时记录最小验证集损失，`valid_metric == rank_ic` 时记录 `-best_valid_rank_ic`（或在设计文档/UI 中明确标注指标口径，保证数值“越小越好”与既有早停展示兼容），并额外填充 `selected_alpha = Some(alpha*)` 与 `active_features = Some(count)`。

### 3.5 Crypto 时序组合适配

`run_time_series_combine`（Crypto 15m/1h/4h/1d 单标的时间序列组合）沿用同一套 `LinearTrainParams` 与 `linear::fit_and_predict` 求解器：

- 直接复用现有 `ts_zscore`、`vol_scaled_return` 与 `TsFoldSummary` 时间轴切分（`train_start_ms` / `pred_start_ms`）；
- 时序场景每折有效样本为单标的连续 bar，验证集 `valid_metric == rank_ic` 自动切换为时序 Spearman RankIC；
- `TsFoldModelSnapshot` 同步扩展可选 `linear: Option<LinearFoldModel>`，共用 `MODEL_BUNDLE_VERSION_V3 = 3` 归档格式。

---

## 4. 核心接口契约与 CAS 模型包（v3）

### 4.1 `qsuite-factor-types::combine` 契约定义

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CombineModelKind {
    #[default]
    Lgbm,
    Linear,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinearLoss {
    #[default]
    Squared,
    Huber,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinearValidMetric {
    #[default]
    RankIc,
    Loss,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LinearTrainParams {
    pub loss: LinearLoss,
    pub alpha: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alpha_grid: Option<Vec<f64>>,
    pub valid_metric: LinearValidMetric,
    pub l1_ratio: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub huber_delta: Option<f64>,
    pub standardize_features: bool,
    pub fit_intercept: bool,
    pub non_negative: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_decay_halflife: Option<f64>,
    pub min_valid_feature_ratio: f64,
    pub max_iter: usize,
    pub tol: f64,
}

impl Default for LinearTrainParams {
    fn default() -> Self {
        Self {
            loss: LinearLoss::Squared,
            alpha: 1.0,
            alpha_grid: None,
            valid_metric: LinearValidMetric::RankIc,
            l1_ratio: 0.0,
            huber_delta: None, // loss = huber 时缺省解析为 1.35
            standardize_features: true,
            fit_intercept: true,
            non_negative: false,
            time_decay_halflife: None,
            min_valid_feature_ratio: 0.0,
            max_iter: 1000,
            tol: 1e-7,
        }
    }
}
```

在 `CombineConfig` 上新增向后兼容字段：

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CombineConfig {
    // ... 既有字段保持不变 ...
    pub lgbm: TrainParams,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linear: Option<LinearTrainParams>,
}

impl CombineConfig {
    pub fn model_kind(&self) -> CombineModelKind {
        if self.linear.is_some() {
            CombineModelKind::Linear
        } else {
            CombineModelKind::Lgbm
        }
    }
}
```

### 4.2 参数校验不变量（`LinearTrainParams::validate` / `CombineConfig::validate`）

1. `alpha` 必须有限且 $> 0.0$；
2. `l1_ratio` 必须有限且在 $[0.0, 1.0]$ 内；
3. `huber_delta` 仅在 `loss == LinearLoss::Huber` 时允许指定（否则报 `InvalidConfig`）；指定时必须有限且 $> 0.0$（缺省解析为 `1.35`）；
4. `alpha_grid` 指定时：
   - 长度须在 `1..=32` 之间，元素须全部有限、$> 0.0$ 且互异；
   - 要求 `valid_window > 0`，否则报 `InvalidConfig`；
5. `time_decay_halflife` 指定时必须有限且 $> 0.0$；
6. `min_valid_feature_ratio` 必须有限且在 $[0.0, 1.0]$ 内；
7. `max_iter` 须在 `1..=100_000` 之间，`tol` 必须有限且 $> 0.0$；
8. 当 `self.linear.is_some()` 时：
   - **禁止设置 `ensemble_seeds`**（`ensemble_seeds.is_some()` 直接拒绝，凸优化具有唯一全局最优解）；
   - **跳过 `self.lgbm.validate()`**（不因无关树超参阻塞线性任务）。

### 4.3 序列化向后兼容、`combo_hash` 与 `CombineDiff`

- **LGBM 零字节漂移**：`CombineConfig::default()` 中 `linear` 为 `None` 且标注 `skip_serializing_if = "Option::is_none"`，所有既有 LGBM 配置 JSON 序列与历史 `combo_hash` **逐字节不变**。
- **Linear 身份与对比**。`canonical_dedup_key` 和 `CombineDiff` 排除无关的 `lgbm` 字段。预检和注册使用[有效训练计划](multifactor-rolling-pipeline.md#linear-与-lightgbm-训练计划)。工作节点保留 `combo_hash` 的执行口径，其中滚动和按列配置路径含完整请求。

- **额外列与权重**。重合的额外列沿用原特征下标。权重和活跃列下标沿用训练时的统一列序，模型公式按因子 ID 与训练时的表达式哈希关联。请求中的额外列顺序和重要性排名均不能确定权重位置。

### 4.4 `FoldSummary` 与 `FeatureImportanceRow` 扩展

- **`FoldSummary` / `TsFoldSummary`**：新增可选诊断字段：
  ```rust
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub selected_alpha: Option<f64>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub active_features: Option<usize>,
  ```
- **`FeatureImportanceRow`**：
  - 复用既有字段使 `study_factor_sets`（`model_prune`）零改动开箱即用：
    - `gain` = 跨折平均 $|\beta_j|$（标准化空间可比重要性）；
    - `gain_share` = `gain_j / sum(gain)`（归一化占比，全零时置 `0.0`）；
    - `split` / `split_share` = `0.0`（线性模型无分裂概念）；
    - `active_folds` = $|\beta_j| > 10^{-12}$ 的活跃折数，`total_folds` = 总折数（直观看清 ElasticNet 稀疏筛选效果）。
  - 新增可选线性诊断字段：
    ```rust
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_coef: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coef_std: Option<f64>,
    ```
    分别记录各特征有符号系数 $\beta_j$ 的跨折均值与标准差，供前端 `FactorDrawer` 与 `CombineImportanceView` 展示权重方向与稳定性。

### 4.5 CAS 模型包扩展（`MODEL_BUNDLE_VERSION_V3 = 3`）

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LinearFoldModel {
    pub intercept: f64,
    pub weights: Vec<f64>,
    pub feature_means: Vec<f64>,
    pub feature_scales: Vec<f64>,
    pub selected_alpha: f64,
    #[serde(default)]
    pub min_valid_feature_ratio: f64,
}
```

在 `FoldModelSnapshot` 与 `TsFoldModelSnapshot` 上挂载：

```rust
#[serde(default, skip_serializing_if = "Option::is_none")]
pub linear: Option<LinearFoldModel>,
```

- **版本与校验契约**（`MODEL_BUNDLE_VERSION_V3 = 3`）：
  - `validate_fold_models` 规则：
    - 首折 `linear.is_none()` → 沿用 v1（单 LGBM）或 v2（多种子 LGBM），且所有折必须 `linear.is_none()`；
    - 首折 `linear.is_some()` → 判定为 `MODEL_BUNDLE_VERSION_V3 = 3`，要求所有折均满足：
      - `linear.is_some()`、`members.is_empty()`、`model_str.is_empty()`；
      - `weights.len() == feature_means.len() == feature_scales.len()` 且长度 $\ge 2$，各折特征维数完全一致；
      - `intercept`、`selected_alpha`（且 $> 0$）及数组所有元素均有限；
      - `feature_scales[j] >= 0.0`（为 `0.0` 时要求对应 `weights[j] == 0.0`）。
  - 读端保留 v1 / v2 / v3 三版本只读解码，版本与形状不匹配直接拒绝，禁止静默降级。
  - 压缩方式沿用 `zstd`（level 3）与 `<home_dir>/blobs/<sha256[..2]>/<sha256>` CAS 存储；百因子 × 60 折体积通常仅数十 KiB。

---

## 5. 数据库 Schema 演进（Migration v25）与全链路协议收口

### 5.1 Migration v25 完整逻辑 DDL（`disable_foreign_keys: true`）

基于现行 `schema_v22.sql`、`schema_v23.sql` 与 `schema_v24.sql` 的最新表结构，Migration v25 无损执行以下两步：① 重建 `factors` 表保留 `market` 与 `discovery_end_date` 列、`sqlite_sequence`、全部 3 个索引与全部 7 个触发器，仅放宽 `kind` 检查约束加入 `'linear'`；② 将 `factor_lgbm_specs` 就地重命名为 `factor_combine_specs`（保留全部 14 个现有列与外键）。

```sql
-- Migration v25: linear_combine (disable_foreign_keys: true)
-- 1. 先删除全部 7 个引用 factors 的触发器，避免重建及 RENAME TO factors 报错
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;

-- 2. 无损重建 factors 主表，放宽 kind 约束增加 'linear'
CREATE TEMP TABLE saved_factor_seq AS
    SELECT seq FROM sqlite_sequence WHERE name = 'factors';

CREATE TABLE factors_new (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    market             TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name               TEXT,
    description        TEXT,
    expr_toml          TEXT NOT NULL,
    expr_hash          TEXT NOT NULL,
    source             TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru')),
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    kind               TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'linear', 'gru')),
    source_model       TEXT,
    canonical_hash     TEXT,
    discovery_end_date TEXT,
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);

INSERT INTO factors_new (
    id, market, name, description, expr_toml, expr_hash, source,
    created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
)
SELECT id, market, name, description, expr_toml, expr_hash, source,
       created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
FROM factors;

DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;

UPDATE sqlite_sequence
   SET seq = max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0))
 WHERE name = 'factors';
DROP TABLE saved_factor_seq;

-- 3. 重建 factors 上全部 3 个索引
CREATE INDEX idx_factors_market_kind
    ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash
    ON factors(market, canonical_hash) WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_discovery_end
    ON factors(discovery_end_date) WHERE discovery_end_date IS NOT NULL;

-- 4. 重建全部 7 个关联触发器（对齐 schema_v22 + schema_v23）
CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_insert
AFTER INSERT ON study_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_update
AFTER UPDATE OF status ON study_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_delete
AFTER DELETE ON study_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = OLD.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_insert
AFTER INSERT ON mining_range_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_range_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_delete
AFTER DELETE ON mining_range_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = OLD.range_id;
END;

CREATE TRIGGER trg_factors_accepted_expr_update
AFTER UPDATE OF expr_toml, expr_hash ON factors
WHEN OLD.kind = 'expr'
 AND (OLD.expr_toml != NEW.expr_toml OR OLD.expr_hash != NEW.expr_hash)
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT range_id FROM mining_range_factors WHERE factor_id = NEW.id AND status = 'accepted');
END;

-- 5. 将 1:1 扩展表无损重命名为通用组合规格表 factor_combine_specs
-- 列保持不变（PK = FK），不冗余 model_kind 列，由 factors.kind 唯一决定语义：
-- factor_id, train_universe, train_benchmark, train_min_list_days,
-- train_start_date, train_end_date, combine_config_json, input_factors_json,
-- folds_json, feature_importance_json, oos_predicted_cells,
-- base_factor_id, factor_set_id, model_blob_sha256
ALTER TABLE factor_lgbm_specs RENAME TO factor_combine_specs;

-- 6. 迁移后校验（由 qsuite-storage 迁移框架在事务内自动执行）
PRAGMA foreign_key_check;
```

### 5.2 全链路消费者收口清单

| 层级 | 收口动作 |
| --- | --- |
| `qsuite-factor-store` | `FactorKind` 新增 `Linear => "linear"`；`store/lgbm.rs`（可按需泛化命名）及 `active_model_blob_hashes_in`、`convergence.rs`、`eval.rs`、`study.rs` 与所有测试 SQL 切换至 `factor_combine_specs`；写库 `register_combine_factor_in` 按 `combine_config.model_kind()` 写入 `factors.kind = 'lgbm' \| 'linear'`。 |
| `qsuite-worker-proto` | `PROTOCOL_VERSION` 由 `26` 升至 `27`；`ComputeKind::EvalLgbm` → `EvalCombine`、`ComputeRequest::EvalLgbm` → `EvalCombine`、`ComputeResponse::LgbmEvaluated` → `CombineEvaluated`、`WireBacktestFactorSource::Lgbm` → `Combine`；`backtest_cache.rs` 哈希前缀涵盖 `model_kind` 与模型包版本。 |
| `qsuite-jobs` | 调度准入按 `model_kind()` 判断是否要求 `lightgbm_available`；`CostBucket` 新增 `CombineLinearFold`（`"RunCombineLinear.Fold"`）；同步 `combine_runs.rs`、`factor_evals.rs`、`factor_score_exports.rs`、`factor_corr.rs`、`backtests.rs` 与 `tasks.rs`。 |
| `bins/qsuite` | `factor list --kind`、`factor eval-backfill --kind` 支持 `["expr", "lgbm", "linear", "gru"]`；`combine run --overrides` 透传 `linear` 配置。 |
| `web/` | `api/types.ts` 扩展 `FactorKind`、`LinearTrainParams`、`CombineConfig.linear?`；`ConsoleUI.tsx` 与业务子视图共享 `Record<FactorKind, string>` 词典（`linear: '线性模型'`）；`NewCombineModal.tsx` 增加「模型类型：LightGBM / 正则化线性」切换，选择线性后仅展示线性参数表单（收起树超参）；`CombineModelsView.tsx`、`FactorDrawer.tsx`、`CombineImportanceView.tsx` 展示模型类型、`selected_alpha`、`active_features`、`mean_coef` 与 `coef_std`。 |

---

## 6. 关键架构取舍依据（Design Rationale）

1. **为何就地重命名为 `factor_combine_specs` 且不冗余 `model_kind` 列？**
   现有 `factor_lgbm_specs` 的全部 14 列均为 Walk-Forward 表格组合模型的通用元数据，无一列专属于 LightGBM。共享单表避免了双份 DDL、双套查询逻辑与双份 CAS Blob GC 扫描；同时遵循 `1:1 PK = FK` 原则，语义完全由 `factors.kind` 唯一决定，从结构上杜绝父子表类型漂移。
2. **为何将 `factors.kind` 独立为 `'linear'` 而非混入 `'lgbm'` 或统称 `'combine'`？**
   研究者需要在列表筛选、评测回填、CLI（`--kind linear`）与回测对比中直观区分模型范式，`expr` / `lgbm` / `linear` / `gru` 语义正交且与 [factor-combine.md](factor-combine.md) 既有预留一致。
3. **为何验证集选参默认用日均截面 RankIC 而非 MSE？**
   A 股低信噪比截面回归下，MSE 损失往往奖励过度收缩（将权重推向接近 0 即可降低残差平方和，但选股排序失真）。日均截面 RankIC 对整体缩放不变，且直接对齐多头选股排序目标；全零解按 $-\infty$ 处理可彻底规避塌缩。
4. **为何自研纯 Rust Gram/CD/MM-IRLS 而不引入 `candle` 或外部 BLAS？**
   QSuite 线性组合处于 $F \le 500$ 的稠密小 Gram 矩阵区间，纯 Rust `f64` 实现代码紧凑（数百行级）、零新增外部依赖、无 C/C++ ABI 与动态库加载负担，且天然具备跨平台逐位确定性。
5. **为何禁止线性模型配置 `ensemble_seeds`？**
   加权 Ridge / ElasticNet / Huber 均是严格/良态凸优化问题，无树分裂采样随机性，重复多个种子只会浪费算力并产生完全一致的副本。校验期显式拒绝可减少误配置。
6. **为何在 MM-IRLS 外层循环严禁重归一化有效权重？**
   重归一化会使子问题的实际正则权重变为 $\alpha / S^{(k)}$（随残差分布每轮漂移），破坏 MM 单调下降保证并收敛到错误的非原目标固定点。

---

## 7. CLI 与 Web 使用手册（草案）

### 7.1 `qsuite combine run` 示例

以下示例均复用现有命令，只需通过 `--overrides` 传入 `combine_config.linear`（省略 `lgbm` 字段即可，服务端默认不校验树超参）：

**示例 A：Ridge 基线（固定 `alpha = 10.0`）**

```bash
qsuite combine run --factor-set "$SET_ID" --overrides '{
  "target_name": "ridge_baseline_v1",
  "combine_config": {
    "train_window": 240,
    "valid_window": 40,
    "retrain_every": 20,
    "label_horizon": 5,
    "label_mode": "cs_rank",
    "preprocess": "cs_zscore",
    "linear": {
      "loss": "squared",
      "alpha": 10.0,
      "l1_ratio": 0.0
    }
  }
}' --json
```

**示例 B：ElasticNet + 折内 `alpha_grid`（按验证集 RankIC 自动择优）**

```bash
qsuite combine run --factor-set "$SET_ID" --overrides '{
  "target_name": "enet_auto_v1",
  "combine_config": {
    "train_window": 240,
    "valid_window": 60,
    "retrain_every": 20,
    "label_horizon": 5,
    "label_neutralize": "sector_size",
    "linear": {
      "loss": "squared",
      "alpha": 1.0,
      "alpha_grid": [0.001, 0.01, 0.1, 1.0, 10.0, 100.0],
      "valid_metric": "rank_ic",
      "l1_ratio": 0.5,
      "min_valid_feature_ratio": 0.5
    }
  }
}' --json
```

**示例 C：Huber-Ridge + 非负约束 + 交易日时间衰减**

```bash
qsuite combine run --factor-set "$SET_ID" --overrides '{
  "target_name": "huber_pos_decay_v1",
  "combine_config": {
    "train_window": 360,
    "valid_window": 60,
    "retrain_every": 20,
    "label_horizon": 5,
    "label_mode": "excess_return",
    "linear": {
      "loss": "huber",
      "huber_delta": 1.35,
      "alpha": 1.0,
      "alpha_grid": [0.01, 0.1, 1.0, 10.0],
      "l1_ratio": 0.0,
      "non_negative": true,
      "time_decay_halflife": 120.0
    }
  }
}' --json
```

### 7.2 筛选查询与多模型槽位融合回测

```bash
# 仅列出线性组合模型
qsuite factor list --kind linear --json

# 挂载 LGBM + Linear + GRU 异构三槽位融合回测（由策略代码按槽位秩融合）
qsuite backtest run "$STRATEGY_ID" \
  --start 2023-01-03 --end 2024-12-31 \
  --factor lgbm=lgbm_hs300_v1 \
  --factor linear=enet_auto_v1 \
  --factor gru=gru_pv_v1
```

### 7.3 Web 控制台交互规范

- **新建组合模型弹窗（`NewCombineModal`）**：在「滚动训练与预测设置」顶部提供「模型类型」单选切换（`LightGBM` / `正则化线性`）。选定 `正则化线性` 后自动隐藏树模型超参区域与多种子输入框，仅展示线性专属参数（损失函数、L1 比例、正则强度与可选网格、验证指标、非负约束、时间衰减半衰期、有效特征最小占比及可选 `huber_delta`）。
- **模型列表与详情（`CombineModelsView` / `FactorDrawer`）**：统一通过 `ConsoleUI.tsx` 强类型词典渲染 `线性模型` 标签；抽屉中按折展示 `selected_alpha`、`active_features` 与各因子的 `mean_coef`（正/负方向）与 `coef_std`（跨折稳定性），并保留一键「基于选中特征剪枝建集（`model_prune`）」。

---

## 8. 验证矩阵与升级/回退方案

### 8.1 验证矩阵

1. **离线数学基准对标（`scikit-learn`）**：
   - 在本机研究环境（`uv run --no-sync --offline --no-cache --project /data/environments/quant python ...`）生成固定合成矩阵（含共线性、离群值、缺失值、样本权重与 `fit_intercept` 开关），将纯 Rust 求解器输出的 `(intercept, weights)` 与 `Ridge`、`ElasticNet`、`HuberRegressor` 对标，确认核心误差收敛至数值容差内（`<= 1e-6`；注：`HuberRegressor` 需对齐损失尺度参数化后再比较）。
2. **关键不变量与边界单测**：
   - 严格检验 MM-IRLS **不重归一化**性质：构造含大比例离群点的样本验证最终解满足 Huber + 正则一阶 KKT 条件；
   - 零方差列、整列缺失、推理期有效特征占比低于 `min_valid_feature_ratio`（输出 `NaN`）、`alpha_grid` 全部退化为全零解时的破平与兜底；
   - 非负约束 `non_negative = true` 下全部 $\beta_j \ge 0$；时间衰减半衰期与样本权重叠加验证；
   - 非法参数拦截（`ensemble_seeds` 与 `linear` 互斥、`huber_delta` 用于 `squared`、`alpha_grid` 无验证窗、`l1_ratio` 越界等）；
   - Crypto 时序组合 `run_time_series_combine` 与时序 RankIC 验证选参单测。
3. **端到端确定性与跨节点回归**：
   - 无 `lib_lightgbm` 环境的 `qworker` 成功承接 `linear` 训练与 `EvalCombine` 推理；
   - 单机单折串行、单机并行折与跨 Worker 折分片三种路径产出的 `fold_models`、`oos_signals.to_bits()`、`feature_importance`、`combo_hash` 与 `eval` **100% 逐位一致**；
   - LGBM 默认配置序列化 JSON、`combo_hash` 及历史 v1/v2 CAS 模型包解码零回归；
   - Migration v25 在包含存量 `expr` / `lgbm` / `gru` 因子、`study_factors`、`mining_range_factors`、`discovery_end_date` 与 `model_blob_sha256` 的历史库副本上无损升级，`PRAGMA foreign_key_check` 零违例，全部 7 个触发器与 3 个索引完整有效。
4. **门禁验证**：交付前执行 `./scripts/qa-check.sh all` 与前端类型/构建检查，确保 `clippy --all-targets -- -D warnings` 与全部单测/集成测试通过。

### 8.2 升级与回退方案

- **升级步骤**：
  1. 停止新提交并维护窗口备份 SQLite 与 CAS 目录；
  2. 成套发布升级至 **`PROTOCOL_VERSION = 27`** 的 `qsuited`、`qworker`、`qsuite` CLI 与 Web 静态资源；
  3. `qsuited` 启动时自动执行 Migration v25（无损重建 `factors` 并将 `factor_lgbm_specs` 重命名为 `factor_combine_specs`），不改写任何已有 CAS 模型对象；
  4. 上线后先用测试课题分别运行 1 条历史 LGBM 复评与 1 条 Ridge/ElasticNet 线性组合，核对 `tasks`、`CostBucket` 与 `factor_combine_specs` 落库。
- **回退方案**：
  - 尚未产生 `kind = 'linear'` 记录及 v3 CAS 对象前，可利用升级前备份成套回退 `qsuited` / `qworker` / `qsuite` / Web 至 `PROTOCOL_VERSION = 26` 版本；
  - 一旦库中已写入 `kind = 'linear'` 因子或 v3 CAS 模型包，严禁直接降级至不认识 `'linear'` 与 `factor_combine_specs` 的旧二进制，应采用停止新写线性任务并前向修复的策略，保留所有既有模型包与配置。

---

## 9. 统计合成扩展（`equal_rank` / `winsor_zscore` / `ic_ir_linear`）与 CLI `--model-type`

> 本节记录基于已合入 `kind = 'linear'` 底座（PR #128）的增量扩展，协议版本升级至 **`PROTOCOL_VERSION = 31`**（零 SQLite Schema 迁移，复用 `factors.kind = 'linear'`、`factor_combine_specs`、`LinearFoldModel` 与 CAS v3）。

### 9.1 新增 `LinearMethod` 模式与公式

| `linear.method` | 预测区间 | 数学定义 | 默认 / 专属参数 |
| --- | --- | --- | --- |
| `regularized` | Walk-Forward | 既有 Ridge / ElasticNet / Huber 凸优化 | `loss`, `alpha`, `alpha_grid`, `l1_ratio`, `huber_delta`, `non_negative`（默认 `false`） |
| `equal_rank` | **全 Segment 单折**（`required_history_days = 0`） | 每日截面平均秩中心化 `[-0.5, 0.5]`，缺失填 `0`，等权 `1/F` 平均 | 零参数；支持 `sample_filter`、`min_valid_feature_ratio`、`signal_ema_halflife` |
| `winsor_zscore` | **全 Segment 单折**（`required_history_days = 0`） | 每日截面 MAD 去极值（`clip_sigma * 1.4826 * MAD`）+ 标准化，缺失填 `0`，等权 `1/F` 平均 | `clip_sigma`（默认 `3.0`，与既有 `cs_zscore` 逐位一致） |
| `ic_ir_linear` | Walk-Forward（严格隔离 `embargo_days >= label_horizon + 1`） | 滚动/扩张窗内逐日计算各因子（缺失填 `0`）与中性化远期标签的 Spearman RankIC → `ICIR = mean / std`（支持指数时间衰减）→ 可选非负截断（全 `≤ 0` 平滑退化等权 `1/F`）→ L1 归一化 → `w = (1-λ) w_icir + λ/F` | `shrinkage`（`[0, 1]`，默认 `0.0`）、`non_negative`（默认 `true`）、可选 `time_decay_halflife` |

- **全链路透传 `winsor_clip_sigma`**：`Projection`、`EvalCombineRequest`、`WireBacktestFactorSource::Combine` 及 `BacktestSignalKey::for_combine`（`combine:v6`）同步携带 `winsor_clip_sigma: Option<f64>`，确保训练期 OOS 信号与跨段重评、导出、相关性矩阵及回测推理 100% 逐位一致。
- **校验不变量**：`equal_rank` / `winsor_zscore` 禁止设置 `alpha_grid / huber_delta / time_decay_halflife / non_negative / shrinkage`；`ic_ir_linear` 禁止设置 `alpha_grid / huber_delta / clip_sigma`；三者均禁止在 Crypto 时序路径使用；`validate_linear_fold_model` 放宽 `selected_alpha >= 0.0`（统计模式写 `0.0`，`FoldSummary.selected_alpha` 为 `None`）。
- **零参数模型**。`equal_rank` 与 `winsor_zscore` 的有效配置保留预处理、裁剪、采样、平滑、逐列转换及最低有效特征比例，忽略不参与训练的窗口和标签参数。

### 9.2 CLI 快捷用法（`--model-type`）

```bash
# 等权截面秩（全 Segment 每日输出，零训练窗消耗）
qsuite combine run --factor-set "$SET_ID" --model-type equal_rank \
  --overrides '{"target_name":"eq_rank_100f","signal_ema_halflife":3.0}' --wait --json

# 自定义 2.5σ 去极值标准化等权
qsuite combine run --factor-set "$SET_ID" --model-type winsor_zscore \
  --overrides '{"target_name":"wz_2p5","linear":{"clip_sigma":2.5,"min_valid_feature_ratio":0.5}}' --wait --json

# 无前视滚动 IC-IR 加权（默认 non_negative=true, valid_window=0）
qsuite combine run --factor-set "$SET_ID" --model-type ic_ir_linear \
  --overrides '{"target_name":"icir_s03","train_window":240,"retrain_every":20,"label_horizon":5,"preprocess":"cs_rank","linear":{"shrinkage":0.3}}' --wait --json

# Ridge 快捷入口
qsuite combine run --factor-set "$SET_ID" --model-type ridge \
  --overrides '{"target_name":"ridge_nn_a10","train_window":240,"valid_window":40,"retrain_every":20,"linear":{"alpha":10.0,"non_negative":true}}' --wait --json
```

---

## 10. 固定权重多腿元合成（`fixed_weights`，`PROTOCOL_VERSION = 52`）

> 本节记录 Item 174 多腿元合成扩展：协议版本由 `51` 升级至 **`52`**，**零 SQLite Schema 迁移**（保持 `CURRENT_DB_VERSION = 40`，复用 `factors.kind = 'linear'`、`source = 'combine'`、`factor_combine_specs`、`study_combine_runs` 与 CAS v3）。

### 10.1 核心契约与语义

- **输入腿（异构多腿）**：支持 Study 内任意 `2..=256` 个已评估/已采纳因子或模型（`kind ∈ {'expr', 'lgbm', 'linear', 'gru'}`），不依赖 `--factor-set`（`factor_set_id = NULL`）。通过 `linear.weights: BTreeMap<i64, f64>` 显式指定正有限权重，服务端自动按 `w_i / sum(w)` 归一化并纳入 `canonical_dedup_key` 与 `combo_hash`（使等比例权重如 `{1: 0.5, 2: 0.5}` 与 `{1: 1.0, 2: 1.0}` 精确判重）。
- **零训练因果截面融合**：`is_zero_param_linear()` 包含 `FixedWeights`（`required_history_days = 0`，单全段 Fold）。每个交易日在 `view.mask()` 内对每条腿独立做截面预处理（`preprocess ∈ {cs_zscore, cs_rank}`，默认 `cs_zscore`，`clip_sigma` 仅 `cs_zscore` 合法、默认 `3.0`），按 `missing_policy` 融合：
  - `zero_fill`（默认，兼容既有 CAS v3 `LinearFoldModel`）：缺失腿贡献 `0`，按归一化权重线性求和；
  - `renormalize`：当某标的当日仅部分腿有效且有效权重和 `> 0` 时，按有效腿权重重归一化融合（全腿均 NaN 时输出 NaN）。
- **可选后处理**：支持可选 `post_neutralize`（默认关闭，保留原生路线）与 `signal_ema_halflife`；禁止 `alpha_grid` / `huber_delta` / `time_decay_halflife` / `non_negative` / `shrinkage` / `extra_factor_ids` / `ts_zscore_factor_ids` / `ts_zscore` / `vol_scaled_return`，仅支持 `cn_a` 市场。
- **防环与嵌套深度上限**：`MAX_COMBINE_DEPTH = 4`；入队校验、源解析（`load_factor_source_spec_in`）、打包（`pack_wire_factor_source`）及 `qworker` 推理全链路强制校验无环且嵌套深度 `≤ 4`。
- **血缘水印继承与终态硬锁**：`lgbm::register` 统一继承 `max(parent.discovery_end_date)` 写入 `factors.discovery_end_date`，保障多级元合成水印传递闭包；复用 `POST /api/studies/{target}/combine-runs`（及 `/dry-run`）自动继承 Study 级 `fee_bps` 评估/复用、RBAC 白名单与 PR #253 已完结/作废 Study `409` 只读硬锁。
- **全算力面消费**：`RunCombineRequest` / `EvalCombineRequest` / `WireFactorSource::Combine` 携带可选 `leg_sources` 与二进制 `blobs` 附件，使 `RunCombine`、`EvalCombine`、`Backtest`、`ScoreExport`、`FactorCorr` 与 `rolling_continuation` 的 `SegmentEval`（按拓扑序先续滚基础模型再评元合成）原生消费多腿元合成因子。

### 10.2 CLI / HTTP / `/api/capabilities` 契约

```bash
# 固定权重多腿元合成（支持混合 expr / lgbm / linear / gru 因子 ID）
qsuite combine run --model-type fixed_weights \
  --factors 101,205,309 --weights 0.5,0.3,0.2 \
  --preprocess cs_zscore --missing-policy renormalize \
  --name meta_blend_v1 --wait --json

# 等价干跑校验（可配合 --overrides 启用 post_neutralize 等）
qsuite combine run --model-type fixed_weights \
  --factors 101,205 --weights 1,1 --preprocess cs_rank \
  --missing-policy zero_fill --dry-run --json
```

- `GET /api/capabilities` 在 `combine.linear_methods` 暴露 `"fixed_weights"`，并在 `combine.fixed_weights` 暴露 `{ preprocesses: ["cs_zscore", "cs_rank"], missing_policies: ["zero_fill", "renormalize"], allowed_input_kinds: ["expr", "lgbm", "linear", "gru"], max_combine_depth: 4 }`。
