# 截面统计与滚动样本语义

本文档定义 `qsuite-factor`、`qsuite-eval`、`qsuite-combine`、`qsuite-gru` 以及离线对账工具 `tools/jq_reconcile` 共同遵循的单一权威口径。本轮不保留 v1/v2 双轨数值分支或协议/存储兼容层，通过升级派生缓存版本键使旧缓存自然失效重算。

## 截面统计（`qsuite_factor::stats`）

所有引擎共享 `crates/qsuite-factor/src/stats.rs` 中的统计原语与 `RankSorter` 基数排序：

| 统计项 | 权威口径 | 说明 |
| --- | --- | --- |
| 偶数中位数 | `a.midpoint(b)` | `median_in_place` / `median_sorted` 统一采用无溢出中点舍入，覆盖表达式、评测、LightGBM、GRU |
| MAD 缩尾 | `MAD > 1e-12` 才裁剪 | `MAD <= 1e-12` 时跳过缩尾（不再把整截面压成中位数），否则裁剪至 `med ± 3 × 1.4826 × MAD` |
| `cs_zscore` 标准差 | 最大绝对值缩放 + 总体标准差（分母 `n`） | 先取 `s = max(max(|x|), 1e-12)`，在 `x / s` 上求均值与总体标准差 `σ`；若 `σ × s <= 1e-12`（含单点与常量）输出 `0.0`，否则输出 `(x / s - μ) / σ` |
| `cs_rank` 表达式算子 | `[0, 1]`，单点 `NaN` | `RankSorter` 稳定序，并列取区间 `[a, b]` 中点除以 `n - 1`，`-0.0` 与 `+0.0` 并列 |
| 模型特征 `FeaturePreprocess::CsRank` 与标签 `LabelMode::CsRank` | `[-0.5, 0.5]`（`unit_rank - 0.5`） | 特征单点输出 `0.0`，标签少于 2 项跳日；保持已归档 `cs_rank` 模型零中心输入语义且利于 GRU 训练 |

设计取舍：保留表达式 DSL `cs_rank` 为 `[0, 1]`、模型预处理与排名标签为 `[-0.5, 0.5]`，两者底层复用同一 `rank_unit_sorted` / `rank_empirical_unit`，仅在模型层统一减 `0.5`，避免既有归档 `cs_rank` 模型推理输入整体偏移 `+0.5`。

## Walk-Forward 时间轴与标签（`qsuite_combine::schedule` / `fill_forward_label_row`）

交易日采用零基下标与左闭右开区间，观察日 `d` 的 `H` 日远期标签为 `P[d+1+H] / P[d+1] - 1`（两个执行价须有限且为正）。`E = embargo_days` 默认为 `H + 1` 且禁止更小。

`qsuite-combine` 与 `qsuite-gru` 统一调用 `qsuite_combine::schedule`（严格 `E` 天间隔，已移除旧 `schedule_strict` 与 `embargo - 1` 分叉）：

- 预测区间：`[p, min(p + R, N))`
- 存在验证集（`V > 0`）：验证为 `[p - E - V, p - E)`，训练右界 `b = p - 2E - V`
- 无验证集（`V = 0`）：`b = p - E`
- 滚动训练 `[b - W, b)`，扩展训练 `[0, b)`
- 最后一行训练/验证样本的标签落点严格早于下一阶段起点。例如 `H=5, E=6, W=480, V=60` 时，首折 `p=552`：训练 `[0, 480)`、验证 `[486, 546)`（最后标签落在 `551`）；无验证时 `p=486`、训练 `[0, 480)`（最后标签落在 `485`）。

远期标签统一复用 `qsuite_combine::fill_forward_label_row`，消除 `qsuite-gru` 中的重复实现。

## 基础可投资池与 `sample_filter` 分层

`qsuite_factor::is_base_investable` 与 `fill_base_investable_row` 定义唯一基础可投资谓词（缺失状态或 `AdjVolume` 一律闭锁排除）：

- `mask.get(row, col) == true`
- `risk_status == Some(RiskStatus::Normal)`
- `trade_status == Some(TradeStatus::Trading)`
- `adj_volume` 存在、有限且 `> 0.0`
- `delist_date.is_none_or(|d| date < d)`

`qsuite-combine`（通过 `combine_fields` 强制加载 `AdjVolume`）、`qsuite-gru`（`FeatureGrid`、`RollingFeatureWindow`、`train_checked`）与 `qsuite-data-engine::DataView::sample_pool` 均先应用同一基础可投资掩码，再与 `#61` 的显式 `sample_filter` 取交集。`sample_filter` 不得放宽基础条件（即使 `exclude_suspended: false` 或 `exclude_st: false`）。`exclude_entry_limit_up` 仍仅作用于训练与验证标签。

## 离线对账同步与缓存失效键

- `tools/jq_reconcile/factor_core.py`：`mad_clip` 在 `MAD <= 1e-12` 时跳过裁剪；`cs_zscore` 采用最大绝对值缩放、总体分母 `n` 与 `std * scale <= 1e-12 -> 0.0`，保持与 Rust 引擎数值等价（Python 3.6 语法兼容）。
- 受影响的派生缓存/配置哈希已升级版本键，旧缓存自动失效重算：
  - `qsuite-eval`: `eval_v2 -> eval_v3`、`panel_v2`、`fp_v2`
  - `qsuite-combine`: `combine_v2 -> combine_v3`
  - `qsuite-factor-types`: `gru_v2 -> gru_v3`
  - `qsuite-worker-proto` (`BacktestSignalKey`): `expr:v1 -> expr:v2`、`lgbm:v2 -> lgbm:v3`、`gru:v2 -> gru:v3`

## 历史数据可读性与升级过渡

- 已入库的历史评测报表、组合模型与 GRU 归档记录保持原样可读，无需数据库迁移。
- **升级过渡要求**：部署本变更前，应先暂停或排空处于半程状态的 LGBM 组合训练任务，避免跨版本切折口径（`embargo - 1` → 严格 `embargo`）混入同一运行上下文。
