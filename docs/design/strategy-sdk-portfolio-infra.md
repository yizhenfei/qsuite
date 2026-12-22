# 策略 SDK 组合执行基建模块（`qsuite_strategy_sdk::portfolio`）

## 1. 背景与目标

`mf5d_risk_rebalance` 等多因子策略在缺乏标准组合执行基建时，将选股过滤、缓冲带续持、反波动率配权、多袖合并、错峰账本与三段式下单全部手写进策略源码（1,670 行），并曾踩出两个真实缺陷：
1. 字母序下单导致的 `InsufficientCash` 拒单；
2. 绝对死区 `deadband_bps=100` 误跳过大量小权重调仓/新开仓，造成组合长期空置。

本设计在既有 `qsuite-strategy-sdk`（ABI v5）零浮点 `TrancheBook` 与 `rebalance_target_weights_bps` 基础上，补齐标准可选组合执行基建模块，不触碰 `ffi.rs` 及任何 `#[repr(C)]` 结构（保持 `ABI_VERSION = 5` 与 `LAYOUT_HASH` 完全不变）。

## 2. 模块组织与分层设计

```text
crates/qsuite-strategy-sdk/src/
  ├── stats.rs               (+ daily_return_vol, inv_vol_weights_bps 无量纲统计纯函数)
  ├── context.rs             (为阶段上下文暴露 pub(crate) raw_ref / raw_mut 桥接)
  ├── portfolio.rs           (PortfolioReadContext / PortfolioTradeContext, TrancheBook/StaggeredWeightBook 扩展, Deadband, RebalancePolicy, ThreePassExecutor, rebalance_target_weights_bps)
  └── portfolio/
        ├── filter.rs        (PoolFilter, LockedPositions, TopKBufferConfig, SelectionResult, select_topk_with_buffer, ranked_factor_symbols)
        └── allocate.rs      (WeightAllocator, InvVolConfig, MergedWeights, merge_sleeves, merge_equity_and_etf)
```

### Design Rationale

- **零新增浮点白名单豁免**：`scripts/check-invariants.py` 仅允许 `stats.rs`（无量纲风险统计）与 `types.rs::{to_f64, funding_rate_opt}` 使用浮点算术。因此 `portfolio.rs`、`portfolio/filter.rs` 与 `portfolio/allocate.rs` 全程使用 `i64`/`i128` 定点整数与 `bps`（万分比）运算，仅 `WeightAllocator::InvVol` 委托调用 `stats::daily_return_vol` 与 `stats::inv_vol_weights_bps`。
- **阶段自适应与编译期无前视兼容**：通过 `PortfolioReadContext` 与 `PortfolioTradeContext` 适配 `BeforeTradingContext`、`BarOpenContext`、`BarCloseContext`（及 `MockContext` / `StrategyContext`），策略无需手写 `.as_raw_mut()`；选股价格、流通市值与涨跌停锁仓检测均按 `TradingPhase` 自动选用合法字段。
- **不侵入择时/因子逻辑**：模块只负责过滤、选股、配权、错峰与现金安全三段式执行，不含任何择时指标、因子打分或风险预算决策。
- **与避险 ETF 原生协同**：`ThreePassExecutor::execute_with_etf` 强校验 `stock_sum + etf_sum + locked_bps <= max_total_weight_bps` 且标的零重叠，合并为单一目标权重表并支持分资产死区（股票默认 `Deadband::RelativePct(20)` + 新开仓豁免，ETF 默认 `Deadband::Bps(50)`），统一走 Pass 1 清仓 → Pass 2 减仓 → Pass 3 资金封顶按比例买入。

## 3. 核心 API 契约

1. **`stats.rs`**：
   - `daily_return_vol(bars: &[HistoryBar], min_obs: usize) -> Option<f64>`：非年化样本日收益波动率（`ddof=1`）。
   - `inv_vol_weights_bps(daily_vols: &[Option<f64>], total_bps: i32, clip_min: f64, clip_max: f64, floor_sigma: f64) -> Option<Vec<i32>>`：中位数回退（全缺回退 `0.025`）、下限保护 `floor_sigma`、相对均值截断 `[clip_min, clip_max]`，向下取整归一化保证总和 `<= total_bps`。
2. **`portfolio/filter.rs`**：
   - `is_limit_up_locked(bar, phase)` / `is_limit_down_locked(bar, phase)` / `is_position_locked(pos, bar, phase)`。
   - `LockedPositions::scan(ctx, security_type: Option<SecurityType>)`：汇总 `held`、`locked`、`locked_bps` 与 `locked_sector_counts`。
   - `PoolFilter`：支持 `security_type`（默认 `Some(SecurityType::Stock)`）、`min_list_days`（默认 `60`）、`min_avg_amount`（整数交叉乘法免除误差）、`min_circ_cap`（盘前/开盘取 `prev_circulating_market_cap`，收盘取当日市值）、`min_price`、`exclude_star`、`exclude_chinext`、`exclude_st`、`exclude_suspended`。
   - `ranked_factor_symbols(rows: &[FactorView]) -> Vec<Symbol>`。
   - `select_topk_with_buffer(ctx, ranked, held, locked, locked_sector_counts, filter, config) -> StrategyResult<SelectionResult>`：二阶段惰性扫描（缓冲带保留已持仓 → 非涨停封板新股补齐 → 行业上限约束）。
3. **`portfolio/allocate.rs`**：
   - `WeightAllocator::{Equal, InvVol(InvVolConfig)}`、`allocate_bps`。
   - `merge_sleeves(sleeves, max_total_bps) -> StrategyResult<MergedWeights>`（统计 `overlap_count` 并整数等比缩放）。
   - `merge_equity_and_etf(stock_weights, etf_weights, locked_bps, max_total_weight_bps) -> StrategyResult<BTreeMap<Symbol, i32>>`（严格校验预算上限与零重叠）。
4. **`portfolio.rs`**：
   - `pub type StaggeredWeightBook = TrancheBook;` 及 `current_slot_symbols()`、`target_weights_bps_with_locked(locked, locked_bps, max_total_bps)`。
   - `Deadband::{Bps(i32), RelativePct(u16), RelativePctMinBps { pct, min_bps }}`（`i128` 零浮点判定）。
   - `RebalancePolicy` 向后兼容扩展：`deadband: Option<Deadband>`、`etf_deadband: Option<Deadband>`、`skip_deadband_on_entry: bool`（默认 `false` 保持既有调用方语义不变）。
   - `ThreePassExecutor`（默认股票 `RelativePct(20)`、ETF `Bps(50)`、`skip_deadband_on_entry = true`）：提供 `execute` 与 `execute_with_etf`。

## 4. 嵌入式 SDK 同步与验证范围

- 同步将 `src/portfolio/filter.rs` 与 `src/portfolio/allocate.rs` 注册至 `EMBEDDED_STRATEGY_SDK_FILES`（`crates/qsuite-factor-types/src/backtest.rs`）及 `bins/qsuite/tests/remote.rs`。
- `qsuite-strategy-sdk` 单元测试覆盖 `stats.rs`、`filter.rs`、`allocate.rs`、`StaggeredWeightBook`、`Deadband` 与 `ThreePassExecutor`。
- `qsuite-strategy-compiler` 离线编译冒烟测试验证嵌入式 SDK 全部新类型与方法可正常编译。
- `qsuite-backtest` 端到端回测测试验证「选股过滤 + 反波动率 + 错峰账本 + 股票/避险 ETF 协同三段式执行」零 `InsufficientCash` 且 `ABI_VERSION == 5`。
