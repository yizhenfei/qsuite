mod allocate;
mod attribution;
mod filter;

pub use allocate::*;
pub use attribution::*;
pub use filter::*;

use crate::context::{
    BarCloseContext, BarOpenContext, BeforeTradingContext, StrategyContext, StrategyResult,
    TradingContext,
};
use crate::types::{
    BarView, Currency, Money, OrderId, OrderRequest, OrderType, Price, Qty, SdkError, SecurityType,
    Side, SubPortfolioKind, Symbol, TradeStatus, TradingPhase, round_buy_qty,
};
use std::collections::{BTreeMap, BTreeSet};

/// 组合构建模块只读上下文桥接（自动兼容各交易阶段上下文与原始 `StrategyContext`）。
///
/// 仅暴露单个内部桥接方法，避免与 `StrategyContext` / `BaseContext` 的同名方法在 `use qsuite_strategy_sdk::*` 下产生歧义。
pub trait PortfolioReadContext {
    fn as_portfolio_reader(&self) -> &dyn StrategyContext;
}

impl<T: StrategyContext> PortfolioReadContext for T {
    fn as_portfolio_reader(&self) -> &dyn StrategyContext {
        self
    }
}

impl PortfolioReadContext for dyn StrategyContext + '_ {
    fn as_portfolio_reader(&self) -> &dyn StrategyContext {
        self
    }
}

/// 组合三段式调仓执行上下文桥接（自动兼容可下单阶段上下文与 `MockContext` / `StrategyContext`）。
pub trait PortfolioTradeContext {
    fn exec_rebalance(
        &mut self,
        target_weights_bps: &BTreeMap<Symbol, i32>,
        policy: &RebalancePolicy,
    ) -> StrategyResult<RebalanceReport>;
}

impl<T: StrategyContext + ?Sized> PortfolioTradeContext for T {
    fn exec_rebalance(
        &mut self,
        target_weights_bps: &BTreeMap<Symbol, i32>,
        policy: &RebalancePolicy,
    ) -> StrategyResult<RebalanceReport> {
        rebalance_target_weights_bps(self, target_weights_bps, policy)
    }
}

macro_rules! impl_portfolio_trade_ctx {
    ($name:ident) => {
        impl PortfolioTradeContext for $name<'_> {
            fn exec_rebalance(
                &mut self,
                target_weights_bps: &BTreeMap<Symbol, i32>,
                policy: &RebalancePolicy,
            ) -> StrategyResult<RebalanceReport> {
                TradingContext::rebalance_target_weights_bps(self, target_weights_bps, policy)
            }
        }
    };
}

impl_portfolio_trade_ctx!(BeforeTradingContext);
impl_portfolio_trade_ctx!(BarOpenContext);
impl_portfolio_trade_ctx!(BarCloseContext);

/// 错峰多子桶权重账本别名（与 [`TrancheBook`] 完全等价）。
pub type StaggeredWeightBook = TrancheBook;
/// 滚动多子桶权重账本别名（与 [`TrancheBook`] 完全等价）。
pub type RollingWeightBook = TrancheBook;
/// 冷启动/预热分母模式别名（与 [`TrancheWarmupMode`] 完全等价）。
pub type ColdStartMode = TrancheWarmupMode;

/// 零浮点权重调仓死区规则。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deadband {
    /// 绝对权重死区（bps）：`|target - current| <= bps` 跳过。
    Bps(i32),
    /// 相对目标权重死区（百分比，如 `20` 表示 ±20%）：`|target - current| * 100 <= target * pct` 跳过。
    RelativePct(u16),
    /// 相对死区附加最小绝对下限：`max(min_bps, target * pct / 100)`。
    RelativePctMinBps { pct: u16, min_bps: i32 },
    /// 有符号双向相对死区（以 `max(|current|, |target|)` 为基准）：不跳过清仓与跨零轴翻仓。
    RelativeBps { rel_bps: i32, min_bps: i32 },
}

impl Deadband {
    pub fn validate(self) -> StrategyResult<()> {
        match self {
            Self::Bps(bps) if bps < 0 => Err(format!("negative deadband bps: {bps}")),
            Self::RelativePct(pct) if pct > 100 => {
                Err(format!("relative deadband pct {pct} outside 0..=100"))
            }
            Self::RelativePctMinBps { pct, min_bps } if pct > 100 || min_bps < 0 => Err(format!(
                "invalid RelativePctMinBps deadband: pct={pct}, min_bps={min_bps}"
            )),
            Self::RelativeBps { rel_bps, min_bps }
                if !(0..=10_000).contains(&rel_bps) || min_bps < 0 =>
            {
                Err(format!(
                    "invalid RelativeBps deadband: rel_bps={rel_bps}, min_bps={min_bps}"
                ))
            }
            _ => Ok(()),
        }
    }

    pub fn should_skip(self, current_bps: i32, target_bps: i32) -> bool {
        let diff = i128::from((i64::from(target_bps) - i64::from(current_bps)).abs());
        match self {
            Self::Bps(bps) => diff <= i128::from(bps),
            Self::RelativePct(pct) => {
                target_bps > 0 && diff * 100 <= i128::from(target_bps) * i128::from(pct)
            }
            Self::RelativePctMinBps { pct, min_bps } => {
                diff <= i128::from(min_bps)
                    || (target_bps > 0 && diff * 100 <= i128::from(target_bps) * i128::from(pct))
            }
            Self::RelativeBps { rel_bps, min_bps } => {
                if (target_bps == 0 && current_bps != 0)
                    || (i64::from(current_bps) * i64::from(target_bps) < 0)
                {
                    return false;
                }
                let base = i128::from(
                    i64::from(current_bps)
                        .abs()
                        .max(i64::from(target_bps).abs()),
                );
                let threshold = (base * i128::from(rel_bps) / BPS_DENOM).max(i128::from(min_bps));
                diff <= threshold
            }
        }
    }
}

const BPS_DENOM: i128 = 10_000;
const MAX_WEIGHT_BPS: i32 = 10_000;
const MAX_COST_BUFFER_BPS: i32 = 5_000;
const DEFAULT_DEADBAND_BPS: i32 = 50;
const DEFAULT_MAX_TOTAL_WEIGHT_BPS: i32 = 9_900;
const DEFAULT_COST_BUFFER_BPS: i32 = 50;

/// 预热期内多子桶权重分母策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TrancheWarmupMode {
    /// 立即满仓：按当前已推入的活跃子桶数 `k` 取均值（默认）。
    #[default]
    Immediate,
    /// 线性建仓：固定按容量 `N` 取均值，未填满期间自然保留 `(N - k) / N` 现金。
    RampIn,
}

/// 零浮点多子桶环形目标权重账本。
///
/// 维护最多 `N` 个子桶的单期目标权重（单位：万分比 `bps`，每桶权重和 `<= 10_000`）。
/// 输出合成目标权重时统一采用整数向下取整（floor），确保总权重严格不超过 `10_000 bps`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrancheBook {
    buckets: Vec<BTreeMap<Symbol, i32>>,
    cursor: usize,
    filled: usize,
    warmup_mode: TrancheWarmupMode,
    allow_short: bool,
    max_gross_bps: Option<i32>,
}

impl TrancheBook {
    /// 创建容量为 `capacity` 的子桶账本，默认使用 [`TrancheWarmupMode::Immediate`]。
    pub fn new(capacity: usize) -> Self {
        Self::with_warmup_mode(capacity, TrancheWarmupMode::Immediate)
    }

    /// 创建指定预热模式的子桶账本。
    pub fn with_warmup_mode(capacity: usize, warmup_mode: TrancheWarmupMode) -> Self {
        assert!(capacity >= 1, "tranche book capacity must be >= 1");
        Self {
            buckets: vec![BTreeMap::new(); capacity],
            cursor: 0,
            filled: 0,
            warmup_mode,
            allow_short: false,
            max_gross_bps: None,
        }
    }

    /// 创建支持多空有符号双向权重的子桶账本。
    pub fn new_signed(capacity: usize, max_gross_bps: i32) -> Self {
        Self::with_signed_warmup(capacity, TrancheWarmupMode::Immediate, max_gross_bps)
    }

    /// 创建指定预热模式与总敞口上限的有符号双向子桶账本。
    pub fn with_signed_warmup(
        capacity: usize,
        warmup_mode: TrancheWarmupMode,
        max_gross_bps: i32,
    ) -> Self {
        assert!(capacity >= 1, "tranche book capacity must be >= 1");
        assert!(max_gross_bps >= 0, "max_gross_bps must be >= 0");
        Self {
            buckets: vec![BTreeMap::new(); capacity],
            cursor: 0,
            filled: 0,
            warmup_mode,
            allow_short: true,
            max_gross_bps: Some(max_gross_bps),
        }
    }

    /// 推入新一期单桶目标权重，覆盖环形缓冲区中最旧的子桶。
    pub fn push_tranche(&mut self, weights_bps: BTreeMap<Symbol, i32>) -> StrategyResult<()> {
        let mut total: i64 = 0;
        let mut clean = BTreeMap::new();
        for (sym, w) in weights_bps {
            if w < 0 {
                return Err(format!("negative tranche weight for {sym}: {w} bps"));
            }
            total = total
                .checked_add(i64::from(w))
                .ok_or_else(|| "tranche weight sum overflow".to_owned())?;
            if total > i64::from(MAX_WEIGHT_BPS) {
                return Err(format!(
                    "tranche weight sum {total} bps exceeds {MAX_WEIGHT_BPS} bps"
                ));
            }
            if w > 0 {
                clean.insert(sym, w);
            }
        }
        self.buckets[self.cursor] = clean;
        self.cursor = (self.cursor + 1) % self.buckets.len();
        if self.filled < self.buckets.len() {
            self.filled += 1;
        }
        Ok(())
    }

    /// 推入新一期有符号（可多可空）子桶权重，按总绝对敞口 `sum(|w_i|) <= max_gross_bps` 校验。
    pub fn push_signed_tranche(
        &mut self,
        weights_bps: BTreeMap<Symbol, i32>,
    ) -> StrategyResult<()> {
        let cap = i64::from(self.max_gross_bps.unwrap_or(MAX_WEIGHT_BPS));
        let mut gross: i64 = 0;
        let mut clean = BTreeMap::new();
        for (sym, w) in weights_bps {
            if w == 0 {
                continue;
            }
            gross = gross
                .checked_add(i64::from(w).abs())
                .ok_or_else(|| "signed tranche gross weight overflow".to_owned())?;
            if gross > cap {
                return Err(format!(
                    "signed tranche gross weight {gross} bps exceeds max_gross_bps {cap} bps"
                ));
            }
            clean.insert(sym, w);
        }
        self.buckets[self.cursor] = clean;
        self.cursor = (self.cursor + 1) % self.buckets.len();
        if self.filled < self.buckets.len() {
            self.filled += 1;
        }
        Ok(())
    }

    /// 推入新一期子桶权重并立即返回融合后的目标权重表。
    pub fn push_and_blend(
        &mut self,
        weights_bps: BTreeMap<Symbol, i32>,
    ) -> StrategyResult<BTreeMap<Symbol, i32>> {
        if self.allow_short {
            self.push_signed_tranche(weights_bps)?;
        } else {
            self.push_tranche(weights_bps)?;
        }
        Ok(self.target_weights_bps())
    }

    /// 计算当前各标的合成目标权重（bps）。
    pub fn target_weights_bps(&self) -> BTreeMap<Symbol, i32> {
        if self.filled == 0 {
            return BTreeMap::new();
        }
        let denom = match self.warmup_mode {
            TrancheWarmupMode::Immediate => self.filled as i128,
            TrancheWarmupMode::RampIn => self.buckets.len() as i128,
        };
        let mut sums: BTreeMap<Symbol, i128> = BTreeMap::new();
        for bucket in &self.buckets[..self.filled] {
            for (&sym, &w) in bucket {
                *sums.entry(sym).or_insert(0) += i128::from(w);
            }
        }
        let mut out = BTreeMap::new();
        let mut gross: i128 = 0;
        for (sym, sum) in sums {
            let avg = (sum / denom) as i32;
            if self.allow_short {
                if avg != 0 {
                    gross += i128::from(avg).abs();
                    out.insert(sym, avg);
                }
            } else if avg > 0 {
                out.insert(sym, avg);
            }
        }
        if self.allow_short
            && let Some(cap) = self.max_gross_bps
            && gross > i128::from(cap)
            && gross > 0
        {
            let cap_i = i128::from(cap);
            for v in out.values_mut() {
                *v = ((i128::from(*v) * cap_i) / gross) as i32;
            }
            out.retain(|_, v| *v != 0);
        }
        out
    }

    pub fn len(&self) -> usize {
        self.filled
    }

    pub fn is_empty(&self) -> bool {
        self.filled == 0
    }

    pub fn capacity(&self) -> usize {
        self.buckets.len()
    }

    pub fn is_full(&self) -> bool {
        self.filled == self.buckets.len()
    }

    pub fn warmup_mode(&self) -> TrancheWarmupMode {
        self.warmup_mode
    }

    pub fn clear(&mut self) {
        for bucket in &mut self.buckets {
            bucket.clear();
        }
        self.cursor = 0;
        self.filled = 0;
    }

    /// 返回即将被下一次 `push_tranche` 覆盖的子桶内标的集合，供错峰策略作为缓冲带 `held` 输入。
    pub fn current_slot_symbols(&self) -> BTreeSet<Symbol> {
        self.buckets[self.cursor].keys().copied().collect()
    }

    /// 计算剔除锁仓标的并按可用预算 `(max_total_bps - locked_bps).max(0)` 等比缩放后的目标权重（bps）。
    pub fn target_weights_bps_with_locked(
        &self,
        locked: &BTreeSet<Symbol>,
        locked_bps: i32,
        max_total_bps: i32,
    ) -> BTreeMap<Symbol, i32> {
        let mut weights: BTreeMap<Symbol, i32> = self
            .target_weights_bps()
            .into_iter()
            .filter(|(sym, w)| *w > 0 && !locked.contains(sym))
            .collect();
        let avail = max_total_bps.saturating_sub(locked_bps.max(0)).max(0);
        if avail == 0 {
            return BTreeMap::new();
        }
        let sum: i128 = weights.values().map(|&w| i128::from(w)).sum();
        if sum > i128::from(avail) && sum > 0 {
            for v in weights.values_mut() {
                *v = ((i128::from(*v) * i128::from(avail)) / sum) as i32;
            }
            weights.retain(|_, v| *v > 0);
        }
        weights
    }
}

/// 三段式现金安全调仓策略参数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalancePolicy {
    /// 权重偏离死区（bps）：`|current - target| <= deadband_bps` 的持仓不调仓。
    pub deadband_bps: i32,
    /// 可选结构化死区规则；`Some` 时覆盖 `deadband_bps`。
    pub deadband: Option<Deadband>,
    /// 可选避险 ETF 专属死区规则（命中 `SecurityType::Etf` 时生效）。
    pub etf_deadband: Option<Deadband>,
    /// 新开仓（当前持仓为 0）是否豁免死区限制（默认 `false` 保持既有调用方语义不变；[`ThreePassExecutor`] 默认开启）。
    pub skip_deadband_on_entry: bool,
    /// 目标总权重上限（bps），默认 `9_900` 预留 `1%` 资金缓冲。
    pub max_total_weight_bps: i32,
    /// 卖出折价与买入溢价的双侧成本安全垫（bps），默认 `50`。
    pub cost_buffer_bps: i32,
    /// 单笔最小手续费预留；`None` 时 CNY 账户默认预留 `5.0000 CNY`，其余币种为 `0`。
    pub min_order_fee_reserve: Option<Money>,
    /// 是否允许多空有符号目标权重与先平后开翻仓（默认 `false` 保持纯多头语义）。
    pub allow_short: bool,
    /// 可选总杠杆/毛敞口上限（bps，如 `20_000` 表示 2.0x）。
    pub max_leverage_bps: Option<i32>,
    /// `on_bar_close` 阶段下是否将隔夜解锁后的 `total_qty` 视作可卖数量（默认 `false`）。
    pub include_overnight_unlock: bool,
    /// 指定调仓目标子账户索引；`None` 时单账户沿用 `ctx.account()`，多子账户默认选用 `Stock` 子账户。
    pub subportfolio_index: Option<usize>,
    /// 委托类型，默认市价单。
    pub order_type: OrderType,
    /// 委托标签原始字节。
    pub tag: [u8; 32],
    /// 委托标签有效字节长度。
    pub tag_len: u8,
}

impl Default for RebalancePolicy {
    fn default() -> Self {
        Self {
            deadband_bps: DEFAULT_DEADBAND_BPS,
            deadband: None,
            etf_deadband: None,
            skip_deadband_on_entry: false,
            max_total_weight_bps: DEFAULT_MAX_TOTAL_WEIGHT_BPS,
            cost_buffer_bps: DEFAULT_COST_BUFFER_BPS,
            min_order_fee_reserve: None,
            allow_short: false,
            max_leverage_bps: None,
            include_overnight_unlock: false,
            subportfolio_index: None,
            order_type: OrderType::Market,
            tag: [0; 32],
            tag_len: 0,
        }
    }
}

impl RebalancePolicy {
    pub fn with_deadband_bps(mut self, deadband_bps: i32) -> Self {
        self.deadband_bps = deadband_bps;
        self.deadband = None;
        self
    }

    pub fn with_deadband(mut self, deadband: Deadband) -> Self {
        self.deadband = Some(deadband);
        self
    }

    pub fn with_etf_deadband(mut self, etf_deadband: Deadband) -> Self {
        self.etf_deadband = Some(etf_deadband);
        self
    }

    pub fn with_skip_deadband_on_entry(mut self, skip: bool) -> Self {
        self.skip_deadband_on_entry = skip;
        self
    }

    pub fn with_max_total_weight_bps(mut self, max_total_weight_bps: i32) -> Self {
        self.max_total_weight_bps = max_total_weight_bps;
        self
    }

    pub fn with_cost_buffer_bps(mut self, cost_buffer_bps: i32) -> Self {
        self.cost_buffer_bps = cost_buffer_bps;
        self
    }

    pub fn with_min_order_fee_reserve(mut self, reserve: Money) -> Self {
        self.min_order_fee_reserve = Some(reserve);
        self
    }

    pub fn with_allow_short(mut self, allow_short: bool) -> Self {
        self.allow_short = allow_short;
        self
    }

    pub fn with_max_leverage_bps(mut self, max_leverage_bps: i32) -> Self {
        self.max_leverage_bps = Some(max_leverage_bps);
        self
    }

    pub fn with_include_overnight_unlock(mut self, include: bool) -> Self {
        self.include_overnight_unlock = include;
        self
    }

    pub fn with_subportfolio_index(mut self, index: usize) -> Self {
        self.subportfolio_index = Some(index);
        self
    }

    pub fn with_order_type(mut self, order_type: OrderType) -> Self {
        self.order_type = order_type;
        self
    }

    pub fn with_tag(mut self, tag: &str) -> Self {
        self.tag = [0; 32];
        let src = tag.as_bytes();
        let len = src.len().min(32);
        self.tag[..len].copy_from_slice(&src[..len]);
        self.tag_len = len as u8;
        self
    }

    pub fn tag_str(&self) -> &str {
        std::str::from_utf8(&self.tag[..usize::from(self.tag_len)]).unwrap_or("")
    }
}

/// 三段式调仓执行摘要。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebalanceReport {
    pub exited: usize,
    pub flipped: usize,
    pub trimmed: usize,
    pub bought: usize,
    pub skipped_deadband: usize,
    pub skipped_suspended_or_limit: usize,
    pub skipped_t1_locked: usize,
    pub scaled_buys: usize,
    pub estimated_sell_proceeds: Money,
    pub buy_budget: Money,
    pub orders: Vec<OrderId>,
}

fn phase_ref_price(bar: &BarView, phase: TradingPhase) -> Option<Price> {
    match phase {
        TradingPhase::OnBarOpen => bar
            .open_opt()
            .or_else(|| bar.pre_close_opt())
            .or_else(|| bar.close_opt()),
        TradingPhase::OnBarClose => bar
            .close_opt()
            .or_else(|| bar.open_opt())
            .or_else(|| bar.pre_close_opt()),
        TradingPhase::BeforeTrading => bar
            .pre_close_opt()
            .or_else(|| bar.close_opt())
            .or_else(|| bar.open_opt()),
        _ => bar.ref_price(),
    }
}

fn is_sell_blocked(bar: &BarView, phase: TradingPhase) -> bool {
    if bar.trade_status != TradeStatus::Trading {
        return true;
    }
    if phase == TradingPhase::OnBarOpen
        && bar.has_price_limit
        && let (Some(open), Some(limit_down)) = (bar.open_opt(), bar.limit_down_opt())
        && open.currency == limit_down.currency
        && open.checked_le(limit_down).unwrap_or(false)
    {
        return true;
    }
    false
}

fn is_buy_blocked(bar: &BarView, phase: TradingPhase) -> bool {
    if bar.trade_status != TradeStatus::Trading {
        return true;
    }
    if phase == TradingPhase::OnBarOpen
        && bar.has_price_limit
        && let (Some(open), Some(limit_up)) = (bar.open_opt(), bar.limit_up_opt())
        && open.currency == limit_up.currency
        && open.checked_ge(limit_up).unwrap_or(false)
    {
        return true;
    }
    false
}

fn align_money_to(value: Money, currency: Currency, scale: u8) -> Result<Money, SdkError> {
    if value.is_none() {
        return Err(SdkError::MissingValue);
    }
    if value.currency != currency {
        return Err(SdkError::CurrencyMismatch {
            lhs: value.currency,
            rhs: currency,
        });
    }
    value.rescale(scale)
}

fn money_mul_ratio_floor(value: Money, num: i128, den: i128) -> Result<Money, SdkError> {
    if value.is_none() {
        return Err(SdkError::MissingValue);
    }
    if den <= 0 {
        return Err(SdkError::DivisionByZero);
    }
    if num <= 0 || value.raw() <= 0 {
        return Ok(Money::zero(value.currency, value.scale));
    }
    let prod = i128::from(value.raw())
        .checked_mul(num)
        .ok_or(SdkError::Overflow)?;
    let floored = i64::try_from(prod / den).map_err(|_| SdkError::Overflow)?;
    Ok(Money::from_raw(floored, value.currency, value.scale))
}

fn money_mul_bps_ceil(value: Money, bps: i128) -> Result<Money, SdkError> {
    if value.is_none() {
        return Err(SdkError::MissingValue);
    }
    if bps <= 0 || value.raw() <= 0 {
        return Ok(Money::zero(value.currency, value.scale));
    }
    let prod = i128::from(value.raw())
        .checked_mul(bps)
        .ok_or(SdkError::Overflow)?;
    let ceiled = prod.checked_add(BPS_DENOM - 1).ok_or(SdkError::Overflow)? / BPS_DENOM;
    let out = i64::try_from(ceiled).map_err(|_| SdkError::Overflow)?;
    Ok(Money::from_raw(out, value.currency, value.scale))
}

fn value_to_bps_floor(value: Money, equity: Money) -> Result<i32, SdkError> {
    if value.is_none() || equity.is_none() {
        return Err(SdkError::MissingValue);
    }
    if !equity.is_positive() {
        return Err(SdkError::DivisionByZero);
    }
    if value.raw() <= 0 {
        return Ok(0);
    }
    let scale = value.scale.max(equity.scale);
    let v = value.rescale(scale)?;
    let e = equity.rescale(scale)?;
    let bps = i128::from(v.raw())
        .checked_mul(BPS_DENOM)
        .ok_or(SdkError::Overflow)?
        / i128::from(e.raw());
    Ok(bps.clamp(0, i128::from(i32::MAX)) as i32)
}

fn make_order(symbol: Symbol, side: Side, qty: Qty, policy: &RebalancePolicy) -> OrderRequest {
    let req = OrderRequest::new(symbol, side, qty, policy.order_type);
    if policy.tag_len > 0 {
        req.with_tag(policy.tag_str())
    } else {
        req
    }
}

fn estimate_sell_net(
    qty: Qty,
    ref_price: Price,
    currency: Currency,
    scale: u8,
    cost_buffer_bps: i128,
    fee_reserve: Money,
) -> Result<Money, SdkError> {
    let gross = align_money_to(ref_price.notional(qty)?, currency, scale)?;
    let after_buf = money_mul_ratio_floor(gross, BPS_DENOM - cost_buffer_bps, BPS_DENOM)?;
    if after_buf.raw() <= fee_reserve.raw() {
        Ok(Money::zero(currency, scale))
    } else {
        after_buf.checked_sub(fee_reserve)
    }
}

fn estimate_buy_gross_with_buffer(
    qty: Qty,
    ref_price: Price,
    currency: Currency,
    scale: u8,
    cost_buffer_bps: i128,
    fee_reserve: Money,
) -> Result<Money, SdkError> {
    let notional = align_money_to(ref_price.notional(qty)?, currency, scale)?;
    let with_buf = money_mul_bps_ceil(notional, BPS_DENOM + cost_buffer_bps)?;
    with_buf.checked_add(fee_reserve)
}

/// 按三段式现金安全顺序将组合调仓至目标权重（单位：万分比 `bps`）。
///
/// 执行顺序严格为：
/// 1. **非目标池持仓清仓**（按 `sellable_qty` 卖出，遵守 T+1）；
/// 2. **超配且超过死区的持仓减仓**（同样受 `sellable_qty` 限制）；
/// 3. **低配且超过死区的持仓买入**（可用资金 = 当前 `available_cash` + 预计卖出回笼净额，
///    按 `cost_buffer_bps` 与 `min_order_fee_reserve` 预留费用与滑点安全垫，超额时等比缩减）。
///
/// ## 回调时机与边界说明
/// - **`on_bar_open`**：参考价优先取当日开盘价 `open`，并在 `has_price_limit` 时主动跳过一字跌停卖单与一字涨停买单；
///   资金预算与当日成交价最接近，推荐作为中低频组合日频滚动调仓主入口。
/// - **`on_before_trading`**：参考价取前一交易日收盘价 `pre_close`；已包含盘前 T+1 解锁与送转股入账，
///   但无法预知当日开盘跳空及一字涨跌停，建议适当提高 `cost_buffer_bps`。
/// - **`on_bar_close`**：参考价取当日收盘价 `close`；所提交委托将在下一交易日撮合，
///   且股数在调用时已固定，隔夜若遇除权除息或大幅高开可能偏离目标权重（清仓除权股建议改在 `on_before_trading`）。
fn resolve_rebalance_account(
    ctx: &(impl StrategyContext + ?Sized),
    requested_index: Option<usize>,
) -> StrategyResult<(Option<usize>, Money, Money, Money)> {
    let subportfolios = ctx.subportfolios();
    if let Some(idx) = requested_index {
        let sp = subportfolios
            .iter()
            .find(|sp| usize::from(sp.index) == idx)
            .ok_or_else(|| format!("subportfolio index {idx} not found"))?;
        if sp.kind != SubPortfolioKind::Stock {
            return Err(format!(
                "subportfolio index {idx} has kind {:?}, expected Stock",
                sp.kind
            ));
        }
        return Ok((
            Some(idx),
            sp.available_cash,
            sp.available_margin,
            sp.total_equity,
        ));
    }
    if subportfolios.len() > 1 {
        let sp = subportfolios
            .iter()
            .find(|sp| sp.index == 0 && sp.kind == SubPortfolioKind::Stock)
            .or_else(|| {
                subportfolios
                    .iter()
                    .find(|sp| sp.kind == SubPortfolioKind::Stock)
            })
            .ok_or_else(|| "no Stock subportfolio found for rebalance".to_owned())?;
        return Ok((
            Some(usize::from(sp.index)),
            sp.available_cash,
            sp.available_margin,
            sp.total_equity,
        ));
    }
    let account = ctx.account();
    Ok((
        None,
        account.available_cash,
        account.available_margin,
        account.total_equity,
    ))
}

fn rebalance_submit_order(
    ctx: &mut (impl StrategyContext + ?Sized),
    pindex: Option<usize>,
    order: &OrderRequest,
) -> StrategyResult<OrderId> {
    let req = if let Some(idx) = pindex {
        let idx = u8::try_from(idx).map_err(|_| "subportfolio index out of range".to_owned())?;
        order.with_subportfolio(idx)
    } else {
        *order
    };
    ctx.submit_order(&req)
}

pub fn rebalance_target_weights_bps(
    ctx: &mut (impl StrategyContext + ?Sized),
    target_weights_bps: &BTreeMap<Symbol, i32>,
    policy: &RebalancePolicy,
) -> StrategyResult<RebalanceReport> {
    if policy.deadband_bps < 0 {
        return Err(format!("negative deadband_bps: {}", policy.deadband_bps));
    }
    if let Some(db) = policy.deadband {
        db.validate()?;
    }
    if let Some(etf_db) = policy.etf_deadband {
        etf_db.validate()?;
    }
    if let Some(lev) = policy.max_leverage_bps
        && lev <= 0
    {
        return Err(format!("max_leverage_bps must be positive: {lev}"));
    }
    if !(1..=MAX_WEIGHT_BPS).contains(&policy.max_total_weight_bps) && !policy.allow_short {
        return Err(format!(
            "max_total_weight_bps {} outside 1..={MAX_WEIGHT_BPS}",
            policy.max_total_weight_bps
        ));
    }
    if !(0..MAX_COST_BUFFER_BPS).contains(&policy.cost_buffer_bps) {
        return Err(format!(
            "cost_buffer_bps {} outside 0..{MAX_COST_BUFFER_BPS}",
            policy.cost_buffer_bps
        ));
    }
    if policy.allow_short {
        return rebalance_signed_weights_bps(ctx, target_weights_bps, policy);
    }
    let mut raw_sum: i64 = 0;
    for (&sym, &w) in target_weights_bps {
        if w < 0 {
            return Err(format!("negative target weight for {sym}: {w} bps"));
        }
        raw_sum = raw_sum
            .checked_add(i64::from(w))
            .ok_or_else(|| "target weight sum overflow".to_owned())?;
        if raw_sum > i64::from(MAX_WEIGHT_BPS) {
            return Err(format!(
                "target weight sum {raw_sum} bps exceeds {MAX_WEIGHT_BPS} bps"
            ));
        }
    }

    let (pindex, avail_cash, _avail_margin, equity) =
        resolve_rebalance_account(ctx, policy.subportfolio_index)?;
    if equity.is_none() || !equity.is_positive() {
        return Err("invalid total equity".into());
    }
    if avail_cash.is_none() {
        return Err("missing available cash".into());
    }
    if avail_cash.currency != equity.currency {
        return Err(SdkError::CurrencyMismatch {
            lhs: avail_cash.currency,
            rhs: equity.currency,
        }
        .into());
    }
    let currency = avail_cash.currency;
    let money_scale = avail_cash.scale;
    let equity_aligned = align_money_to(equity, currency, money_scale)?;
    let fee_reserve = match policy.min_order_fee_reserve {
        Some(m) => align_money_to(m, currency, money_scale)?,
        None if currency == Currency::Cny => {
            align_money_to(Money::cny_yuan(5), currency, money_scale)?
        }
        None => Money::zero(currency, money_scale),
    };
    if fee_reserve.is_negative() {
        return Err("negative min_order_fee_reserve".into());
    }
    let cost_buf_bps = i128::from(policy.cost_buffer_bps);
    let phase = ctx.trading_phase();

    // Scale targets proportionally down if total weight exceeds max_total_weight_bps.
    let mut scaled_targets: BTreeMap<Symbol, i32> = BTreeMap::new();
    let max_total = i64::from(policy.max_total_weight_bps);
    for (&sym, &w) in target_weights_bps {
        if w == 0 {
            continue;
        }
        let eff = if raw_sum > max_total {
            ((i128::from(w) * i128::from(max_total)) / i128::from(raw_sum)) as i32
        } else {
            w
        };
        if eff > 0 {
            scaled_targets.insert(sym, eff);
        }
    }

    let positions: Vec<_> = if let Some(idx) = pindex {
        ctx.positions_in(idx).to_vec()
    } else {
        ctx.positions().to_vec()
    };
    let mut pos_map = BTreeMap::new();
    for pos in positions {
        pos_map.insert(pos.symbol, pos);
    }

    let mut report = RebalanceReport {
        exited: 0,
        flipped: 0,
        trimmed: 0,
        bought: 0,
        skipped_deadband: 0,
        skipped_suspended_or_limit: 0,
        skipped_t1_locked: 0,
        scaled_buys: 0,
        estimated_sell_proceeds: Money::zero(currency, money_scale),
        buy_budget: if avail_cash.is_positive() {
            avail_cash
        } else {
            Money::zero(currency, money_scale)
        },
        orders: Vec::new(),
    };

    // Phase 1: Exit all held symbols not present in scaled_targets.
    for (&sym, pos) in &pos_map {
        if scaled_targets.contains_key(&sym) || !pos.total_qty.is_positive() {
            continue;
        }
        let avail_qty = if phase == TradingPhase::OnBarClose && policy.include_overnight_unlock {
            pos.total_qty
        } else {
            pos.sellable_qty
        };
        if !avail_qty.is_positive() {
            report.skipped_t1_locked += 1;
            continue;
        }
        let Some(bar) = ctx.bar(sym) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        if is_sell_blocked(&bar, phase) {
            report.skipped_suspended_or_limit += 1;
            continue;
        }
        let Some(ref_px) = phase_ref_price(&bar, phase).filter(|p| p.is_positive()) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let qty = avail_qty;
        let order_id =
            rebalance_submit_order(ctx, pindex, &make_order(sym, Side::Sell, qty, policy))?;
        report.orders.push(order_id);
        report.exited += 1;
        let proceeds = estimate_sell_net(
            qty,
            ref_px,
            currency,
            money_scale,
            cost_buf_bps,
            fee_reserve,
        )?;
        report.estimated_sell_proceeds = report.estimated_sell_proceeds.checked_add(proceeds)?;
    }

    // Phase 2: Trim overweight targets exceeding deadband.
    struct BuyCandidate {
        symbol: Symbol,
        ref_price: Price,
        min_order_qty: Qty,
        order_qty_step: Qty,
        desired_notional: Money,
    }
    let mut buy_candidates = Vec::new();

    for (&sym, &target_bps) in &scaled_targets {
        let pos = pos_map.get(&sym);
        let held_qty = pos.map_or(Qty::ZERO, |p| p.total_qty);
        let Some(bar) = ctx.bar(sym) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let Some(ref_px) = phase_ref_price(&bar, phase).filter(|p| p.is_positive()) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        if ref_px.currency != currency {
            return Err(SdkError::CurrencyMismatch {
                lhs: ref_px.currency,
                rhs: currency,
            }
            .into());
        }
        let current_value = if held_qty.is_positive() {
            align_money_to(ref_px.notional(held_qty)?, currency, money_scale)?
        } else {
            Money::zero(currency, money_scale)
        };
        let current_bps = value_to_bps_floor(current_value, equity_aligned)?;
        let diff_bps = target_bps - current_bps;
        let is_new_entry = !held_qty.is_positive();
        let primary_db = policy
            .deadband
            .unwrap_or(Deadband::Bps(policy.deadband_bps));
        let effective_db = match policy.etf_deadband {
            Some(etf_db)
                if ctx
                    .security_info(sym)
                    .is_some_and(|info| info.security_type == SecurityType::Etf) =>
            {
                etf_db
            }
            _ => primary_db,
        };

        if !(policy.skip_deadband_on_entry && is_new_entry)
            && effective_db.should_skip(current_bps, target_bps)
        {
            report.skipped_deadband += 1;
            continue;
        }

        if diff_bps < 0 {
            let Some(pos) = pos else {
                continue;
            };
            if !pos.sellable_qty.is_positive() {
                report.skipped_t1_locked += 1;
                continue;
            }
            if is_sell_blocked(&bar, phase) {
                report.skipped_suspended_or_limit += 1;
                continue;
            }
            let Some(info) = ctx.security_info(sym) else {
                report.skipped_suspended_or_limit += 1;
                continue;
            };
            let target_val = equity_aligned.checked_mul_bps(i64::from(target_bps))?;
            if current_value.raw() <= target_val.raw() {
                report.skipped_deadband += 1;
                continue;
            }
            let excess_val = current_value.checked_sub(target_val)?;
            let raw_sell = excess_val.affordable_qty(ref_px, info.order_qty_step)?;
            let capped = if raw_sell > pos.sellable_qty {
                pos.sellable_qty
            } else {
                raw_sell
            };
            let sell_qty = if capped < pos.sellable_qty {
                let floored = capped.checked_floor_step(info.order_qty_step)?;
                let remaining = pos.sellable_qty.checked_sub(floored)?;
                if remaining.is_positive() && remaining < info.order_qty_step {
                    pos.sellable_qty
                } else {
                    floored
                }
            } else {
                capped
            };
            if !sell_qty.is_positive() {
                report.skipped_deadband += 1;
                continue;
            }
            let order_id = rebalance_submit_order(
                ctx,
                pindex,
                &make_order(sym, Side::Sell, sell_qty, policy),
            )?;
            report.orders.push(order_id);
            report.trimmed += 1;
            let proceeds = estimate_sell_net(
                sell_qty,
                ref_px,
                currency,
                money_scale,
                cost_buf_bps,
                fee_reserve,
            )?;
            report.estimated_sell_proceeds =
                report.estimated_sell_proceeds.checked_add(proceeds)?;
        } else {
            if is_buy_blocked(&bar, phase) {
                report.skipped_suspended_or_limit += 1;
                continue;
            }
            let Some(info) = ctx.security_info(sym) else {
                report.skipped_suspended_or_limit += 1;
                continue;
            };
            if info.min_order_qty.raw() < 0 || info.order_qty_step.raw() <= 0 {
                return Err(format!("invalid buy lot rules for {sym}"));
            }
            let target_val = equity_aligned.checked_mul_bps(i64::from(target_bps))?;
            if target_val.raw() <= current_value.raw() {
                report.skipped_deadband += 1;
                continue;
            }
            let desired_notional = target_val.checked_sub(current_value)?;
            buy_candidates.push(BuyCandidate {
                symbol: sym,
                ref_price: ref_px,
                min_order_qty: info.min_order_qty,
                order_qty_step: info.order_qty_step,
                desired_notional,
            });
        }
    }

    // Phase 3: Cash-capped proportional buys.
    let buy_budget = report
        .buy_budget
        .checked_add(report.estimated_sell_proceeds)?;
    report.buy_budget = buy_budget;

    if !buy_candidates.is_empty() && buy_budget.is_positive() {
        let mut total_desired_notional: i128 = 0;
        let mut total_required_raw: i128 = 0;
        for c in &buy_candidates {
            let cost_with_buf = money_mul_bps_ceil(c.desired_notional, BPS_DENOM + cost_buf_bps)?
                .checked_add(fee_reserve)?;
            total_desired_notional = total_desired_notional
                .checked_add(i128::from(c.desired_notional.raw()))
                .ok_or(SdkError::Overflow)?;
            total_required_raw = total_required_raw
                .checked_add(i128::from(cost_with_buf.raw()))
                .ok_or(SdkError::Overflow)?;
        }

        let budget_raw = i128::from(buy_budget.raw());
        let needs_scaling = total_required_raw > budget_raw;
        let total_fees = i128::from(fee_reserve.raw())
            .checked_mul(buy_candidates.len() as i128)
            .ok_or(SdkError::Overflow)?;
        let net_for_notional = budget_raw.saturating_sub(total_fees);
        let scaled_notional_budget = if net_for_notional > 0 {
            net_for_notional
                .checked_mul(BPS_DENOM)
                .ok_or(SdkError::Overflow)?
                / (BPS_DENOM + cost_buf_bps)
        } else {
            0
        };

        let mut remaining = buy_budget;
        for c in buy_candidates {
            let alloc = if needs_scaling {
                if scaled_notional_budget <= 0 || total_desired_notional <= 0 {
                    break;
                }
                report.scaled_buys += 1;
                money_mul_ratio_floor(
                    c.desired_notional,
                    scaled_notional_budget,
                    total_desired_notional,
                )?
            } else {
                c.desired_notional
            };
            if !alloc.is_positive() {
                continue;
            }
            let raw_qty = alloc.affordable_qty(c.ref_price, c.order_qty_step)?;
            let mut qty = round_buy_qty(raw_qty, c.min_order_qty, c.order_qty_step);
            if !qty.is_positive() {
                continue;
            }
            let mut est_cost = estimate_buy_gross_with_buffer(
                qty,
                c.ref_price,
                currency,
                money_scale,
                cost_buf_bps,
                fee_reserve,
            )?;
            while est_cost.raw() > remaining.raw() {
                if remaining.raw() <= fee_reserve.raw() {
                    qty = Qty::ZERO;
                    break;
                }
                let max_notional = money_mul_ratio_floor(
                    remaining.checked_sub(fee_reserve)?,
                    BPS_DENOM,
                    BPS_DENOM + cost_buf_bps,
                )?;
                let retry_raw = max_notional.affordable_qty(c.ref_price, c.order_qty_step)?;
                let retry_qty = round_buy_qty(retry_raw, c.min_order_qty, c.order_qty_step);
                if !retry_qty.is_positive() || retry_qty >= qty {
                    qty = Qty::ZERO;
                    break;
                }
                qty = retry_qty;
                est_cost = estimate_buy_gross_with_buffer(
                    qty,
                    c.ref_price,
                    currency,
                    money_scale,
                    cost_buf_bps,
                    fee_reserve,
                )?;
            }
            if !qty.is_positive() {
                continue;
            }
            let order_id =
                rebalance_submit_order(ctx, pindex, &make_order(c.symbol, Side::Buy, qty, policy))?;
            report.orders.push(order_id);
            report.bought += 1;
            remaining = remaining.checked_sub(est_cost)?;
        }
    }

    Ok(report)
}

fn signed_value_to_bps(
    qty: Qty,
    ref_px: Price,
    equity: Money,
    currency: Currency,
    scale: u8,
) -> Result<(i32, Money), SdkError> {
    if qty.raw() == 0 {
        return Ok((0, Money::zero(currency, scale)));
    }
    let abs_qty = Qty::from_raw(qty.raw().abs(), qty.scale);
    let abs_val = align_money_to(ref_px.notional(abs_qty)?, currency, scale)?;
    let abs_bps = value_to_bps_floor(abs_val, equity)?;
    let signed_bps = if qty.is_negative() { -abs_bps } else { abs_bps };
    Ok((signed_bps, abs_val))
}

fn rebalance_signed_weights_bps(
    ctx: &mut (impl StrategyContext + ?Sized),
    target_weights_bps: &BTreeMap<Symbol, i32>,
    policy: &RebalancePolicy,
) -> StrategyResult<RebalanceReport> {
    let (pindex, avail_cash, avail_margin, equity) =
        resolve_rebalance_account(ctx, policy.subportfolio_index)?;
    if equity.is_none() || !equity.is_positive() {
        return Err("invalid total equity".into());
    }
    let currency = equity.currency;
    let money_scale = equity.scale;
    let equity_aligned = align_money_to(equity, currency, money_scale)?;
    let fee_reserve = match policy.min_order_fee_reserve {
        Some(m) => align_money_to(m, currency, money_scale)?,
        None => Money::zero(currency, money_scale),
    };
    let cost_buf_bps = i128::from(policy.cost_buffer_bps);
    let phase = ctx.trading_phase();
    let effective_gross_cap = i64::from(
        policy
            .max_leverage_bps
            .unwrap_or(policy.max_total_weight_bps),
    );
    let mut raw_gross: i64 = 0;
    for &w in target_weights_bps.values() {
        raw_gross = raw_gross
            .checked_add(i64::from(w).abs())
            .ok_or_else(|| "signed target gross weight overflow".to_owned())?;
    }
    let mut scaled_targets: BTreeMap<Symbol, i32> = BTreeMap::new();
    for (&sym, &w) in target_weights_bps {
        if w == 0 {
            continue;
        }
        let eff = if raw_gross > effective_gross_cap && raw_gross > 0 {
            ((i128::from(w) * i128::from(effective_gross_cap)) / i128::from(raw_gross)) as i32
        } else {
            w
        };
        if eff != 0 {
            scaled_targets.insert(sym, eff);
        }
    }
    let mut pos_map = BTreeMap::new();
    let raw_positions = if let Some(idx) = pindex {
        ctx.positions_in(idx).to_vec()
    } else {
        ctx.positions().to_vec()
    };
    for pos in raw_positions {
        if pos.total_qty.raw() != 0 {
            pos_map.insert(pos.symbol, pos);
        }
    }
    let base_avail = if !avail_margin.is_none() && avail_margin.is_positive() {
        align_money_to(avail_margin, currency, money_scale)?
    } else if !avail_cash.is_none() && avail_cash.is_positive() {
        align_money_to(avail_cash, currency, money_scale)?
    } else {
        Money::zero(currency, money_scale)
    };
    let mut report = RebalanceReport {
        exited: 0,
        flipped: 0,
        trimmed: 0,
        bought: 0,
        skipped_deadband: 0,
        skipped_suspended_or_limit: 0,
        skipped_t1_locked: 0,
        scaled_buys: 0,
        estimated_sell_proceeds: Money::zero(currency, money_scale),
        buy_budget: base_avail,
        orders: Vec::new(),
    };

    // Track post-unwind signed quantities and remaining gross notional for Pass 2 & Pass 3.
    let mut effective_qty: BTreeMap<Symbol, Qty> =
        pos_map.iter().map(|(&s, p)| (s, p.total_qty)).collect();
    let mut held_gross_notional_raw: i128 = 0;

    let lev_bps = i128::from(policy.max_leverage_bps.unwrap_or(BPS_DENOM as i32));
    let cost_mult_bps = lev_bps.max(BPS_DENOM);
    let eff_cost_buf_bps = (cost_buf_bps.saturating_mul(cost_mult_bps) + BPS_DENOM - 1) / BPS_DENOM;
    let eff_fee_reserve = money_mul_bps_ceil(fee_reserve, cost_mult_bps)?;
    let mut released_notional_raw: i128 = 0;
    let close_released_notional = |qty: Qty, ref_px: Price| -> StrategyResult<i128> {
        let notional = align_money_to(ref_px.notional(qty)?, currency, money_scale)?;
        let close_cost = money_mul_bps_ceil(notional, cost_buf_bps)?.checked_add(fee_reserve)?;
        let cost_notional_raw =
            (i128::from(close_cost.raw()).saturating_mul(cost_mult_bps) + BPS_DENOM - 1)
                / BPS_DENOM;
        Ok(i128::from(notional.raw())
            .saturating_sub(cost_notional_raw)
            .max(0))
    };

    // Pass 1: Close non-target positions AND unwind opposite-side leg of cross-zero flips (reduce_only).
    for (&sym, pos) in &pos_map {
        let cur_qty = pos.total_qty;
        let target_bps = scaled_targets.get(&sym).copied().unwrap_or(0);
        let is_flip =
            (cur_qty.is_positive() && target_bps < 0) || (cur_qty.is_negative() && target_bps > 0);
        let is_exit = target_bps == 0;
        if !is_exit && !is_flip {
            if let Some(bar) = ctx.bar(sym)
                && let Some(ref_px) = phase_ref_price(&bar, phase).filter(|p| p.is_positive())
            {
                let abs_q = Qty::from_raw(cur_qty.raw().abs(), cur_qty.scale);
                if let Ok(val) = align_money_to(ref_px.notional(abs_q)?, currency, money_scale) {
                    held_gross_notional_raw += i128::from(val.raw());
                }
            }
            continue;
        }
        let Some(bar) = ctx.bar(sym) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let Some(ref_px) = phase_ref_price(&bar, phase).filter(|p| p.is_positive()) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let abs_qty = Qty::from_raw(cur_qty.raw().abs(), cur_qty.scale);
        let side = if cur_qty.is_positive() {
            Side::Sell
        } else {
            Side::Buy
        };
        let order = make_order(sym, side, abs_qty, policy).with_reduce_only(true);
        let oid = rebalance_submit_order(ctx, pindex, &order)?;
        report.orders.push(oid);
        if is_flip {
            report.flipped += 1;
        } else {
            report.exited += 1;
        }
        let released = estimate_sell_net(
            abs_qty,
            ref_px,
            currency,
            money_scale,
            cost_buf_bps,
            fee_reserve,
        )?;
        report.estimated_sell_proceeds = report.estimated_sell_proceeds.checked_add(released)?;
        released_notional_raw =
            released_notional_raw.saturating_add(close_released_notional(abs_qty, ref_px)?);
        effective_qty.insert(sym, Qty::ZERO);
    }

    struct OpenCandidate {
        symbol: Symbol,
        side: Side,
        ref_price: Price,
        min_order_qty: Qty,
        order_qty_step: Qty,
        desired_notional: Money,
    }
    let mut opens = Vec::new();
    let primary_db = policy
        .deadband
        .unwrap_or(Deadband::Bps(policy.deadband_bps));

    // Pass 2: Same-sign reductions (reduce_only) & collect Pass 3 increases/opens/flip second legs.
    for (&sym, &target_bps) in &scaled_targets {
        let cur_qty = effective_qty.get(&sym).copied().unwrap_or(Qty::ZERO);
        let Some(bar) = ctx.bar(sym) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let Some(ref_px) = phase_ref_price(&bar, phase).filter(|p| p.is_positive()) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let Some(info) = ctx.security_info(sym) else {
            report.skipped_suspended_or_limit += 1;
            continue;
        };
        let (cur_bps, cur_abs_val) =
            signed_value_to_bps(cur_qty, ref_px, equity_aligned, currency, money_scale)?;
        let is_new_entry = cur_qty.raw() == 0;
        let effective_db = match policy.etf_deadband {
            Some(etf_db) if info.security_type == SecurityType::Etf => etf_db,
            _ => primary_db,
        };
        if !(policy.skip_deadband_on_entry && is_new_entry)
            && effective_db.should_skip(cur_bps, target_bps)
        {
            report.skipped_deadband += 1;
            continue;
        }
        let target_abs_val = equity_aligned.checked_mul_bps(i64::from(target_bps).abs())?;
        if cur_qty.raw() != 0 && target_abs_val.raw() < cur_abs_val.raw() {
            let excess_val = cur_abs_val.checked_sub(target_abs_val)?;
            let raw_qty = excess_val.affordable_qty(ref_px, info.order_qty_step)?;
            let abs_held = Qty::from_raw(cur_qty.raw().abs(), cur_qty.scale);
            let reduce_qty = if raw_qty > abs_held {
                abs_held
            } else {
                raw_qty
            };
            if !reduce_qty.is_positive() {
                report.skipped_deadband += 1;
                continue;
            }
            let side = if cur_qty.is_positive() {
                Side::Sell
            } else {
                Side::Buy
            };
            let order = make_order(sym, side, reduce_qty, policy).with_reduce_only(true);
            let oid = rebalance_submit_order(ctx, pindex, &order)?;
            report.orders.push(oid);
            report.trimmed += 1;
            let released = estimate_sell_net(
                reduce_qty,
                ref_px,
                currency,
                money_scale,
                cost_buf_bps,
                fee_reserve,
            )?;
            report.estimated_sell_proceeds =
                report.estimated_sell_proceeds.checked_add(released)?;
            released_notional_raw =
                released_notional_raw.saturating_add(close_released_notional(reduce_qty, ref_px)?);
            let reduced_notional =
                align_money_to(ref_px.notional(reduce_qty)?, currency, money_scale)?;
            held_gross_notional_raw =
                held_gross_notional_raw.saturating_sub(i128::from(reduced_notional.raw()));
        } else if target_abs_val.raw() > cur_abs_val.raw() {
            let desired_notional = target_abs_val.checked_sub(cur_abs_val)?;
            let side = if target_bps > 0 {
                Side::Buy
            } else {
                Side::Sell
            };
            opens.push(OpenCandidate {
                symbol: sym,
                side,
                ref_price: ref_px,
                min_order_qty: info.min_order_qty,
                order_qty_step: info.order_qty_step,
                desired_notional,
            });
        }
    }

    // Pass 3: Notional budget capped by gross leverage room AND margin/cash availability.
    let max_gross_notional_raw = i128::from(equity_aligned.raw())
        .saturating_mul(i128::from(effective_gross_cap))
        / BPS_DENOM;
    let leverage_room_raw = max_gross_notional_raw.saturating_sub(held_gross_notional_raw);
    let base_notional_room = i128::from(base_avail.raw()).saturating_mul(lev_bps) / BPS_DENOM;
    let max_margin_notional_raw = base_notional_room.saturating_add(released_notional_raw);
    let budget_raw = leverage_room_raw.min(max_margin_notional_raw).max(0);
    let budget_money = Money::from_raw(
        i64::try_from(budget_raw).unwrap_or(i64::MAX),
        currency,
        money_scale,
    );
    report.buy_budget = budget_money;

    if !opens.is_empty() && budget_money.is_positive() {
        let mut total_desired: i128 = 0;
        let mut total_required: i128 = 0;
        for c in &opens {
            let req = money_mul_bps_ceil(c.desired_notional, BPS_DENOM + eff_cost_buf_bps)?
                .checked_add(eff_fee_reserve)?;
            total_desired = total_desired.saturating_add(i128::from(c.desired_notional.raw()));
            total_required = total_required.saturating_add(i128::from(req.raw()));
        }
        let needs_scaling = total_required > budget_raw;
        let total_fees = i128::from(eff_fee_reserve.raw()).saturating_mul(opens.len() as i128);
        let net_for_notional = budget_raw.saturating_sub(total_fees);
        let scaled_notional_budget = if net_for_notional > 0 {
            net_for_notional.saturating_mul(BPS_DENOM) / (BPS_DENOM + eff_cost_buf_bps)
        } else {
            0
        };
        let mut remaining = budget_money;
        for c in opens {
            let alloc = if needs_scaling {
                if scaled_notional_budget <= 0 || total_desired <= 0 {
                    break;
                }
                report.scaled_buys += 1;
                money_mul_ratio_floor(c.desired_notional, scaled_notional_budget, total_desired)?
            } else {
                c.desired_notional
            };
            if !alloc.is_positive() {
                continue;
            }
            let raw_qty = alloc.affordable_qty(c.ref_price, c.order_qty_step)?;
            let mut qty = round_buy_qty(raw_qty, c.min_order_qty, c.order_qty_step);
            if !qty.is_positive() {
                continue;
            }
            let mut est_cost = estimate_buy_gross_with_buffer(
                qty,
                c.ref_price,
                currency,
                money_scale,
                eff_cost_buf_bps,
                eff_fee_reserve,
            )?;
            while est_cost.raw() > remaining.raw() {
                if remaining.raw() <= eff_fee_reserve.raw() {
                    qty = Qty::ZERO;
                    break;
                }
                let max_notional = money_mul_ratio_floor(
                    remaining.checked_sub(eff_fee_reserve)?,
                    BPS_DENOM,
                    BPS_DENOM + eff_cost_buf_bps,
                )?;
                let retry_raw = max_notional.affordable_qty(c.ref_price, c.order_qty_step)?;
                let retry_qty = round_buy_qty(retry_raw, c.min_order_qty, c.order_qty_step);
                if !retry_qty.is_positive() || retry_qty >= qty {
                    qty = Qty::ZERO;
                    break;
                }
                qty = retry_qty;
                est_cost = estimate_buy_gross_with_buffer(
                    qty,
                    c.ref_price,
                    currency,
                    money_scale,
                    eff_cost_buf_bps,
                    eff_fee_reserve,
                )?;
            }
            if !qty.is_positive() {
                continue;
            }
            let oid =
                rebalance_submit_order(ctx, pindex, &make_order(c.symbol, c.side, qty, policy))?;
            report.orders.push(oid);
            report.bought += 1;
            remaining = remaining.checked_sub(est_cost)?;
        }
    }
    Ok(report)
}

/// 三段式现金安全组合执行器（默认股票相对死区 `±20%`、ETF 绝对死区 `50 bps`、新开仓豁免死区）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreePassExecutor {
    policy: RebalancePolicy,
}

impl Default for ThreePassExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl ThreePassExecutor {
    pub fn new() -> Self {
        Self {
            policy: RebalancePolicy::default()
                .with_deadband(Deadband::RelativePct(20))
                .with_etf_deadband(Deadband::Bps(50))
                .with_skip_deadband_on_entry(true),
        }
    }

    pub fn from_policy(policy: RebalancePolicy) -> Self {
        Self { policy }
    }

    pub fn with_stock_deadband(mut self, deadband: Deadband) -> Self {
        self.policy = self.policy.with_deadband(deadband);
        self
    }

    pub fn with_etf_deadband(mut self, deadband: Deadband) -> Self {
        self.policy = self.policy.with_etf_deadband(deadband);
        self
    }

    pub fn with_skip_deadband_on_entry(mut self, skip: bool) -> Self {
        self.policy = self.policy.with_skip_deadband_on_entry(skip);
        self
    }

    pub fn with_max_total_weight_bps(mut self, max_total_weight_bps: i32) -> Self {
        self.policy = self.policy.with_max_total_weight_bps(max_total_weight_bps);
        self
    }

    pub fn with_cost_buffer_bps(mut self, cost_buffer_bps: i32) -> Self {
        self.policy = self.policy.with_cost_buffer_bps(cost_buffer_bps);
        self
    }

    pub fn with_min_order_fee_reserve(mut self, reserve: Money) -> Self {
        self.policy = self.policy.with_min_order_fee_reserve(reserve);
        self
    }

    pub fn with_allow_short(mut self, allow_short: bool) -> Self {
        self.policy = self.policy.with_allow_short(allow_short);
        self
    }

    pub fn with_max_leverage_bps(mut self, max_leverage_bps: i32) -> Self {
        self.policy = self.policy.with_max_leverage_bps(max_leverage_bps);
        self
    }

    pub fn with_include_overnight_unlock(mut self, include: bool) -> Self {
        self.policy = self.policy.with_include_overnight_unlock(include);
        self
    }

    pub fn with_subportfolio_index(mut self, index: usize) -> Self {
        self.policy = self.policy.with_subportfolio_index(index);
        self
    }

    pub fn with_order_type(mut self, order_type: OrderType) -> Self {
        self.policy = self.policy.with_order_type(order_type);
        self
    }

    pub fn with_tag(mut self, tag: &str) -> Self {
        self.policy = self.policy.with_tag(tag);
        self
    }

    pub fn policy(&self) -> &RebalancePolicy {
        &self.policy
    }

    /// 执行单一目标权重表的三段式调仓（清仓 → 减仓 → 资金封顶按比例买入）。
    pub fn execute(
        &self,
        ctx: &mut (impl PortfolioTradeContext + ?Sized),
        targets: &BTreeMap<Symbol, i32>,
    ) -> StrategyResult<RebalanceReport> {
        ctx.exec_rebalance(targets, &self.policy)
    }

    /// 合并错峰股票权重与非错峰避险 ETF 权重（强校验总预算不越界且无标的交集），统一走三段式调仓。
    pub fn execute_with_etf(
        &self,
        ctx: &mut (impl PortfolioTradeContext + ?Sized),
        stock_weights: &BTreeMap<Symbol, i32>,
        etf_weights: &BTreeMap<Symbol, i32>,
        locked_bps: i32,
    ) -> StrategyResult<RebalanceReport> {
        let merged = merge_equity_and_etf(
            stock_weights,
            etf_weights,
            locked_bps,
            self.policy.max_total_weight_bps,
        )?;
        self.execute(ctx, &merged)
    }

    /// 在指定股票子账户上执行三段式调仓。
    pub fn execute_in(
        &self,
        ctx: &mut (impl PortfolioTradeContext + ?Sized),
        subportfolio_index: usize,
        targets: &BTreeMap<Symbol, i32>,
    ) -> StrategyResult<RebalanceReport> {
        let policy = self.policy.with_subportfolio_index(subportfolio_index);
        ctx.exec_rebalance(targets, &policy)
    }

    /// 在指定股票子账户上合并股票与避险 ETF 权重并执行三段式调仓。
    pub fn execute_with_etf_in(
        &self,
        ctx: &mut (impl PortfolioTradeContext + ?Sized),
        subportfolio_index: usize,
        stock_weights: &BTreeMap<Symbol, i32>,
        etf_weights: &BTreeMap<Symbol, i32>,
        locked_bps: i32,
    ) -> StrategyResult<RebalanceReport> {
        let merged = merge_equity_and_etf(
            stock_weights,
            etf_weights,
            locked_bps,
            self.policy.max_total_weight_bps,
        )?;
        self.execute_in(ctx, subportfolio_index, &merged)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{BarCloseContext, BarOpenContext, BeforeTradingContext};
    use crate::types::*;

    fn sym(id: &str) -> Symbol {
        Symbol::from_str(id)
    }

    #[test]
    fn tranche_book_immediate_and_ramp_in_floor_sum() {
        let a = sym("000001.SZ");
        let b = sym("000002.SZ");
        let c = sym("000003.SZ");

        let mut imm = TrancheBook::new(3);
        assert_eq!(imm.warmup_mode(), TrancheWarmupMode::Immediate);
        let mut t1 = BTreeMap::new();
        t1.insert(a, 5_000);
        t1.insert(b, 5_000);
        imm.push_tranche(t1.clone()).unwrap();
        assert_eq!(imm.len(), 1);
        assert!(!imm.is_full());
        assert_eq!(imm.target_weights_bps()[&a], 5_000);

        let mut t2 = BTreeMap::new();
        t2.insert(a, 3_333);
        t2.insert(b, 3_333);
        t2.insert(c, 3_334);
        imm.push_tranche(t2.clone()).unwrap();
        let w2 = imm.target_weights_bps();
        assert_eq!(w2[&a], 4_166);
        assert_eq!(w2[&b], 4_166);
        assert_eq!(w2[&c], 1_667);
        assert!(w2.values().sum::<i32>() <= 10_000);

        imm.push_tranche(t2.clone()).unwrap();
        assert!(imm.is_full());
        // 4th push overwrites t1
        imm.push_tranche(t2.clone()).unwrap();
        let w4 = imm.target_weights_bps();
        assert_eq!(w4[&a], 3_333);
        assert_eq!(w4[&b], 3_333);
        assert_eq!(w4[&c], 3_334);

        let mut ramp = TrancheBook::with_warmup_mode(3, TrancheWarmupMode::RampIn);
        ramp.push_tranche(t1).unwrap();
        let wr = ramp.target_weights_bps();
        assert_eq!(wr[&a], 1_666);
        assert_eq!(wr[&b], 1_666);
        assert!(wr.values().sum::<i32>() <= 3_333);

        let mut bad = BTreeMap::new();
        bad.insert(a, 6_000);
        bad.insert(b, 5_000);
        assert!(imm.push_tranche(bad).is_err());

        let mut neg = BTreeMap::new();
        neg.insert(a, -100);
        assert!(imm.push_tranche(neg).is_err());
        assert_eq!(imm.capacity(), 3);
        assert!(!imm.is_empty());
        imm.clear();
        assert!(imm.is_empty());
        assert_eq!(imm.len(), 0);
        assert!(imm.target_weights_bps().is_empty());
    }

    struct MockCtx {
        phase: TradingPhase,
        account: crate::types::AccountView,
        positions: Vec<crate::types::PositionView>,
        bars: BTreeMap<Symbol, BarView>,
        infos: BTreeMap<Symbol, crate::types::SecurityInfoView>,
        orders: Vec<OrderRequest>,
    }

    impl StrategyContext for MockCtx {
        fn current_date(&self) -> crate::types::DateInt {
            crate::types::DateInt(20240102)
        }
        fn current_time_ms(&self) -> i64 {
            0
        }
        fn bar_interval(&self) -> crate::types::BarIntervalView {
            crate::types::BarIntervalView::D1
        }
        fn trading_phase(&self) -> TradingPhase {
            self.phase
        }
        fn trade_day_index(&self) -> usize {
            0
        }
        fn prev_trade_date(&self, _: usize) -> Option<crate::types::DateInt> {
            Some(crate::types::DateInt(20240101))
        }
        fn is_month_start(&self) -> bool {
            false
        }
        fn is_month_end(&self) -> bool {
            false
        }
        fn is_week_start(&self) -> bool {
            false
        }
        fn is_week_end(&self) -> bool {
            false
        }
        fn security_info(&self, s: Symbol) -> Option<crate::types::SecurityInfoView> {
            self.infos.get(&s).copied()
        }
        fn all_securities(&self, _: &crate::types::SecurityFilter) -> &[Symbol] {
            &[]
        }
        fn index_constituents(&self, _: Symbol) -> &[Symbol] {
            &[]
        }
        fn industry(&self, _: Symbol) -> Option<crate::types::IndustryView> {
            None
        }
        fn ownership(&self, _: Symbol) -> Option<crate::types::OwnershipType> {
            None
        }
        fn share_capital(&self, _: Symbol) -> Option<crate::types::ShareCapitalView> {
            None
        }
        fn bar(&self, s: Symbol) -> Option<BarView> {
            self.bars.get(&s).copied()
        }
        fn all_bars(&self, _: &crate::types::SecurityFilter) -> &[BarView] {
            &[]
        }
        fn history(
            &self,
            _: Symbol,
            _: usize,
            _: crate::types::AdjustMode,
        ) -> &[crate::types::HistoryBar] {
            &[]
        }
        fn crypto_quote(&self, _: Symbol) -> Option<crate::types::CryptoQuoteView> {
            None
        }
        fn index_bar(&self, _: Symbol) -> Option<crate::types::IndexBarView> {
            None
        }
        fn index_history(&self, _: Symbol, _: usize) -> &[crate::types::IndexBarView] {
            &[]
        }
        fn account(&self) -> crate::types::AccountView {
            self.account
        }
        fn position(&self, s: Symbol) -> Option<crate::types::PositionView> {
            self.positions.iter().find(|p| p.symbol == s).copied()
        }
        fn positions(&self) -> &[crate::types::PositionView] {
            &self.positions
        }
        fn subportfolios(&self) -> &[crate::types::SubPortfolioView] {
            &[]
        }
        fn positions_in(&self, pindex: usize) -> &[crate::types::PositionView] {
            if pindex == 0 { &self.positions } else { &[] }
        }
        fn future_positions(&self, _: usize) -> &[crate::types::FuturePositionView] {
            &[]
        }
        fn future_position(
            &self,
            _: usize,
            _: Symbol,
            _: crate::types::PositionSide,
        ) -> Option<crate::types::FuturePositionView> {
            None
        }
        fn future_info(&self, _: Symbol) -> Option<crate::types::FutureInfoView> {
            None
        }
        fn dominant_future(&self, _: crate::types::FutureProduct) -> Option<Symbol> {
            None
        }
        fn future_bar(&self, _: Symbol) -> Option<crate::types::FutureBarView> {
            None
        }
        fn future_history(&self, _: Symbol, _: usize) -> &[crate::types::FutureBarView] {
            &[]
        }
        fn open_orders(&self) -> &[crate::types::OrderView] {
            &[]
        }
        fn today_orders(&self) -> &[crate::types::OrderView] {
            &[]
        }
        fn today_fills(&self) -> &[crate::types::FillView] {
            &[]
        }
        fn factor(&self, _: &str, _: Symbol) -> Option<f64> {
            None
        }
        fn factors(&self, _: &str) -> &[crate::types::FactorView] {
            &[]
        }
        fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
            self.orders.push(*req);
            Ok(self.orders.len() as OrderId)
        }
        fn cancel_order(&mut self, _: OrderId) -> StrategyResult<()> {
            Ok(())
        }
        fn transfer_cash(&mut self, _: usize, _: usize, _: Money) -> StrategyResult<()> {
            Err("not supported".into())
        }
        fn log(&mut self, _: crate::types::LogLevel, _: &str) {}
    }

    fn mk_bar(
        s: Symbol,
        px_yuan: i64,
        status: TradeStatus,
        limit_down: Option<i64>,
        limit_up: Option<i64>,
    ) -> BarView {
        let p = Price::cny_yuan(px_yuan);
        BarView {
            symbol: s,
            trade_date: crate::types::DateInt(20240102),
            time_ms: 0,
            pre_close: p,
            open: p,
            high: p,
            low: p,
            close: p,
            volume: Qty::shares(10_000),
            amount: Money::cny_yuan(px_yuan * 10_000),
            trade_status: status,
            risk_status: crate::types::RiskStatus::Normal,
            has_price_limit: limit_down.is_some() || limit_up.is_some(),
            limit_up: limit_up.map_or(Price::NONE, Price::cny_yuan),
            limit_down: limit_down.map_or(Price::NONE, Price::cny_yuan),
            unit_nav: Price::NONE,
        }
    }

    fn mk_info(s: Symbol) -> crate::types::SecurityInfoView {
        crate::types::SecurityInfoView {
            symbol: s,
            security_type: crate::types::SecurityType::Stock,
            exchange: crate::types::Exchange::Szse,
            board: crate::types::Board::Main,
            quote_currency: Currency::Cny,
            list_date: crate::types::DateInt(20200101),
            delist_date: crate::types::DateInt(crate::types::DATE_NONE),
            tick_size: Price::cny_raw(100),
            min_order_qty: Qty::shares(100),
            order_qty_step: Qty::shares(100),
            settlement_cycle: crate::types::SettlementCycle::T1,
            fee_type: crate::types::FeeType::Stock,
        }
    }

    fn mk_pos(s: Symbol, total: i64, sellable: i64, px_yuan: i64) -> crate::types::PositionView {
        crate::types::PositionView {
            symbol: s,
            total_qty: Qty::shares(total),
            sellable_qty: Qty::shares(sellable),
            today_bought_qty: Qty::shares(total - sellable),
            frozen_sell_qty: Qty::ZERO,
            avg_cost: Price::cny_yuan(px_yuan),
            last_price: Price::cny_yuan(px_yuan),
            market_value: Money::cny_yuan(total * px_yuan),
            unrealized_pnl: Money::cny_yuan(0),
        }
    }

    fn mk_account(
        cash_yuan: i64,
        equity_yuan: i64,
        currency: Currency,
    ) -> crate::types::AccountView {
        let m = |v| Money::from_raw(v * 10_000, currency, 4);
        crate::types::AccountView {
            initial_cash: m(equity_yuan),
            available_cash: m(cash_yuan),
            frozen_cash: m(0),
            market_value: m(equity_yuan - cash_yuan),
            total_equity: m(equity_yuan),
            realized_pnl: m(0),
            unrealized_pnl: m(0),
            margin_used: m(0),
            available_margin: m(0),
            effective_leverage_bps: 0,
            cumulative_funding: m(0),
        }
    }

    #[test]
    fn rebalancer_covers_policy_validation_phases_blocks_trims_and_scaling() {
        let s_exit_ok = sym("000001.SZ");
        let s_exit_t1 = sym("000002.SZ");
        let s_exit_susp = sym("000003.SZ");
        let s_exit_ld = sym("000004.SZ");
        let s_trim = sym("000005.SZ");
        let s_trim_t1 = sym("000006.SZ");
        let s_dead = sym("000007.SZ");
        let s_buy_ok = sym("000008.SZ");
        let s_buy_lu = sym("000009.SZ");
        let s_exit_nobar = sym("000010.SZ");

        let mut bars = BTreeMap::new();
        bars.insert(
            s_exit_ok,
            mk_bar(s_exit_ok, 10, TradeStatus::Trading, None, None),
        );
        bars.insert(
            s_exit_t1,
            mk_bar(s_exit_t1, 10, TradeStatus::Trading, None, None),
        );
        bars.insert(
            s_exit_susp,
            mk_bar(s_exit_susp, 10, TradeStatus::Suspended, None, None),
        );
        bars.insert(
            s_exit_ld,
            mk_bar(s_exit_ld, 10, TradeStatus::Trading, Some(10), Some(11)),
        );
        bars.insert(s_trim, mk_bar(s_trim, 10, TradeStatus::Trading, None, None));
        bars.insert(
            s_trim_t1,
            mk_bar(s_trim_t1, 10, TradeStatus::Trading, None, None),
        );
        bars.insert(s_dead, mk_bar(s_dead, 10, TradeStatus::Trading, None, None));
        bars.insert(
            s_buy_ok,
            mk_bar(s_buy_ok, 10, TradeStatus::Trading, None, None),
        );
        bars.insert(
            s_buy_lu,
            mk_bar(s_buy_lu, 10, TradeStatus::Trading, Some(9), Some(10)),
        );

        let mut infos = BTreeMap::new();
        for s in [
            s_exit_ok,
            s_exit_t1,
            s_exit_susp,
            s_exit_ld,
            s_trim,
            s_trim_t1,
            s_dead,
            s_buy_ok,
            s_buy_lu,
            s_exit_nobar,
        ] {
            infos.insert(s, mk_info(s));
        }

        let mut ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(200, 100_000, Currency::Cny),
            positions: vec![
                mk_pos(s_exit_ok, 500, 500, 10),
                mk_pos(s_exit_t1, 200, 0, 10),
                mk_pos(s_exit_susp, 200, 200, 10),
                mk_pos(s_exit_ld, 200, 200, 10),
                mk_pos(s_exit_nobar, 200, 200, 10),
                mk_pos(s_trim, 3_000, 3_000, 10),
                mk_pos(s_trim_t1, 3_000, 0, 10),
                mk_pos(s_dead, 1_000, 1_000, 10),
            ],
            bars,
            infos,
            orders: Vec::new(),
        };

        // Validation errors on policy and target weights.
        let empty = BTreeMap::new();
        assert!(
            rebalance_target_weights_bps(
                &mut ctx,
                &empty,
                &RebalancePolicy::default().with_deadband_bps(-1)
            )
            .is_err()
        );
        assert!(
            rebalance_target_weights_bps(
                &mut ctx,
                &empty,
                &RebalancePolicy::default().with_max_total_weight_bps(0)
            )
            .is_err()
        );
        assert!(
            rebalance_target_weights_bps(
                &mut ctx,
                &empty,
                &RebalancePolicy::default().with_cost_buffer_bps(5_000)
            )
            .is_err()
        );
        assert!(
            rebalance_target_weights_bps(
                &mut ctx,
                &empty,
                &RebalancePolicy::default().with_min_order_fee_reserve(Money::cny_yuan(-1))
            )
            .is_err()
        );
        let mut neg_w = BTreeMap::new();
        neg_w.insert(s_buy_ok, -1);
        assert!(
            rebalance_target_weights_bps(&mut ctx, &neg_w, &RebalancePolicy::default()).is_err()
        );
        let mut over_w = BTreeMap::new();
        over_w.insert(s_buy_ok, 6_000);
        over_w.insert(s_trim, 5_000);
        assert!(
            rebalance_target_weights_bps(&mut ctx, &over_w, &RebalancePolicy::default()).is_err()
        );

        let mut targets = BTreeMap::new();
        targets.insert(s_trim, 1_000);
        targets.insert(s_trim_t1, 1_000);
        targets.insert(s_dead, 1_020); // within 50 bps deadband
        targets.insert(s_buy_ok, 4_000);
        targets.insert(s_buy_lu, 2_980); // blocked by limit-up
        let policy = RebalancePolicy::default()
            .with_deadband_bps(50)
            .with_max_total_weight_bps(9_900)
            .with_cost_buffer_bps(50)
            .with_min_order_fee_reserve(Money::cny_yuan(5))
            .with_order_type(OrderType::Market)
            .with_tag("rb");
        let rep = rebalance_target_weights_bps(&mut ctx, &targets, &policy).unwrap();
        assert_eq!(rep.exited, 1);
        assert_eq!(rep.trimmed, 1);
        assert_eq!(rep.bought, 1);
        assert_eq!(rep.scaled_buys, 1);
        assert_eq!(rep.skipped_deadband, 1);
        assert_eq!(rep.skipped_t1_locked, 2);
        assert_eq!(rep.skipped_suspended_or_limit, 4);
        assert_eq!(ctx.orders[0].tag_str(), "rb");

        // Exercise OnBarClose and BeforeTrading reference prices & non-CNY default zero fee reserve.
        for phase in [
            TradingPhase::OnBarClose,
            TradingPhase::BeforeTrading,
            TradingPhase::AfterTrading,
        ] {
            ctx.phase = phase;
            let bar = ctx.bars[&s_exit_ok];
            assert!(phase_ref_price(&bar, phase).is_some());
        }
        assert!(money_mul_ratio_floor(Money::cny_yuan(100), 1, 0).is_err());
        assert_eq!(
            money_mul_ratio_floor(Money::cny_yuan(100), 0, 10).unwrap(),
            Money::cny_yuan(0)
        );
        assert_eq!(
            money_mul_bps_ceil(Money::cny_yuan(100), 0).unwrap(),
            Money::cny_yuan(0)
        );
        assert!(value_to_bps_floor(Money::cny_yuan(10), Money::cny_yuan(0)).is_err());
        assert_eq!(
            value_to_bps_floor(Money::cny_yuan(0), Money::cny_yuan(100)).unwrap(),
            0
        );
        assert_eq!(
            estimate_sell_net(
                Qty::shares(1),
                Price::cny_yuan(1),
                Currency::Cny,
                4,
                50,
                Money::cny_yuan(5)
            )
            .unwrap(),
            Money::cny_yuan(0)
        );
        // Non-CNY account with None fee reserve defaults to zero.
        let mut usd_ctx = MockCtx {
            phase: TradingPhase::OnBarClose,
            account: mk_account(10_000, 10_000, Currency::Usdt),
            positions: vec![],
            bars: BTreeMap::new(),
            infos: BTreeMap::new(),
            orders: Vec::new(),
        };
        let r = rebalance_target_weights_bps(&mut usd_ctx, &empty, &RebalancePolicy::default())
            .unwrap();
        assert_eq!(r.estimated_sell_proceeds.currency, Currency::Usdt);
    }

    #[test]
    fn rebalancer_edge_branches_currency_missing_info_and_retry() {
        let a = sym("000001.SZ");
        let b = sym("000002.SZ");
        let c = sym("000003.SZ");

        // TrancheBook zero weight & overflow check.
        let mut book = TrancheBook::new(2);
        let mut zero_w = BTreeMap::new();
        zero_w.insert(a, 0);
        zero_w.insert(b, 10_000);
        book.push_tranche(zero_w).unwrap();
        assert!(!book.target_weights_bps().contains_key(&a));
        let mut over = BTreeMap::new();
        over.insert(a, 10_001);
        assert!(book.push_tranche(over).is_err());

        // Helper error paths: NONE & currency mismatch.
        assert!(align_money_to(Money::NONE, Currency::Cny, 4).is_err());
        assert!(align_money_to(Money::usdt_raw(10), Currency::Cny, 4).is_err());
        assert!(money_mul_ratio_floor(Money::NONE, 1, 1).is_err());
        assert!(money_mul_bps_ceil(Money::NONE, 1).is_err());
        assert!(value_to_bps_floor(Money::NONE, Money::cny_yuan(100)).is_err());
        assert!(value_to_bps_floor(Money::cny_yuan(10), Money::NONE).is_err());

        // phase_ref_price fallback chains across OnBarOpen, OnBarClose, BeforeTrading.
        let mut fallback_bar = mk_bar(a, 10, TradeStatus::Trading, None, None);
        fallback_bar.open = Price::NONE;
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::OnBarOpen),
            Some(Price::cny_yuan(10))
        );
        fallback_bar.pre_close = Price::NONE;
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::OnBarOpen),
            Some(Price::cny_yuan(10))
        );
        fallback_bar.close = Price::NONE;
        fallback_bar.open = Price::cny_yuan(11);
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::OnBarClose),
            Some(Price::cny_yuan(11))
        );
        fallback_bar.open = Price::NONE;
        fallback_bar.pre_close = Price::cny_yuan(12);
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::OnBarClose),
            Some(Price::cny_yuan(12))
        );
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::BeforeTrading),
            Some(Price::cny_yuan(12))
        );
        fallback_bar.pre_close = Price::NONE;
        fallback_bar.close = Price::cny_yuan(13);
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::BeforeTrading),
            Some(Price::cny_yuan(13))
        );
        fallback_bar.close = Price::NONE;
        fallback_bar.open = Price::cny_yuan(14);
        assert_eq!(
            phase_ref_price(&fallback_bar, TradingPhase::BeforeTrading),
            Some(Price::cny_yuan(14))
        );

        // Account validation errors.
        let empty = BTreeMap::new();
        let mut bad_eq = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(0, 0, Currency::Cny),
            positions: vec![],
            bars: BTreeMap::new(),
            infos: BTreeMap::new(),
            orders: vec![],
        };
        assert!(
            rebalance_target_weights_bps(&mut bad_eq, &empty, &RebalancePolicy::default()).is_err()
        );
        bad_eq.account.total_equity = Money::cny_yuan(10_000);
        bad_eq.account.available_cash = Money::NONE;
        assert!(
            rebalance_target_weights_bps(&mut bad_eq, &empty, &RebalancePolicy::default()).is_err()
        );
        bad_eq.account.available_cash = Money::usdt_raw(10_000);
        assert!(
            rebalance_target_weights_bps(&mut bad_eq, &empty, &RebalancePolicy::default()).is_err()
        );

        // Scaling down raw_sum > max_total_weight_bps, missing security_info on buy,
        // and buy retry loop with tight cash.
        let mut bars = BTreeMap::new();
        bars.insert(a, mk_bar(a, 10, TradeStatus::Trading, None, None));
        bars.insert(b, mk_bar(b, 10, TradeStatus::Trading, None, None));
        bars.insert(c, mk_bar(c, 10, TradeStatus::Trading, None, None));
        let mut infos = BTreeMap::new();
        infos.insert(a, mk_info(a));
        infos.insert(b, mk_info(b));
        // `c` intentionally has no security_info -> skipped_suspended_or_limit.
        let mut ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(2_100, 10_000, Currency::Cny),
            positions: vec![],
            bars: bars.clone(),
            infos: infos.clone(),
            orders: vec![],
        };
        let mut targets = BTreeMap::new();
        targets.insert(a, 5_000);
        targets.insert(b, 4_000);
        targets.insert(c, 1_000);
        let rep = rebalance_target_weights_bps(
            &mut ctx,
            &targets,
            &RebalancePolicy::default()
                .with_max_total_weight_bps(9_000)
                .with_cost_buffer_bps(500),
        )
        .unwrap();
        assert_eq!(rep.skipped_suspended_or_limit, 1);
        assert_eq!(rep.scaled_buys, 2);
        assert!(rep.bought >= 1);

        // Invalid buy lot rules return Err.
        let mut bad_info = mk_info(a);
        bad_info.order_qty_step = Qty::ZERO;
        let mut bad_lot_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(10_000, 10_000, Currency::Cny),
            positions: vec![],
            bars: bars.clone(),
            infos: BTreeMap::from([(a, bad_info)]),
            orders: vec![],
        };
        assert!(
            rebalance_target_weights_bps(
                &mut bad_lot_ctx,
                &BTreeMap::from([(a, 5_000)]),
                &RebalancePolicy::default()
            )
            .is_err()
        );

        // Trim where excess value rounds below one lot -> skipped_deadband.
        let mut trim_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(1_000, 10_000, Currency::Cny),
            positions: vec![mk_pos(a, 550, 550, 10)],
            bars: bars.clone(),
            infos: infos.clone(),
            orders: vec![],
        };
        let trim_skip = rebalance_target_weights_bps(
            &mut trim_ctx,
            &BTreeMap::from([(a, 5_000)]),
            &RebalancePolicy::default().with_deadband_bps(10),
        )
        .unwrap();
        assert_eq!(trim_skip.trimmed, 0);
        assert_eq!(trim_skip.skipped_deadband, 1);

        // Trim where remaining shares fall below one lot -> sells full sellable_qty.
        let mut trim_snap_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(1_000, 10_000, Currency::Cny),
            positions: vec![mk_pos(a, 650, 650, 10)],
            bars,
            infos,
            orders: vec![],
        };
        let trim_rep = rebalance_target_weights_bps(
            &mut trim_snap_ctx,
            &BTreeMap::from([(a, 5_000)]),
            &RebalancePolicy::default().with_deadband_bps(10),
        )
        .unwrap();
        assert_eq!(trim_rep.trimmed, 1);
        assert_eq!(trim_snap_ctx.orders[0].qty, Qty::shares(100));

        // Zero buy budget skips all buys cleanly.
        let mut zero_cash_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(0, 10_000, Currency::Cny),
            positions: vec![],
            bars: BTreeMap::from([(a, mk_bar(a, 10, TradeStatus::Trading, None, None))]),
            infos: BTreeMap::from([(a, mk_info(a))]),
            orders: vec![],
        };
        let zrep = rebalance_target_weights_bps(
            &mut zero_cash_ctx,
            &BTreeMap::from([(a, 5_000)]),
            &RebalancePolicy::default(),
        )
        .unwrap();
        assert_eq!(zrep.bought, 0);

        // Buy retry loop shrinks order qty when buffered cost exceeds remaining cash (unscaled path).
        let mut retry_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(1_000, 20_000, Currency::Cny),
            positions: vec![mk_pos(a, 1_900, 1_900, 10)],
            bars: BTreeMap::from([
                (a, mk_bar(a, 10, TradeStatus::Trading, None, None)),
                (b, mk_bar(b, 10, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::from([(a, mk_info(a)), (b, mk_info(b))]),
            orders: vec![],
        };
        let rrep = rebalance_target_weights_bps(
            &mut retry_ctx,
            &BTreeMap::from([(a, 9_500), (b, 500)]),
            &RebalancePolicy::default()
                .with_max_total_weight_bps(10_000)
                .with_cost_buffer_bps(200)
                .with_min_order_fee_reserve(Money::cny_yuan(50)),
        )
        .unwrap();
        assert_eq!(rrep.scaled_buys, 1);
        assert!(rrep.bought <= 1);

        // Zero-weight target entry, suspended buy, missing target bar, zero/NONE ref prices,
        // and trim missing security_info.
        let d = sym("000004.SZ");
        let e = sym("000005.SZ");
        let f = sym("000006.SZ");
        let g = sym("000007.SZ");
        let mut zero_px_bar = mk_bar(e, 10, TradeStatus::Trading, None, None);
        zero_px_bar.open = Price::NONE;
        zero_px_bar.pre_close = Price::NONE;
        zero_px_bar.close = Price::NONE;
        let mut extra_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(5_000, 10_000, Currency::Cny),
            positions: vec![mk_pos(f, 300, 300, 10), mk_pos(g, 300, 300, 10)],
            bars: BTreeMap::from([
                (b, mk_bar(b, 10, TradeStatus::Suspended, None, None)),
                (d, mk_bar(d, 10, TradeStatus::Trading, None, None)),
                (e, zero_px_bar),
                (f, zero_px_bar),
                (g, mk_bar(g, 10, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::new(), // g has no security_info on trim
            orders: vec![],
        };
        let extra_targets = BTreeMap::from([
            (a, 0),     // skipped zero target
            (b, 1_000), // suspended buy
            (c, 1_000), // missing bar
            (e, 1_000), // target zero ref price
            (g, 1_000), // trim missing security_info
        ]);
        let erep = rebalance_target_weights_bps(
            &mut extra_ctx,
            &extra_targets,
            &RebalancePolicy::default(),
        )
        .unwrap();
        assert_eq!(erep.bought, 0);
        assert_eq!(erep.trimmed, 0);
        assert_eq!(erep.skipped_suspended_or_limit, 5);

        // Target bar currency mismatch returns Err.
        let mut fx_bar = mk_bar(a, 10, TradeStatus::Trading, None, None);
        fx_bar.open = Price::usdt_raw(10_000);
        let mut fx_ctx = MockCtx {
            phase: TradingPhase::OnBarOpen,
            account: mk_account(10_000, 10_000, Currency::Cny),
            positions: vec![],
            bars: BTreeMap::from([(a, fx_bar)]),
            infos: BTreeMap::from([(a, mk_info(a))]),
            orders: vec![],
        };
        assert!(
            rebalance_target_weights_bps(
                &mut fx_ctx,
                &BTreeMap::from([(a, 5_000)]),
                &RebalancePolicy::default()
            )
            .is_err()
        );
    }

    struct RichMockCtx {
        date: DateInt,
        phase: TradingPhase,
        account: AccountView,
        positions: Vec<PositionView>,
        bars: BTreeMap<Symbol, BarView>,
        infos: BTreeMap<Symbol, SecurityInfoView>,
        industries: BTreeMap<Symbol, IndustryView>,
        ownerships: BTreeMap<Symbol, OwnershipType>,
        caps: BTreeMap<Symbol, ShareCapitalView>,
        history: BTreeMap<Symbol, Vec<HistoryBar>>,
        orders: Vec<OrderRequest>,
    }

    impl StrategyContext for RichMockCtx {
        fn current_date(&self) -> DateInt {
            self.date
        }
        fn current_time_ms(&self) -> i64 {
            0
        }
        fn bar_interval(&self) -> BarIntervalView {
            BarIntervalView::D1
        }
        fn trading_phase(&self) -> TradingPhase {
            self.phase
        }
        fn trade_day_index(&self) -> usize {
            0
        }
        fn prev_trade_date(&self, _offset: usize) -> Option<DateInt> {
            None
        }
        fn is_month_start(&self) -> bool {
            false
        }
        fn is_month_end(&self) -> bool {
            false
        }
        fn is_week_start(&self) -> bool {
            false
        }
        fn is_week_end(&self) -> bool {
            false
        }
        fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView> {
            self.infos.get(&symbol).copied()
        }
        fn all_securities(&self, _filter: &SecurityFilter) -> &[Symbol] {
            &[]
        }
        fn index_constituents(&self, _index_id: Symbol) -> &[Symbol] {
            &[]
        }
        fn industry(&self, symbol: Symbol) -> Option<IndustryView> {
            self.industries.get(&symbol).copied()
        }
        fn ownership(&self, symbol: Symbol) -> Option<OwnershipType> {
            self.ownerships.get(&symbol).copied()
        }
        fn share_capital(&self, symbol: Symbol) -> Option<ShareCapitalView> {
            self.caps.get(&symbol).copied()
        }
        fn bar(&self, symbol: Symbol) -> Option<BarView> {
            self.bars.get(&symbol).copied()
        }
        fn all_bars(&self, _filter: &SecurityFilter) -> &[BarView] {
            &[]
        }
        fn history(&self, symbol: Symbol, count: usize, _adj: AdjustMode) -> &[HistoryBar] {
            let Some(rows) = self.history.get(&symbol) else {
                return &[];
            };
            let start = rows.len().saturating_sub(count);
            &rows[start..]
        }
        fn crypto_quote(&self, _symbol: Symbol) -> Option<CryptoQuoteView> {
            None
        }
        fn index_bar(&self, _index_id: Symbol) -> Option<IndexBarView> {
            None
        }
        fn index_history(&self, _index_id: Symbol, _count: usize) -> &[IndexBarView] {
            &[]
        }
        fn account(&self) -> AccountView {
            self.account
        }
        fn position(&self, symbol: Symbol) -> Option<PositionView> {
            self.positions.iter().find(|p| p.symbol == symbol).copied()
        }
        fn positions(&self) -> &[PositionView] {
            &self.positions
        }
        fn subportfolios(&self) -> &[SubPortfolioView] {
            &[]
        }
        fn positions_in(&self, _pindex: usize) -> &[PositionView] {
            &self.positions
        }
        fn future_positions(&self, _pindex: usize) -> &[FuturePositionView] {
            &[]
        }
        fn future_position(
            &self,
            _pindex: usize,
            _symbol: Symbol,
            _side: PositionSide,
        ) -> Option<FuturePositionView> {
            None
        }
        fn future_info(&self, _symbol: Symbol) -> Option<FutureInfoView> {
            None
        }
        fn dominant_future(&self, _product: FutureProduct) -> Option<Symbol> {
            None
        }
        fn future_bar(&self, _symbol: Symbol) -> Option<FutureBarView> {
            None
        }
        fn future_history(&self, _symbol: Symbol, _count: usize) -> &[FutureBarView] {
            &[]
        }
        fn open_orders(&self) -> &[OrderView] {
            &[]
        }
        fn today_orders(&self) -> &[OrderView] {
            &[]
        }
        fn today_fills(&self) -> &[FillView] {
            &[]
        }
        fn factor(&self, _name: &str, _symbol: Symbol) -> Option<f64> {
            None
        }
        fn factors(&self, _name: &str) -> &[FactorView] {
            &[]
        }
        fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
            self.orders.push(*req);
            Ok(self.orders.len() as u64)
        }
        fn cancel_order(&mut self, _order_id: OrderId) -> StrategyResult<()> {
            Ok(())
        }
        fn transfer_cash(
            &mut self,
            _from: usize,
            _to: usize,
            _amount: Money,
        ) -> StrategyResult<()> {
            Ok(())
        }
        fn log(&mut self, _level: LogLevel, _message: &str) {}
    }

    fn mk_stock_info_full(symbol: Symbol, board: Board, list_date: DateInt) -> SecurityInfoView {
        SecurityInfoView {
            symbol,
            security_type: SecurityType::Stock,
            exchange: Exchange::Szse,
            board,
            quote_currency: Currency::Cny,
            list_date,
            delist_date: DateInt(DATE_NONE),
            tick_size: Price::cny_raw(100),
            min_order_qty: Qty::shares(100),
            order_qty_step: Qty::shares(100),
            settlement_cycle: SettlementCycle::T1,
            fee_type: FeeType::Stock,
        }
    }

    fn mk_etf_info(symbol: Symbol) -> SecurityInfoView {
        SecurityInfoView {
            symbol,
            security_type: SecurityType::Etf,
            exchange: Exchange::Sse,
            board: Board::Main,
            quote_currency: Currency::Cny,
            list_date: DateInt::from_ymd(2017, 8, 24).unwrap(),
            delist_date: DateInt(DATE_NONE),
            tick_size: Price::cny_raw(10),
            min_order_qty: Qty::shares(100),
            order_qty_step: Qty::shares(100),
            settlement_cycle: SettlementCycle::T1,
            fee_type: FeeType::Etf,
        }
    }

    fn mk_sector(symbol: Symbol, sector: &str) -> IndustryView {
        let mut bytes = [0u8; 16];
        let src = sector.as_bytes();
        bytes[..src.len()].copy_from_slice(src);
        IndustryView {
            symbol,
            sector_code: bytes,
            sector_len: src.len() as u8,
            industry_code: bytes,
            industry_len: src.len() as u8,
        }
    }

    fn mk_cap(symbol: Symbol, prev_yi: i64, curr_yi: i64) -> ShareCapitalView {
        ShareCapitalView {
            symbol,
            total_shares: Qty::shares(100_000_000),
            circulating_shares: Qty::shares(100_000_000),
            total_market_cap: Money::cny_yuan(curr_yi * 100_000_000),
            circulating_market_cap: Money::cny_yuan(curr_yi * 100_000_000),
            prev_total_market_cap: Money::cny_yuan(prev_yi * 100_000_000),
            prev_circulating_market_cap: Money::cny_yuan(prev_yi * 100_000_000),
        }
    }

    fn mk_hist_bars(closes: &[i64], amount_yuan: i64) -> Vec<HistoryBar> {
        closes
            .iter()
            .enumerate()
            .map(|(i, &c)| {
                let pre = if i == 0 { c } else { closes[i - 1] };
                HistoryBar {
                    trade_date: DateInt(20240101 + i as i32),
                    time_ms: 0,
                    pre_close: Price::cny_yuan(pre),
                    open: Price::cny_yuan(pre),
                    high: Price::cny_yuan(c.max(pre)),
                    low: Price::cny_yuan(c.min(pre)),
                    close: Price::cny_yuan(c),
                    volume: Qty::shares(1_000_000),
                    amount: Money::cny_yuan(amount_yuan),
                    trade_status: TradeStatus::Trading,
                    unit_nav: Price::NONE,
                }
            })
            .collect()
    }

    #[test]
    fn pool_filter_locked_scan_and_topk_buffer_work_across_phases() {
        let today = DateInt::from_ymd(2024, 6, 3).unwrap();
        let old = DateInt::from_ymd(2020, 1, 2).unwrap();
        let s1 = sym("000001.SZ");
        let s2 = sym("000002.SZ");
        let s3 = sym("000003.SZ");
        let s4 = sym("000004.SZ");
        let s5 = sym("000005.SZ");
        let s_star = sym("688001.SH");
        let s_chinext = sym("300001.SZ");
        let s_etf = sym("511260.SH");

        let mut bar_lim_up = mk_bar(s2, 11, TradeStatus::Trading, Some(9), Some(11));
        bar_lim_up.high = Price::cny_yuan(11);
        bar_lim_up.low = Price::cny_yuan(11);
        let mut bar_lim_dn = mk_bar(s1, 9, TradeStatus::Trading, Some(9), Some(11));
        bar_lim_dn.high = Price::cny_yuan(9);
        bar_lim_dn.low = Price::cny_yuan(9);
        let mut bar_st = mk_bar(s5, 10, TradeStatus::Trading, None, None);
        bar_st.risk_status = RiskStatus::St;

        let mut ctx = RichMockCtx {
            date: today,
            phase: TradingPhase::OnBarOpen,
            account: mk_account(50_000, 100_000, Currency::Cny),
            positions: vec![
                mk_pos(s1, 1_000, 1_000, 9),  // locked limit-down at open
                mk_pos(s4, 1_000, 1_000, 10), // held eligible inside buffer
                mk_pos(s_etf, 100, 0, 100),   // T+1 locked ETF (filtered out when scanning Stock)
            ],
            bars: BTreeMap::from([
                (s1, bar_lim_dn),
                (s2, bar_lim_up),
                (s3, mk_bar(s3, 10, TradeStatus::Trading, Some(9), Some(11))),
                (s4, mk_bar(s4, 10, TradeStatus::Trading, Some(9), Some(11))),
                (s5, bar_st),
                (s_star, mk_bar(s_star, 20, TradeStatus::Trading, None, None)),
                (
                    s_chinext,
                    mk_bar(s_chinext, 20, TradeStatus::Trading, None, None),
                ),
                (s_etf, mk_bar(s_etf, 100, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::from([
                (s1, mk_stock_info_full(s1, Board::Main, old)),
                (s2, mk_stock_info_full(s2, Board::Main, old)),
                (s3, mk_stock_info_full(s3, Board::Main, old)),
                (s4, mk_stock_info_full(s4, Board::Main, old)),
                (s5, mk_stock_info_full(s5, Board::Main, old)),
                (s_star, mk_stock_info_full(s_star, Board::Star, old)),
                (
                    s_chinext,
                    mk_stock_info_full(s_chinext, Board::ChiNext, old),
                ),
                (s_etf, mk_etf_info(s_etf)),
            ]),
            industries: BTreeMap::from([
                (s1, mk_sector(s1, "FIN")),
                (s2, mk_sector(s2, "TECH")),
                (s3, mk_sector(s3, "FIN")),
                (s4, mk_sector(s4, "CONS")),
                (s_chinext, mk_sector(s_chinext, "HEALTH")),
            ]),
            ownerships: BTreeMap::new(),
            caps: BTreeMap::from([
                (s1, mk_cap(s1, 50, 50)),
                (s2, mk_cap(s2, 50, 50)),
                (s3, mk_cap(s3, 50, 50)),
                (s4, mk_cap(s4, 50, 50)),
                (s5, mk_cap(s5, 50, 50)),
                (s_star, mk_cap(s_star, 50, 50)),
                (s_chinext, mk_cap(s_chinext, 50, 50)),
            ]),
            history: BTreeMap::from([
                (s2, mk_hist_bars(&[10; 12], 50_000_000)),
                (s3, mk_hist_bars(&[10; 12], 50_000_000)),
                (s4, mk_hist_bars(&[10; 12], 50_000_000)),
                (s_chinext, mk_hist_bars(&[10; 12], 50_000_000)),
            ]),
            orders: Vec::new(),
        };

        // Limit checks in OnBarOpen vs OnBarClose vs BeforeTrading.
        assert!(is_limit_up_locked(&bar_lim_up, TradingPhase::OnBarOpen));
        assert!(is_limit_up_locked(&bar_lim_up, TradingPhase::OnBarClose));
        assert!(!is_limit_up_locked(
            &bar_lim_up,
            TradingPhase::BeforeTrading
        ));
        assert!(is_limit_down_locked(&bar_lim_dn, TradingPhase::OnBarOpen));
        assert!(is_limit_down_locked(&bar_lim_dn, TradingPhase::OnBarClose));
        assert!(!is_limit_down_locked(
            &bar_lim_dn,
            TradingPhase::BeforeTrading
        ));

        let locked = LockedPositions::scan(&ctx, Some(SecurityType::Stock)).unwrap();
        assert_eq!(locked.held, BTreeSet::from([s1, s4]));
        assert_eq!(locked.locked, BTreeSet::from([s1]));
        assert_eq!(locked.locked_bps, 900);
        assert_eq!(locked.locked_sector_counts.get("FIN"), Some(&1));

        let filter = PoolFilter::default()
            .with_min_list_days(60)
            .with_min_avg_amount(Money::cny_yuan(30_000_000))
            .with_avg_amount_window(12, 10)
            .with_min_circ_cap(Money::cny_yuan(2_000_000_000))
            .with_min_price(Price::cny_yuan(2))
            .with_exclude_star(true)
            .with_exclude_chinext(false)
            .with_exclude_st(true)
            .with_exclude_suspended(true);
        assert!(filter.validate().is_ok());
        assert!(filter.check_eligible(&ctx, s_star).is_none());
        assert!(filter.check_eligible(&ctx, s5).is_none());
        assert!(filter.check_eligible(&ctx, s_etf).is_none());
        assert!(filter.check_eligible(&ctx, s3).is_some());

        // ranked_factor_symbols drops NaN/Inf and breaks ties deterministically.
        let ranked = ranked_factor_symbols(&[
            FactorView {
                symbol: s_star,
                value: 9.0,
            },
            FactorView {
                symbol: s2,
                value: 2.0,
            },
            FactorView {
                symbol: s5,
                value: f64::NAN,
            },
            FactorView {
                symbol: s3,
                value: 1.5,
            },
            FactorView {
                symbol: s4,
                value: 1.0,
            },
            FactorView {
                symbol: s_chinext,
                value: 0.5,
            },
            FactorView {
                symbol: s1,
                value: 10.0,
            },
        ]);
        assert_eq!(ranked[0], s1);
        assert_eq!(ranked.len(), 6);

        // Buffer retains held s4, skips locked s1, skips limit-up s2, respects sector cap FIN (1 already locked).
        let cfg = TopKBufferConfig::new(2, 3, 50);
        assert_eq!(cfg.max_per_sector(), 1);
        let sel = select_topk_with_buffer(
            &ctx,
            &ranked,
            &locked.held,
            &locked.locked,
            &locked.locked_sector_counts,
            &filter,
            &cfg,
        )
        .unwrap();
        assert_eq!(sel.selected, vec![s4, s_chinext]);
        assert_eq!(sel.retained_count, 1);
        assert_eq!(sel.new_count, 1);
        assert_eq!(sel.skipped_limit_up, 1);
        assert_eq!(sel.skipped_sector_cap, 1);

        // Phase context adapters compile and read identically.
        let mut raw_ref: &mut dyn StrategyContext = &mut ctx;
        let open_ctx = BarOpenContext::new(raw_ref);
        assert!(open_ctx.as_portfolio_reader().bar(s3).is_some());
        raw_ref = &mut ctx;
        let close_ctx = BarCloseContext::new(raw_ref);
        assert!(close_ctx.as_portfolio_reader().share_capital(s3).is_some());
        raw_ref = &mut ctx;
        let pre_ctx = BeforeTradingContext::new(raw_ref);
        assert_eq!(
            pre_ctx.as_portfolio_reader().trading_phase(),
            TradingPhase::OnBarOpen
        );
        // Validation errors.
        assert!(TopKBufferConfig::new(0, 1, 50).validate().is_err());
        assert!(TopKBufferConfig::new(5, 3, 50).validate().is_err());
        assert!(TopKBufferConfig::new(5, 5, 0).validate().is_err());
        assert!(
            PoolFilter::default()
                .with_min_list_days(-1)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn allocator_sleeves_staggered_book_deadband_and_executor_with_etf() {
        let a = sym("000001.SZ");
        let b = sym("000002.SZ");
        let etf = sym("511260.SH");
        let old = DateInt::from_ymd(2020, 1, 2).unwrap();
        let mut ctx = RichMockCtx {
            date: DateInt::from_ymd(2024, 6, 3).unwrap(),
            phase: TradingPhase::OnBarOpen,
            account: mk_account(20_000, 200_000, Currency::Cny),
            positions: vec![
                mk_pos(a, 2_000, 2_000, 10),    // 1000 bps held
                mk_pos(etf, 1_000, 1_000, 100), // 5000 bps ETF held
            ],
            bars: BTreeMap::from([
                (a, mk_bar(a, 10, TradeStatus::Trading, None, None)),
                (b, mk_bar(b, 10, TradeStatus::Trading, None, None)),
                (etf, mk_bar(etf, 100, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::from([
                (a, mk_stock_info_full(a, Board::Main, old)),
                (b, mk_stock_info_full(b, Board::Main, old)),
                (etf, mk_etf_info(etf)),
            ]),
            industries: BTreeMap::new(),
            ownerships: BTreeMap::new(),
            caps: BTreeMap::new(),
            history: BTreeMap::from([
                (
                    a,
                    mk_hist_bars(&[10, 10, 10, 10, 10, 11, 10, 11, 10, 11, 10, 11], 1),
                ),
                (
                    b,
                    mk_hist_bars(&[10, 12, 9, 13, 8, 14, 7, 15, 6, 16, 5, 17], 1),
                ),
            ]),
            orders: Vec::new(),
        };

        // Equal & InvVol allocation.
        let eq = WeightAllocator::equal()
            .allocate_bps(&ctx, &[a, b, a], 6_000)
            .unwrap();
        assert_eq!(eq[&a], 3_000);
        assert_eq!(eq[&b], 3_000);
        let iv = WeightAllocator::InvVol(InvVolConfig {
            lookback: 12,
            min_obs: 5,
            ..InvVolConfig::default()
        })
        .allocate_bps(&ctx, &[a, b], 6_000)
        .unwrap();
        assert!(iv[&a] > iv[&b]); // Lower-vol a receives higher weight.
        assert!(iv.values().sum::<i32>() <= 6_000);
        assert!(
            WeightAllocator::inv_vol(1)
                .allocate_bps(&ctx, &[a], 1_000)
                .is_err()
        );

        // merge_sleeves counts overlap and scales down proportionally.
        let s_off = BTreeMap::from([(a, 5_000), (b, 3_000)]);
        let s_def = BTreeMap::from([(b, 4_000)]);
        let merged = merge_sleeves(&[&s_off, &s_def], 9_000).unwrap();
        assert_eq!(merged.overlap_count, 1);
        assert!(merged.scaled_down);
        assert!(merged.total_bps <= 9_000);
        assert!(merge_sleeves(&[&BTreeMap::from([(a, -1)])], 9_000).is_err());

        // StaggeredWeightBook current_slot_symbols & locked scaling.
        let mut book = StaggeredWeightBook::new(2);
        book.push_tranche(BTreeMap::from([(a, 6_000)])).unwrap();
        book.push_tranche(BTreeMap::from([(b, 6_000)])).unwrap();
        assert_eq!(book.current_slot_symbols(), BTreeSet::from([a]));
        let scaled = book.target_weights_bps_with_locked(&BTreeSet::from([a]), 2_000, 4_000);
        assert!(!scaled.contains_key(&a));
        assert_eq!(scaled[&b], 2_000);

        // Deadband rules.
        assert!(Deadband::Bps(50).should_skip(100, 150));
        assert!(!Deadband::Bps(50).should_skip(100, 151));
        assert!(Deadband::RelativePct(20).should_skip(65, 80)); // diff=15, 15*100 <= 80*20=1600
        assert!(!Deadband::RelativePct(20).should_skip(60, 80));
        assert!(
            Deadband::RelativePctMinBps {
                pct: 10,
                min_bps: 25
            }
            .should_skip(100, 120)
        );
        assert!(Deadband::Bps(-1).validate().is_err());
        assert!(Deadband::RelativePct(101).validate().is_err());

        // ThreePassExecutor: budget overflow & overlap rejected.
        let exec = ThreePassExecutor::new()
            .with_stock_deadband(Deadband::RelativePct(20))
            .with_etf_deadband(Deadband::Bps(50))
            .with_max_total_weight_bps(9_500);
        assert!(
            exec.execute_with_etf(
                &mut ctx,
                &BTreeMap::from([(a, 6_000)]),
                &BTreeMap::from([(etf, 3_000)]),
                1_000
            )
            .is_err()
        );
        assert!(
            exec.execute_with_etf(
                &mut ctx,
                &BTreeMap::from([(etf, 1_000)]),
                &BTreeMap::from([(etf, 1_000)]),
                0
            )
            .is_err()
        );

        // ThreePassExecutor::execute_with_etf:
        // - a held at 1000, target 1000 -> skipped by RelativePct(20)
        // - b new entry at 80 bps (< 100 bps) -> NOT skipped because skip_deadband_on_entry=true
        // - etf held at 5000, target 5040 -> skipped by ETF Bps(50)
        let rep = exec
            .execute_with_etf(
                &mut ctx,
                &BTreeMap::from([(a, 1_000), (b, 80)]),
                &BTreeMap::from([(etf, 5_040)]),
                0,
            )
            .unwrap();
        assert_eq!(rep.skipped_deadband, 2);
        assert_eq!(rep.bought, 1);
        assert_eq!(ctx.orders[0].symbol, b);
    }

    #[test]
    fn portfolio_edge_cases_validation_builders_and_tail_scan() {
        let today = DateInt::from_ymd(2024, 6, 3).unwrap();
        let old = DateInt::from_ymd(2020, 1, 2).unwrap();
        let recent = DateInt::from_ymd(2024, 5, 20).unwrap();
        let a = sym("000001.SZ");
        let b = sym("000002.SZ");
        let c = sym("000003.SZ");
        let d = sym("000004.SZ");
        let e = sym("000005.SZ");
        let chinext = sym("300001.SZ");
        let etf = sym("511260.SH");

        // Builders & validation on ThreePassExecutor, Deadband, PoolFilter, Allocator, merge_*.
        let exec_def = ThreePassExecutor::default();
        assert!(exec_def.policy().skip_deadband_on_entry);
        let custom_pol = RebalancePolicy::default()
            .with_deadband(Deadband::Bps(10))
            .with_etf_deadband(Deadband::Bps(5));
        let exec = ThreePassExecutor::from_policy(custom_pol)
            .with_skip_deadband_on_entry(false)
            .with_min_order_fee_reserve(Money::cny_yuan(5))
            .with_order_type(OrderType::Market)
            .with_cost_buffer_bps(40)
            .with_tag("edge");
        assert!(!exec.policy().skip_deadband_on_entry);
        assert_eq!(exec.policy().cost_buffer_bps, 40);
        assert_eq!(exec.policy().tag_str(), "edge");
        assert!(
            Deadband::RelativePctMinBps {
                pct: 101,
                min_bps: 0
            }
            .validate()
            .is_err()
        );
        assert!(
            Deadband::RelativePctMinBps {
                pct: 10,
                min_bps: -1
            }
            .validate()
            .is_err()
        );

        let mut book = StaggeredWeightBook::new(2);
        book.push_tranche(BTreeMap::from([(a, 5_000)])).unwrap();
        assert!(
            book.target_weights_bps_with_locked(&BTreeSet::new(), 10_000, 9_000)
                .is_empty()
        );

        // Limit lock & position lock edge cases.
        let no_lim = mk_bar(a, 10, TradeStatus::Trading, None, None);
        assert!(!is_limit_up_locked(&no_lim, TradingPhase::OnBarOpen));
        assert!(!is_limit_down_locked(&no_lim, TradingPhase::OnBarOpen));
        let mut missing_lim = no_lim;
        missing_lim.has_price_limit = true;
        assert!(!is_limit_up_locked(&missing_lim, TradingPhase::OnBarClose));
        assert!(!is_limit_down_locked(
            &missing_lim,
            TradingPhase::OnBarClose
        ));
        let pos_t1 = mk_pos(a, 100, 0, 10);
        assert!(is_position_locked(
            &pos_t1,
            Some(&no_lim),
            TradingPhase::OnBarOpen
        ));
        let pos_ok = mk_pos(a, 100, 100, 10);
        assert!(is_position_locked(&pos_ok, None, TradingPhase::OnBarOpen));
        let susp = mk_bar(a, 10, TradeStatus::Suspended, None, None);
        assert!(is_position_locked(
            &pos_ok,
            Some(&susp),
            TradingPhase::OnBarOpen
        ));

        // PoolFilter validation errors.
        assert!(
            PoolFilter::default()
                .with_min_avg_amount(Money::cny_yuan(-1))
                .validate()
                .is_err()
        );
        assert!(
            PoolFilter::default()
                .with_min_avg_amount(Money::cny_yuan(100))
                .with_avg_amount_window(5, 10)
                .validate()
                .is_err()
        );
        assert!(
            PoolFilter::default()
                .with_min_circ_cap(Money::cny_yuan(-1))
                .validate()
                .is_err()
        );
        assert!(
            PoolFilter::default()
                .with_min_price(Price::cny_yuan(-1))
                .validate()
                .is_err()
        );

        let mut delisted = mk_stock_info_full(d, Board::Main, old);
        delisted.delist_date = today;
        let mut no_mv_pos = mk_pos(b, 100, 0, 10);
        no_mv_pos.market_value = Money::NONE;
        let mut zero_pos = mk_pos(c, 0, 0, 10);
        zero_pos.total_qty = Qty::ZERO;
        let mut cap_no_curr = mk_cap(c, 50, 50);
        cap_no_curr.circulating_market_cap = Money::NONE;
        let mut hist_short = mk_hist_bars(&[10; 5], 50_000_000);
        hist_short[0].trade_status = TradeStatus::Suspended;
        let mut hist_low_amt = mk_hist_bars(&[10; 12], 1_000);
        hist_low_amt[0].trade_status = TradeStatus::Suspended;
        let mut lim_up_bar = mk_bar(e, 11, TradeStatus::Trading, Some(9), Some(11));
        lim_up_bar.high = Price::cny_yuan(11);
        lim_up_bar.low = Price::cny_yuan(11);
        let ctx = RichMockCtx {
            date: today,
            phase: TradingPhase::OnBarClose,
            account: mk_account(10_000, 100_000, Currency::Cny),
            positions: vec![no_mv_pos, zero_pos],
            bars: BTreeMap::from([
                (a, mk_bar(a, 10, TradeStatus::Trading, None, None)),
                (b, mk_bar(b, 10, TradeStatus::Trading, None, None)),
                (c, mk_bar(c, 10, TradeStatus::Trading, None, None)),
                (d, mk_bar(d, 10, TradeStatus::Trading, None, None)),
                (e, lim_up_bar),
                (
                    chinext,
                    mk_bar(chinext, 10, TradeStatus::Trading, None, None),
                ),
                (etf, mk_bar(etf, 100, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::from([
                (a, mk_stock_info_full(a, Board::Main, old)),
                (b, mk_stock_info_full(b, Board::Main, recent)),
                (c, mk_stock_info_full(c, Board::Main, old)),
                (d, delisted),
                (e, mk_stock_info_full(e, Board::Main, old)),
                (chinext, mk_stock_info_full(chinext, Board::ChiNext, old)),
                (etf, mk_etf_info(etf)),
            ]),
            industries: BTreeMap::from([
                (b, mk_sector(b, "")),
                (c, mk_sector(c, "IND")),
                (a, mk_sector(a, "IND")),
            ]),
            ownerships: BTreeMap::from([(a, OwnershipType::CentralSoe)]),
            caps: BTreeMap::from([
                (a, mk_cap(a, 50, 50)),
                (c, cap_no_curr),
                (e, mk_cap(e, 50, 50)),
            ]),
            history: BTreeMap::from([
                (a, mk_hist_bars(&[10; 12], 50_000_000)),
                (b, hist_short),
                (c, hist_low_amt),
                (e, mk_hist_bars(&[10; 12], 50_000_000)),
            ]),
            orders: Vec::new(),
        };

        // Test dyn StrategyContext bridge + invalid equity error + empty sector fallback + market_value fallback.
        let dyn_ref: &dyn StrategyContext = &ctx;
        assert!(dyn_ref.as_portfolio_reader().bar(a).is_some());
        let scan = LockedPositions::scan(&ctx, None).unwrap();
        assert!(scan.locked.contains(&b));
        assert!(scan.locked_sector_counts.contains_key("__UNKNOWN__"));
        assert_eq!(scan.locked_bps, 100);

        // PoolFilter rejection branches in OnBarClose.
        let filter = PoolFilter::default()
            .with_security_type(Some(SecurityType::Stock))
            .with_min_avg_amount(Money::cny_yuan(10_000_000))
            .with_avg_amount_window(12, 10)
            .with_min_circ_cap(Money::cny_yuan(2_000_000_000))
            .with_min_price(Price::cny_yuan(11))
            .with_exclude_chinext(true);
        assert!(filter.check_eligible(&ctx, d).is_none()); // delisted
        assert!(filter.check_eligible(&ctx, b).is_none()); // recent list_date
        assert!(filter.check_eligible(&ctx, chinext).is_none()); // chinext excluded
        assert!(filter.check_eligible(&ctx, c).is_none()); // price < 11
        let filter_ok = filter.clone().with_min_price(Price::cny_yuan(5));
        assert!(filter_ok.check_eligible(&ctx, c).is_none()); // avg_amount below threshold
        assert!(filter_ok.check_eligible(&ctx, a).is_some());
        let filter_short = PoolFilter::default()
            .with_min_avg_amount(Money::cny_yuan(1))
            .with_avg_amount_window(12, 10);
        assert!(filter_short.check_eligible(&ctx, b).is_none()); // insufficient valid days
        assert!(
            PoolFilter::default()
                .with_min_price(Price::usdt_raw(10_000))
                .check_eligible(&ctx, a)
                .is_none()
        );
        assert!(
            PoolFilter::default()
                .with_min_circ_cap(Money::cny_yuan(900_000_000_000))
                .check_eligible(&ctx, a)
                .is_none()
        );
        assert!(
            PoolFilter::default()
                .with_ownership_mask(OwnershipType::MASK_SOE)
                .check_eligible(&ctx, a)
                .is_some()
        );
        assert!(
            PoolFilter::default()
                .with_ownership_mask(OwnershipType::MASK_PRIVATE)
                .check_eligible(&ctx, a)
                .is_none()
        );
        assert!(
            PoolFilter::default()
                .with_ownership_mask(OwnershipType::MASK_ALL)
                .check_eligible(&ctx, c)
                .is_none()
        );

        // select_topk_with_buffer tail scan hitting limit-up and sector cap after buffer filled.
        let mut ctx_tail = ctx;
        let f = sym("000006.SZ");
        ctx_tail
            .bars
            .insert(f, mk_bar(f, 10, TradeStatus::Trading, None, None));
        ctx_tail
            .infos
            .insert(f, mk_stock_info_full(f, Board::Main, old));
        ctx_tail.industries.insert(f, mk_sector(f, "UTIL"));
        let sel = select_topk_with_buffer(
            &ctx_tail,
            &[a, chinext, e, c, f],
            &BTreeSet::from([a]),
            &BTreeSet::new(),
            &BTreeMap::from([("IND".to_owned(), 0)]),
            &PoolFilter::default()
                .with_min_list_days(0)
                .with_exclude_chinext(true),
            &TopKBufferConfig::new(2, 2, 50),
        )
        .unwrap();
        assert_eq!(sel.selected, vec![a, f]);
        assert_eq!(sel.skipped_limit_up, 1);
        assert_eq!(sel.skipped_sector_cap, 1);
        let mut ctx = ctx_tail;

        // Allocator & merge error paths.
        assert!(
            WeightAllocator::equal()
                .allocate_bps(&ctx, &[a], -1)
                .is_err()
        );
        assert!(
            WeightAllocator::equal()
                .allocate_bps(&ctx, &[], 1_000)
                .unwrap()
                .is_empty()
        );
        assert!(
            WeightAllocator::equal()
                .allocate_bps(&ctx, &[a], 0)
                .unwrap()
                .is_empty()
        );
        assert!(
            WeightAllocator::InvVol(InvVolConfig {
                clip_min: 2.0,
                clip_max: 1.0,
                ..InvVolConfig::default()
            })
            .allocate_bps(&ctx, &[a], 1_000)
            .is_err()
        );
        assert!(merge_sleeves(&[], -1).is_err());
        let no_scale = merge_sleeves(&[&BTreeMap::from([(a, 0), (b, 1_000)])], 5_000).unwrap();
        assert!(!no_scale.scaled_down);
        assert_eq!(no_scale.total_bps, 1_000);
        assert!(merge_equity_and_etf(&BTreeMap::new(), &BTreeMap::new(), -1, 9_000).is_err());
        assert!(merge_equity_and_etf(&BTreeMap::new(), &BTreeMap::new(), 0, 0).is_err());
        assert!(
            merge_equity_and_etf(&BTreeMap::from([(a, -1)]), &BTreeMap::new(), 0, 9_000).is_err()
        );
        assert!(
            merge_equity_and_etf(&BTreeMap::new(), &BTreeMap::from([(etf, -1)]), 0, 9_000).is_err()
        );
        assert!(
            merge_equity_and_etf(
                &BTreeMap::from([(a, 0)]),
                &BTreeMap::from([(etf, 0)]),
                0,
                9_000
            )
            .unwrap()
            .is_empty()
        );

        // LockedPositions::scan invalid equity error.
        ctx.account.total_equity = Money::zero(Currency::Cny, 4);
        assert!(LockedPositions::scan(&ctx, None).is_err());
    }

    #[test]
    fn v6_signed_rolling_book_deadband_merge_flip_margin_unlock_and_attribution() {
        // ABI version untouched.
        assert_eq!(crate::ABI_VERSION, 6);

        let a = sym("BTCUSDT-PERP.BINANCE");
        let b = sym("ETHUSDT-PERP.BINANCE");
        let s1 = sym("000001.SZ");
        let s2 = sym("000002.SZ");

        // Signed RollingWeightBook / ColdStartMode aliases + push_and_blend + gross cap.
        let mut book = RollingWeightBook::with_signed_warmup(2, ColdStartMode::Immediate, 20_000);
        let w1 = book
            .push_and_blend(BTreeMap::from([(a, 10_000), (b, -10_000)]))
            .unwrap();
        assert_eq!(w1[&a], 10_000);
        assert_eq!(w1[&b], -10_000);
        let w2 = book
            .push_and_blend(BTreeMap::from([(a, -10_000), (b, 10_000)]))
            .unwrap();
        assert!(w2.is_empty());
        assert!(
            book.push_signed_tranche(BTreeMap::from([(a, 15_000), (b, -6_000)]))
                .is_err()
        );

        // Deadband::RelativeBps: scales with max(|cur|, |target|), never skips full exit or cross-zero flip.
        let db = Deadband::RelativeBps {
            rel_bps: 2_000, // 20%
            min_bps: 20,
        };
        assert!(db.validate().is_ok());
        assert!(
            Deadband::RelativeBps {
                rel_bps: 10_001,
                min_bps: 0
            }
            .validate()
            .is_err()
        );
        assert!(db.should_skip(1_000, 1_150)); // diff=150 <= max(20, 230)=230
        assert!(!db.should_skip(1_000, 1_300)); // diff=300 > 260
        assert!(db.should_skip(50, 65)); // diff=15 <= min_bps=20
        assert!(!db.should_skip(100, 0)); // full close never skipped
        assert!(!db.should_skip(10, -10)); // cross-zero flip never skipped

        // merge_weight_books_bps netting, gross cap, and error paths.
        let b1 = BTreeMap::from([(a, 10_000), (b, -8_000)]);
        let b2 = BTreeMap::from([(a, -6_000), (b, -8_000)]);
        let merged = merge_weight_books_bps(&[(&b1, 5_000), (&b2, 5_000)], Some(9_000)).unwrap();
        // raw: a = +2000, b = -8000 -> gross = 10000 > 9000 -> scaled by 0.9
        assert_eq!(merged[&a], 1_800);
        assert_eq!(merged[&b], -7_200);
        assert!(merge_weight_books_bps(&[(&b1, -1)], None).is_err());
        assert!(merge_weight_books_bps(&[(&b1, 5_000)], Some(-1)).is_err());
        assert!(
            merge_weight_books_bps(&[(&b1, 5_000)], Some(0))
                .unwrap()
                .is_empty()
        );

        // CryptoPerp 2x leveraged cross-zero flip with tight margin: Pass 1 reduce_only unwind,
        // Pass 3 second leg safely capped without over-allocating margin for leverage-amplified fees.
        let mk_perp_info = |s: Symbol| crate::types::SecurityInfoView {
            symbol: s,
            security_type: crate::types::SecurityType::CryptoPerp,
            exchange: crate::types::Exchange::Binance,
            board: crate::types::Board::CryptoPerp,
            quote_currency: Currency::Usdt,
            list_date: crate::types::DateInt(20200101),
            delist_date: crate::types::DateInt(crate::types::DATE_NONE),
            tick_size: Price::usdt_raw(100),
            min_order_qty: Qty::from_raw(100, 4),
            order_qty_step: Qty::from_raw(100, 4),
            settlement_cycle: crate::types::SettlementCycle::T0,
            fee_type: crate::types::FeeType::CryptoPerp,
        };
        let mk_perp_bar = |s: Symbol, px_usdt: i64| {
            let p = Price::from_raw(px_usdt * 10_000, Currency::Usdt, 4);
            BarView {
                symbol: s,
                trade_date: crate::types::DateInt(20240102),
                time_ms: 0,
                pre_close: p,
                open: p,
                high: p,
                low: p,
                close: p,
                volume: Qty::from_raw(10_000_000, 4),
                amount: Money::from_raw(px_usdt * 10_000_000, Currency::Usdt, 4),
                trade_status: TradeStatus::Trading,
                risk_status: crate::types::RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Price::NONE,
                limit_down: Price::NONE,
                unit_nav: Price::NONE,
            }
        };
        let mut perp_acct = mk_account(0, 100_000, Currency::Usdt);
        // Holding +1500 @ 100 = 150,000 notional -> margin_used=75,000, available_margin=25,000 (2x max lev).
        perp_acct.margin_used = Money::from_raw(75_000 * 10_000, Currency::Usdt, 4);
        perp_acct.available_margin = Money::from_raw(25_000 * 10_000, Currency::Usdt, 4);
        let perp_pos = crate::types::PositionView {
            symbol: a,
            total_qty: Qty::from_raw(1_500 * 10_000, 4),
            sellable_qty: Qty::from_raw(1_500 * 10_000, 4),
            today_bought_qty: Qty::ZERO,
            frozen_sell_qty: Qty::ZERO,
            avg_cost: Price::from_raw(100 * 10_000, Currency::Usdt, 4),
            last_price: Price::from_raw(100 * 10_000, Currency::Usdt, 4),
            market_value: Money::from_raw(150_000 * 10_000, Currency::Usdt, 4),
            unrealized_pnl: Money::zero(Currency::Usdt, 4),
        };
        let mut perp_ctx = MockCtx {
            phase: TradingPhase::OnBarClose,
            account: perp_acct,
            positions: vec![perp_pos],
            bars: BTreeMap::from([(a, mk_perp_bar(a, 100)), (b, mk_perp_bar(b, 100))]),
            infos: BTreeMap::from([(a, mk_perp_info(a)), (b, mk_perp_info(b))]),
            orders: Vec::new(),
        };
        let exec = ThreePassExecutor::new()
            .with_allow_short(true)
            .with_max_leverage_bps(20_000)
            .with_stock_deadband(db)
            .with_cost_buffer_bps(50);
        let targets = BTreeMap::from([(a, -10_000), (b, 10_000)]);
        let rep = exec.execute(&mut perp_ctx, &targets).unwrap();
        assert_eq!(rep.flipped, 1);
        assert!(perp_ctx.orders[0].reduce_only);
        assert_eq!(perp_ctx.orders[0].symbol, a);
        assert_eq!(perp_ctx.orders[0].side, Side::Sell);
        assert_eq!(perp_ctx.orders[0].qty, Qty::from_raw(1_500 * 10_000, 4));
        // Leveraged margin check: close notional 150k, close cost = 750 margin -> 1.5k notional eq ->
        // released = 148,500; base_notional_room = 25k * 2 = 50k -> total budget = 198,500 (<= 200k gross cap).
        assert_eq!(rep.buy_budget.raw(), 198_500 * 10_000);
        assert_eq!(rep.scaled_buys, 2);
        // Sum of Pass 3 opening notionals + 2x leveraged opening buffer (100 bps) must fit within budget.
        let open_notional_raw: i128 = perp_ctx.orders[1..]
            .iter()
            .map(|o| i128::from(o.qty.raw()) * 100 / 10_000 * 10_000)
            .sum();
        let req_with_lev_buf = open_notional_raw * 10_100 / 10_000;
        assert!(req_with_lev_buf <= i128::from(rep.buy_budget.raw()));

        // A-share OnBarClose full rotation with include_overnight_unlock=true uses total_qty (sellable_qty=0).
        let mut cn_ctx = MockCtx {
            phase: TradingPhase::OnBarClose,
            account: mk_account(0, 100_000, Currency::Cny),
            positions: vec![mk_pos(s1, 10_000, 0, 10)],
            bars: BTreeMap::from([
                (s1, mk_bar(s1, 10, TradeStatus::Trading, None, None)),
                (s2, mk_bar(s2, 10, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::from([(s1, mk_info(s1)), (s2, mk_info(s2))]),
            orders: Vec::new(),
        };
        let cn_exec = ThreePassExecutor::new().with_include_overnight_unlock(true);
        let cn_rep = cn_exec
            .execute(&mut cn_ctx, &BTreeMap::from([(s2, 9_500)]))
            .unwrap();
        assert_eq!(cn_rep.exited, 1);
        assert_eq!(cn_rep.bought, 1);
        assert_eq!(cn_rep.skipped_t1_locked, 0);

        // BookAttributionTracker causal shadow returns & correlation matrix.
        let mut tracker = BookAttributionTracker::new(365);
        assert_eq!(tracker.periods_per_year(), 365);
        let p = |v: i64| Price::from_raw(v * 10_000, Currency::Usdt, 4);
        // Bar 0 records weights only (no prior bar return).
        tracker.record_bar(
            "alpha",
            &BTreeMap::from([(a, 10_000)]),
            &BTreeMap::from([(a, p(100))]),
        );
        tracker.record_bar(
            "beta",
            &BTreeMap::from([(a, -10_000)]),
            &BTreeMap::from([(a, p(100))]),
        );
        assert!(tracker.book_returns_e8("alpha").unwrap().is_empty());
        // Bar 1 realizes +10% for alpha, -10% for beta.
        tracker.record_bar(
            "alpha",
            &BTreeMap::from([(a, 10_000)]),
            &BTreeMap::from([(a, p(110))]),
        );
        tracker.record_bar(
            "beta",
            &BTreeMap::from([(a, -10_000)]),
            &BTreeMap::from([(a, p(110))]),
        );
        // Bar 2 realizes -10/110 for alpha, +10/110 for beta.
        tracker.record_bar(
            "alpha",
            &BTreeMap::from([(a, 10_000)]),
            &BTreeMap::from([(a, p(100))]),
        );
        tracker.record_bar(
            "beta",
            &BTreeMap::from([(a, -10_000)]),
            &BTreeMap::from([(a, p(100))]),
        );
        assert_eq!(tracker.book_returns_e8("alpha").unwrap()[0], 10_000_000);
        assert_eq!(tracker.book_returns_e8("beta").unwrap()[0], -10_000_000);
        let summary = tracker.summary();
        assert_eq!(summary.names, vec!["alpha", "beta"]);
        assert!(summary.correlation_matrix[0][1] < -0.999);
        assert!(summary.metrics["alpha"].ann_volatility > 0.0);

        // Additional edge branches for TrancheBook::new_signed, merge_weight_books_bps,
        // rebalance_signed_weights_bps (exit, trim, short open, deadband skip, missing bar),
        // BookAttributionTracker skips, and empty/constant stats.
        let mut signed_only = TrancheBook::new_signed(2, 10_000);
        assert!(
            signed_only
                .push_signed_tranche(BTreeMap::from([(a, 0), (b, -5_000)]))
                .is_ok()
        );
        let merged_edge =
            merge_weight_books_bps(&[(&BTreeMap::from([(a, 0), (b, 5_000)]), 0)], Some(10_000))
                .unwrap();
        assert!(merged_edge.is_empty());
        let mut trim_ctx = MockCtx {
            phase: TradingPhase::OnBarClose,
            account: perp_acct,
            positions: vec![
                perp_pos,
                crate::types::PositionView {
                    symbol: s1,
                    total_qty: Qty::from_raw(-500 * 10_000, 4),
                    sellable_qty: Qty::from_raw(500 * 10_000, 4),
                    today_bought_qty: Qty::ZERO,
                    frozen_sell_qty: Qty::ZERO,
                    avg_cost: Price::from_raw(10 * 10_000, Currency::Usdt, 4),
                    last_price: Price::from_raw(10 * 10_000, Currency::Usdt, 4),
                    market_value: Money::from_raw(5_000 * 10_000, Currency::Usdt, 4),
                    unrealized_pnl: Money::zero(Currency::Usdt, 4),
                },
            ],
            bars: BTreeMap::from([(a, mk_perp_bar(a, 100)), (b, mk_perp_bar(b, 100))]),
            infos: BTreeMap::from([(a, mk_perp_info(a)), (b, mk_perp_info(b))]),
            orders: Vec::new(),
        };
        let trim_exec = ThreePassExecutor::new()
            .with_allow_short(true)
            .with_max_leverage_bps(20_000)
            .with_stock_deadband(Deadband::RelativeBps {
                rel_bps: 1_000,
                min_bps: 20,
            })
            .with_cost_buffer_bps(10);
        // Trim a from +150% -> +100% (reduce_only sell), exit s1 (skipped no bar), short b -50%.
        let trim_rep = trim_exec
            .execute(&mut trim_ctx, &BTreeMap::from([(a, 10_000), (b, -5_000)]))
            .unwrap();
        assert_eq!(trim_rep.trimmed, 1);
        assert_eq!(trim_rep.bought, 1);
        assert_eq!(trim_rep.skipped_suspended_or_limit, 1);
        assert!(trim_ctx.orders[0].reduce_only);
        // Tracker edge cases: zero weight, missing price, NONE price, currency mismatch.
        tracker.record_bar(
            "edge",
            &BTreeMap::from([(a, 10_000), (b, 0), (s1, 5_000)]),
            &BTreeMap::from([(a, p(100)), (b, Price::NONE)]),
        );
        tracker.record_bar(
            "edge",
            &BTreeMap::from([(a, 10_000)]),
            &BTreeMap::from([(a, Price::cny_yuan(100))]),
        );
        let edge_summary = tracker.summary();
        assert_eq!(edge_summary.metrics["edge"].bars, 1);
        let mut long_only = TrancheBook::new(2);
        let lo_w = long_only
            .push_and_blend(BTreeMap::from([(s1, 5_000)]))
            .unwrap();
        assert_eq!(lo_w[&s1], 5_000);
        // stats.rs empty & constant-series edge branches.
        let empty_metrics = crate::stats::compute_book_attribution_fixed(&[], 365.0);
        assert_eq!(empty_metrics.bars, 0);
        assert_eq!(empty_metrics.sharpe.to_bits(), 0.0_f64.to_bits());
        let const_corr = crate::stats::return_correlation_matrix_fixed(&[&[1, 1, 1], &[0, 0, 0]]);
        assert_eq!(const_corr[0][1].to_bits(), 0.0_f64.to_bits());
        let short_exit_pos = crate::types::PositionView {
            symbol: b,
            total_qty: Qty::from_raw(-100 * 10_000, 4),
            sellable_qty: Qty::from_raw(100 * 10_000, 4),
            today_bought_qty: Qty::ZERO,
            frozen_sell_qty: Qty::ZERO,
            avg_cost: Price::from_raw(100 * 10_000, Currency::Usdt, 4),
            last_price: Price::from_raw(100 * 10_000, Currency::Usdt, 4),
            market_value: Money::from_raw(10_000 * 10_000, Currency::Usdt, 4),
            unrealized_pnl: Money::zero(Currency::Usdt, 4),
        };
        let mut db_skip_ctx = MockCtx {
            phase: TradingPhase::OnBarClose,
            account: perp_acct,
            positions: vec![perp_pos, short_exit_pos],
            bars: BTreeMap::from([(a, mk_perp_bar(a, 100)), (b, mk_perp_bar(b, 100))]),
            infos: BTreeMap::from([(a, mk_perp_info(a)), (b, mk_perp_info(b))]),
            orders: Vec::new(),
        };
        // a stays within RelativeBps deadband (150% vs 145%); b flips short -> long (reduce_only Buy + open Buy).
        let db_rep = exec
            .execute(&mut db_skip_ctx, &BTreeMap::from([(a, 14_500), (b, 4_000)]))
            .unwrap();
        assert_eq!(db_rep.flipped, 1);
        assert_eq!(db_rep.skipped_deadband, 1);
        assert_eq!(db_skip_ctx.orders[0].side, Side::Buy);
        assert!(db_skip_ctx.orders[0].reduce_only);
        // Short exit with target=0 (buy to close).
        let mut close_short_ctx = MockCtx {
            phase: TradingPhase::OnBarClose,
            account: perp_acct,
            positions: vec![short_exit_pos],
            bars: BTreeMap::from([(b, mk_perp_bar(b, 100))]),
            infos: BTreeMap::from([(b, mk_perp_info(b))]),
            orders: Vec::new(),
        };
        let cs_rep = exec
            .execute(&mut close_short_ctx, &BTreeMap::new())
            .unwrap();
        assert_eq!(cs_rep.exited, 1);
        assert_eq!(close_short_ctx.orders[0].side, Side::Buy);
        assert!(close_short_ctx.orders[0].reduce_only);
        // Zero-target exit with no bar is skipped; invalid total_equity returns Err.
        let mut err_ctx = close_short_ctx;
        err_ctx.account.total_equity = Money::zero(Currency::Usdt, 4);
        assert!(exec.execute(&mut err_ctx, &BTreeMap::new()).is_err());
        // Signed RollingWeightBook cap scaling when average gross exceeds max_gross_bps (edge).
        let mut sb = RollingWeightBook::new_signed(1, 10_000);
        sb.push_signed_tranche(BTreeMap::from([(a, 6_000), (b, -4_000)]))
            .unwrap();
        let sb_w = sb.target_weights_bps();
        assert_eq!(sb_w[&a], 6_000);
        assert_eq!(sb_w[&b], -4_000);
        assert!(
            sb.push_signed_tranche(BTreeMap::from([(a, i32::MAX)]))
                .is_err()
        );
        assert!(
            TrancheBook::new_signed(1, 5_000)
                .push_signed_tranche(BTreeMap::from([(a, 3_000), (b, -3_000)]))
                .is_err()
        );
    }

    #[test]
    fn rebalance_routes_to_stock_subportfolio_and_never_borrows_futures_cash() {
        struct MultiSpCtx {
            phase: TradingPhase,
            account: AccountView,
            subportfolios: Vec<SubPortfolioView>,
            positions: Vec<Vec<PositionView>>,
            bars: BTreeMap<Symbol, BarView>,
            infos: BTreeMap<Symbol, SecurityInfoView>,
            orders: Vec<OrderRequest>,
        }
        impl StrategyContext for MultiSpCtx {
            fn current_date(&self) -> DateInt {
                DateInt(20240102)
            }
            fn current_time_ms(&self) -> i64 {
                0
            }
            fn bar_interval(&self) -> BarIntervalView {
                BarIntervalView::D1
            }
            fn trading_phase(&self) -> TradingPhase {
                self.phase
            }
            fn trade_day_index(&self) -> usize {
                0
            }
            fn prev_trade_date(&self, _: usize) -> Option<DateInt> {
                Some(DateInt(20240101))
            }
            fn is_month_start(&self) -> bool {
                false
            }
            fn is_month_end(&self) -> bool {
                false
            }
            fn is_week_start(&self) -> bool {
                false
            }
            fn is_week_end(&self) -> bool {
                false
            }
            fn security_info(&self, s: Symbol) -> Option<SecurityInfoView> {
                self.infos.get(&s).copied()
            }
            fn all_securities(&self, _: &SecurityFilter) -> &[Symbol] {
                &[]
            }
            fn index_constituents(&self, _: Symbol) -> &[Symbol] {
                &[]
            }
            fn industry(&self, _: Symbol) -> Option<IndustryView> {
                None
            }
            fn ownership(&self, _: Symbol) -> Option<OwnershipType> {
                None
            }
            fn share_capital(&self, _: Symbol) -> Option<ShareCapitalView> {
                None
            }
            fn bar(&self, s: Symbol) -> Option<BarView> {
                self.bars.get(&s).copied()
            }
            fn all_bars(&self, _: &SecurityFilter) -> &[BarView] {
                &[]
            }
            fn history(&self, _: Symbol, _: usize, _: AdjustMode) -> &[HistoryBar] {
                &[]
            }
            fn crypto_quote(&self, _: Symbol) -> Option<CryptoQuoteView> {
                None
            }
            fn index_bar(&self, _: Symbol) -> Option<IndexBarView> {
                None
            }
            fn index_history(&self, _: Symbol, _: usize) -> &[IndexBarView] {
                &[]
            }
            fn account(&self) -> AccountView {
                self.account
            }
            fn position(&self, s: Symbol) -> Option<PositionView> {
                self.positions
                    .iter()
                    .flatten()
                    .find(|p| p.symbol == s)
                    .copied()
            }
            fn positions(&self) -> &[PositionView] {
                &self.positions[0]
            }
            fn subportfolios(&self) -> &[SubPortfolioView] {
                &self.subportfolios
            }
            fn positions_in(&self, pindex: usize) -> &[PositionView] {
                self.positions.get(pindex).map_or(&[], Vec::as_slice)
            }
            fn future_positions(&self, _: usize) -> &[FuturePositionView] {
                &[]
            }
            fn future_position(
                &self,
                _: usize,
                _: Symbol,
                _: PositionSide,
            ) -> Option<FuturePositionView> {
                None
            }
            fn future_info(&self, _: Symbol) -> Option<FutureInfoView> {
                None
            }
            fn dominant_future(&self, _: FutureProduct) -> Option<Symbol> {
                None
            }
            fn future_bar(&self, _: Symbol) -> Option<FutureBarView> {
                None
            }
            fn future_history(&self, _: Symbol, _: usize) -> &[FutureBarView] {
                &[]
            }
            fn open_orders(&self) -> &[OrderView] {
                &[]
            }
            fn today_orders(&self) -> &[OrderView] {
                &[]
            }
            fn today_fills(&self) -> &[FillView] {
                &[]
            }
            fn factor(&self, _: &str, _: Symbol) -> Option<f64> {
                None
            }
            fn factors(&self, _: &str) -> &[FactorView] {
                &[]
            }
            fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
                self.orders.push(*req);
                Ok(self.orders.len() as OrderId)
            }
            fn cancel_order(&mut self, _: OrderId) -> StrategyResult<()> {
                Ok(())
            }
            fn transfer_cash(&mut self, _: usize, _: usize, _: Money) -> StrategyResult<()> {
                Err("unsupported".into())
            }
            fn log(&mut self, _: LogLevel, _: &str) {}
        }

        let a = sym("000001.SZ");
        let b = sym("000002.SZ");
        let etf = sym("510300.SH");
        let mut etf_info = mk_info(etf);
        etf_info.security_type = SecurityType::Etf;
        let mk_sp = |index: u8, kind: SubPortfolioKind, cash: i64, eq: i64| SubPortfolioView {
            index,
            kind,
            initial_cash: Money::cny_yuan(eq),
            available_cash: Money::cny_yuan(cash),
            frozen_cash: Money::cny_yuan(0),
            margin_used: Money::cny_yuan(0),
            available_margin: Money::cny_yuan(cash),
            market_value: Money::cny_yuan(eq - cash),
            long_notional: Money::cny_yuan(0),
            short_notional: Money::cny_yuan(0),
            total_equity: Money::cny_yuan(eq),
            realized_pnl: Money::cny_yuan(0),
            unrealized_pnl: Money::cny_yuan(0),
        };
        let combined = AccountView {
            initial_cash: Money::cny_yuan(1_000_000),
            available_cash: Money::cny_yuan(600_000),
            frozen_cash: Money::cny_yuan(0),
            margin_used: Money::cny_yuan(0),
            available_margin: Money::cny_yuan(600_000),
            market_value: Money::cny_yuan(0),
            total_equity: Money::cny_yuan(1_000_000),
            realized_pnl: Money::cny_yuan(0),
            unrealized_pnl: Money::cny_yuan(0),
            cumulative_funding: Money::cny_yuan(0),
            effective_leverage_bps: 10_000,
        };
        let mk_ctx = |sps: Vec<SubPortfolioView>, pos: Vec<Vec<PositionView>>| MultiSpCtx {
            phase: TradingPhase::OnBarOpen,
            account: combined,
            subportfolios: sps,
            positions: pos,
            bars: BTreeMap::from([
                (a, mk_bar(a, 10, TradeStatus::Trading, None, None)),
                (b, mk_bar(b, 10, TradeStatus::Trading, None, None)),
                (etf, mk_bar(etf, 10, TradeStatus::Trading, None, None)),
            ]),
            infos: BTreeMap::from([(a, mk_info(a)), (b, mk_info(b)), (etf, etf_info)]),
            orders: Vec::new(),
        };

        // 1. Default multi-subportfolio selects Stock index 0 and caps buy budget to Stock cash (100k, not 600k).
        let mut ctx = mk_ctx(
            vec![
                mk_sp(0, SubPortfolioKind::Stock, 100_000, 100_000),
                mk_sp(1, SubPortfolioKind::IndexFutures, 500_000, 500_000),
            ],
            vec![vec![mk_pos(b, 1_000, 1_000, 10)], vec![]],
        );
        let exec = ThreePassExecutor::new().with_max_total_weight_bps(9_900);
        let rep = exec
            .execute(&mut ctx, &BTreeMap::from([(a, 9_900)]))
            .unwrap();
        assert_eq!(rep.exited, 1);
        assert_eq!(rep.bought, 1);
        assert_eq!(
            rep.buy_budget.raw(),
            Money::cny_yuan(100_000).raw() + rep.estimated_sell_proceeds.raw()
        );
        assert!(ctx.orders.iter().all(|o| o.subportfolio_index == 0));

        // 2. Explicit execute_in / execute_with_etf_in routes to Stock subportfolio 1 when Stock is at index 1.
        let mut ctx_alt = mk_ctx(
            vec![
                mk_sp(0, SubPortfolioKind::IndexFutures, 500_000, 500_000),
                mk_sp(1, SubPortfolioKind::Stock, 200_000, 200_000),
            ],
            vec![vec![], vec![]],
        );
        let rep_etf = exec
            .execute_with_etf_in(
                &mut ctx_alt,
                1,
                &BTreeMap::from([(a, 5_000)]),
                &BTreeMap::from([(etf, 4_000)]),
                0,
            )
            .unwrap();
        assert_eq!(rep_etf.bought, 2);
        assert!(ctx_alt.orders.iter().all(|o| o.subportfolio_index == 1));

        // 3. Rejects IndexFutures or out-of-range subportfolio index.
        assert!(
            exec.execute_in(&mut ctx_alt, 0, &BTreeMap::from([(a, 5_000)]))
                .is_err()
        );
        assert!(
            exec.execute_in(&mut ctx_alt, 9, &BTreeMap::from([(a, 5_000)]))
                .is_err()
        );

        // 4. Rejects default rebalance when no Stock subportfolio exists.
        let mut ctx_fut_only = mk_ctx(
            vec![
                mk_sp(0, SubPortfolioKind::IndexFutures, 500_000, 500_000),
                mk_sp(1, SubPortfolioKind::IndexFutures, 500_000, 500_000),
            ],
            vec![vec![], vec![]],
        );
        assert!(
            exec.execute(&mut ctx_fut_only, &BTreeMap::from([(a, 5_000)]))
                .is_err()
        );

        // 5. Signed rebalance also routes via subportfolio_index and respects Stock margin/cash.
        let signed_exec = ThreePassExecutor::new()
            .with_allow_short(true)
            .with_max_leverage_bps(10_000)
            .with_subportfolio_index(1);
        let mut ctx_signed = mk_ctx(
            vec![
                mk_sp(0, SubPortfolioKind::IndexFutures, 500_000, 500_000),
                mk_sp(1, SubPortfolioKind::Stock, 100_000, 100_000),
            ],
            vec![vec![], vec![]],
        );
        let rep_s = signed_exec
            .execute(&mut ctx_signed, &BTreeMap::from([(a, 5_000), (b, -3_000)]))
            .unwrap();
        assert_eq!(rep_s.bought, 2);
        assert_eq!(rep_s.buy_budget, Money::cny_yuan(100_000));
        assert!(ctx_signed.orders.iter().all(|o| o.subportfolio_index == 1));
    }
}
