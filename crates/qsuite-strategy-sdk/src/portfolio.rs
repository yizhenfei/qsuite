use crate::context::{StrategyContext, StrategyResult};
use crate::types::{
    BarView, Currency, Money, OrderId, OrderRequest, OrderType, Price, Qty, SdkError, Side, Symbol,
    TradeStatus, TradingPhase, round_buy_qty,
};
use std::collections::BTreeMap;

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

    /// 计算当前各标的合成目标权重（bps），总权重保证 `<= 10_000`。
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
        for (sym, sum) in sums {
            let avg = (sum / denom) as i32;
            if avg > 0 {
                out.insert(sym, avg);
            }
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
}

/// 三段式现金安全调仓策略参数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalancePolicy {
    /// 权重偏离死区（bps）：`|current - target| <= deadband_bps` 的持仓不调仓。
    pub deadband_bps: i32,
    /// 目标总权重上限（bps），默认 `9_900` 预留 `1%` 资金缓冲。
    pub max_total_weight_bps: i32,
    /// 卖出折价与买入溢价的双侧成本安全垫（bps），默认 `50`。
    pub cost_buffer_bps: i32,
    /// 单笔最小手续费预留；`None` 时 CNY 账户默认预留 `5.0000 CNY`，其余币种为 `0`。
    pub min_order_fee_reserve: Option<Money>,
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
            max_total_weight_bps: DEFAULT_MAX_TOTAL_WEIGHT_BPS,
            cost_buffer_bps: DEFAULT_COST_BUFFER_BPS,
            min_order_fee_reserve: None,
            order_type: OrderType::Market,
            tag: [0; 32],
            tag_len: 0,
        }
    }
}

impl RebalancePolicy {
    pub fn with_deadband_bps(mut self, deadband_bps: i32) -> Self {
        self.deadband_bps = deadband_bps;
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
pub fn rebalance_target_weights_bps(
    ctx: &mut (impl StrategyContext + ?Sized),
    target_weights_bps: &BTreeMap<Symbol, i32>,
    policy: &RebalancePolicy,
) -> StrategyResult<RebalanceReport> {
    if policy.deadband_bps < 0 {
        return Err(format!("negative deadband_bps: {}", policy.deadband_bps));
    }
    if !(1..=MAX_WEIGHT_BPS).contains(&policy.max_total_weight_bps) {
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

    let account = ctx.account();
    let equity = account.total_equity;
    let avail_cash = account.available_cash;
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

    let positions: Vec<_> = ctx.positions().to_vec();
    let mut pos_map = BTreeMap::new();
    for pos in positions {
        pos_map.insert(pos.symbol, pos);
    }

    let mut report = RebalanceReport {
        exited: 0,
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
        if !pos.sellable_qty.is_positive() {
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
        let qty = pos.sellable_qty;
        let order_id = ctx.submit_order(&make_order(sym, Side::Sell, qty, policy))?;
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

        if diff_bps.abs() <= policy.deadband_bps {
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
            let order_id = ctx.submit_order(&make_order(sym, Side::Sell, sell_qty, policy))?;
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
            let order_id = ctx.submit_order(&make_order(c.symbol, Side::Buy, qty, policy))?;
            report.orders.push(order_id);
            report.bought += 1;
            remaining = remaining.checked_sub(est_cost)?;
        }
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
