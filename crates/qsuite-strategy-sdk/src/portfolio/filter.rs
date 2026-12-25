use super::{PortfolioReadContext, align_money_to, phase_ref_price, value_to_bps_floor};
use crate::context::StrategyResult;
use crate::types::{
    AdjustMode, BarView, Board, Currency, FactorView, Money, PositionView, Price, RiskStatus,
    SecurityType, Symbol, TradeStatus, TradingPhase,
};
use std::collections::{BTreeMap, BTreeSet};

const DEFAULT_MIN_LIST_DAYS: i32 = 60;
const DEFAULT_AVG_AMOUNT_LOOKBACK: usize = 20;
const DEFAULT_AVG_AMOUNT_MIN_VALID: usize = 10;

/// 按交易阶段判定当日涨停封板/开盘涨停状态（编译期兼容 `BeforeTrading` 零前视语义）。
///
/// - `OnBarOpen`：开盘价 `>= limit_up` 视为封涨停不可买；
/// - `OnBarClose` / `AfterTrading`：全天一字涨停（`low == limit_up && high == limit_up`）；
/// - `BeforeTrading`：当日行情尚未发生，恒返回 `false`。
pub fn is_limit_up_locked(bar: &BarView, phase: TradingPhase) -> bool {
    if !bar.has_price_limit {
        return false;
    }
    let Some(limit_up) = bar.limit_up_opt() else {
        return false;
    };
    match phase {
        TradingPhase::OnBarOpen => bar.open_opt().is_some_and(|o| {
            o.currency == limit_up.currency && o.checked_ge(limit_up).unwrap_or(false)
        }),
        TradingPhase::OnBarClose | TradingPhase::AfterTrading => {
            matches!((bar.low_opt(), bar.high_opt()), (Some(l), Some(h)) if l == limit_up && h == limit_up)
        }
        _ => false,
    }
}

/// 按交易阶段判定当日跌停封板/开盘跌停状态（编译期兼容 `BeforeTrading` 零前视语义）。
///
/// - `OnBarOpen`：开盘价 `<= limit_down` 视为封跌停不可卖；
/// - `OnBarClose` / `AfterTrading`：全天一字跌停（`high == limit_down && low == limit_down`）；
/// - `BeforeTrading`：当日行情尚未发生，恒返回 `false`。
pub fn is_limit_down_locked(bar: &BarView, phase: TradingPhase) -> bool {
    if !bar.has_price_limit {
        return false;
    }
    let Some(limit_down) = bar.limit_down_opt() else {
        return false;
    };
    match phase {
        TradingPhase::OnBarOpen => bar.open_opt().is_some_and(|o| {
            o.currency == limit_down.currency && o.checked_le(limit_down).unwrap_or(false)
        }),
        TradingPhase::OnBarClose | TradingPhase::AfterTrading => {
            matches!((bar.low_opt(), bar.high_opt()), (Some(l), Some(h)) if l == limit_down && h == limit_down)
        }
        _ => false,
    }
}

/// 判定持仓当前是否锁仓不可卖出（T+1 锁定、缺行情、停牌或跌停封板）。
pub fn is_position_locked(pos: &PositionView, bar: Option<&BarView>, phase: TradingPhase) -> bool {
    if !pos.sellable_qty.is_positive() {
        return true;
    }
    let Some(bar) = bar else {
        return true;
    };
    bar.trade_status != TradeStatus::Trading || is_limit_down_locked(bar, phase)
}

fn sector_key(ctx: &(impl PortfolioReadContext + ?Sized), symbol: Symbol) -> String {
    ctx.as_portfolio_reader()
        .industry(symbol)
        .map(|ind| {
            let s = ind.sector_str();
            if s.is_empty() {
                "__UNKNOWN__".to_owned()
            } else {
                s.to_owned()
            }
        })
        .unwrap_or_else(|| "__UNKNOWN__".to_owned())
}

/// 当前账户持仓与锁仓扫描结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LockedPositions {
    pub held: BTreeSet<Symbol>,
    pub locked: BTreeSet<Symbol>,
    pub locked_bps: i32,
    pub locked_sector_counts: BTreeMap<String, usize>,
}

impl LockedPositions {
    /// 扫描当前持仓并识别锁仓标的、锁仓占比（bps）与锁仓行业分布。
    ///
    /// `security_type` 为 `Some(ty)` 时仅扫描该资产类型（例如 `Some(SecurityType::Stock)`）。
    pub fn scan(
        ctx: &(impl PortfolioReadContext + ?Sized),
        security_type: Option<SecurityType>,
    ) -> StrategyResult<Self> {
        let c = ctx.as_portfolio_reader();
        let account = c.account();
        let equity = account.total_equity;
        if equity.is_none() || !equity.is_positive() {
            return Err("invalid total equity".into());
        }
        let phase = c.trading_phase();
        let mut out = Self::default();
        for pos in c.positions() {
            if !pos.total_qty.is_positive() {
                continue;
            }
            if let Some(expected) = security_type
                && c.security_info(pos.symbol)
                    .is_some_and(|info| info.security_type != expected)
            {
                continue;
            }
            out.held.insert(pos.symbol);
            let bar = c.bar(pos.symbol);
            if is_position_locked(pos, bar.as_ref(), phase) {
                out.locked.insert(pos.symbol);
                let sec = sector_key(ctx, pos.symbol);
                *out.locked_sector_counts.entry(sec).or_insert(0) += 1;
                let pos_val = if !pos.market_value.is_none() && pos.market_value.raw() > 0 {
                    Some(pos.market_value)
                } else {
                    bar.as_ref()
                        .and_then(|b| phase_ref_price(b, phase))
                        .and_then(|px| px.notional(pos.total_qty).ok())
                };
                if let Some(val) = pos_val {
                    let bps = value_to_bps_floor(val, equity)?;
                    out.locked_bps = out.locked_bps.saturating_add(bps);
                }
            }
        }
        Ok(out)
    }
}

/// 零浮点股票池基础过滤条件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolFilter {
    pub security_type: Option<SecurityType>,
    pub min_list_days: i32,
    pub min_avg_amount: Option<Money>,
    pub avg_amount_lookback: usize,
    pub avg_amount_min_valid: usize,
    pub min_circ_cap: Option<Money>,
    pub min_price: Option<Price>,
    pub exclude_star: bool,
    pub exclude_chinext: bool,
    pub exclude_st: bool,
    pub exclude_suspended: bool,
    pub ownership_mask: u8,
}

impl Default for PoolFilter {
    fn default() -> Self {
        Self {
            security_type: Some(SecurityType::Stock),
            min_list_days: DEFAULT_MIN_LIST_DAYS,
            min_avg_amount: None,
            avg_amount_lookback: DEFAULT_AVG_AMOUNT_LOOKBACK,
            avg_amount_min_valid: DEFAULT_AVG_AMOUNT_MIN_VALID,
            min_circ_cap: None,
            min_price: None,
            exclude_star: true,
            exclude_chinext: false,
            exclude_st: true,
            exclude_suspended: true,
            ownership_mask: 0,
        }
    }
}

impl PoolFilter {
    pub fn with_security_type(mut self, security_type: Option<SecurityType>) -> Self {
        self.security_type = security_type;
        self
    }

    pub fn with_min_list_days(mut self, min_list_days: i32) -> Self {
        self.min_list_days = min_list_days;
        self
    }

    pub fn with_min_avg_amount(mut self, min_avg_amount: Money) -> Self {
        self.min_avg_amount = Some(min_avg_amount);
        self
    }

    pub fn with_avg_amount_window(mut self, lookback: usize, min_valid: usize) -> Self {
        self.avg_amount_lookback = lookback;
        self.avg_amount_min_valid = min_valid;
        self
    }

    pub fn with_min_circ_cap(mut self, min_circ_cap: Money) -> Self {
        self.min_circ_cap = Some(min_circ_cap);
        self
    }

    pub fn with_min_price(mut self, min_price: Price) -> Self {
        self.min_price = Some(min_price);
        self
    }

    pub fn with_exclude_star(mut self, exclude: bool) -> Self {
        self.exclude_star = exclude;
        self
    }

    pub fn with_exclude_chinext(mut self, exclude: bool) -> Self {
        self.exclude_chinext = exclude;
        self
    }

    pub fn with_exclude_st(mut self, exclude: bool) -> Self {
        self.exclude_st = exclude;
        self
    }

    pub fn with_exclude_suspended(mut self, exclude: bool) -> Self {
        self.exclude_suspended = exclude;
        self
    }

    pub fn with_ownership_mask(mut self, ownership_mask: u8) -> Self {
        self.ownership_mask = ownership_mask;
        self
    }

    pub fn validate(&self) -> StrategyResult<()> {
        if self.min_list_days < 0 {
            return Err(format!("negative min_list_days: {}", self.min_list_days));
        }
        if let Some(amt) = self.min_avg_amount {
            if amt.is_none() || amt.is_negative() {
                return Err("invalid min_avg_amount".into());
            }
            if self.avg_amount_lookback == 0
                || self.avg_amount_min_valid == 0
                || self.avg_amount_min_valid > self.avg_amount_lookback
            {
                return Err(format!(
                    "invalid avg_amount window: lookback={}, min_valid={}",
                    self.avg_amount_lookback, self.avg_amount_min_valid
                ));
            }
        }
        if let Some(cap) = self.min_circ_cap
            && (cap.is_none() || cap.is_negative())
        {
            return Err("invalid min_circ_cap".into());
        }
        if let Some(px) = self.min_price
            && (px.is_none() || px.is_negative())
        {
            return Err("invalid min_price".into());
        }
        Ok(())
    }

    fn passes_avg_amount(
        &self,
        ctx: &(impl PortfolioReadContext + ?Sized),
        symbol: Symbol,
        threshold: Money,
    ) -> bool {
        let bars = ctx.as_portfolio_reader().history(
            symbol,
            self.avg_amount_lookback,
            AdjustMode::Forward,
        );
        let mut sum: i128 = 0;
        let mut count: usize = 0;
        let mut currency_scale: Option<(Currency, u8)> = None;
        for b in bars {
            if b.trade_status == TradeStatus::Suspended || b.amount.is_none() || b.amount.raw() < 0
            {
                continue;
            }
            let cs = (b.amount.currency, b.amount.scale);
            let target_cs = match currency_scale {
                None => {
                    currency_scale = Some(cs);
                    cs
                }
                Some(prev) => (prev.0, prev.1.max(cs.1)),
            };
            if cs.0 != target_cs.0 || cs.0 != threshold.currency {
                return false;
            }
            let scale = target_cs.1;
            let Ok(amt_scaled) = align_money_to(b.amount, cs.0, scale) else {
                return false;
            };
            if let Some((_, prev_scale)) = currency_scale
                && scale > prev_scale
            {
                let factor = 10_i128.pow(u32::from(scale - prev_scale));
                let Some(rescaled_sum) = sum.checked_mul(factor) else {
                    return false;
                };
                sum = rescaled_sum;
                currency_scale = Some((cs.0, scale));
            }
            let Some(next_sum) = sum.checked_add(i128::from(amt_scaled.raw())) else {
                return false;
            };
            sum = next_sum;
            count += 1;
        }
        if count < self.avg_amount_min_valid {
            return false;
        }
        let Some((currency, scale)) = currency_scale else {
            return false;
        };
        let common_scale = scale.max(threshold.scale);
        let sum_aligned = if common_scale > scale {
            let Some(v) = sum.checked_mul(10_i128.pow(u32::from(common_scale - scale))) else {
                return false;
            };
            v
        } else {
            sum
        };
        let Ok(thr_aligned) = align_money_to(threshold, currency, common_scale) else {
            return false;
        };
        let Some(rhs) = i128::from(thr_aligned.raw()).checked_mul(count as i128) else {
            return false;
        };
        sum_aligned >= rhs
    }

    /// 校验单个标的是否通过基础可交易过滤；通过时返回当日 `BarView`。
    ///
    /// 先执行 O(1) 静态与当日行情过滤，再按需拉取历史均额，避免无效历史查询开销。
    pub fn check_eligible(
        &self,
        ctx: &(impl PortfolioReadContext + ?Sized),
        symbol: Symbol,
    ) -> Option<BarView> {
        let c = ctx.as_portfolio_reader();
        let info = c.security_info(symbol)?;
        if let Some(expected) = self.security_type
            && info.security_type != expected
        {
            return None;
        }
        let today = c.current_date();
        if !info.delist_date.is_none() && info.delist_date <= today {
            return None;
        }
        if self.min_list_days > 0
            && (info.list_date.is_none() || (today.0 - info.list_date.0) < self.min_list_days)
        {
            return None;
        }
        if self.exclude_star && info.board == Board::Star {
            return None;
        }
        if self.exclude_chinext && info.board == Board::ChiNext {
            return None;
        }
        if self.ownership_mask != 0
            && !c
                .ownership(symbol)
                .is_some_and(|own| (self.ownership_mask & own.bit()) != 0)
        {
            return None;
        }
        let bar = c.bar(symbol)?;
        if self.exclude_suspended && bar.trade_status != TradeStatus::Trading {
            return None;
        }
        if self.exclude_st && bar.risk_status != RiskStatus::Normal {
            return None;
        }
        let phase = c.trading_phase();
        let ref_px = phase_ref_price(&bar, phase).filter(|p| p.is_positive())?;
        if let Some(min_px) = self.min_price {
            if ref_px.currency != min_px.currency {
                return None;
            }
            if !ref_px.checked_ge(min_px).unwrap_or(false) {
                return None;
            }
        }
        if let Some(min_cap) = self.min_circ_cap {
            let sc = c.share_capital(symbol)?;
            let cap = match phase {
                TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => {
                    sc.prev_circulating_market_cap
                }
                _ => {
                    if !sc.circulating_market_cap.is_none() {
                        sc.circulating_market_cap
                    } else {
                        sc.prev_circulating_market_cap
                    }
                }
            };
            if cap.is_none() || cap.currency != min_cap.currency {
                return None;
            }
            if !cap.checked_ge(min_cap).unwrap_or(false) {
                return None;
            }
        }
        if let Some(min_amt) = self.min_avg_amount
            && !self.passes_avg_amount(ctx, symbol, min_amt)
        {
            return None;
        }
        Some(bar)
    }
}

/// 将因子行按因子值降序、标的代码升序排列（过滤 `NaN` / `±inf`）。
pub fn ranked_factor_symbols(rows: &[FactorView]) -> Vec<Symbol> {
    let mut scores: Vec<&FactorView> = rows.iter().filter(|f| f.value.is_finite()).collect();
    scores.sort_by(|a, b| {
        b.value
            .total_cmp(&a.value)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    scores.into_iter().map(|f| f.symbol).collect()
}

/// Top-K 缓冲带选股配置。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopKBufferConfig {
    pub top_k: usize,
    pub hold_buffer_k: usize,
    pub max_sector_pct: usize,
}

impl TopKBufferConfig {
    pub const fn new(top_k: usize, hold_buffer_k: usize, max_sector_pct: usize) -> Self {
        Self {
            top_k,
            hold_buffer_k,
            max_sector_pct,
        }
    }

    pub fn validate(&self) -> StrategyResult<()> {
        if self.top_k == 0 {
            return Err("top_k must be >= 1".into());
        }
        if self.hold_buffer_k < self.top_k {
            return Err(format!(
                "hold_buffer_k {} must be >= top_k {}",
                self.hold_buffer_k, self.top_k
            ));
        }
        if !(1..=100).contains(&self.max_sector_pct) {
            return Err(format!(
                "max_sector_pct {} outside 1..=100",
                self.max_sector_pct
            ));
        }
        Ok(())
    }

    pub const fn max_per_sector(&self) -> usize {
        if self.max_sector_pct >= 100 {
            self.top_k
        } else {
            let raw = (self.top_k * self.max_sector_pct) / 100;
            if raw == 0 { 1 } else { raw }
        }
    }
}

/// Top-K 缓冲带选股结果与遥测。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelectionResult {
    pub selected: Vec<Symbol>,
    pub retained_count: usize,
    pub new_count: usize,
    pub eligible_scanned: usize,
    pub skipped_limit_up: usize,
    pub skipped_sector_cap: usize,
}

/// 惰性二阶段 Top-K 缓冲带选股（兼容行业上限、锁仓排除与涨停禁买）。
///
/// 1. 跳过 `locked` 与未通过 `filter.check_eligible` 的标的；
/// 2. 收集到前 `hold_buffer_k` 只合规股（或扫描完 `ranked`）后，优先保留仍处于缓冲带内的 `held` 持仓；
/// 3. 再从前排依次补齐非涨停封板且未触发行业上限的新股至 `top_k`，必要时继续惰性向后扫描。
pub fn select_topk_with_buffer(
    ctx: &(impl PortfolioReadContext + ?Sized),
    ranked: &[Symbol],
    held: &BTreeSet<Symbol>,
    locked: &BTreeSet<Symbol>,
    locked_sector_counts: &BTreeMap<String, usize>,
    filter: &PoolFilter,
    config: &TopKBufferConfig,
) -> StrategyResult<SelectionResult> {
    filter.validate()?;
    config.validate()?;
    let phase = ctx.as_portfolio_reader().trading_phase();
    let max_per_sec = config.max_per_sector();
    let mut sector_counts = locked_sector_counts.clone();
    let mut selected_set: BTreeSet<Symbol> = BTreeSet::new();
    let mut result = SelectionResult::default();
    let mut eligible: Vec<(Symbol, BarView)> = Vec::with_capacity(config.hold_buffer_k + 32);
    let mut buffer_done = false;

    let try_fill_buffer = |eligible: &[(Symbol, BarView)],
                           sector_counts: &mut BTreeMap<String, usize>,
                           selected_set: &mut BTreeSet<Symbol>,
                           result: &mut SelectionResult| {
        let cap = config.hold_buffer_k.min(eligible.len());
        for &(esym, _) in &eligible[..cap] {
            if selected_set.len() >= config.top_k {
                break;
            }
            if selected_set.contains(&esym) || !held.contains(&esym) {
                continue;
            }
            let sec = sector_key(ctx, esym);
            let cnt = sector_counts.get(&sec).copied().unwrap_or(0);
            if cnt < max_per_sec {
                selected_set.insert(esym);
                result.selected.push(esym);
                result.retained_count += 1;
                *sector_counts.entry(sec).or_insert(0) += 1;
            } else {
                result.skipped_sector_cap += 1;
            }
        }
        for &(esym, ebar) in eligible {
            if selected_set.len() >= config.top_k {
                break;
            }
            if selected_set.contains(&esym) {
                continue;
            }
            if is_limit_up_locked(&ebar, phase) {
                result.skipped_limit_up += 1;
                continue;
            }
            let sec = sector_key(ctx, esym);
            let cnt = sector_counts.get(&sec).copied().unwrap_or(0);
            if cnt < max_per_sec {
                selected_set.insert(esym);
                result.selected.push(esym);
                result.new_count += 1;
                *sector_counts.entry(sec).or_insert(0) += 1;
            } else {
                result.skipped_sector_cap += 1;
            }
        }
    };

    for &sym in ranked {
        if buffer_done && selected_set.len() >= config.top_k {
            break;
        }
        if locked.contains(&sym) {
            continue;
        }
        let Some(bar) = filter.check_eligible(ctx, sym) else {
            continue;
        };
        result.eligible_scanned += 1;
        if !buffer_done {
            eligible.push((sym, bar));
            if eligible.len() >= config.hold_buffer_k {
                buffer_done = true;
                try_fill_buffer(
                    &eligible,
                    &mut sector_counts,
                    &mut selected_set,
                    &mut result,
                );
            }
        } else if !selected_set.contains(&sym) {
            if is_limit_up_locked(&bar, phase) {
                result.skipped_limit_up += 1;
                continue;
            }
            let sec = sector_key(ctx, sym);
            let cnt = sector_counts.get(&sec).copied().unwrap_or(0);
            if cnt < max_per_sec {
                selected_set.insert(sym);
                result.selected.push(sym);
                result.new_count += 1;
                *sector_counts.entry(sec).or_insert(0) += 1;
            } else {
                result.skipped_sector_cap += 1;
            }
        }
    }

    if !buffer_done {
        try_fill_buffer(
            &eligible,
            &mut sector_counts,
            &mut selected_set,
            &mut result,
        );
    }

    Ok(result)
}
