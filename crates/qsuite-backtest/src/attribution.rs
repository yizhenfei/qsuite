use std::collections::BTreeMap;

use crate::metrics::Regression;
use qsuite_backtest_types::HoldingsAttribution;
use qsuite_core::{SecurityType, TradeDate};
use qsuite_strategy_sdk::{AdjustMode, OwnershipType, PositionView, Symbol, TradeStatus};
use rust_decimal::{Decimal, prelude::ToPrimitive};

use crate::{FillRecord, MarketView};

const BENCHMARKS: [&str; 2] = ["000300.SH", "000852.SH"];

#[derive(Default)]
struct Distribution {
    coverage: Decimal,
    days: usize,
    weighted: Decimal,
    quantile: Decimal,
}

impl Distribution {
    fn observe(&mut self, rows: &mut [(Decimal, i64)], total: i128, percentile: i128) {
        let valid = rows.iter().map(|r| i128::from(r.1)).sum::<i128>();
        if valid == 0 {
            return;
        }
        self.coverage += Decimal::from(valid) / Decimal::from(total);
        self.days += 1;
        rows.sort_unstable_by_key(|r| r.0);
        let mut cumulative = 0i128;
        for &(value, weight) in rows.iter() {
            let w = i128::from(weight);
            self.weighted += value * (Decimal::from(w) / Decimal::from(valid));
            if cumulative * 100 < valid * percentile && (cumulative + w) * 100 >= valid * percentile
            {
                self.quantile += value;
            }
            cumulative += w;
        }
    }
    fn mean(&self, sum: Decimal) -> Option<Decimal> {
        sum.checked_div(Decimal::from(self.days))
            .map(|v| v.round_dp(8))
    }
}

// The SDK stores money in 1/10,000 yuan. Reject holes rather than pulling
// earlier observations into a 20-session window.
fn amount_wan(market: &MarketView, symbol: Symbol) -> Option<Decimal> {
    let history = market.history(symbol, 20, AdjustMode::Raw);
    if history.len() != 20
        || history[0].trade_date != market.prev_trade_date(19)?
        || history[19].trade_date != market.current_date()
    {
        return None;
    }
    let mut sum = 0i128;
    for bar in history {
        if bar.trade_status == TradeStatus::Suspended {
            continue;
        }
        if bar.amount.raw() < 0 {
            return None;
        }
        sum += i128::from(bar.amount.raw());
    }
    Some(Decimal::from_i128_with_scale(sum, 8) / Decimal::from(20))
}

fn bucket(cap: Decimal) -> usize {
    [50, 200, 500].partition_point(|&bound| Decimal::from(bound) <= cap)
}

#[derive(Default)]
pub(super) struct Attribution {
    previous: Decimal,
    participation: Decimal,
    days: usize,
    cap: Distribution,
    weights: [Decimal; 4],
    amount: Distribution,
    sector_days: usize,
    sector_coverage: Decimal,
    top3: Decimal,
    peak: Decimal,
    sectors: usize,
    ownership_days: usize,
    ownership_coverage: Decimal,
    ownership_weights: [Decimal; 6],
    exposure: [Regression; 2],
    limit: Option<(Decimal, TradeDate, Symbol)>,
    missing_trades: bool,
}
impl Attribution {
    pub(super) fn new(previous: Decimal, participation: Decimal) -> Self {
        Self {
            previous,
            participation,
            ..Self::default()
        }
    }

    fn capacity(
        &mut self,
        date: TradeDate,
        symbol: Symbol,
        turnover: Decimal,
        amount: Option<Decimal>,
    ) {
        let capacity = amount
            .filter(|_| turnover > Decimal::ZERO && self.previous > Decimal::ZERO)
            .and_then(|v| v.checked_mul(self.participation))
            .and_then(|v| v.checked_mul(self.previous))
            .and_then(|v| v.checked_div(turnover));
        if let Some(v) = capacity {
            if self.limit.is_none_or(|r| v < r.0) {
                self.limit = Some((v, date, symbol));
            }
        } else {
            self.missing_trades = true;
        }
    }

    pub(super) fn observe(
        &mut self,
        market: &MarketView,
        positions: &[PositionView],
        fills: &[FillRecord],
        date: TradeDate,
        equity: Decimal,
    ) {
        let mut trades = BTreeMap::<Symbol, Decimal>::new();
        for fill in fills {
            let is_future = market.future_info(fill.symbol).is_some()
                || market
                    .security_info_core(fill.symbol)
                    .is_some_and(|s| s.security_type == SecurityType::IndexFuture);
            if is_future {
                continue;
            }
            *trades.entry(fill.symbol).or_default() += fill.amount;
        }
        let total = positions
            .iter()
            .map(|p| i128::from(p.market_value.raw().max(0)))
            .sum::<i128>();
        let mut caps = Vec::with_capacity(positions.len());
        let mut amounts = Vec::with_capacity(positions.len());
        let mut sectors = BTreeMap::<_, i128>::new();
        let mut ownerships = [0i128; 6];
        let mut ownership_valid = 0i128;
        for p in positions {
            let value = p.market_value.raw();
            if value <= 0 {
                continue;
            }
            let symbol = p.symbol;
            if let Some(v) = market
                .share_capital(symbol)
                .map(|c| c.circulating_market_cap.raw())
                .filter(|&v| v > 0)
            {
                let cap = Decimal::new(v, 12);
                self.weights[bucket(cap)] += Decimal::from(value) / Decimal::from(total);
                caps.push((cap, value));
            }
            if let Some(i) = market.industry(symbol).filter(|i| i.sector_len > 0) {
                *sectors.entry(i.sector_code).or_default() += i128::from(value);
            }
            if let Some(own) = market.ownership(symbol) {
                ownerships[(own as u8 - 1) as usize] += i128::from(value);
                ownership_valid += i128::from(value);
            }
            let amount = amount_wan(market, symbol);
            if let Some(v) = amount {
                amounts.push((v, value));
            }
            if let Some(turnover) = trades.remove(&symbol) {
                self.capacity(date, symbol, turnover, amount);
            }
        }
        for (symbol, turnover) in trades {
            self.capacity(date, symbol, turnover, amount_wan(market, symbol));
        }
        if total > 0 {
            self.days += 1;
            self.cap.observe(&mut caps, total, 50);
            self.amount.observe(&mut amounts, total, 10);
            self.observe_sectors(sectors.into_values().collect(), total);
            self.observe_ownership(ownerships, ownership_valid, total);
            if let Some(prev) = market.previous_session(1)
                && let Some(y) = relative(equity, self.previous)
            {
                for (reg, index) in self.exposure.iter_mut().zip(BENCHMARKS) {
                    let sym = Symbol::from_str(index);
                    if let Some(now) = market.index_close_on(sym, date)
                        && let Some(before) = market.index_close_on(sym, prev)
                        && let Some(x) = relative(now, before)
                    {
                        reg.add(x, y);
                    }
                }
            }
        }
        self.previous = equity;
    }

    fn observe_sectors(&mut self, mut values: Vec<i128>, total: i128) {
        if values.is_empty() {
            return;
        }
        values.sort_unstable_by(|a, b| b.cmp(a));
        self.sector_days += 1;
        self.sectors += values.len();
        self.sector_coverage += Decimal::from(values.iter().sum::<i128>()) / Decimal::from(total);
        self.peak = self
            .peak
            .max(Decimal::from(values[0]) / Decimal::from(total));
        self.top3 += Decimal::from(values.iter().take(3).sum::<i128>()) / Decimal::from(total);
    }

    fn observe_ownership(&mut self, values: [i128; 6], valid: i128, total: i128) {
        if valid == 0 {
            return;
        }
        self.ownership_days += 1;
        self.ownership_coverage += Decimal::from(valid) / Decimal::from(total);
        for (slot, value) in self.ownership_weights.iter_mut().zip(values) {
            if value > 0 {
                *slot += Decimal::from(value) / Decimal::from(total);
            }
        }
    }

    pub(super) fn finish(self) -> HoldingsAttribution {
        let coverage = |v: Decimal| v.checked_div(Decimal::from(self.days))?.to_f64();
        let sector_mean = |v: Decimal| v.checked_div(Decimal::from(self.sector_days))?.to_f64();
        let reason = if self.participation <= Decimal::ZERO {
            Some("participation_disabled")
        } else if self.missing_trades {
            Some("incomplete_trade_data")
        } else if self.limit.is_none() {
            Some("no_turnover")
        } else {
            None
        };
        let limit = self.limit.filter(|_| reason.is_none());
        HoldingsAttribution {
            invested_days: self.days,
            cap_coverage: coverage(self.cap.coverage),
            mean_circ_cap_yi: self.cap.mean(self.cap.weighted),
            median_circ_cap_yi: self.cap.mean(self.cap.quantile),
            cap_weights: (self.cap.days > 0)
                .then(|| self.weights.map(|w| coverage(w).expect("nonempty sample"))),
            sector_coverage: coverage(self.sector_coverage),
            mean_top3_sector_weight: sector_mean(self.top3),
            peak_sector_weight: (self.sector_days > 0).then(|| self.peak.to_f64()).flatten(),
            mean_sector_count: sector_mean(Decimal::from(self.sectors)),
            ownership_coverage: coverage(self.ownership_coverage),
            ownership_weights: (self.ownership_days > 0).then(|| {
                OwnershipType::ALL
                    .into_iter()
                    .zip(self.ownership_weights)
                    .map(|(kind, w)| {
                        (
                            kind.as_str().to_owned(),
                            coverage(w).expect("nonempty sample"),
                        )
                    })
                    .collect()
            }),
            amount_coverage: coverage(self.amount.coverage),
            mean_amount_20d_wan: self.amount.mean(self.amount.weighted),
            p10_amount_20d_wan: self.amount.mean(self.amount.quantile),
            capacity_wan: limit.map(|r| r.0.round_dp(8)),
            capacity_limit_date: limit.map(|r| r.1.to_string()),
            capacity_limit_symbol: limit.map(|r| r.2.to_string()),
            capacity_unavailable: reason.map(str::to_owned),
            index_exposures: BENCHMARKS
                .into_iter()
                .zip(self.exposure)
                .map(|(k, r)| (k.to_owned(), r.finish()))
                .collect(),
        }
    }
}
fn relative(current: Decimal, previous: Decimal) -> Option<f64> {
    if previous <= Decimal::ZERO {
        return None;
    }
    (current - previous).checked_div(previous)?.to_f64()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn weighted_thresholds_sector_concentration_and_trade_capacity() {
        let mut a = Attribution::new(Decimal::from(100_000), Decimal::new(1, 1));
        a.days = 1;
        let mut rows = [500, 200, 49, 50].map(|v| (Decimal::from(v), 25));
        for (cap, _) in rows {
            a.weights[bucket(cap)] += Decimal::new(25, 2);
        }
        a.cap.observe(&mut rows, 100, 50);
        a.amount.observe(&mut rows, 100, 10);
        a.observe_sectors(vec![10, 20, 40, 30], 100);
        a.observe_ownership([25, 25, 25, 0, 0, 0], 75, 100);
        let date = "2024-01-10".parse().unwrap();
        a.capacity(
            date,
            Symbol::from_str("600000.SH"),
            Decimal::from(5000),
            Some(Decimal::from(1000)),
        );
        let r = a.finish();
        assert_eq!(r.cap_weights, Some([0.25; 4]));
        assert_eq!(r.mean_circ_cap_yi, Some(Decimal::new(19975, 2)));
        assert_eq!(r.median_circ_cap_yi, Some(Decimal::from(50)));
        assert_eq!(r.p10_amount_20d_wan, Some(Decimal::from(49)));
        assert_eq!(r.mean_top3_sector_weight, Some(0.9));
        assert_eq!(r.peak_sector_weight, Some(0.4));
        assert_eq!(r.mean_sector_count, Some(4.));
        assert_eq!(r.ownership_coverage, Some(0.75));
        let own = r.ownership_weights.as_ref().unwrap();
        assert_eq!(own.len(), 6);
        assert_eq!(own["central_soe"], 0.25);
        assert_eq!(own["local_soe"], 0.25);
        assert_eq!(own["private"], 0.25);
        assert_eq!(own["foreign"], 0.0);
        assert_eq!(own["no_controller"], 0.0);
        assert_eq!(own["other"], 0.0);
        assert_eq!(r.capacity_wan, Some(Decimal::from(2000)));
    }
    #[test]
    fn regression_needs_pairs_and_nonconstant_benchmark() {
        let mut r = Regression::default();
        for (x, y) in [(1., 5.), (2., 3.), (3., 1.)] {
            r.add(x, y);
        }
        let out = r.finish();
        assert_eq!(out.correlation, Some(-1.));
        assert_eq!(out.beta, Some(-2.));
        let mut r = Regression::default();
        r.add(1., 2.);
        r.add(1., 3.);
        assert_eq!(r.finish().beta, None);
        let mut a = Attribution::new(Decimal::ONE, Decimal::ONE);
        a.capacity(
            "2024-01-10".parse().unwrap(),
            Symbol::from_str("000001.SZ"),
            Decimal::ONE,
            None,
        );
        let out = a.finish();
        assert_eq!(out.invested_days, 0);
        assert_eq!(out.cap_weights, None);
        assert_eq!(out.ownership_coverage, None);
        assert_eq!(out.ownership_weights, None);
        assert_eq!(
            out.capacity_unavailable.as_deref(),
            Some("incomplete_trade_data")
        );
    }
}
