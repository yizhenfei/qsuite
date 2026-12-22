#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use crate::RiskFreeDailyMethod;
use crate::order::RejectCounters;
use qsuite_core::TradeDate;
use qsuite_factor_types::backtest::IndexExposure;
pub use qsuite_factor_types::backtest::{BacktestMetrics, YearlyMetrics};
use rust_decimal::{Decimal, prelude::ToPrimitive};

use crate::{DailyEquityRow, FillRecord, RejectStats, SettlementEvent, broker::Broker};

const DAYS_PER_YEAR: f64 = 252.0;

#[derive(Default)]
pub(crate) struct Regression {
    pairs: usize,
    x: f64,
    y: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}

impl Regression {
    pub(crate) fn add(&mut self, x: f64, y: f64) {
        self.pairs += 1;
        let (dx, dy) = (x - self.x, y - self.y);
        self.x += dx / self.pairs as f64;
        self.y += dy / self.pairs as f64;
        self.xx += dx * (x - self.x);
        self.yy += dy * (y - self.y);
        self.xy += dx * (y - self.y);
    }
    pub(crate) fn finish(self) -> IndexExposure {
        let valid = self.pairs >= 2 && self.xx > 0.;
        IndexExposure {
            pairs: self.pairs,
            beta: valid.then(|| self.xy / self.xx),
            correlation: (valid && self.yy > 0.)
                .then(|| (self.xy / (self.xx * self.yy).sqrt()).clamp(-1., 1.)),
        }
    }
}

pub(crate) fn calculate(
    rows: &mut [DailyEquityRow],
    initial_cash: Decimal,
    risk_free_rate: Decimal,
    method: RiskFreeDailyMethod,
    benchmark_initial_close: Option<Decimal>,
    broker: &Broker,
    settlement_events: &[SettlementEvent],
) -> BacktestMetrics {
    let mut previous_equity = initial_cash;
    let mut peak = initial_cash;
    let mut benchmark_base = benchmark_initial_close;
    for row in rows.iter_mut() {
        row.daily_return = rate(row.total_equity, previous_equity);
        previous_equity = row.total_equity;
        if let Some(close) = row.benchmark_close.filter(|close| *close > Decimal::ZERO) {
            row.benchmark_nav = ratio(close, *benchmark_base.get_or_insert(close));
        }
        peak = peak.max(row.total_equity);
        row.drawdown = drawdown(row.total_equity, peak);
    }

    let mut activity = BTreeMap::<i32, Activity>::new();
    let mut total = Activity::default();
    for fill in &broker.fills {
        total.add_fill(fill);
        activity
            .entry(fill.trade_date.year())
            .or_default()
            .add_fill(fill);
    }
    for &(date, pnl) in &broker.closed_trades {
        total.add_trade(pnl);
        activity.entry(date.year()).or_default().add_trade(pnl);
    }
    for event in settlement_events {
        match event {
            SettlementEvent::CorporateAction(action) => {
                total.dividend_tax += action.dividend_tax;
                activity.entry(action.date.year()).or_default().dividend_tax += action.dividend_tax;
            }
            SettlementEvent::FutureDelivery(ev) => {
                total.commission += ev.commission;
                activity.entry(ev.date.year()).or_default().commission += ev.commission;
            }
            SettlementEvent::FutureForceClose(ev) => {
                total.commission += ev.commission;
                activity.entry(ev.date.year()).or_default().commission += ev.commission;
            }
            SettlementEvent::Delist(_) | SettlementEvent::CashTransfer(_) => {}
        }
    }
    for order in &broker.orders {
        if let Some(date) = order.target_date {
            total.reject_stats.record(order);
            activity
                .entry(date.year())
                .or_default()
                .reject_stats
                .record(order);
        }
    }
    let rate = decimal_f64(risk_free_rate);
    let daily_risk_free = match method {
        RiskFreeDailyMethod::Compound252 => (1.0 + rate).powf(1.0 / DAYS_PER_YEAR) - 1.0,
        RiskFreeDailyMethod::Simple252 => rate / DAYS_PER_YEAR,
    };
    let first_held = rows
        .iter()
        .find(|row| {
            row.position_count > 0
                || row.market_value > Decimal::ZERO
                || row.margin_used > Decimal::ZERO
        })
        .map(|row| row.trade_date);
    let mut start = 0_usize;
    let yearly = rows
        .chunk_by(|a, b| a.trade_date.year() == b.trade_date.year())
        .map(|year| {
            let previous = start.checked_sub(1_usize).map(|index| &rows[index]);
            start += year.len();
            let activity = activity
                .remove(&year[0].trade_date.year())
                .unwrap_or_default();
            let bench_base = if previous.is_none() {
                benchmark_initial_close
            } else {
                None
            };
            summarize(
                year,
                initial_cash,
                previous,
                bench_base,
                daily_risk_free,
                first_held,
                activity,
            )
        })
        .collect();

    summarize(
        rows,
        initial_cash,
        None,
        benchmark_initial_close,
        daily_risk_free,
        first_held,
        total,
    )
    .with_years(yearly)
}

#[derive(Default)]
struct Activity {
    fills: usize,
    closed_trades: usize,
    wins: usize,
    losses: usize,
    profit: Decimal,
    loss: Decimal,
    commission: Decimal,
    stamp_duty: Decimal,
    dividend_tax: Decimal,
    transfer_fee: Decimal,
    slippage_cost: Decimal,
    reject_stats: RejectStats,
}

impl Activity {
    fn add_fill(&mut self, fill: &FillRecord) {
        self.fills += 1;
        self.commission += fill.commission;
        self.stamp_duty += fill.stamp_duty;
        self.transfer_fee += fill.transfer_fee;
        self.slippage_cost += fill.slippage_cost;
    }

    fn add_trade(&mut self, pnl: Decimal) {
        self.closed_trades += 1;
        if pnl > Decimal::ZERO {
            self.wins += 1;
            self.profit += pnl;
        } else if pnl < Decimal::ZERO {
            self.losses += 1;
            self.loss -= pnl;
        }
    }
}

fn summarize(
    rows: &[DailyEquityRow],
    initial_cash: Decimal,
    previous: Option<&DailyEquityRow>,
    benchmark_initial_close: Option<Decimal>,
    daily_risk_free: f64,
    first_held: Option<TradeDate>,
    activity: Activity,
) -> YearlyMetrics {
    let first = &rows[0];
    let last = &rows[rows.len() - 1];
    let initial_cash = previous.map_or(initial_cash, |row| row.total_equity);
    let total_return = rate(last.total_equity, initial_cash);
    let annualized_return = annualize(total_return, rows.len());
    let returns: Vec<_> = rows.iter().filter_map(|row| row.daily_return).collect();
    let std_dev = sample_std_dev(&returns);
    let excess_mean = mean(&returns).map(|value| value - daily_risk_free);
    let downside = (!returns.is_empty()).then(|| {
        (returns
            .iter()
            .map(|ret| (ret - daily_risk_free).min(0.0).powi(2))
            .sum::<f64>()
            / returns.len() as f64)
            .sqrt()
    });

    let benchmark_base = previous
        .and_then(|row| row.benchmark_close)
        .or(benchmark_initial_close);
    let benchmark = benchmark_summary(rows, initial_cash, benchmark_base);
    let max_drawdown = max_drawdown(rows, initial_cash, previous);
    let turnover: Vec<_> = rows
        .iter()
        .scan(initial_cash, |base, row| {
            let turnover = ratio(row.turnover_amount, *base);
            *base = row.total_equity;
            Some(turnover)
        })
        .flatten()
        .collect();
    let avg_daily_turnover = mean(&turnover);

    let profit_loss_ratio = (activity.wins > 0 && activity.losses > 0).then(|| {
        (decimal_f64(activity.profit) / activity.wins as f64)
            / (decimal_f64(activity.loss) / activity.losses as f64)
    });

    let (avg_utilization, min_utilization, utilization_error) = utilization(rows, first_held);
    let costs = activity.commission
        + activity.stamp_duty
        + activity.transfer_fee
        + activity.dividend_tax
        + activity.slippage_cost;
    YearlyMetrics {
        year: first.trade_date.year(),
        trading_days: rows.len(),
        start_date: first.trade_date,
        end_date: last.trade_date,
        initial_cash,
        final_equity: last.total_equity,
        total_return,
        cagr: annualized_return,
        benchmark_total_return: benchmark.total_return,
        benchmark_annualized_return: benchmark.annualized_return,
        excess_return: benchmark.excess_return,
        annualized_excess_return: benchmark.annualized_excess_return,
        volatility: std_dev.map(|value| value * DAYS_PER_YEAR.sqrt()),
        sharpe: annualized_ratio(excess_mean, std_dev),
        sortino: annualized_ratio(excess_mean, downside),
        max_drawdown: max_drawdown.depth,
        max_drawdown_peak_date: max_drawdown.peak_date,
        max_drawdown_trough_date: max_drawdown.trough_date,
        max_drawdown_recovery_date: max_drawdown.recovery_date,
        max_drawdown_days: max_drawdown.days,
        calmar: divide(annualized_return, Some(max_drawdown.depth)),
        information_ratio: benchmark.information_ratio,
        daily_win_rate: proportion(
            returns.iter().filter(|&&value| value > 0.0).count(),
            returns.len(),
        ),
        total_fills: activity.fills,
        closed_trades: activity.closed_trades,
        trade_win_rate: proportion(activity.wins, activity.closed_trades),
        profit_loss_ratio,
        avg_daily_turnover,
        turnover: avg_daily_turnover.map(|value| value * DAYS_PER_YEAR),
        utilization: avg_utilization,
        min_utilization,
        utilization_error,
        capacity_wan: None,
        cost_ratio: ratio(costs, initial_cash),
        trades_per_year: divide(
            Some(activity.fills as f64 * DAYS_PER_YEAR),
            Some(rows.len() as f64),
        ),
        total_commission: activity.commission,
        total_stamp_duty: activity.stamp_duty,
        total_dividend_tax: activity.dividend_tax,
        total_transfer_fee: activity.transfer_fee,
        total_slippage_cost: activity.slippage_cost,
        reject_stats: activity.reject_stats,
    }
}

fn utilization(
    rows: &[DailyEquityRow],
    first_held: Option<TradeDate>,
) -> (Option<f64>, Option<f64>, Option<String>) {
    let mut sum = 0.0;
    let mut min: Option<f64> = None;
    for row in rows {
        let deployed = row.market_value + row.margin_used;
        if row.total_equity <= Decimal::ZERO
            || row.market_value < Decimal::ZERO
            || row.margin_used < Decimal::ZERO
            || (row.margin_used == Decimal::ZERO && row.market_value > row.total_equity)
        {
            return (
                None,
                None,
                Some(format!(
                    "invalid equity or market value on {}",
                    row.trade_date
                )),
            );
        }
        let fraction = (decimal_f64(deployed) / decimal_f64(row.total_equity)).clamp(0.0, 1.0);
        sum += fraction;
        if first_held.is_some_and(|date| row.trade_date >= date) {
            min = Some(min.map_or(fraction, |v| v.min(fraction)));
        }
    }
    (divide(Some(sum), Some(rows.len() as f64)), min, None)
}

#[derive(Default)]
struct BenchmarkSummary {
    total_return: Option<f64>,
    annualized_return: Option<f64>,
    excess_return: Option<f64>,
    annualized_excess_return: Option<f64>,
    information_ratio: Option<f64>,
}

fn benchmark_summary(
    rows: &[DailyEquityRow],
    initial_equity: Decimal,
    initial_close: Option<Decimal>,
) -> BenchmarkSummary {
    let mut first = initial_close.map(|close| (0, close, initial_equity));
    let mut last = None;
    let mut prior_close = initial_close;
    let mut active_returns = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let close = row.benchmark_close.filter(|close| *close > Decimal::ZERO);
        if let Some(close) = close {
            let observation = (index + 1, close, row.total_equity);
            first.get_or_insert(observation);
            last = Some(observation);
            if let Some(active) = difference(
                row.daily_return,
                prior_close.and_then(|prior| rate(close, prior)),
            ) {
                active_returns.push(active);
            }
        }
        prior_close = close;
    }
    let Some(((start, base, equity_base), (end, close, equity))) = first.zip(last) else {
        return BenchmarkSummary::default();
    };
    let periods = end - start;
    let total_return = rate(close, base);
    let annualized_return = annualize(total_return, periods);
    let aligned_return = rate(equity, equity_base);
    BenchmarkSummary {
        total_return,
        annualized_return,
        excess_return: (periods > 0)
            .then(|| difference(aligned_return, total_return))
            .flatten(),
        annualized_excess_return: difference(annualize(aligned_return, periods), annualized_return),
        information_ratio: annualized_ratio(mean(&active_returns), sample_std_dev(&active_returns)),
    }
}

#[derive(Default)]
struct Drawdown {
    depth: f64,
    peak_date: Option<TradeDate>,
    trough_date: Option<TradeDate>,
    recovery_date: Option<TradeDate>,
    days: usize,
}

fn max_drawdown(
    rows: &[DailyEquityRow],
    initial_cash: Decimal,
    previous: Option<&DailyEquityRow>,
) -> Drawdown {
    let mut result = Drawdown::default();
    let mut peak = initial_cash;
    let mut peak_date = previous.map_or(rows[0].trade_date, |row| row.trade_date);
    let mut peak_day = 0;
    let mut worst_peak = initial_cash;
    let mut worst_peak_day = 0;
    for (index, row) in rows.iter().enumerate() {
        let day = index + usize::from(previous.is_some());
        if row.total_equity >= peak {
            if result.depth > 0.0
                && result.recovery_date.is_none()
                && row.total_equity >= worst_peak
            {
                result.recovery_date = Some(row.trade_date);
                result.days = day - worst_peak_day;
            }
            peak = row.total_equity;
            peak_date = row.trade_date;
            peak_day = day;
        } else {
            let depth = drawdown(row.total_equity, peak);
            if depth > result.depth {
                worst_peak = peak;
                worst_peak_day = peak_day;
                result = Drawdown {
                    depth,
                    peak_date: Some(peak_date),
                    trough_date: Some(row.trade_date),
                    ..Drawdown::default()
                };
            }
        }
    }
    if result.depth > 0.0 && result.recovery_date.is_none() {
        result.days = rows.len() - 1 + usize::from(previous.is_some()) - worst_peak_day;
    }
    result
}

fn decimal_f64(value: Decimal) -> f64 {
    value.to_f64().expect("Decimal is representable as f64")
}

fn ratio(value: Decimal, base: Decimal) -> Option<f64> {
    (base > Decimal::ZERO).then(|| decimal_f64(value) / decimal_f64(base))
}

fn rate(value: Decimal, base: Decimal) -> Option<f64> {
    ratio(value - base, base)
}

fn drawdown(value: Decimal, peak: Decimal) -> f64 {
    ratio(peak - value, peak).unwrap_or_default()
}

fn annualize(ret: Option<f64>, periods: usize) -> Option<f64> {
    let ret = ret?;
    if periods == 0 {
        return None;
    }
    let value = (1.0 + ret).powf(DAYS_PER_YEAR / periods as f64) - 1.0;
    value.is_finite().then_some(value)
}

fn difference(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    Some(a? - b?)
}

fn divide(numerator: Option<f64>, denominator: Option<f64>) -> Option<f64> {
    let denominator = denominator?;
    (denominator > 0.0)
        .then_some(numerator? / denominator)
        .filter(|value| value.is_finite())
}

fn annualized_ratio(numerator: Option<f64>, denominator: Option<f64>) -> Option<f64> {
    divide(
        numerator.map(|value| value * DAYS_PER_YEAR.sqrt()),
        denominator,
    )
}

fn proportion(count: usize, total: usize) -> Option<f64> {
    (total > 0).then(|| count as f64 / total as f64)
}

fn mean(values: &[f64]) -> Option<f64> {
    (!values.is_empty()).then(|| values.iter().sum::<f64>() / values.len() as f64)
}

fn sample_std_dev(values: &[f64]) -> Option<f64> {
    let first = *values.first()?;
    if values.iter().all(|&value| value == first) {
        return None;
    }
    let mean = mean(values)?;
    let variance = values
        .iter()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (values.len() - 1) as f64;
    (variance > 0.0).then(|| variance.sqrt())
}

pub(crate) fn format_percent(value: f64) -> String {
    format!("{:.2}%", value * 100.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(equity: &[i64], benchmark: &[Option<i64>]) -> Vec<DailyEquityRow> {
        equity
            .iter()
            .zip(benchmark)
            .enumerate()
            .map(|(index, (&equity, &benchmark))| DailyEquityRow {
                trade_date: TradeDate::from_ymd(2024, 1, index as u8 + 2).unwrap(),
                cash: Decimal::from(equity),
                market_value: Decimal::ZERO,
                total_equity: Decimal::from(equity),
                daily_return: None,
                benchmark_close: benchmark.map(Decimal::from),
                benchmark_nav: None,
                drawdown: 0.0,
                position_count: 0,
                turnover_amount: Decimal::ZERO,
                unrealized_pnl: Decimal::ZERO,
                margin_used: Decimal::ZERO,
                cumulative_funding: Decimal::ZERO,
            })
            .collect()
    }

    fn near(actual: Option<f64>, expected: f64) {
        assert!(
            (actual.unwrap() - expected).abs() < 1e-10,
            "{actual:?} != {expected}"
        );
    }

    #[test]
    fn flat_single_day_has_defined_returns_and_undefined_risk_ratios() {
        let mut equity = rows(&[100], &[None]);
        let metrics = calculate(
            &mut equity,
            Decimal::ONE_HUNDRED,
            Decimal::ZERO,
            RiskFreeDailyMethod::Simple252,
            None,
            &Broker::default(),
            &[],
        );
        assert_eq!(metrics.trading_days, 1);
        assert_eq!(metrics.total_fills, 0);
        near(metrics.utilization, 0.0);
        assert_eq!(metrics.min_utilization, None);
        near(metrics.trades_per_year, 0.0);
        near(metrics.cost_ratio, 0.0);
        assert_eq!(metrics.total_return, Some(0.0));
        assert_eq!(metrics.cagr, Some(0.0));
        assert_eq!(metrics.daily_win_rate, Some(0.0));
        assert_eq!(metrics.avg_daily_turnover, Some(0.0));
        assert_eq!(metrics.volatility, None);
        assert_eq!(metrics.sortino, None);
        assert_eq!(metrics.sharpe, None);
        assert_eq!(metrics.calmar, None);
        assert_eq!(metrics.trade_win_rate, None);
        assert_eq!(metrics.profit_loss_ratio, None);
        assert_eq!(metrics.benchmark_total_return, None);
        assert_eq!(metrics.excess_return, None);
        assert_eq!(metrics.max_drawdown, 0.0);
        assert_eq!(metrics.max_drawdown_peak_date, None);
        assert_eq!(equity[0].benchmark_nav, None);
    }

    #[test]
    fn deepest_drawdown_tracks_dates_and_duration_through_recovery_or_run_end() {
        for (values, recovered, days) in [
            (&[100, 120, 81, 95, 120, 111][..], true, 3),
            (&[100, 120, 81, 95, 119, 111, 118][..], false, 5),
        ] {
            let mut equity = rows(values, &vec![None; values.len()]);
            let m = calculate(
                &mut equity,
                Decimal::ONE_HUNDRED,
                Decimal::ZERO,
                RiskFreeDailyMethod::Simple252,
                None,
                &Broker::default(),
                &[],
            );
            near(Some(m.max_drawdown), 0.325);
            assert_eq!(m.max_drawdown_peak_date, Some(equity[1].trade_date));
            assert_eq!(m.max_drawdown_trough_date, Some(equity[2].trade_date));
            assert_eq!(
                m.max_drawdown_recovery_date,
                recovered.then_some(equity[4].trade_date)
            );
            assert_eq!(m.max_drawdown_days, days);
            near(Some(equity[2].drawdown), 0.325);
            assert!(m.calmar.is_some());
        }
    }

    #[test]
    fn benchmark_excess_aligns_equity_endpoints_and_daily_returns_skip_gaps() {
        let mut equity = rows(
            &[100, 110, 120, 132, 150],
            &[None, Some(100), None, Some(120), Some(126)],
        );
        let m = calculate(
            &mut equity,
            Decimal::ONE_HUNDRED,
            Decimal::ZERO,
            RiskFreeDailyMethod::Simple252,
            None,
            &Broker::default(),
            &[],
        );
        near(m.benchmark_total_return, 0.26);
        near(m.excess_return, 40.0 / 110.0 - 0.26);
        near(
            m.benchmark_annualized_return,
            1.26_f64.powf(252.0 / 3.0) - 1.0,
        );
        assert_eq!(m.information_ratio, None);
        assert_eq!(equity[0].benchmark_nav, None);
        assert_eq!(equity[1].benchmark_nav, Some(1.0));
        assert_eq!(equity[2].benchmark_nav, None);
        near(equity[4].benchmark_nav, 1.26);
    }

    #[test]
    fn risk_metrics_use_sample_volatility_and_configured_risk_free_rate() {
        let mut equity = rows(&[110, 99, 99], &[Some(105), Some(100), Some(100)]);
        let risk_free = Decimal::new(4, 2);
        let m = calculate(
            &mut equity,
            Decimal::ONE_HUNDRED,
            risk_free,
            RiskFreeDailyMethod::Compound252,
            Some(Decimal::ONE_HUNDRED),
            &Broker::default(),
            &[],
        );
        let daily_target = 1.04_f64.powf(1.0 / 252.0) - 1.0;
        near(m.volatility, 0.1 * 252.0_f64.sqrt());
        near(m.sharpe, -daily_target / 0.1 * 252.0_f64.sqrt());
        let downside =
            ((0.1 + daily_target).powi(2) + daily_target.powi(2)).sqrt() / 3.0_f64.sqrt();
        near(m.sortino, -daily_target / downside * 252.0_f64.sqrt());
        near(m.benchmark_total_return, 0.0);
        near(m.excess_return, -0.01);
        assert!(m.information_ratio.is_some());
    }

    #[test]
    fn simple_daily_rate_and_cross_year_exposure() {
        let mut equity = rows(
            &[10100000000, 10049500000, 10079648500, 10059489203],
            &[None; 4],
        );
        for (row, tenths) in equity.iter_mut().zip([0, 6, 3, 0]) {
            row.market_value = row.total_equity * Decimal::new(tenths, 1);
            row.cash = row.total_equity - row.market_value;
        }
        let calculate_sample = |rows: &mut [DailyEquityRow]| {
            calculate(
                rows,
                Decimal::from(10000000000_i64),
                Decimal::new(2, 2),
                RiskFreeDailyMethod::Simple252,
                None,
                &Broker::default(),
                &[],
            )
        };
        let all = calculate_sample(&mut equity);
        near(all.sharpe, 3.439129492301936);
        near(all.sortino, 8.217856095476797);
        near(all.yearly[0].sharpe, all.sharpe.unwrap());
        near(all.yearly[0].sortino, all.sortino.unwrap());
        equity[3].trade_date = TradeDate::from_ymd(2025, 1, 2).unwrap();
        let m = calculate_sample(&mut equity);
        near(m.utilization, 0.225);
        near(m.min_utilization, 0.0);
        near(m.yearly[0].utilization, 0.3);
        near(m.yearly[0].min_utilization, 0.3);
        near(m.yearly[1].min_utilization, 0.0);
        assert_eq!(m.yearly[1].initial_cash, equity[2].total_equity);
        equity[3].total_equity = Decimal::ZERO;
        let bad = calculate_sample(&mut equity);
        assert!(bad.utilization.is_none() && bad.min_utilization.is_none());
        assert!(bad.utilization_error.is_some());
        assert!(bad.yearly[0].utilization_error.is_none());
        assert!(bad.yearly[1].utilization_error.is_some());
    }

    #[test]
    fn period_costs_and_trades_use_their_own_denominators() {
        let equity = rows(&[10000; 4], &[None; 4]);
        let activity = Activity {
            fills: 2,
            commission: Decimal::ONE,
            stamp_duty: Decimal::from(2),
            transfer_fee: Decimal::from(3),
            dividend_tax: Decimal::from(4),
            slippage_cost: Decimal::from(6),
            ..Default::default()
        };
        let m = summarize(
            &equity,
            Decimal::from(10000),
            None,
            None,
            0.0,
            None,
            activity,
        );
        near(m.cost_ratio, 0.0016);
        near(m.trades_per_year, 126.0);
    }

    #[test]
    fn one_sided_trades_keep_win_rate_and_omit_profit_loss_ratio() {
        for (pnl, win_rate) in [(10, 1.0), (-10, 0.0), (0, 0.0)] {
            let mut equity = rows(&[100], &[None]);
            let broker = Broker {
                closed_trades: vec![(equity[0].trade_date, Decimal::from(pnl))],
                ..Broker::default()
            };
            let m = calculate(
                &mut equity,
                Decimal::ONE_HUNDRED,
                Decimal::ZERO,
                RiskFreeDailyMethod::Simple252,
                None,
                &broker,
                &[],
            );
            assert_eq!(m.closed_trades, 1);
            assert_eq!(m.trade_win_rate, Some(win_rate));
            assert_eq!(m.profit_loss_ratio, None);
        }
    }
}
