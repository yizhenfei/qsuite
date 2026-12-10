#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use qsuite_core::TradeDate;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};

use crate::{DailyEquityRow, FillRecord, RejectStats, SettlementEvent, broker::Broker};

const DAYS_PER_YEAR: f64 = 252.0;

macro_rules! metrics_types {
    ($($(#[$attr:meta])* $field:ident: $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct BacktestMetrics {
            $($(#[$attr])* pub $field: $ty,)+
            pub yearly: Vec<YearlyMetrics>,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct YearlyMetrics {
            pub year: i32,
            $($(#[$attr])* pub $field: $ty,)+
        }

        impl YearlyMetrics {
            fn with_years(self, yearly: Vec<Self>) -> BacktestMetrics {
                BacktestMetrics { $($field: self.$field,)+ yearly }
            }
        }
    };
}

metrics_types! {
    trading_days: usize,
    #[serde(with = "iso_date")]
    start_date: TradeDate,
    #[serde(with = "iso_date")]
    end_date: TradeDate,
    #[serde(with = "exact_decimal")]
    initial_cash: Decimal,
    #[serde(with = "exact_decimal")]
    final_equity: Decimal,
    total_return: Option<f64>,
    annualized_return: Option<f64>,
    benchmark_total_return: Option<f64>,
    benchmark_annualized_return: Option<f64>,
    excess_return: Option<f64>,
    annualized_excess_return: Option<f64>,
    annualized_volatility: Option<f64>,
    sharpe_ratio: Option<f64>,
    sortino_ratio: Option<f64>,
    max_drawdown: f64,
    #[serde(with = "optional_string")]
    max_drawdown_peak_date: Option<TradeDate>,
    #[serde(with = "optional_string")]
    max_drawdown_trough_date: Option<TradeDate>,
    #[serde(with = "optional_string")]
    max_drawdown_recovery_date: Option<TradeDate>,
    max_drawdown_days: usize,
    calmar_ratio: Option<f64>,
    information_ratio: Option<f64>,
    daily_win_rate: Option<f64>,
    total_fills: usize,
    closed_trades: usize,
    trade_win_rate: Option<f64>,
    profit_loss_ratio: Option<f64>,
    avg_daily_turnover: Option<f64>,
    annualized_turnover: Option<f64>,
    #[serde(with = "exact_decimal")]
    total_commission: Decimal,
    #[serde(with = "exact_decimal")]
    total_stamp_duty: Decimal,
    #[serde(default, with = "exact_decimal")]
    total_dividend_tax: Decimal,
    #[serde(with = "exact_decimal")]
    total_transfer_fee: Decimal,
    #[serde(with = "exact_decimal")]
    total_slippage_cost: Decimal,
    reject_stats: RejectStats,
}

pub(crate) fn calculate(
    rows: &mut [DailyEquityRow],
    initial_cash: Decimal,
    risk_free_rate: Decimal,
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
        if let SettlementEvent::CorporateAction(action) = event {
            total.dividend_tax += action.dividend_tax;
            activity.entry(action.date.year()).or_default().dividend_tax += action.dividend_tax;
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
    let daily_risk_free = (1.0 + decimal_f64(risk_free_rate)).powf(1.0 / DAYS_PER_YEAR) - 1.0;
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

    YearlyMetrics {
        year: first.trade_date.year(),
        trading_days: rows.len(),
        start_date: first.trade_date,
        end_date: last.trade_date,
        initial_cash,
        final_equity: last.total_equity,
        total_return,
        annualized_return,
        benchmark_total_return: benchmark.total_return,
        benchmark_annualized_return: benchmark.annualized_return,
        excess_return: benchmark.excess_return,
        annualized_excess_return: benchmark.annualized_excess_return,
        annualized_volatility: std_dev.map(|value| value * DAYS_PER_YEAR.sqrt()),
        sharpe_ratio: annualized_ratio(excess_mean, std_dev),
        sortino_ratio: annualized_ratio(excess_mean, downside),
        max_drawdown: max_drawdown.depth,
        max_drawdown_peak_date: max_drawdown.peak_date,
        max_drawdown_trough_date: max_drawdown.trough_date,
        max_drawdown_recovery_date: max_drawdown.recovery_date,
        max_drawdown_days: max_drawdown.days,
        calmar_ratio: divide(annualized_return, Some(max_drawdown.depth)),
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
        annualized_turnover: avg_daily_turnover.map(|value| value * DAYS_PER_YEAR),
        total_commission: activity.commission,
        total_stamp_duty: activity.stamp_duty,
        total_dividend_tax: activity.dividend_tax,
        total_transfer_fee: activity.transfer_fee,
        total_slippage_cost: activity.slippage_cost,
        reject_stats: activity.reject_stats,
    }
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

macro_rules! string_serde {
    ($module:ident, $ty:ident) => {
        pub(crate) mod $module {
            use super::$ty;
            use serde::{Deserialize, Deserializer, Serializer, de::Error};

            pub fn serialize<S: Serializer>(value: &$ty, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(value)
            }

            pub fn deserialize<'de, D: Deserializer<'de>>(
                deserializer: D,
            ) -> Result<$ty, D::Error> {
                String::deserialize(deserializer)?
                    .parse()
                    .map_err(D::Error::custom)
            }
        }
    };
}

string_serde!(iso_date, TradeDate);
string_serde!(exact_decimal, Decimal);

pub(crate) mod optional_string {
    use std::{fmt::Display, str::FromStr};

    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub fn serialize<S: Serializer, T: Display>(
        value: &Option<T>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value
            .as_ref()
            .map(ToString::to_string)
            .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>, T: FromStr>(
        deserializer: D,
    ) -> Result<Option<T>, D::Error>
    where
        T::Err: Display,
    {
        Option::<String>::deserialize(deserializer)?
            .map(|value| value.parse().map_err(D::Error::custom))
            .transpose()
    }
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
            None,
            &Broker::default(),
            &[],
        );
        assert_eq!(metrics.trading_days, 1);
        assert_eq!(metrics.total_fills, 0);
        assert_eq!(metrics.total_return, Some(0.0));
        assert_eq!(metrics.annualized_return, Some(0.0));
        assert_eq!(metrics.daily_win_rate, Some(0.0));
        assert_eq!(metrics.avg_daily_turnover, Some(0.0));
        assert_eq!(metrics.annualized_volatility, None);
        assert_eq!(metrics.sortino_ratio, None);
        assert_eq!(metrics.sharpe_ratio, None);
        assert_eq!(metrics.calmar_ratio, None);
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
            assert!(m.calmar_ratio.is_some());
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
            Some(Decimal::ONE_HUNDRED),
            &Broker::default(),
            &[],
        );
        let daily_target = 1.04_f64.powf(1.0 / 252.0) - 1.0;
        near(m.annualized_volatility, 0.1 * 252.0_f64.sqrt());
        near(m.sharpe_ratio, -daily_target / 0.1 * 252.0_f64.sqrt());
        let downside =
            ((0.1 + daily_target).powi(2) + daily_target.powi(2)).sqrt() / 3.0_f64.sqrt();
        near(m.sortino_ratio, -daily_target / downside * 252.0_f64.sqrt());
        near(m.benchmark_total_return, 0.0);
        near(m.excess_return, -0.01);
        assert!(m.information_ratio.is_some());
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
