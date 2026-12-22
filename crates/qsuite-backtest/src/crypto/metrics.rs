#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use qsuite_core::{BarInterval, DAY_MS, TradeDate};
use qsuite_factor_types::backtest::{DailyEquityRow, RejectStats};
use qsuite_strategy_sdk::{OrderStatus, RejectReason};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde::{Deserialize, Serialize};

use crate::crypto::{CryptoAccount, broker::CryptoBroker};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CryptoEquityRow {
    pub time_ms: i64,
    pub cash: Decimal,
    pub spot_market_value: Decimal,
    pub unrealized_pnl: Decimal,
    pub total_equity: Decimal,
    pub margin_used: Decimal,
    pub cumulative_funding: Decimal,
    pub bar_return: Option<f64>,
    pub benchmark_close: Option<Decimal>,
    pub benchmark_nav: Option<f64>,
    pub drawdown: f64,
    pub position_count: usize,
    pub turnover_amount: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CryptoBacktestMetrics {
    pub bars: usize,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub initial_cash: Decimal,
    pub final_equity: Decimal,
    pub total_return: Option<f64>,
    pub annualized_return: Option<f64>,
    pub annualized_volatility: Option<f64>,
    pub sharpe_ratio: Option<f64>,
    pub sortino_ratio: Option<f64>,
    pub max_drawdown: f64,
    pub calmar_ratio: Option<f64>,
    pub total_fills: usize,
    pub closed_trades: usize,
    pub trade_win_rate: Option<f64>,
    pub profit_loss_ratio: Option<f64>,
    pub total_fee: Decimal,
    pub total_slippage_cost: Decimal,
    pub total_funding_pnl: Decimal,
    pub liquidation_count: usize,
    pub reject_stats: RejectStats,
    pub daily_equity: Vec<DailyEquityRow>,
}

fn dec_f64(d: Decimal) -> f64 {
    d.to_f64().unwrap_or(0.0)
}

fn record_reject(stats: &mut RejectStats, status: OrderStatus, reason: RejectReason) {
    match status {
        OrderStatus::Rejected => {
            stats.total_rejected += 1;
            match reason {
                RejectReason::None => {}
                RejectReason::NotListedOrDelisted => stats.not_listed_or_delisted += 1,
                RejectReason::Suspended => stats.suspended += 1,
                RejectReason::InvalidLotSize => stats.invalid_lot_size += 1,
                RejectReason::InsufficientSellableQty => stats.insufficient_sellable_qty += 1,
                RejectReason::InsufficientCash => stats.insufficient_cash += 1,
                RejectReason::LimitUpBlocked => stats.limit_up_blocked += 1,
                RejectReason::LimitDownBlocked => stats.limit_down_blocked += 1,
                RejectReason::PriceOutOfLimit => stats.price_out_of_limit += 1,
                RejectReason::ZeroVolume => stats.zero_volume += 1,
                RejectReason::InvalidPhase => stats.invalid_phase += 1,
                RejectReason::CurrencyMismatch => stats.currency_mismatch += 1,
                RejectReason::ReduceOnlyRejected => stats.reduce_only_rejected += 1,
                RejectReason::PostOnlyRejected => stats.post_only_rejected += 1,
                RejectReason::InsufficientMargin => stats.insufficient_margin += 1,
                RejectReason::SubPortfolioMismatch => stats.subportfolio_mismatch += 1,
            }
        }
        OrderStatus::PartiallyFilled => stats.partial_fill_count += 1,
        _ => {}
    }
}

pub(crate) fn calculate(
    rows: &mut [CryptoEquityRow],
    interval: BarInterval,
    risk_free_rate: Decimal,
    account: &CryptoAccount,
    broker: &CryptoBroker,
) -> CryptoBacktestMetrics {
    let initial_cash = account.initial_cash;
    let total_fee = account.total_fee;
    let total_slippage_cost = account.total_slippage_cost;
    let total_funding_pnl = account.total_funding_pnl;
    let liquidation_count = account.liquidation_count;
    let mut prev_eq = dec_f64(initial_cash);
    let mut peak = prev_eq;
    let mut max_dd = 0.0_f64;
    let mut bench_base: Option<f64> = None;
    let mut rets = Vec::with_capacity(rows.len());

    for row in rows.iter_mut() {
        let eq = dec_f64(row.total_equity);
        if prev_eq > 0.0 {
            let r = eq / prev_eq - 1.0;
            row.bar_return = Some(r);
            rets.push(r);
        }
        prev_eq = eq;
        if let Some(bc) = row.benchmark_close.map(dec_f64).filter(|&v| v > 0.0) {
            let base = *bench_base.get_or_insert(bc);
            row.benchmark_nav = Some(bc / base);
        }
        peak = peak.max(eq);
        let dd = if peak > 0.0 {
            ((peak - eq) / peak).max(0.0)
        } else {
            0.0
        };
        row.drawdown = dd;
        max_dd = max_dd.max(dd);
    }

    let bars = rows.len();
    let start_time_ms = rows.first().map_or(0, |r| r.time_ms);
    let end_time_ms = rows.last().map_or(0, |r| r.time_ms);
    let final_equity = rows.last().map_or(initial_cash, |r| r.total_equity);
    let init_f = dec_f64(initial_cash);
    let fin_f = dec_f64(final_equity);
    let total_return = (init_f > 0.0).then_some(fin_f / init_f - 1.0);
    let bars_per_year = 365.0 * (DAY_MS as f64 / interval.millis() as f64);
    let years = if bars > 0 {
        bars as f64 / bars_per_year
    } else {
        0.0
    };
    let annualized_return = total_return.and_then(|tr| {
        if years > 0.0 && 1.0 + tr > 0.0 {
            Some((1.0 + tr).powf(1.0 / years) - 1.0)
        } else {
            None
        }
    });

    let rf_bar = (1.0 + dec_f64(risk_free_rate)).powf(1.0 / bars_per_year) - 1.0;
    let (ann_vol, sharpe, sortino) = if rets.len() >= 2 {
        let n = rets.len() as f64;
        let mean = rets.iter().sum::<f64>() / n;
        let var = rets.iter().map(|&r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
        let std = var.sqrt();
        let down_var = rets
            .iter()
            .map(|&r| {
                let d = (r - rf_bar).min(0.0);
                d * d
            })
            .sum::<f64>()
            / n;
        let down_std = down_var.sqrt();
        let vol = std * bars_per_year.sqrt();
        let sh = (std > 1e-12).then_some((mean - rf_bar) / std * bars_per_year.sqrt());
        let so = (down_std > 1e-12).then_some((mean - rf_bar) / down_std * bars_per_year.sqrt());
        (Some(vol), sh, so)
    } else {
        (None, None, None)
    };
    let calmar = annualized_return.and_then(|ar| (max_dd > 1e-12).then_some(ar / max_dd));

    let mut wins = 0_usize;
    let mut profit = Decimal::ZERO;
    let mut loss = Decimal::ZERO;
    for &(_, pnl) in &broker.closed_trades {
        if pnl > Decimal::ZERO {
            wins += 1;
            profit += pnl;
        } else if pnl < Decimal::ZERO {
            loss -= pnl;
        }
    }
    let closed_trades = broker.closed_trades.len();
    let trade_win_rate = (closed_trades > 0).then_some(wins as f64 / closed_trades as f64);
    let profit_loss_ratio = (loss > Decimal::ZERO).then_some(dec_f64(profit) / dec_f64(loss));

    let mut reject_stats = RejectStats::default();
    for o in &broker.orders {
        record_reject(&mut reject_stats, o.status, o.reject_reason);
    }

    // Aggregate to UTC daily equity rows for storage & charting.
    let mut day_buckets: BTreeMap<i32, DailyEquityRow> = BTreeMap::new();
    for row in rows.iter() {
        let day_idx = i32::try_from(row.time_ms.div_euclid(DAY_MS)).unwrap_or(0);
        let trade_date =
            TradeDate::from_days_since_epoch(day_idx).unwrap_or(qsuite_core::CALENDAR_START_DATE);
        let entry = day_buckets
            .entry(day_idx)
            .or_insert_with(|| DailyEquityRow {
                trade_date,
                cash: row.cash,
                market_value: row.spot_market_value + row.unrealized_pnl,
                total_equity: row.total_equity,
                daily_return: None,
                benchmark_close: row.benchmark_close,
                benchmark_nav: row.benchmark_nav,
                drawdown: row.drawdown,
                position_count: row.position_count,
                turnover_amount: Decimal::ZERO,
                unrealized_pnl: row.unrealized_pnl,
                margin_used: row.margin_used,
                cumulative_funding: row.cumulative_funding,
            });
        entry.cash = row.cash;
        entry.market_value = row.spot_market_value + row.unrealized_pnl;
        entry.total_equity = row.total_equity;
        entry.benchmark_close = row.benchmark_close;
        entry.benchmark_nav = row.benchmark_nav;
        entry.drawdown = entry.drawdown.max(row.drawdown);
        entry.position_count = row.position_count;
        entry.turnover_amount += row.turnover_amount;
        entry.unrealized_pnl = row.unrealized_pnl;
        entry.margin_used = row.margin_used;
        entry.cumulative_funding = row.cumulative_funding;
    }
    let mut daily_equity: Vec<DailyEquityRow> = day_buckets.into_values().collect();
    let mut prev_d = init_f;
    for d in &mut daily_equity {
        let cur = dec_f64(d.total_equity);
        if prev_d > 0.0 {
            d.daily_return = Some(cur / prev_d - 1.0);
        }
        prev_d = cur;
    }

    CryptoBacktestMetrics {
        bars,
        start_time_ms,
        end_time_ms,
        initial_cash,
        final_equity,
        total_return,
        annualized_return,
        annualized_volatility: ann_vol,
        sharpe_ratio: sharpe,
        sortino_ratio: sortino,
        max_drawdown: max_dd,
        calmar_ratio: calmar,
        total_fills: broker.fills.len(),
        closed_trades,
        trade_win_rate,
        profit_loss_ratio,
        total_fee,
        total_slippage_cost,
        total_funding_pnl,
        liquidation_count,
        reject_stats,
        daily_equity,
    }
}

fn date_from_ms(ms: i64) -> TradeDate {
    let day = i32::try_from(ms.div_euclid(DAY_MS)).unwrap_or(0);
    TradeDate::from_days_since_epoch(day).unwrap_or(qsuite_core::CALENDAR_START_DATE)
}

impl From<&crate::crypto::CryptoBacktestResult>
    for qsuite_factor_types::backtest::BacktestRunInput
{
    fn from(result: &crate::crypto::CryptoBacktestResult) -> Self {
        use qsuite_factor_types::backtest::{BacktestMetrics, StoredTradeInput};
        use qsuite_strategy_sdk::LiquidityRole;

        let start_date = date_from_ms(result.config.start_time_ms);
        let end_date = date_from_ms(result.config.end_time_ms);
        let data_latest_date = date_from_ms(result.data_latest_time_ms);
        let m = &result.metrics;
        let metrics = BacktestMetrics {
            trading_days: m.daily_equity.len(),
            start_date,
            end_date,
            initial_cash: m.initial_cash,
            final_equity: m.final_equity,
            total_return: m.total_return,
            cagr: m.annualized_return,
            benchmark_total_return: None,
            benchmark_annualized_return: None,
            excess_return: None,
            annualized_excess_return: None,
            volatility: m.annualized_volatility,
            sharpe: m.sharpe_ratio,
            sortino: m.sortino_ratio,
            max_drawdown: m.max_drawdown,
            max_drawdown_peak_date: None,
            max_drawdown_trough_date: None,
            max_drawdown_recovery_date: None,
            max_drawdown_days: 0,
            calmar: m.calmar_ratio,
            information_ratio: None,
            daily_win_rate: None,
            total_fills: m.total_fills,
            closed_trades: m.closed_trades,
            trade_win_rate: m.trade_win_rate,
            profit_loss_ratio: m.profit_loss_ratio,
            avg_daily_turnover: None,
            turnover: None,
            utilization: None,
            min_utilization: None,
            utilization_error: None,
            capacity_wan: None,
            cost_ratio: None,
            trades_per_year: None,
            total_commission: m.total_fee,
            total_stamp_duty: Decimal::ZERO,
            total_dividend_tax: Decimal::ZERO,
            total_transfer_fee: Decimal::ZERO,
            total_slippage_cost: m.total_slippage_cost,
            reject_stats: m.reject_stats.clone(),
            notices: Vec::new(),
            yearly: Vec::new(),
        };
        let trades = result
            .fills
            .iter()
            .map(|f| StoredTradeInput {
                order_id: f.order_id,
                trade_date: date_from_ms(f.time_ms),
                security_id: f.symbol.to_string(),
                side: format!("{:?}", f.side),
                qty: f.qty,
                price: f.price,
                amount: f.amount,
                commission: f.fee,
                stamp_duty: Decimal::ZERO,
                transfer_fee: Decimal::ZERO,
                slippage_cost: f.slippage_cost,
                liquidity_role: match f.liquidity_role {
                    LiquidityRole::Maker => "maker",
                    LiquidityRole::Liquidation => "liquidation",
                    LiquidityRole::Taker | LiquidityRole::Unknown => "taker",
                }
                .into(),
                realized_pnl: Some(f.realized_pnl),
            })
            .collect();
        Self {
            market: "crypto".into(),
            bar_interval: result.config.interval.to_string(),
            quote_currency: "USDT".into(),
            max_leverage: Decimal::from(result.config.max_leverage),
            total_funding_pnl: m.total_funding_pnl,
            liquidation_count: m.liquidation_count,
            strategy_name: result.strategy_meta.name.clone(),
            strategy_version: result.strategy_meta.version.clone(),
            strategy_description: result.strategy_meta.description.clone(),
            start_date,
            end_date,
            data_latest_date,
            benchmark: result.config.benchmark.map(|id| id.to_string()),
            initial_cash: result.config.initial_cash,
            config_json: serde_json::to_value(&result.config).unwrap_or(serde_json::Value::Null),
            params: result.params.clone(),
            metrics,
            equity_curve: m.daily_equity.clone(),
            trades,
            timing: None,
            holdings_attribution: None,
        }
    }
}
