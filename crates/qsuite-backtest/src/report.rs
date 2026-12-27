use std::{
    fmt::Write as _,
    fs::{File, create_dir_all},
    io::{self, BufWriter, Write},
    path::Path,
};

use qsuite_core::PRICE_SCALE;
use qsuite_strategy_sdk::{MONEY_NONE, PRICE_NONE};
use rust_decimal::Decimal;
use serde_json::json;

use crate::{BacktestError, BacktestResult, StampDutyMode, metrics::format_percent};

pub fn render_text_report(result: &BacktestResult) -> String {
    let m = &result.metrics;
    let meta = &result.strategy_meta;
    let mut report = format!(
        "{} v{}\n{}\nTrading range   {} to {} ({} days)\nData through    {}\nBenchmark       {}\n",
        meta.name,
        meta.version,
        meta.description,
        m.start_date,
        m.end_date,
        m.trading_days,
        result.data_latest_date,
        display(result.config.benchmark, "—"),
    );
    for (key, value) in &result.params {
        let _ = writeln!(report, "Parameter       {key} = {value}");
    }
    let percent = |value: Option<f64>| value.map_or_else(|| "—".into(), format_percent);
    let number = |value: Option<f64>| value.map_or_else(|| "—".into(), |n| format!("{n:.3}"));
    let money = |value: Decimal| format!("{value:.4}");
    let _ = writeln!(
        report,
        "\n{:<28} {:>16} {:>16}",
        "Returns", "Total", "Annualized"
    );
    for (label, total, annualized) in [
        ("Strategy", m.total_return, m.cagr),
        (
            "Benchmark",
            m.benchmark_total_return,
            m.benchmark_annualized_return,
        ),
        ("Excess", m.excess_return, m.annualized_excess_return),
    ] {
        let _ = writeln!(
            report,
            "{label:<28} {:>16} {:>16}",
            percent(total),
            percent(annualized)
        );
    }
    for (title, values) in [
        (
            "Risk",
            vec![
                ("Annualized volatility", percent(m.volatility)),
                ("Sharpe ratio", number(m.sharpe)),
                ("Sortino ratio", number(m.sortino)),
                ("Maximum drawdown", format_percent(m.max_drawdown)),
                ("Drawdown peak", display(m.max_drawdown_peak_date, "—")),
                ("Drawdown trough", display(m.max_drawdown_trough_date, "—")),
                (
                    "Drawdown recovery",
                    display(m.max_drawdown_recovery_date, "—"),
                ),
                ("Drawdown trading days", m.max_drawdown_days.to_string()),
                ("Calmar ratio", number(m.calmar)),
                ("Information ratio", number(m.information_ratio)),
            ],
        ),
        (
            "Trades and costs",
            vec![
                ("Initial cash", money(m.initial_cash)),
                ("Final equity", money(m.final_equity)),
                ("Daily win rate", percent(m.daily_win_rate)),
                ("Fills", m.total_fills.to_string()),
                ("Closed trades", m.closed_trades.to_string()),
                ("Trade win rate", percent(m.trade_win_rate)),
                ("Profit/loss ratio", number(m.profit_loss_ratio)),
                ("Average daily turnover", percent(m.avg_daily_turnover)),
                ("Annualized turnover", percent(m.turnover)),
                ("Average utilization", percent(m.utilization)),
                ("Minimum utilization", percent(m.min_utilization)),
                ("Total cost ratio", percent(m.cost_ratio)),
                ("Trades per year", number(m.trades_per_year)),
                ("Commission", money(m.total_commission)),
                ("Stamp duty", money(m.total_stamp_duty)),
                ("Transfer fee", money(m.total_transfer_fee)),
                ("Dividend tax", money(m.total_dividend_tax)),
                ("Slippage cost", money(m.total_slippage_cost)),
            ],
        ),
    ] {
        let _ = writeln!(report, "\n{title}");
        for (label, value) in values {
            let _ = writeln!(report, "{label:<28} {value:>16}");
        }
    }
    let _ = writeln!(report, "\nOrders");
    let _ = writeln!(
        report,
        "{:<28} {:>16}",
        "Rejected", m.reject_stats.total_rejected
    );
    for (reason, count) in m.reject_stats.breakdown() {
        let _ = writeln!(report, "{reason:<28?} {count:>16}");
    }
    let _ = writeln!(
        report,
        "{:<28} {:>16}",
        "Partially filled", m.reject_stats.partial_fill_count
    );
    let _ = writeln!(
        report,
        "\n{:<6} {:>6} {:>12} {:>12} {:>12} {:>12} {:>8}",
        "Year", "Days", "Return", "Benchmark", "Excess", "Drawdown", "Fills"
    );
    for year in &m.yearly {
        let _ = writeln!(
            report,
            "{:<6} {:>6} {:>12} {:>12} {:>12} {:>12} {:>8}",
            year.year,
            year.trading_days,
            percent(year.total_return),
            percent(year.benchmark_total_return),
            percent(year.excess_return),
            format_percent(year.max_drawdown),
            year.total_fills
        );
    }
    report
}

pub fn export_report_dir(result: &BacktestResult, dir: &Path) -> Result<(), BacktestError> {
    create_dir_all(dir)?;
    write_summary(result, dir)?;
    export_equity_csv(&result.equity_curve, dir)?;
    write_csv(
        dir,
        "trades.csv",
        "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost,realized_pnl",
        result.fills.iter().map(|row| {
            [
                row.order_id.to_string(),
                row.trade_date.to_string(),
                row.symbol.to_string(),
                format!("{:?}", row.side),
                row.qty.to_string(),
                fixed(row.price),
                fixed(row.amount),
                fixed(row.commission),
                fixed(row.stamp_duty),
                fixed(row.transfer_fee),
                fixed(row.slippage_cost),
                row.realized_pnl.map_or_else(String::new, fixed),
            ]
        }),
    )?;
    write_csv(
        dir,
        "orders.csv",
        "order_id,submitted_date,submitted_phase,target_date,symbol,side,order_kind,limit_price,order_qty,filled_qty,avg_fill_price,status,reject_reason,tag",
        result.orders.iter().map(|row| {
            [
                row.order_id.to_string(),
                row.submitted_date.to_string(),
                format!("{:?}", row.submitted_phase),
                display(row.target_date, ""),
                row.symbol.to_string(),
                format!("{:?}", row.side),
                format!("{:?}", row.order_kind),
                row.limit_price.map_or_else(String::new, fixed),
                row.order_qty.to_string(),
                row.filled_qty.to_string(),
                row.avg_fill_price.map_or_else(String::new, fixed),
                format!("{:?}", row.status),
                format!("{:?}", row.reject_reason),
                row.tag.clone(),
            ]
        }),
    )?;
    write_csv(
        dir,
        "positions.csv",
        "symbol,total_qty,sellable_qty,today_bought_qty,frozen_sell_qty,avg_cost,last_price,market_value,unrealized_pnl",
        result.final_positions.iter().map(|row| {
            let scaled = |raw, missing| {
                if raw == missing {
                    String::new()
                } else {
                    fixed(Decimal::new(raw, PRICE_SCALE))
                }
            };
            [
                row.symbol.to_string(),
                row.total_qty.to_string(),
                row.sellable_qty.to_string(),
                row.today_bought_qty.to_string(),
                row.frozen_sell_qty.to_string(),
                scaled(row.avg_cost.raw(), PRICE_NONE),
                scaled(row.last_price.raw(), PRICE_NONE),
                scaled(row.market_value.raw(), MONEY_NONE),
                scaled(row.unrealized_pnl.raw(), MONEY_NONE),
            ]
        }),
    )?;
    Ok(())
}

pub fn report_summary(result: &BacktestResult) -> serde_json::Value {
    let meta = &result.strategy_meta;
    let mut summary = json!({
        "strategy_meta": { "name": meta.name, "version": meta.version, "description": meta.description },
        "data_latest_date": result.data_latest_date.to_string(),
        "config": report_config(&result.config),
        "params": result.params,
        "metrics": result.metrics,
    });
    if let Some(stats) = &result.holdings_attribution {
        summary["holdings_attribution"] = json!(stats);
    }
    summary
}

pub fn report_config(c: &crate::BacktestConfig) -> serde_json::Value {
    let stamp_duty = match c.stamp_duty {
        StampDutyMode::Historical => json!("Historical"),
        StampDutyMode::Fixed(rate) => json!({"Fixed": rate.to_string()}),
    };
    let mut out = json!({
        "start_date": c.start_date.to_string(),
        "end_date": c.end_date.to_string(),
        "lookback_days": c.lookback_days,
        "holdings_attribution": c.holdings_attribution,
        "initial_cash": c.initial_cash.to_string(),
        "benchmark": c.benchmark.map(|id| id.to_string()),
        "commission_rate": c.commission_rate.to_string(),
        "min_commission": c.min_commission.to_string(),
        "etf_min_commission": c.etf_min_commission.to_string(),
        "stamp_duty": stamp_duty,
        "dividend_tax": c.dividend_tax,
        "transfer_fee_rate": c.transfer_fee_rate.to_string(),
        "slippage_bps": c.slippage_bps.to_string(),
        "slippage_ticks": c.slippage_ticks,
        "slippage_limit_policy": "clamp",
        "max_volume_ratio": c.max_volume_ratio.to_string(),
        "delist_recovery_ratio": c.delist_recovery_ratio.to_string(),
        "log_level": if c.log_enabled { format!("{:?}", c.log_level) } else { "Off".into() },
        "risk_free_rate": c.risk_free_rate.to_string(),
        "risk_free_daily_method": c.risk_free_daily_method,
    });
    let obj = out.as_object_mut().expect("report_config is an object");
    if let Some(bps) = c.etf_slippage_bps {
        obj.insert("etf_slippage_bps".into(), json!(bps.to_string()));
    }
    if let Some(ticks) = c.etf_slippage_ticks {
        obj.insert("etf_slippage_ticks".into(), json!(ticks));
    }
    if let Some(bps) = c.money_market_etf_slippage_bps {
        obj.insert(
            "money_market_etf_slippage_bps".into(),
            json!(bps.to_string()),
        );
    }
    if let Some(ticks) = c.money_market_etf_slippage_ticks {
        obj.insert("money_market_etf_slippage_ticks".into(), json!(ticks));
    }
    if !c.subportfolios.is_empty() {
        obj.insert("subportfolios".into(), json!(c.subportfolios));
    }
    if c.has_futures_subportfolio()
        || !c.future_product_overrides.is_empty()
        || c.has_non_default_future_scalars()
    {
        obj.insert(
            "future_margin_rate".into(),
            json!(c.future_margin_rate.to_string()),
        );
        obj.insert(
            "future_maintenance_margin_rate".into(),
            json!(c.future_maintenance_margin_rate.to_string()),
        );
        obj.insert(
            "future_open_commission_rate".into(),
            json!(c.future_open_commission_rate.to_string()),
        );
        obj.insert(
            "future_close_yesterday_commission_rate".into(),
            json!(c.future_close_yesterday_commission_rate.to_string()),
        );
        obj.insert(
            "future_close_today_commission_rate".into(),
            json!(c.future_close_today_commission_rate.to_string()),
        );
        obj.insert(
            "future_slippage_ticks".into(),
            json!(c.future_slippage_ticks),
        );
    }
    if !c.future_product_overrides.is_empty() {
        obj.insert(
            "future_product_overrides".into(),
            json!(c.future_product_overrides),
        );
    }
    out
}

fn write_summary(result: &BacktestResult, dir: &Path) -> io::Result<()> {
    let mut file = BufWriter::new(File::create(dir.join("summary.json"))?);
    serde_json::to_writer_pretty(&mut file, &report_summary(result))?;
    writeln!(file)?;
    file.flush()
}

fn display(value: Option<impl ToString>, missing: &str) -> String {
    value.map_or_else(|| missing.to_owned(), |value| value.to_string())
}

fn fixed(value: Decimal) -> String {
    format!("{value:.4}")
}

use crate::RejectStatsExt;
use qsuite_backtest_types::{BacktestRunInput, StoredTradeInput, write_csv_rows, write_equity_csv};

pub fn export_equity_csv(
    equity: &[qsuite_backtest_types::DailyEquityRow],
    dir: &Path,
) -> io::Result<()> {
    let mut file = BufWriter::new(File::create(dir.join("equity.csv"))?);
    write_equity_csv(equity, &mut file)
}

pub fn write_csv<const N: usize>(
    dir: &Path,
    name: &str,
    header: &str,
    rows: impl IntoIterator<Item = [String; N]>,
) -> io::Result<()> {
    let mut file = BufWriter::new(File::create(dir.join(name))?);
    write_csv_rows(&mut file, header, rows)
}

impl From<&BacktestResult> for BacktestRunInput {
    fn from(result: &BacktestResult) -> Self {
        let meta = &result.strategy_meta;
        let config = &result.config;
        Self {
            market: "cn_a".into(),
            bar_interval: "1d".into(),
            quote_currency: "CNY".into(),
            max_leverage: rust_decimal::Decimal::ONE,
            total_funding_pnl: rust_decimal::Decimal::ZERO,
            liquidation_count: 0,
            strategy_name: meta.name.clone(),
            strategy_version: meta.version.clone(),
            strategy_description: meta.description.clone(),
            start_date: config.start_date,
            end_date: config.end_date,
            data_latest_date: result.data_latest_date,
            benchmark: config.benchmark.map(|id| id.to_string()),
            initial_cash: config.initial_cash,
            config_json: report_config(config),
            params: result.params.clone(),
            metrics: result.metrics.clone(),
            holdings_attribution: result.holdings_attribution.clone(),
            equity_curve: result.equity_curve.clone(),
            trades: result
                .fills
                .iter()
                .map(|trade| StoredTradeInput {
                    order_id: trade.order_id,
                    trade_date: trade.trade_date,
                    security_id: trade.symbol.to_string(),
                    side: format!("{:?}", trade.side),
                    qty: rust_decimal::Decimal::from(trade.qty),
                    price: trade.price,
                    amount: trade.amount,
                    commission: trade.commission,
                    stamp_duty: trade.stamp_duty,
                    transfer_fee: trade.transfer_fee,
                    slippage_cost: trade.slippage_cost,
                    liquidity_role: "taker".into(),
                    realized_pnl: trade.realized_pnl,
                })
                .collect(),
            timing: None,
        }
    }
}
