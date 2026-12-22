use std::{collections::BTreeMap, error::Error, str::FromStr};

use qsuite_core::TradeDate;
use qsuite_factor_types::backtest::{
    BacktestMetrics, BacktestTiming, DailyEquityRow, HoldingsAttribution,
};
use rusqlite::{Row, types::Type};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;

fn default_market_cn_a() -> String {
    "cn_a".to_string()
}
fn default_bar_interval_1d() -> String {
    "1d".to_string()
}
fn default_quote_cny() -> String {
    "CNY".to_string()
}
fn default_one_str() -> String {
    "1".to_string()
}
fn default_zero_str() -> String {
    "0".to_string()
}
fn default_liquidity_role() -> String {
    "taker".to_string()
}

// Retain the flat metrics_json format for older archives.
#[derive(Serialize)]
pub(crate) struct StoredMetrics<'a> {
    #[serde(flatten)]
    pub metrics: &'a BacktestMetrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holdings_attribution: Option<&'a HoldingsAttribution>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRunSummary {
    #[serde(default = "default_market_cn_a")]
    pub market: String,
    #[serde(default = "default_bar_interval_1d")]
    pub bar_interval: String,
    #[serde(default = "default_quote_cny")]
    pub quote_currency: String,
    #[serde(default = "default_one_str")]
    pub max_leverage: String,
    #[serde(default = "default_zero_str")]
    pub total_funding_pnl: String,
    #[serde(default)]
    pub liquidation_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdings_attribution: Option<HoldingsAttribution>,
    pub strategy_id: Option<i64>,
    pub strategy_build_id: Option<i64>,
    pub factor_bindings: Vec<crate::BacktestFactorBinding>,
    pub study_id: Option<i64>,
    pub segment_seq: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_group_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_offset: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_count: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    #[serde(default)]
    pub task_id: Option<i64>,
    pub id: i64,
    pub name: Option<String>,
    pub strategy_name: String,
    pub strategy_version: String,
    pub strategy_description: String,
    pub plugin_sha256: String,
    pub start_date: String,
    pub end_date: String,
    pub data_latest_date: String,
    pub benchmark: Option<String>,
    pub initial_cash: String,
    pub final_equity: String,
    pub config: Value,
    pub params: BTreeMap<String, String>,
    pub metrics: BacktestMetrics,
    #[serde(default)]
    pub timing: Option<BacktestTiming>,
    pub created_at: String,
}

impl BacktestRunSummary {
    pub(crate) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        // Parse numeric metrics directly: serde flatten buffers arbitrary-precision
        // JSON numbers as maps and cannot deserialize the legacy f64 fields.
        #[derive(Deserialize)]
        struct Extras {
            holdings_attribution: Option<HoldingsAttribution>,
        }
        let (mut metrics, holdings_attribution) = text_column(row, "metrics_json", |raw| {
            let metrics = serde_json::from_str::<BacktestMetrics>(raw)?;
            let stats = if raw.contains("\"holdings_attribution\"") {
                serde_json::from_str::<Extras>(raw)?.holdings_attribution
            } else {
                None
            };
            Ok::<_, serde_json::Error>((metrics, stats))
        })?;
        if metrics.capacity_wan.is_none()
            && let Some(cap) = holdings_attribution.as_ref().and_then(|a| a.capacity_wan)
        {
            use rust_decimal::prelude::ToPrimitive;
            metrics.capacity_wan = cap.to_f64();
        }
        Ok(Self {
            market: row.get("market")?,
            bar_interval: row.get("bar_interval")?,
            quote_currency: row.get("quote_currency")?,
            max_leverage: row.get("max_leverage")?,
            total_funding_pnl: row.get("total_funding_pnl")?,
            liquidation_count: row.get("liquidation_count")?,
            id: row.get("id")?,
            strategy_id: row.get("strategy_id")?,
            strategy_build_id: row.get("strategy_build_id")?,
            factor_bindings: json_column(row, "factor_bindings_json")?,
            study_id: row.get("study_id")?,
            segment_seq: row.get("segment_seq")?,
            source_run_id: row.get("source_run_id").unwrap_or(None),
            phase_group_id: row.get("phase_group_id").unwrap_or(None),
            phase_offset: row
                .get::<_, Option<i64>>("phase_offset")
                .unwrap_or(None)
                .and_then(|v| u8::try_from(v).ok()),
            phase_count: row
                .get::<_, Option<i64>>("phase_count")
                .unwrap_or(None)
                .and_then(|v| u8::try_from(v).ok()),
            group_name: row.get("group_name").unwrap_or(None),
            tags: row
                .get::<_, Option<String>>("tags_json")
                .unwrap_or(None)
                .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
                .unwrap_or_default(),
            note: row.get("note").unwrap_or(None),
            archived_at: row.get("archived_at").unwrap_or(None),
            task_id: None,
            name: row.get("name")?,
            strategy_name: row.get("strategy_name")?,
            strategy_version: row.get("strategy_version")?,
            strategy_description: row.get("strategy_description")?,
            plugin_sha256: row.get("plugin_sha256")?,
            start_date: row.get("start_date")?,
            end_date: row.get("end_date")?,
            data_latest_date: row.get("data_latest_date")?,
            benchmark: row.get("benchmark")?,
            initial_cash: row.get("initial_cash")?,
            final_equity: row.get("final_equity")?,
            config: json_column(row, "config_json")?,
            params: json_column(row, "params_json")?,
            metrics,
            holdings_attribution,
            timing: optional_json_column(row, "timing_json")?,
            created_at: row.get("created_at")?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredBacktestRun {
    pub summary: BacktestRunSummary,
    pub equity_curve: Vec<DailyEquityRow>,
    pub trades: Vec<StoredBacktestTrade>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredBacktestTrade {
    pub order_id: u64,
    pub trade_date: String,
    pub security_id: String,
    pub side: String,
    pub qty: String,
    pub price: String,
    pub amount: String,
    pub commission: String,
    pub stamp_duty: String,
    pub transfer_fee: String,
    pub slippage_cost: String,
    #[serde(default = "default_liquidity_role")]
    pub liquidity_role: String,
    #[serde(default)]
    pub realized_pnl: Option<String>,
}

impl StoredBacktestTrade {
    pub(crate) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            order_id: row.get("order_id")?,
            trade_date: row.get("trade_date")?,
            security_id: row.get("security_id")?,
            side: row.get("side")?,
            qty: row.get("qty")?,
            price: row.get("price")?,
            amount: row.get("amount")?,
            commission: row.get("commission")?,
            stamp_duty: row.get("stamp_duty")?,
            transfer_fee: row.get("transfer_fee")?,
            slippage_cost: row.get("slippage_cost")?,
            liquidity_role: row.get("liquidity_role")?,
            realized_pnl: row.get("realized_pnl")?,
        })
    }

    pub(crate) fn csv_row(self) -> [String; 13] {
        [
            self.order_id.to_string(),
            self.trade_date,
            self.security_id,
            self.side,
            self.qty,
            self.price,
            self.amount,
            self.commission,
            self.stamp_duty,
            self.transfer_fee,
            self.slippage_cost,
            self.liquidity_role,
            self.realized_pnl.unwrap_or_default(),
        ]
    }
}

pub(crate) fn equity_from_row(row: &Row<'_>) -> rusqlite::Result<DailyEquityRow> {
    Ok(DailyEquityRow {
        trade_date: text_column(row, "trade_date", str::parse::<TradeDate>)?,
        cash: text_column(row, "cash", str::parse::<Decimal>)?,
        market_value: text_column(row, "market_value", str::parse::<Decimal>)?,
        total_equity: text_column(row, "total_equity", str::parse::<Decimal>)?,
        daily_return: row.get("daily_return")?,
        benchmark_close: row
            .get::<_, Option<String>>("benchmark_close")?
            .map(|value| Decimal::from_str(&value))
            .transpose()
            .map_err(|error| conversion_error(row, "benchmark_close", error))?,
        benchmark_nav: row.get("benchmark_nav")?,
        drawdown: row.get("drawdown")?,
        position_count: row.get("position_count")?,
        turnover_amount: text_column(row, "turnover_amount", str::parse::<Decimal>)?,
        unrealized_pnl: text_column(row, "unrealized_pnl", str::parse::<Decimal>)?,
        margin_used: text_column(row, "margin_used", str::parse::<Decimal>)?,
        cumulative_funding: text_column(row, "cumulative_funding", str::parse::<Decimal>)?,
    })
}

pub(crate) fn json_column<T: serde::de::DeserializeOwned>(
    row: &Row<'_>,
    column: &str,
) -> rusqlite::Result<T> {
    text_column(row, column, |value| serde_json::from_str::<T>(value))
}

pub(crate) fn optional_json_column<T: serde::de::DeserializeOwned>(
    row: &Row<'_>,
    column: &str,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(column)?
        .map(|value| serde_json::from_str::<T>(&value))
        .transpose()
        .map_err(|error| conversion_error(row, column, error))
}

pub(crate) fn text_column<T, E: Error + Send + Sync + 'static>(
    row: &Row<'_>,
    column: &str,
    parse: impl FnOnce(&str) -> Result<T, E>,
) -> rusqlite::Result<T> {
    let value: String = row.get(column)?;
    parse(&value).map_err(|error| conversion_error(row, column, error))
}

fn conversion_error(
    row: &Row<'_>,
    column: &str,
    error: impl Error + Send + Sync + 'static,
) -> rusqlite::Error {
    match row.as_ref().column_index(column) {
        Ok(index) => rusqlite::Error::FromSqlConversionFailure(index, Type::Text, Box::new(error)),
        Err(error) => error,
    }
}
