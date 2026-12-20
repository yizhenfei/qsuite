use qsuite_core::TradeDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredTradeInput {
    pub order_id: u64,
    #[serde(with = "iso_date")]
    pub trade_date: TradeDate,
    pub security_id: String,
    pub side: String,
    pub qty: i64,
    pub price: Decimal,
    pub amount: Decimal,
    pub commission: Decimal,
    pub stamp_duty: Decimal,
    pub transfer_fee: Decimal,
    pub slippage_cost: Decimal,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheLookupStatus {
    #[default]
    Miss,
    Hit,
    SingleFlightShared,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactorSignalTiming {
    pub slots: Vec<String>,
    pub kind: String,
    pub duration_ms: u64,
    pub cache_status: CacheLookupStatus,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestTiming {
    pub worker_total_ms: u64,
    pub factor_signal_ms: u64,
    pub market_load_ms: u64,
    pub engine_exec_ms: u64,
    pub mounted_factor_count: usize,
    pub factor_cache_hits: usize,
    pub factor_single_flight_waits: usize,
    pub market_cache_status: CacheLookupStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_details: Vec<FactorSignalTiming>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IndexExposure {
    pub pairs: usize,
    pub correlation: Option<f64>,
    pub beta: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HoldingsAttribution {
    pub invested_days: usize,
    pub cap_coverage: Option<f64>,
    pub mean_circ_cap_yi: Option<Decimal>,
    pub median_circ_cap_yi: Option<Decimal>,
    /// Daily weights for [0,50), [50,200), [200,500) and [500,+inf) in 100M yuan.
    pub cap_weights: Option<[f64; 4]>,
    pub sector_coverage: Option<f64>,
    pub mean_top3_sector_weight: Option<f64>,
    pub peak_sector_weight: Option<f64>,
    pub mean_sector_count: Option<f64>,
    pub amount_coverage: Option<f64>,
    pub mean_amount_20d_wan: Option<Decimal>,
    pub p10_amount_20d_wan: Option<Decimal>,
    pub capacity_wan: Option<Decimal>,
    pub capacity_limit_date: Option<String>,
    pub capacity_limit_symbol: Option<String>,
    pub capacity_unavailable: Option<String>,
    pub index_exposures: BTreeMap<String, IndexExposure>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRunInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdings_attribution: Option<HoldingsAttribution>,
    pub strategy_name: String,
    pub strategy_version: String,
    pub strategy_description: String,
    #[serde(with = "iso_date")]
    pub start_date: TradeDate,
    #[serde(with = "iso_date")]
    pub end_date: TradeDate,
    #[serde(with = "iso_date")]
    pub data_latest_date: TradeDate,
    pub benchmark: Option<String>,
    pub initial_cash: Decimal,
    pub config_json: serde_json::Value,
    pub params: BTreeMap<String, String>,
    pub metrics: BacktestMetrics,
    pub equity_curve: Vec<DailyEquityRow>,
    pub trades: Vec<StoredTradeInput>,
    #[serde(default)]
    pub timing: Option<BacktestTiming>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyEquityRow {
    #[serde(with = "iso_date")]
    pub trade_date: TradeDate,
    #[serde(with = "exact_decimal")]
    pub cash: Decimal,
    #[serde(with = "exact_decimal")]
    pub market_value: Decimal,
    #[serde(with = "exact_decimal")]
    pub total_equity: Decimal,
    pub daily_return: Option<f64>,
    #[serde(with = "optional_decimal")]
    pub benchmark_close: Option<Decimal>,
    pub benchmark_nav: Option<f64>,
    pub drawdown: f64,
    pub position_count: usize,
    #[serde(with = "exact_decimal")]
    pub turnover_amount: Decimal,
}

use optional_string as optional_decimal;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectStats {
    pub not_listed_or_delisted: usize,
    pub suspended: usize,
    pub invalid_lot_size: usize,
    pub insufficient_sellable_qty: usize,
    pub insufficient_cash: usize,
    pub limit_up_blocked: usize,
    pub limit_down_blocked: usize,
    pub price_out_of_limit: usize,
    pub zero_volume: usize,
    pub invalid_phase: usize,
    pub total_rejected: usize,
    pub partial_fill_count: usize,
}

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
            pub fn with_years(self, yearly: Vec<Self>) -> BacktestMetrics {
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
    avg_utilization: Option<f64>,
    min_utilization: Option<f64>,
    utilization_error: Option<String>,
    total_cost_ratio: Option<f64>,
    trades_per_year: Option<f64>,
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

macro_rules! string_serde {
    ($module:ident, $ty:ident) => {
        pub mod $module {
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

pub mod optional_string {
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

pub fn export_equity_csv(equity: &[DailyEquityRow], dir: &Path) -> io::Result<()> {
    write_csv(
        dir,
        "equity.csv",
        "trade_date,cash,market_value,total_equity,daily_return,benchmark_close,benchmark_nav,drawdown,position_count,turnover_amount",
        equity.iter().map(|row| {
            [
                row.trade_date.to_string(),
                fixed(row.cash),
                fixed(row.market_value),
                fixed(row.total_equity),
                display(row.daily_return, ""),
                row.benchmark_close.map_or_else(String::new, fixed),
                display(row.benchmark_nav, ""),
                row.drawdown.to_string(),
                row.position_count.to_string(),
                fixed(row.turnover_amount),
            ]
        }),
    )
}

pub fn write_csv<const N: usize>(
    dir: &Path,
    name: &str,
    header: &str,
    rows: impl IntoIterator<Item = [String; N]>,
) -> io::Result<()> {
    let mut file = BufWriter::new(File::create(dir.join(name))?);
    writeln!(file, "{header}")?;
    for row in rows {
        for (index, field) in row.iter().enumerate() {
            if index > 0 {
                file.write_all(b",")?;
            }
            if field.contains([',', '"', '\n', '\r']) {
                write!(file, "\"{}\"", field.replace('"', "\"\""))?;
            } else {
                file.write_all(field.as_bytes())?;
            }
        }
        writeln!(file)?;
    }
    file.flush()
}

fn display(value: Option<impl ToString>, missing: &str) -> String {
    value.map_or_else(|| missing.to_owned(), |value| value.to_string())
}

fn fixed(value: Decimal) -> String {
    format!("{value:.4}")
}
