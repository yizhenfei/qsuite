use qsuite_core::TradeDate;
pub use qsuite_strategy_sdk::{
    ABI_VERSION as STRATEGY_ABI_VERSION, ffi::LAYOUT_HASH as STRATEGY_LAYOUT_HASH,
};
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fmt,
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubPortfolioKind {
    Stock,
    IndexFutures,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubPortfolioConfig {
    pub kind: SubPortfolioKind,
    #[serde(with = "exact_decimal")]
    pub initial_cash: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyFactorSlot {
    pub slot: String,
    pub description: String,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyParamSpec {
    pub key: String,
    pub default_value: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choices: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompilerDiagnostic {
    pub level: String,
    pub message: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub rendered: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerTargetAbi {
    pub os: String,
    pub arch: String,
    pub strategy_abi_key: String,
}

impl WorkerTargetAbi {
    pub fn current() -> Self {
        Self::for_target(std::env::consts::OS, std::env::consts::ARCH)
    }

    pub fn for_target(os: &str, arch: &str) -> Self {
        Self {
            os: os.to_owned(),
            arch: arch.to_owned(),
            strategy_abi_key: format!("abi-v{ABI_VERSION}-{LAYOUT_HASH:016x}-{os}-{arch}"),
        }
    }

    pub fn is_host(&self) -> bool {
        *self == Self::current()
    }

    pub fn dll_extension(&self) -> Result<&'static str, String> {
        match self.os.as_str() {
            "linux" | "freebsd" | "netbsd" | "openbsd" => Ok("so"),
            "macos" => Ok("dylib"),
            "windows" => Ok("dll"),
            other => Err(format!(
                "unsupported target OS for strategy plugin: {other}"
            )),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        let valid_ident = |s: &str| {
            !s.is_empty()
                && s.len() <= 32
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        };
        if !valid_ident(&self.os) || !valid_ident(&self.arch) {
            return Err(format!(
                "invalid worker target ABI '{}/{}'",
                self.os, self.arch
            ));
        }
        let _ = self.dll_extension()?;
        let expected = format!(
            "abi-v{ABI_VERSION}-{LAYOUT_HASH:016x}-{}-{}",
            self.os, self.arch
        );
        if self.strategy_abi_key != expected {
            return Err(format!(
                "worker target ABI key mismatch: expected '{expected}', found '{}'",
                self.strategy_abi_key
            ));
        }
        Ok(())
    }
}

impl Default for WorkerTargetAbi {
    fn default() -> Self {
        Self::current()
    }
}

impl fmt::Display for WorkerTargetAbi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{} ({})", self.os, self.arch, self.strategy_abi_key)
    }
}

pub const EMBEDDED_STRATEGY_SDK_FILES: &[(&str, &str)] = &[
    (
        "Cargo.toml",
        "[package]\nname = \"qsuite-strategy-sdk\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nqsuite-strategy-sdk-macros = { path = \"macros\" }\n",
    ),
    (
        "macros/Cargo.toml",
        "[package]\nname = \"qsuite-strategy-sdk-macros\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[lib]\nproc-macro = true\n",
    ),
    (
        "macros/src/lib.rs",
        include_str!("../../qsuite-strategy-sdk-macros/src/lib.rs"),
    ),
    (
        "src/lib.rs",
        include_str!("../../qsuite-strategy-sdk/src/lib.rs"),
    ),
    (
        "src/mock.rs",
        include_str!("../../qsuite-strategy-sdk/src/mock.rs"),
    ),
    (
        "src/stats.rs",
        include_str!("../../qsuite-strategy-sdk/src/stats.rs"),
    ),
    (
        "src/tests.rs",
        include_str!("../../qsuite-strategy-sdk/src/tests.rs"),
    ),
    (
        "src/types.rs",
        include_str!("../../qsuite-strategy-sdk/src/types.rs"),
    ),
    (
        "src/context.rs",
        include_str!("../../qsuite-strategy-sdk/src/context.rs"),
    ),
    (
        "src/portfolio.rs",
        include_str!("../../qsuite-strategy-sdk/src/portfolio.rs"),
    ),
    (
        "src/portfolio/filter.rs",
        include_str!("../../qsuite-strategy-sdk/src/portfolio/filter.rs"),
    ),
    (
        "src/portfolio/allocate.rs",
        include_str!("../../qsuite-strategy-sdk/src/portfolio/allocate.rs"),
    ),
    (
        "src/portfolio/attribution.rs",
        include_str!("../../qsuite-strategy-sdk/src/portfolio/attribution.rs"),
    ),
    (
        "src/ffi.rs",
        include_str!("../../qsuite-strategy-sdk/src/ffi.rs"),
    ),
];

pub fn strategy_sdk_fingerprint() -> String {
    format!("sdk-v{ABI_VERSION}-{LAYOUT_HASH:016x}")
}

fn default_liquidity_role() -> String {
    "taker".to_string()
}

fn default_market_cn_a() -> String {
    "cn_a".to_string()
}

fn default_bar_interval_1d() -> String {
    "1d".to_string()
}

fn default_quote_cny() -> String {
    "CNY".to_string()
}

fn default_one() -> Decimal {
    Decimal::ONE
}

pub mod decimal_or_i64 {
    use rust_decimal::Decimal;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Int(i64),
        Str(String),
    }

    pub fn serialize<S: Serializer>(value: &Decimal, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
        match Repr::deserialize(deserializer)? {
            Repr::Int(v) => Ok(Decimal::from(v)),
            Repr::Str(s) => s.parse().map_err(D::Error::custom),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredTradeInput {
    pub order_id: u64,
    #[serde(with = "iso_date")]
    pub trade_date: TradeDate,
    pub security_id: String,
    pub side: String,
    #[serde(with = "decimal_or_i64")]
    pub qty: Decimal,
    pub price: Decimal,
    pub amount: Decimal,
    pub commission: Decimal,
    pub stamp_duty: Decimal,
    pub transfer_fee: Decimal,
    pub slippage_cost: Decimal,
    #[serde(default = "default_liquidity_role")]
    pub liquidity_role: String,
    #[serde(default, with = "optional_string")]
    pub realized_pnl: Option<Decimal>,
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
    #[serde(default = "default_market_cn_a")]
    pub market: String,
    #[serde(default = "default_bar_interval_1d")]
    pub bar_interval: String,
    #[serde(default = "default_quote_cny")]
    pub quote_currency: String,
    #[serde(default = "default_one", with = "exact_decimal")]
    pub max_leverage: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub total_funding_pnl: Decimal,
    #[serde(default)]
    pub liquidation_count: usize,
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
    #[serde(default, with = "exact_decimal")]
    pub unrealized_pnl: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub margin_used: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub cumulative_funding: Decimal,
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
    #[serde(default)]
    pub currency_mismatch: usize,
    #[serde(default)]
    pub reduce_only_rejected: usize,
    #[serde(default)]
    pub post_only_rejected: usize,
    #[serde(default)]
    pub insufficient_margin: usize,
    #[serde(default)]
    pub subportfolio_mismatch: usize,
    pub total_rejected: usize,
    pub partial_fill_count: usize,
}

macro_rules! metrics_types {
    ($($(#[$attr:meta])* $field:ident: $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct BacktestMetrics {
            $($(#[$attr])* pub $field: $ty,)+
            #[serde(default, skip_serializing_if = "Vec::is_empty")]
            pub notices: Vec<String>,
            pub yearly: Vec<YearlyMetrics>,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct YearlyMetrics {
            pub year: i32,
            $($(#[$attr])* pub $field: $ty,)+
        }

        impl YearlyMetrics {
            pub fn with_years(self, yearly: Vec<Self>) -> BacktestMetrics {
                BacktestMetrics { $($field: self.$field,)+ notices: Vec::new(), yearly }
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
    #[serde(alias = "annualized_return")]
    cagr: Option<f64>,
    benchmark_total_return: Option<f64>,
    benchmark_annualized_return: Option<f64>,
    excess_return: Option<f64>,
    annualized_excess_return: Option<f64>,
    #[serde(alias = "annualized_volatility")]
    volatility: Option<f64>,
    #[serde(alias = "sharpe_ratio")]
    sharpe: Option<f64>,
    #[serde(alias = "sortino_ratio")]
    sortino: Option<f64>,
    max_drawdown: f64,
    #[serde(with = "optional_string")]
    max_drawdown_peak_date: Option<TradeDate>,
    #[serde(with = "optional_string")]
    max_drawdown_trough_date: Option<TradeDate>,
    #[serde(with = "optional_string")]
    max_drawdown_recovery_date: Option<TradeDate>,
    max_drawdown_days: usize,
    #[serde(alias = "calmar_ratio")]
    calmar: Option<f64>,
    information_ratio: Option<f64>,
    daily_win_rate: Option<f64>,
    total_fills: usize,
    closed_trades: usize,
    trade_win_rate: Option<f64>,
    profit_loss_ratio: Option<f64>,
    avg_daily_turnover: Option<f64>,
    #[serde(alias = "annualized_turnover")]
    turnover: Option<f64>,
    #[serde(alias = "avg_utilization")]
    utilization: Option<f64>,
    min_utilization: Option<f64>,
    utilization_error: Option<String>,
    #[serde(default)]
    capacity_wan: Option<f64>,
    #[serde(alias = "total_cost_ratio")]
    cost_ratio: Option<f64>,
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
