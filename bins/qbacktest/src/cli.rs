use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use qsuite_backtest::{BacktestConfig, DividendTaxMode, StampDutyMode};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_strategy_sdk::LogLevel;
use rust_decimal::Decimal;

#[derive(Parser)]
#[command(version, about = "Run and manage strategy backtests")]
pub(crate) struct Cli {
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    Run(Box<RunArgs>),
    Inspect {
        strategy: PathBuf,
        #[arg(long, default_value = "text")]
        format: Format,
    },
    List {
        #[arg(long, value_name = "ID_OR_NAME")]
        study: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long, default_value = "text")]
        format: Format,
    },
    Show {
        target: String,
        #[arg(long, default_value = "text")]
        format: Format,
    },
    Compare {
        run_a: String,
        run_b: String,
        #[arg(long, default_value = "text")]
        format: Format,
    },
    Export {
        target: String,
        #[arg(long)]
        out: PathBuf,
    },
    Delete {
        target: String,
    },
}

#[derive(Args)]
pub(crate) struct RunArgs {
    pub strategy: PathBuf,
    #[arg(long, value_name = "ID_OR_NAME")]
    pub study: Option<String>,
    #[arg(long, value_name = "YYYY-MM-DD")]
    pub start: Option<TradeDate>,
    #[arg(long, value_name = "YYYY-MM-DD")]
    pub end: Option<TradeDate>,
    #[arg(long, default_value_t = 250)]
    lookback: usize,
    #[arg(long, default_value = "1000000")]
    cash: Decimal,
    #[arg(long, value_parser = benchmark)]
    benchmark: Option<Benchmark>,
    #[arg(long, conflicts_with = "benchmark")]
    no_benchmark: bool,
    #[arg(long, default_value = "0.00025")]
    commission: Decimal,
    #[arg(long, default_value = "5")]
    min_commission: Decimal,
    #[arg(long, default_value = "5")]
    etf_min_commission: Decimal,
    #[arg(long, default_value = "historical", value_parser = stamp_duty)]
    stamp_duty: StampDutyMode,
    #[arg(
        long,
        value_enum,
        value_name = "statutory|none",
        default_value = "statutory"
    )]
    dividend_tax: DividendTaxArg,
    #[arg(long, default_value = "0.00001")]
    transfer_fee: Decimal,
    #[arg(long, value_name = "BPS", default_value = "0", value_parser = Decimal::from_str_exact)]
    slippage_bps: Decimal,
    #[arg(long, default_value_t = 0)]
    slippage_ticks: u32,
    #[arg(long, default_value = "0.10")]
    max_volume_ratio: Decimal,
    #[arg(long, default_value = "1.0")]
    delist_recovery_ratio: Decimal,
    #[arg(long = "param", value_name = "KEY=VALUE", value_parser = parameter)]
    pub params: Vec<(String, String)>,
    #[arg(long = "factor", value_name = "[SLOT=]ID_OR_NAME")]
    pub factors: Vec<String>,
    #[arg(long)]
    pub params_file: Option<PathBuf>,
    #[arg(long, default_value = "text")]
    pub format: Format,
    #[arg(long, default_value = "info")]
    log_level: LogFilter,
    #[arg(long)]
    pub log_file: Option<PathBuf>,
    #[arg(long)]
    pub export_dir: Option<PathBuf>,
    #[arg(long)]
    pub save: bool,
    #[arg(long)]
    pub strategy_id: Option<i64>,
    #[arg(long)]
    pub strategy_build_id: Option<i64>,
    #[arg(long, requires = "save", value_parser = run_name)]
    pub name: Option<String>,
}

impl RunArgs {
    pub(crate) fn config(
        &self,
        start: TradeDate,
        end: TradeDate,
        default_benchmark: SecurityId,
    ) -> BacktestConfig {
        BacktestConfig {
            lookback_days: self.lookback,
            initial_cash: self.cash,
            benchmark: if self.no_benchmark {
                None
            } else {
                self.benchmark
                    .as_ref()
                    .map_or(Some(default_benchmark), |b| b.0)
            },
            commission_rate: self.commission,
            min_commission: self.min_commission,
            etf_min_commission: self.etf_min_commission,
            stamp_duty: self.stamp_duty,
            dividend_tax: match self.dividend_tax {
                DividendTaxArg::Statutory => DividendTaxMode::Statutory,
                DividendTaxArg::None => DividendTaxMode::None,
            },
            transfer_fee_rate: self.transfer_fee,
            slippage_bps: self.slippage_bps,
            slippage_ticks: self.slippage_ticks,
            max_volume_ratio: self.max_volume_ratio,
            delist_recovery_ratio: self.delist_recovery_ratio,
            log_level: self.log_level.threshold(),
            log_enabled: self.log_level != LogFilter::Off,
            ..BacktestConfig::new(start, end)
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum DividendTaxArg {
    Statutory,
    None,
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum Format {
    Text,
    Json,
}

#[derive(Clone, Copy, ValueEnum, PartialEq, Eq)]
pub(crate) enum LogFilter {
    Off,
    Error,
    Warn,
    Info,
    Debug,
}

impl LogFilter {
    fn threshold(self) -> LogLevel {
        match self {
            Self::Off | Self::Error => LogLevel::Error,
            Self::Warn => LogLevel::Warn,
            Self::Info => LogLevel::Info,
            Self::Debug => LogLevel::Debug,
        }
    }
}

#[derive(Clone)]
struct Benchmark(Option<SecurityId>);

fn benchmark(raw: &str) -> Result<Benchmark, qsuite_core::CoreError> {
    if raw.eq_ignore_ascii_case("none") {
        Ok(Benchmark(None))
    } else {
        raw.parse().map(Some).map(Benchmark)
    }
}

fn stamp_duty(raw: &str) -> Result<StampDutyMode, rust_decimal::Error> {
    if raw == "historical" {
        Ok(StampDutyMode::Historical)
    } else {
        raw.parse().map(StampDutyMode::Fixed)
    }
}

fn parameter(raw: &str) -> Result<(String, String), String> {
    raw.split_once('=')
        .filter(|(key, _)| !key.trim().is_empty())
        .map(|(key, value)| (key.into(), value.into()))
        .ok_or_else(|| format!("expected KEY=VALUE, got {raw:?}"))
}

fn run_name(raw: &str) -> Result<String, String> {
    if raw.trim().is_empty() {
        Err("run name cannot be empty".into())
    } else {
        Ok(raw.into())
    }
}
