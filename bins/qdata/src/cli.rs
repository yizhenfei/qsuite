use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use qsuite_core::TradeDate;

pub const DEFAULT_GC_MIN_AGE_SECS: u64 = 86_400;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Dataset {
    Calendar,
    Security,
    Index,
    Market,
    Industry,
    ShareCapital,
    EtfNav,
    DailyBasic,
    Margin,
    #[value(name = "moneyflow")]
    MoneyFlow,
    Financial,
    Forecast,
    IndexWeight,
    Events,
    FundShare,
    Futures,
    MinuteBar,
    IntradayAgg,
    Cne5,
    Ownership,
}

impl Dataset {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Calendar => "calendar",
            Self::Security => "security",
            Self::Index => "index",
            Self::Market => "market",
            Self::Industry => "industry",
            Self::ShareCapital => "share-capital",
            Self::EtfNav => "etf-nav",
            Self::DailyBasic => "daily-basic",
            Self::Margin => "margin",
            Self::MoneyFlow => "moneyflow",
            Self::Financial => "financial",
            Self::Forecast => "forecast",
            Self::IndexWeight => "index-weight",
            Self::Events => "events",
            Self::FundShare => "fund-share",
            Self::Futures => "futures",
            Self::MinuteBar => "minute-bar",
            Self::IntradayAgg => "intraday-agg",
            Self::Cne5 => "cne5",
            Self::Ownership => "ownership",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum CliMarket {
    #[default]
    #[value(name = "cn-a", alias = "cn_a")]
    CnA,
    Crypto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CryptoUntilLatest {
    #[value(name = "1m")]
    M1,
    #[value(name = "15m")]
    M15,
    #[value(name = "1h")]
    H1,
    #[value(name = "4h")]
    H4,
    #[value(name = "1d")]
    D1,
}

impl CryptoUntilLatest {
    pub fn into_interval(self) -> qsuite_core::BarInterval {
        match self {
            Self::M1 => qsuite_core::BarInterval::M1,
            Self::M15 => qsuite_core::BarInterval::M15,
            Self::H1 => qsuite_core::BarInterval::H1,
            Self::H4 => qsuite_core::BarInterval::H4,
            Self::D1 => qsuite_core::BarInterval::D1,
        }
    }
}

#[derive(Debug, Clone, Parser)]
#[command(name = "qdata", version, about = "QSuite historical market data CLI")]
pub struct Cli {
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
    #[arg(long, global = true, value_enum, default_value_t = CliMarket::CnA)]
    pub market: CliMarket,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Args)]
pub struct CutoffArgs {
    #[arg(long)]
    pub include_today: bool,
    #[arg(long, value_name = "YYYY-MM-DD")]
    pub until: Option<TradeDate>,
    /// Crypto market only: explicit UTC cutoff (`YYYY-MM-DD` or RFC 3339).
    #[arg(long, value_name = "UTC_TIME")]
    pub until_utc: Option<String>,
    /// Crypto market only: align cutoff to the latest closed bar of this interval.
    #[arg(long, value_enum)]
    pub until_latest: Option<CryptoUntilLatest>,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// Download raw source data.
    Fetch {
        #[arg(long, value_enum)]
        only: Option<Dataset>,
        /// Crypto market only: restrict fetch to the given symbol(s) (repeatable).
        #[arg(long = "symbol", value_name = "SYMBOL")]
        symbols: Vec<String>,
        #[command(flatten)]
        cutoff: CutoffArgs,
        #[arg(long)]
        force: bool,
        /// Allow extended daily datasets to lag behind cutoff_date when not yet published.
        #[arg(long)]
        allow_coverage_lag: bool,
    },
    /// Build a snapshot from cached sources.
    Build {
        #[arg(long, value_enum)]
        only: Option<Dataset>,
        /// Crypto market only: restrict build to the given symbol(s) (repeatable).
        #[arg(long = "symbol", value_name = "SYMBOL")]
        symbols: Vec<String>,
        #[command(flatten)]
        cutoff: CutoffArgs,
        #[arg(long)]
        force: bool,
        #[arg(long, value_name = "PATH")]
        patch_dir: Option<PathBuf>,
    },
    /// Check the published snapshot.
    Verify {
        #[arg(long, value_enum)]
        only: Option<Dataset>,
        /// Skip strict date-coverage alignment checks on extended daily datasets.
        #[arg(long)]
        allow_coverage_lag: bool,
    },
    /// Show the current manifest and raw cache usage.
    Status,
    /// Prune market history manifests and maintain raw caches and audit logs.
    ///
    /// Parquet files and abandoned staging directories are retained. For cn_a, only
    /// inactive raw generations sealed for 30 days and archived before this run can
    /// be removed after streaming verification of both copies. Newly archived
    /// generations continue to use disk space until a later offline qdata gc.
    /// Busy raw directories are skipped with a warning. Stop legacy writers
    /// and collectors that do not use the shared raw directory lock.
    Gc {
        #[arg(long, default_value_t = DEFAULT_GC_MIN_AGE_SECS)]
        min_age_secs: u64,
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        keep_history: Option<usize>,
    },
    /// Fetch, build and verify a snapshot.
    Sync {
        #[arg(long, value_enum)]
        only: Option<Dataset>,
        /// Crypto market only: restrict sync to the given symbol(s) (repeatable).
        #[arg(long = "symbol", value_name = "SYMBOL")]
        symbols: Vec<String>,
        #[command(flatten)]
        cutoff: CutoffArgs,
        #[arg(long)]
        force: bool,
        #[arg(long, value_name = "PATH")]
        patch_dir: Option<PathBuf>,
        /// Allow extended daily datasets to lag behind latest_trade_date and skip strict coverage alignment checks.
        #[arg(long)]
        allow_coverage_lag: bool,
    },
}
