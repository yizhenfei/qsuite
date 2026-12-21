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
        }
    }
}

#[derive(Debug, Clone, Parser)]
#[command(name = "qdata", version, about = "QSuite historical market data CLI")]
pub struct Cli {
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Args)]
pub struct CutoffArgs {
    #[arg(long)]
    pub include_today: bool,
    #[arg(long, value_name = "YYYY-MM-DD")]
    pub until: Option<TradeDate>,
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// Download raw source data.
    Fetch {
        #[arg(long, value_enum)]
        only: Option<Dataset>,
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
    /// Plan or execute unified market snapshot, raw cache, and audit log GC.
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
