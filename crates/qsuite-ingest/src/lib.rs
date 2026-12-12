//! Public market data fetching, `raw/` caching, audit logging, and quorum resolution.

mod audit;
mod calendar;
pub mod daily_basic;
mod error;
pub mod etf_nav;
pub mod events;
pub mod financial;
pub mod forecast;
pub mod fund_share;
mod http;
pub mod index;
pub mod index_weight;
pub mod margin;
pub mod money_flow;
mod quorum;
mod raw_cache;
pub mod security;
pub mod share_capital;
pub mod tushare;
mod tushare_build;

pub use audit::{AuditEvent, AuditLog, AuditRecord};
pub use calendar::{
    CalendarFetchProgress, CalendarFetchReport, SINA_CALENDAR_REL, SINA_CALENDAR_URL, SOHU_HOST,
    SOHU_MIN_INTERVAL_MS, SZSE_CALENDAR_START_YEAR, TENCENT_HOST, TENCENT_MIN_INTERVAL_MS,
    build_calendar, decode_sina_calendar, fetch_calendar_raw, fetch_calendar_raw_with_progress,
    parse_sohu_dates, parse_szse_month, parse_tencent_dates, prepare_calendar, reconcile_calendar,
};
pub use error::IngestError;
pub use http::{DownloadProgress, HttpClient, HttpConfig, HttpResponse, HttpTransport};
pub use index::*;
pub use quorum::{QuorumOutcome, QuorumPolicy, SourceVote, resolve_quorum};
pub use raw_cache::{RawCache, RawMeta};
pub use security::*;
pub mod market;
pub use market::*;

pub mod industry;
pub use industry::*;

pub use market::{BAOSTOCK_MAX_CONCURRENCY, BaoStockPool};
