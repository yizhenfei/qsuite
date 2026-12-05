//! Public market data fetching, `raw/` caching, audit logging, and quorum resolution.

mod audit;
mod calendar;
mod error;
mod http;
mod quorum;
mod raw_cache;

pub use audit::{AuditEvent, AuditLog, AuditRecord};
pub use calendar::{
    CalendarFetchReport, SINA_CALENDAR_REL, SINA_CALENDAR_URL, SOHU_HOST, SOHU_MIN_INTERVAL_MS,
    SZSE_CALENDAR_START_YEAR, build_calendar, decode_sina_calendar, fetch_calendar_raw,
    parse_sohu_dates, parse_szse_month, parse_tencent_dates, reconcile_calendar,
};
pub use error::IngestError;
pub use http::{HttpClient, HttpConfig, HttpResponse, HttpTransport};
pub use quorum::{QuorumOutcome, QuorumPolicy, SourceVote, resolve_quorum};
pub use raw_cache::{RawCache, RawMeta};
