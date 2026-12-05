//! Public market data fetching, `raw/` caching, audit logging, and quorum resolution.

mod audit;
mod error;
mod http;
mod quorum;
mod raw_cache;

pub use audit::{AuditEvent, AuditLog, AuditRecord};
pub use error::IngestError;
pub use http::{HttpClient, HttpConfig, HttpResponse, HttpTransport};
pub use quorum::{QuorumOutcome, QuorumPolicy, SourceVote, resolve_quorum};
pub use raw_cache::{RawCache, RawMeta};
