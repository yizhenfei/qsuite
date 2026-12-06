pub mod corporate_action_sources;
pub mod daily_bar_sources;
pub mod risk_sources;
pub mod scheduler;
pub mod seed;
use crate::IngestError;
pub use corporate_action_sources::*;
pub use daily_bar_sources::*;
pub use risk_sources::*;
pub use scheduler::*;
pub use seed::*;
fn invalid(detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: "market".into(),
        detail: detail.into(),
    }
}
type Result<T> = std::result::Result<T, IngestError>;
mod klc;

mod fetch;
pub use fetch::{
    MarketFetchContext, fetch_market_corporate_action_raw_with_progress,
    fetch_market_daily_bar_raw_with_progress, fetch_market_risk_history_raw_with_progress,
    market_needs_baostock,
};

pub mod build;
pub mod corporate_action;
pub mod patch;
pub mod price_limit;
pub mod reconcile_bars;
pub use build::*;
pub use corporate_action::*;
pub use patch::*;
pub use price_limit::*;
pub use reconcile_bars::*;

use crate::{AuditEvent, AuditLog};
fn special(
    audit: Option<&mut AuditLog>,
    entity: &str,
    key: &str,
    rule: &str,
    detail: impl ToString,
) -> Result<()> {
    if let Some(log) = audit {
        log.record(AuditEvent::SpecialRuleApplied {
            entity: entity.into(),
            key: key.into(),
            rule: rule.into(),
            detail: detail.to_string(),
        })?;
    }
    Ok(())
}
fn failed(audit: Option<&mut AuditLog>, entity: &str, key: &str, detail: &str) -> IngestError {
    if let Some(log) = audit
        && let Err(e) = log.record(AuditEvent::QuorumError {
            entity: entity.into(),
            key: key.into(),
            detail: detail.into(),
        })
    {
        return e;
    }
    IngestError::QuorumFailed {
        entity: entity.into(),
        key: key.into(),
        detail: detail.into(),
    }
}

pub use fetch::BaoStockPool;
pub use scheduler::BAOSTOCK_MAX_CONCURRENCY;
