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
pub use fetch::MarketFetchContext;
