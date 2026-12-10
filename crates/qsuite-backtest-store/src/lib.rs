mod error;
mod store;
mod types;

pub use error::BacktestStoreError;
pub use store::BacktestStore;
pub use types::{BacktestRunSummary, StoredBacktestRun, StoredBacktestTrade};

#[cfg(test)]
mod tests;
