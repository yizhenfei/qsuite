mod error;
mod store;
mod types;
mod workbench;
pub use store::valid_strategy_slot;
pub use workbench::*;

pub use error::BacktestStoreError;
pub use store::{BACKTEST_MIGRATIONS, BacktestStore};
pub use types::{BacktestRunSummary, StoredBacktestRun, StoredBacktestTrade};

#[cfg(test)]
mod tests;
