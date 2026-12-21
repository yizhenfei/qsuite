pub mod account;
pub mod broker;
pub mod config;
pub mod engine;
pub mod market;
pub mod metrics;

pub use account::{CryptoAccount, CryptoPerpPosition, CryptoSpotPosition, LiquidationEvent};
pub use broker::{CryptoFillRecord, CryptoOrderRecord};
pub use config::CryptoBacktestConfig;
pub use engine::{CryptoBacktestEngine, CryptoBacktestResult};
pub use market::CryptoMarketView;
pub use metrics::{CryptoBacktestMetrics, CryptoEquityRow};

use qsuite_core::CryptoInstrumentId;
use qsuite_strategy_sdk::Symbol;

pub(crate) fn crypto_symbol(id: CryptoInstrumentId) -> Symbol {
    Symbol::parse(id.as_str()).expect("CryptoInstrumentId fits in Symbol")
}

#[cfg(test)]
mod tests;
