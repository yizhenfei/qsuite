mod context;
#[cfg(feature = "embed-sources")]
pub mod embed;
pub mod ffi;
pub mod mock;
pub mod portfolio;
pub mod stats;
mod types;

pub use context::*;
pub use portfolio::*;
pub use qsuite_strategy_sdk_macros::StrategyParams;
pub use types::*;

pub fn strategy_sdk_fingerprint() -> String {
    format!("sdk-v{ABI_VERSION}-{:016x}", ffi::LAYOUT_HASH)
}

#[cfg(test)]
extern crate self as qsuite_strategy_sdk;
