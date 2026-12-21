pub mod binance;
pub mod build;
pub mod fetch;
#[cfg(test)]
mod tests;

pub use binance::{
    BINANCE_FAPI_HOST, BINANCE_MIN_INTERVAL_MS, BINANCE_SPOT_API_HOST, BINANCE_VISION_HOST,
    RawFundingRow, RawKlineRow, RawMetricsRow, normalize_binance_ts_ms, normalize_funding_time_ms,
    verify_vision_checksum,
};
pub use build::{CryptoBuildReport, build_crypto_snapshot};
pub use fetch::{CryptoFetchOptions, CryptoFetchReport, fetch_crypto_raw};
