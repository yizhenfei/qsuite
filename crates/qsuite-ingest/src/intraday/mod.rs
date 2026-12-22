//! Multi-source A-share intraday minute-bar ingestion, canonical `minute_bar` building,
//! and pure offline aggregation into `intraday_agg_daily` features.

pub mod aggregate;
pub mod build;
pub mod sources;
#[cfg(test)]
mod tests;

pub use aggregate::{MIN_BARS_1M, MIN_BARS_5M, aggregate_day};
pub use build::{
    IntradayAggBuildReport, MinuteBarBuildReport, build_intraday_agg_daily, build_minute_bar,
};
pub use sources::{
    CRYUSHIO_MIN_DATE, CRYUSHIO_REPO_ID, DEFAULT_HF_ENDPOINT, EASTMONEY_TRENDS_HOST,
    IntradayFetchOptions, IntradayFetchReport, IntradaySource, NEIGEZHU_MAX_DATE, NEIGEZHU_REPO_ID,
    fetch_intraday_raw, parse_cryushio_parquet, parse_eastmoney_trends, parse_neigezhu_parquet,
};
