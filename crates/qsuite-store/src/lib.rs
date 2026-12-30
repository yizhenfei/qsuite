//! Local Parquet storage, manifest management, and atomic snapshot publishing for QSuite.

mod calendar;
mod error;
mod manifest;
mod market_gc;
mod store;

pub use calendar::{
    CALENDAR_COLUMN_NAME, CALENDAR_TABLE_STEM, read_trading_calendar_parquet,
    validate_trading_calendar, write_trading_calendar_parquet,
};
pub use error::StoreError;
pub use manifest::{
    CURRENT_SCHEMA_VERSION, DailyBarManifest, HASH_PREFIX_LEN, Manifest, ManifestTables,
    MonthPartition, MonthlyPartitionedTableManifest, PartitionedTableManifest, TableEntry,
    YearPartition, hash_and_size_file, immutable_rel_path, manifest_id_of_bytes,
    normalize_manifest_id,
};
pub use market_gc::{
    GcReport, MIN_MARKET_GC_AGE, MarketGcCategorySummary, MarketGcConfig, MarketGcSummary,
    OnlineArchiveReclaimReport, execute_market_gc_at, execute_market_gc_coordinated,
    execute_market_gc_coordinated_cancellable, gc_unreferenced_parquet,
    gc_unreferenced_parquet_locked, gc_unreferenced_parquet_with_pins, plan_market_gc_at,
    preview_unreferenced_parquet, preview_unreferenced_parquet_locked,
    preview_unreferenced_parquet_with_pins, reclaim_archived_raw_and_logs_batch,
    validate_market_manifest,
};
pub use qsuite_storage::archive::{ArchiveEntry, ArchiveKind, ArchiveManifest, ArchiveStore};
pub use qsuite_storage::blobs::blob_path;
pub use qsuite_storage::fs::{sync_dir_for_path, sync_file_for_path};
pub use store::{
    DAILY_BAR_DIR, DATA_DIR, DataStore, LOCK_FILE, LOGS_DIR, MANIFEST_FILE, MarketFileResolver,
    PublishSession, RAW_DIR, ResolvedMarketFile, STAGING_DIR, SnapshotTables,
};

mod security_info;
pub use security_info::*;

mod index;
mod index_info;
pub use index::*;
pub use index_info::*;

mod market;
pub use market::*;

pub mod industry;
pub use industry::*;

pub mod ownership;
pub use ownership::*;

pub mod etf_nav;
pub use etf_nav::*;
pub mod share_capital;
pub use share_capital::*;

pub mod verify;
pub use verify::{TableSummary, VerifyIssue, VerifyOptions, VerifyReport};

pub mod cne5;
pub mod daily_basic;
pub use cne5::*;
mod dataset_codec;
pub mod financial;
pub mod intraday_agg;
pub mod margin;
pub mod minute_bar;
pub mod money_flow;
pub use daily_basic::*;
pub use financial::*;
pub use intraday_agg::*;
pub use margin::*;
pub use minute_bar::*;
pub use money_flow::*;

pub mod express;
mod phase2;
pub use express::*;
pub mod forecast;
pub use forecast::*;
pub mod fund_share;
pub use fund_share::*;
pub mod holder_number;
pub use holder_number::*;
pub mod holder_trade;
pub use holder_trade::*;
pub mod index_weight;
pub use index_weight::*;
pub mod pledge_stat;
pub use pledge_stat::*;
pub mod repurchase;
pub use repurchase::*;
pub mod share_float;
pub use share_float::*;
pub mod futures;
pub use futures::*;

pub mod crypto;
pub use crypto::{
    CRYPTO_SCHEMA_VERSION, CryptoDataStore, CryptoManifest, CryptoManifestTables,
    CryptoPublishSession, CryptoSnapshotInput, CryptoVerifyReport, gc_unreferenced_crypto_parquet,
    preview_unreferenced_crypto_parquet, read_crypto_funding_rates_parquet,
    read_crypto_instruments_parquet, read_crypto_klines_parquet, read_crypto_mark_index_parquet,
    read_crypto_oi_metrics_parquet, validate_crypto_manifest, verify_crypto,
    write_crypto_funding_rates_parquet, write_crypto_instruments_parquet,
    write_crypto_klines_parquet, write_crypto_mark_index_parquet, write_crypto_oi_metrics_parquet,
};
