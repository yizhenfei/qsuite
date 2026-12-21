use std::collections::BTreeMap;

use qsuite_core::{BarInterval, BarTime, MarketDomain};
use serde::{Deserialize, Serialize};

use crate::error::StoreError;
use crate::manifest::{PartitionedTableManifest, TableEntry};

/// Active schema version for `<market_dir>/crypto/manifest.json`.
pub const CRYPTO_SCHEMA_VERSION: u32 = 1;

/// Top-level atomic snapshot pointer persisted at `<market_dir>/crypto/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CryptoManifest {
    pub schema_version: u32,
    pub market: String,
    pub generated_at: String,
    pub cutoff_time_ms: i64,
    pub cutoff_time_utc: String,
    pub intervals: Vec<String>,
    pub symbols: Vec<String>,
    pub tables: CryptoManifestTables,
}

/// Collection of dataset entries referenced by a crypto snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CryptoManifestTables {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypto_instrument: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypto_funding_rate: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub crypto_kline: BTreeMap<String, PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub crypto_mark_index: BTreeMap<String, PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub crypto_oi_metrics: BTreeMap<String, PartitionedTableManifest>,
}

impl CryptoManifest {
    pub fn validate_header(&self) -> Result<(), StoreError> {
        if self.schema_version != CRYPTO_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                expected: CRYPTO_SCHEMA_VERSION,
                found: self.schema_version,
            });
        }
        if self.market != MarketDomain::Crypto.as_str() {
            return Err(StoreError::InvariantViolation(format!(
                "expected market 'crypto', found {:?}",
                self.market
            )));
        }
        if self.symbols.is_empty() {
            return Err(StoreError::InvariantViolation(
                "empty crypto symbols".into(),
            ));
        }
        if self.intervals.is_empty() {
            return Err(StoreError::InvariantViolation(
                "empty crypto intervals".into(),
            ));
        }
        for iv in &self.intervals {
            iv.parse::<BarInterval>().map_err(|e| {
                StoreError::InvariantViolation(format!("invalid interval {iv:?}: {e}"))
            })?;
        }
        if !BarInterval::M1.is_aligned(self.cutoff_time_ms) {
            return Err(StoreError::InvariantViolation(format!(
                "cutoff_time_ms {} must align to 1m boundary",
                self.cutoff_time_ms
            )));
        }
        let expected_utc = BarTime::from_millis(self.cutoff_time_ms).format_utc_iso();
        if self.cutoff_time_utc != expected_utc {
            return Err(StoreError::InvariantViolation(format!(
                "cutoff_time_utc {:?} disagrees with cutoff_time_ms ({expected_utc})",
                self.cutoff_time_utc
            )));
        }
        Ok(())
    }

    /// Lists every referenced immutable Parquet file as `(rel_path, byte_size, sha256)`.
    pub fn referenced_files(&self) -> Vec<(&str, u64, &str)> {
        let mut out = Vec::new();
        for entry in [
            self.tables.crypto_instrument.as_ref(),
            self.tables.crypto_funding_rate.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            out.push((entry.path.as_str(), entry.byte_size, entry.sha256.as_str()));
        }
        for map in [
            &self.tables.crypto_kline,
            &self.tables.crypto_mark_index,
            &self.tables.crypto_oi_metrics,
        ] {
            for table in map.values() {
                for p in &table.partitions {
                    out.push((p.path.as_str(), p.byte_size, p.sha256.as_str()));
                }
            }
        }
        out
    }
}
