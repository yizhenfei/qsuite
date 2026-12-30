use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use qsuite_core::{CALENDAR_START_DATE, TradeDate};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::StoreError;

/// Active dataset and manifest protocol version.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;
/// Length of the content-hash prefix embedded in immutable Parquet filenames.
pub const HASH_PREFIX_LEN: usize = 16;
const HASH_BUF_SIZE: usize = 64 * 1024;

/// Top-level atomic snapshot pointer persisted at `<data_root>/manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_version: u32,
    pub generated_at: String,
    pub calendar_start_date: String,
    pub latest_trade_date: String,
    pub tables: ManifestTables,
}

/// Collection of dataset table entries referenced by a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestTables {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trading_calendar: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_info: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_industry: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_ownership: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_capital: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf_nav: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub corporate_action: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_info: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_daily_bar: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_constituent: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_bar: Option<DailyBarManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_basic: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub margin_trading: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub money_flow: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub financial_report: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forecast: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub express: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_weight: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub share_float: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_trade: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repurchase: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_number: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pledge_stat: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fund_share: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_contract: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_daily_bar: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub future_dominant: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minute_bar: Option<MonthlyPartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intraday_agg_daily: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_exposure: Option<PartitionedTableManifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_factor_return: Option<TableEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_source: Option<crate::cne5::Cne5Source>,
    /// Per observation day, independent digests for X, c2c labels and o2o labels.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cne5_digests: BTreeMap<TradeDate, [String; 3]>,
    /// Signal inputs by session. A correction to a sparse event does not
    /// require scanning daily bars again.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cne5_input_digests: BTreeMap<TradeDate, [String; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_input_source: Option<String>,
}

/// Integrity metadata for a single-file Parquet table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableEntry {
    pub path: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub sha256: String,
}

/// Integrity metadata for year-partitioned `DailyBar` Parquet files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DailyBarManifest {
    pub row_count: u64,
    pub partitions: Vec<YearPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionedTableManifest {
    pub row_count: u64,
    pub partitions: Vec<YearPartition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_trade_date: Option<String>,
}

impl PartitionedTableManifest {
    pub(crate) fn validate_partitions(&self, table: &str) -> Result<(), StoreError> {
        if !self
            .partitions
            .iter()
            .map(|part| part.year)
            .is_sorted_by(|a, b| a < b)
            || self
                .partitions
                .iter()
                .try_fold(0_u64, |sum, part| sum.checked_add(part.row_count))
                != Some(self.row_count)
        {
            return Err(StoreError::InvariantViolation(format!(
                "invalid {table} partition metadata"
            )));
        }
        Ok(())
    }

    pub(crate) fn validate_latest(
        &self,
        table: &str,
        actual: Option<TradeDate>,
    ) -> Result<(), StoreError> {
        let expected = self
            .latest_trade_date
            .as_deref()
            .map(str::parse)
            .transpose()?;
        if actual != expected {
            return Err(StoreError::InvariantViolation(format!(
                "{table} latest_trade_date {actual:?} differs from manifest {expected:?}"
            )));
        }
        Ok(())
    }
}

/// Metadata for a single calendar-year partition of `DailyBar`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct YearPartition {
    pub year: i32,
    pub path: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub sha256: String,
}

/// Metadata for a single calendar-month partition of `minute_bar`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonthPartition {
    pub year: i32,
    pub month: u8,
    pub path: String,
    pub row_count: u64,
    pub byte_size: u64,
    pub sha256: String,
}

/// Integrity metadata for month-partitioned Parquet tables (such as `minute_bar`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonthlyPartitionedTableManifest {
    pub row_count: u64,
    pub partitions: Vec<MonthPartition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_trade_date: Option<String>,
}

impl MonthlyPartitionedTableManifest {
    pub fn validate_partitions(&self, table: &str) -> Result<(), StoreError> {
        if self.partitions.iter().any(|p| !(1..=12).contains(&p.month))
            || !self
                .partitions
                .iter()
                .map(|part| (part.year, part.month))
                .is_sorted_by(|a, b| a < b)
            || self
                .partitions
                .iter()
                .try_fold(0_u64, |sum, part| sum.checked_add(part.row_count))
                != Some(self.row_count)
        {
            return Err(StoreError::InvariantViolation(format!(
                "invalid {table} monthly partition metadata"
            )));
        }
        Ok(())
    }

    pub fn validate_latest(
        &self,
        table: &str,
        actual: Option<TradeDate>,
    ) -> Result<(), StoreError> {
        let expected = self
            .latest_trade_date
            .as_deref()
            .map(str::parse)
            .transpose()?;
        if actual != expected {
            return Err(StoreError::InvariantViolation(format!(
                "{table} latest_trade_date {actual:?} differs from manifest {expected:?}"
            )));
        }
        Ok(())
    }
}

impl Manifest {
    /// Validates `schema_version`, `calendar_start_date`, and `latest_trade_date`.
    pub fn validate_header(&self) -> Result<(), StoreError> {
        if self.schema_version != CURRENT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                found: self.schema_version,
                expected: CURRENT_SCHEMA_VERSION,
            });
        }
        let start: TradeDate = self.calendar_start_date.parse()?;
        if start != CALENDAR_START_DATE {
            return Err(StoreError::InvariantViolation(format!(
                "calendar_start_date must be {CALENDAR_START_DATE}, got {start}"
            )));
        }
        let latest = self.latest_trade_date()?;
        if latest < CALENDAR_START_DATE {
            return Err(StoreError::InvariantViolation(format!(
                "latest_trade_date {latest} precedes {CALENDAR_START_DATE}"
            )));
        }
        Ok(())
    }

    /// Parses `latest_trade_date` into a `TradeDate`.
    pub fn latest_trade_date(&self) -> Result<TradeDate, StoreError> {
        Ok(self.latest_trade_date.parse()?)
    }

    /// Returns all relative file paths referenced by this snapshot.
    pub fn referenced_paths(&self) -> Vec<&str> {
        self.referenced_files()
            .into_iter()
            .map(|(path, _, _)| path)
            .collect()
    }

    /// Returns metadata tuples `(path, byte_size, sha256)` for every referenced file.
    pub fn referenced_files(&self) -> Vec<(&str, u64, &str)> {
        let mut files = Vec::new();
        for entry in [
            self.tables.trading_calendar.as_ref(),
            self.tables.security_info.as_ref(),
            self.tables.security_industry.as_ref(),
            self.tables.security_ownership.as_ref(),
            self.tables.share_capital.as_ref(),
            self.tables.etf_nav.as_ref(),
            self.tables.corporate_action.as_ref(),
            self.tables.index_info.as_ref(),
            self.tables.index_daily_bar.as_ref(),
            self.tables.index_constituent.as_ref(),
            self.tables.financial_report.as_ref(),
            self.tables.forecast.as_ref(),
            self.tables.express.as_ref(),
            self.tables.index_weight.as_ref(),
            self.tables.share_float.as_ref(),
            self.tables.holder_trade.as_ref(),
            self.tables.repurchase.as_ref(),
            self.tables.holder_number.as_ref(),
            self.tables.future_contract.as_ref(),
            self.tables.future_dominant.as_ref(),
            self.tables.cne5_factor_return.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            files.push((entry.path.as_str(), entry.byte_size, entry.sha256.as_str()));
        }
        for part in [
            self.tables
                .daily_bar
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .daily_basic
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .margin_trading
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .money_flow
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .pledge_stat
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .fund_share
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .future_daily_bar
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .intraday_agg_daily
                .as_ref()
                .map(|table| &table.partitions),
            self.tables
                .cne5_exposure
                .as_ref()
                .map(|table| &table.partitions),
        ]
        .into_iter()
        .flatten()
        .flatten()
        {
            files.push((part.path.as_str(), part.byte_size, part.sha256.as_str()));
        }
        if let Some(table) = &self.tables.minute_bar {
            for part in &table.partitions {
                files.push((part.path.as_str(), part.byte_size, part.sha256.as_str()));
            }
        }
        files
    }
}

impl ManifestTables {
    /// Returns `true` if any table other than `trading_calendar` is already populated.
    pub fn has_other_tables_besides_calendar(&self) -> bool {
        self.security_info.is_some()
            || self.index_info.is_some()
            || self.index_daily_bar.is_some()
            || self.index_constituent.is_some()
            || self.index_weight.is_some()
            || self.has_non_index_dependencies()
    }

    pub(crate) fn has_non_index_dependencies(&self) -> bool {
        self.security_industry.is_some()
            || self.security_ownership.is_some()
            || self.share_capital.is_some()
            || self.etf_nav.is_some()
            || self.corporate_action.is_some()
            || self.daily_bar.is_some()
            || self.minute_bar.is_some()
            || self.intraday_agg_daily.is_some()
            || self.cne5_exposure.is_some()
            || self.cne5_factor_return.is_some()
            || self.has_non_index_tushare_tables()
    }

    pub(crate) fn has_tushare_tables(&self) -> bool {
        self.index_weight.is_some() || self.has_non_index_tushare_tables()
    }

    fn has_non_index_tushare_tables(&self) -> bool {
        self.daily_basic.is_some()
            || self.margin_trading.is_some()
            || self.money_flow.is_some()
            || self.financial_report.is_some()
            || self.forecast.is_some()
            || self.express.is_some()
            || self.share_float.is_some()
            || self.holder_trade.is_some()
            || self.repurchase.is_some()
            || self.holder_number.is_some()
            || self.pledge_stat.is_some()
            || self.fund_share.is_some()
            || self.future_contract.is_some()
            || self.future_daily_bar.is_some()
            || self.future_dominant.is_some()
    }
}

/// Computes exact byte size and lowercase hex SHA-256 digest by streaming `path`.
pub fn hash_and_size_file(path: &Path) -> Result<(u64, String), StoreError> {
    hash_and_size_file_with_check(File::open(path)?, || Ok(()))
}

pub(crate) fn hash_and_size_file_with_check(
    mut file: File,
    check: impl Fn() -> Result<(), StoreError>,
) -> Result<(u64, String), StoreError> {
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; HASH_BUF_SIZE];
    let mut size = 0_u64;
    loop {
        check()?;
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        size += n as u64;
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    Ok((size, hex))
}

/// Computes the lowercase 64-hex SHA-256 manifest ID of raw manifest JSON bytes.
pub fn manifest_id_of_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// Validates and lowercases a 64-character hexadecimal manifest ID.
pub fn normalize_manifest_id(id: &str) -> Result<String, StoreError> {
    if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(StoreError::InvariantViolation(format!(
            "invalid manifest_id (expected 64 hex chars): {id}"
        )));
    }
    Ok(id.to_ascii_lowercase())
}

/// Formats an immutable relative Parquet path such as `data/trading_calendar.<hash16>.parquet`.
pub fn immutable_rel_path(dir: &str, stem: &str, sha256: &str) -> String {
    let prefix = &sha256[..HASH_PREFIX_LEN.min(sha256.len())];
    format!("{dir}/{stem}.{prefix}.parquet")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_manifest_omits_optional_tables() {
        let legacy = serde_json::json!({
            "schema_version": 1,
            "generated_at": "2024-01-02T00:00:00Z",
            "calendar_start_date": CALENDAR_START_DATE.to_string(),
            "latest_trade_date": "2024-01-02",
            "tables": {
                "trading_calendar": {
                    "path": "data/trading_calendar.parquet",
                    "row_count": 2,
                    "byte_size": 100,
                    "sha256": "digest"
                },
                "daily_bar": {
                    "row_count": 1,
                    "partitions": [{
                        "year": 2024,
                        "path": "data/daily_bar/2024.parquet",
                        "row_count": 1,
                        "byte_size": 200,
                        "sha256": "bar_digest"
                    }]
                }
            }
        });
        let manifest: Manifest = serde_json::from_value(legacy.clone()).unwrap();
        manifest.validate_header().unwrap();
        assert!(manifest.tables.share_capital.is_none());
        assert!(manifest.tables.etf_nav.is_none());
        assert!(manifest.tables.daily_basic.is_none());
        assert!(manifest.tables.margin_trading.is_none());
        assert!(manifest.tables.money_flow.is_none());
        assert!(manifest.tables.financial_report.is_none());
        assert_eq!(serde_json::to_value(manifest).unwrap(), legacy);
    }

    #[test]
    fn daily_bar_manifest_ignores_legacy_safe_haven_field() {
        let raw = serde_json::json!({
            "safe_haven": { "version": 1, "years": {} },
            "row_count": 42,
            "partitions": [{
                "year": 2024,
                "path": "data/daily_bar/2024.parquet",
                "row_count": 42,
                "byte_size": 1000,
                "sha256": "abc"
            }]
        });
        let parsed: DailyBarManifest = serde_json::from_value(raw).unwrap();
        assert_eq!(parsed.row_count, 42);
        assert_eq!(parsed.partitions.len(), 1);
    }
}
