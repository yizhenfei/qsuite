use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use chrono::Utc;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use qsuite_core::{
    CALENDAR_START_DATE, DailyBasic, EtfNav, Express, FinancialReport, Forecast, FundShare,
    FutureContract, FutureDailyBar, FutureDominant, HolderNumber, HolderTrade, IndexWeight,
    IntradayAggDaily, MarginTrading, MinuteBar, MoneyFlow, PledgeStat, Repurchase, SecurityInfo,
    ShareCapital, ShareFloat, TradeDate, TradingCalendar,
};
use qsuite_storage::{StorageError, fs::atomic_write_bytes};

use crate::calendar::{
    CALENDAR_TABLE_STEM, read_trading_calendar_parquet, validate_trading_calendar,
    write_trading_calendar_parquet,
};
use crate::dataset_codec::{
    PartitionedDataset, SecurityReferences, validate_partitioned_refs, validate_year,
};
use crate::error::StoreError;
use crate::etf_nav::*;
use crate::financial::*;
use crate::futures::*;
use crate::index::*;
use crate::index_info::*;
use crate::industry::*;
use crate::manifest::{
    CURRENT_SCHEMA_VERSION, Manifest, ManifestTables, MonthPartition,
    MonthlyPartitionedTableManifest, PartitionedTableManifest, TableEntry, hash_and_size_file,
    immutable_rel_path, manifest_id_of_bytes, normalize_manifest_id,
};
use crate::market_gc::{
    archive_previous_manifest, optional_metadata, resolve_local_manifest_bytes,
    validate_publish_references,
};
use crate::minute_bar::{
    MINUTE_BAR_TABLE_STEM, read_minute_bar_parquet, visit_minute_bar_batches, visit_minute_bar_days,
};
use crate::{
    express::*, forecast::*, holder_number::*, holder_trade::*, index_weight::*,
    phase2::phase2_refs, repurchase::*, share_float::*,
};
use qsuite_core::{IndexConstituent, IndexDailyBar};
use qsuite_core::{SecurityIndustry, SecurityOwnership};

use crate::ownership::*;
use crate::security_info::{
    SECURITY_INFO_TABLE_STEM, read_security_info_parquet, validate_security_info_table,
    write_security_info_parquet,
};
use crate::share_capital::*;

fn security_info_entry(manifest: &Manifest) -> Result<&TableEntry, StoreError> {
    manifest
        .tables
        .security_info
        .as_ref()
        .ok_or_else(|| StoreError::InvariantViolation("security_info missing from manifest".into()))
}

pub const MANIFEST_FILE: &str = "manifest.json";
pub const LOCK_FILE: &str = ".lock";
pub const DATA_DIR: &str = "data";
pub const DAILY_BAR_DIR: &str = "data/daily_bar";
pub const RAW_DIR: &str = "raw";
pub const LOGS_DIR: &str = "logs";
pub const STAGING_DIR: &str = ".staging";

static RUN_SEQ: AtomicU64 = AtomicU64::new(0);

/// Result of resolving a content-addressed market file.
#[derive(Debug)]
pub enum ResolvedMarketFile {
    /// Path that must still be verified before reading.
    Unverified(PathBuf),
    /// Open file handle already verified against the expected digest and byte size.
    /// `lease` pins the underlying cache object against eviction until dropped.
    Verified {
        file: File,
        path: PathBuf,
        lease: Box<dyn std::any::Any + Send + Sync>,
    },
}

pub(crate) struct OpenedMarketFile {
    pub file: File,
    #[allow(dead_code)]
    pub path: PathBuf,
    _lease: Option<Box<dyn std::any::Any + Send + Sync>>,
}

pub trait MarketFileResolver: Send + Sync + std::fmt::Debug {
    fn ensure_file(
        &self,
        root: &Path,
        rel_path: &str,
        expected_size: u64,
        expected_sha256: &str,
    ) -> Result<PathBuf, StoreError>;

    /// Resolve a market file for reading, optionally returning a verified open handle pinned
    /// against eviction for the lifetime of the returned lease.
    fn resolve_file(
        &self,
        root: &Path,
        rel_path: &str,
        expected_size: u64,
        expected_sha256: &str,
    ) -> Result<ResolvedMarketFile, StoreError> {
        self.ensure_file(root, rel_path, expected_size, expected_sha256)
            .map(ResolvedMarketFile::Unverified)
    }

    fn read_manifest_bytes(&self, root: &Path, manifest_id: &str) -> Result<Vec<u8>, StoreError> {
        let _ = (root, manifest_id);
        Err(StoreError::InvariantViolation(
            "resolver does not support reading manifest by id".into(),
        ))
    }

    fn read_current_manifest_bytes(&self, root: &Path) -> Result<(String, Vec<u8>), StoreError> {
        let _ = root;
        Err(StoreError::InvariantViolation(
            "resolver does not support reading current manifest".into(),
        ))
    }
}

/// Handle to a `<data_root>` directory managing atomic snapshot reads, writes, and GC.
#[derive(Debug, Clone)]
pub struct DataStore {
    root: PathBuf,
    resolver: Option<Arc<dyn MarketFileResolver>>,
    pinned_manifest: Option<Arc<(String, Manifest)>>,
}

pub(crate) fn sync_dir(dir: &Path) -> Result<(), StoreError> {
    qsuite_storage::fs::sync_dir_for_path(dir)?;
    Ok(())
}

pub(crate) fn validate_relative_parquet_path(rel_path: &str) -> Result<(), StoreError> {
    if rel_path.is_empty() || rel_path.contains('\0') || rel_path.contains('\\') {
        return Err(StoreError::InvariantViolation(format!(
            "invalid relative Parquet path: {rel_path:?}"
        )));
    }
    let relative = Path::new(rel_path);
    if relative.extension().is_none_or(|ext| ext != "parquet")
        || !relative
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return Err(StoreError::InvariantViolation(format!(
            "invalid relative Parquet path: {rel_path:?}"
        )));
    }
    Ok(())
}

pub(crate) fn open_verified_market_file(
    root: &Path,
    resolver: Option<&Arc<dyn MarketFileResolver>>,
    rel: &str,
    size: u64,
    sha: &str,
) -> Result<OpenedMarketFile, StoreError> {
    let resolved = if let Some(resolver) = resolver {
        resolver.resolve_file(root, rel, size, sha)?
    } else {
        ResolvedMarketFile::Unverified(root.join(rel))
    };
    match resolved {
        ResolvedMarketFile::Verified { file, path, lease } => {
            let actual_size = file.metadata()?.len();
            if actual_size != size {
                return Err(StoreError::IntegrityMismatch {
                    path: rel.into(),
                    detail: format!("expected size {size}, got {actual_size}"),
                });
            }
            Ok(OpenedMarketFile {
                file,
                path,
                _lease: Some(lease),
            })
        }
        ResolvedMarketFile::Unverified(path) => {
            verify_path_integrity(&path, rel, size, sha)?;
            let file = File::open(&path)?;
            Ok(OpenedMarketFile {
                file,
                path,
                _lease: None,
            })
        }
    }
}

pub(crate) fn verify_path_integrity(
    abs: &Path,
    rel_path: &str,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<(), StoreError> {
    verify_path_integrity_with_check(abs, rel_path, expected_size, expected_sha256, || Ok(()))
}

pub(crate) fn verify_path_integrity_with_check(
    abs: &Path,
    rel_path: &str,
    expected_size: u64,
    expected_sha256: &str,
    check: impl Fn() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    if !abs.is_file() {
        return Err(StoreError::IntegrityMismatch {
            path: rel_path.to_owned(),
            detail: "file missing".into(),
        });
    }
    verify_open_file_integrity(
        File::open(abs)?,
        rel_path,
        expected_size,
        expected_sha256,
        check,
    )
}

pub(crate) fn verify_open_file_integrity(
    file: File,
    rel_path: &str,
    expected_size: u64,
    expected_sha256: &str,
    check: impl Fn() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let (actual_size, actual_sha256) = crate::manifest::hash_and_size_file_with_check(file, check)?;
    if actual_size != expected_size {
        return Err(StoreError::IntegrityMismatch {
            path: rel_path.to_owned(),
            detail: format!("byte_size {actual_size} != expected {expected_size}"),
        });
    }
    if actual_sha256 != expected_sha256 {
        return Err(StoreError::IntegrityMismatch {
            path: rel_path.to_owned(),
            detail: format!("sha256 {actual_sha256} != expected {expected_sha256}"),
        });
    }
    Ok(())
}

pub(crate) fn verify_file_integrity(
    root: &Path,
    rel_path: &str,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<(), StoreError> {
    verify_path_integrity(
        &root.join(rel_path),
        rel_path,
        expected_size,
        expected_sha256,
    )
}

fn industry_refs(
    rows: &[SecurityIndustry],
    _: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_security_industry_against_refs(rows, securities)
}

fn ownership_refs(
    rows: &[SecurityOwnership],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_security_ownership_against_refs(rows, securities, Some(calendar.last()))
}

fn share_capital_refs(
    rows: &[ShareCapital],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_share_capital_against_refs(rows, securities, calendar.last())
}

fn financial_refs(
    rows: &[FinancialReport],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_financial_refs(rows, &SecurityReferences::new(securities), calendar.last())
}

macro_rules! referenced_table_methods {
    ($field:ident, $row:ty, $stem:ident, $read:ident, $verify:ident, $publish:ident,
     $decode:ident, $write:ident, $validate:path, $visibility:vis $stage:ident) => {
        pub fn $read(&self) -> Result<Vec<$row>, StoreError> {
            let manifest = self.read_manifest()?;
            let entry = manifest.tables.$field.ok_or_else(|| missing_table($stem))?;
            let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
            $decode(&path)
        }

        pub fn $verify(&self) -> Result<Vec<$row>, StoreError> {
            let manifest = self.verify_manifest_files()?;
            let entry = manifest.tables.$field.as_ref();
            let entry = entry.ok_or_else(|| missing_table($stem))?;
            let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
            let rows = $decode(&path)?;
            if rows.len() as u64 != entry.row_count {
                let message = format!("{} row_count {} != {}", $stem, rows.len(), entry.row_count);
                return Err(StoreError::InvariantViolation(message));
            }
            let (calendar, securities) = self.table_references(&manifest)?;
            $validate(&rows, &calendar, &securities)?;
            Ok(rows)
        }

        $visibility fn $stage(
            session: &mut PublishSession<'_>,
            manifest: &mut Manifest,
            calendar: &TradingCalendar,
            securities: &[SecurityInfo],
            rows: &[$row],
        ) -> Result<(), StoreError> {
            $validate(rows, calendar, securities)?;
            manifest.tables.$field =
                Some(session.stage_file(DATA_DIR, $stem, rows.len() as u64, |p| $write(p, rows))?);
            Ok(())
        }

        pub fn $publish(&self, rows: &[$row]) -> Result<Manifest, StoreError> {
            self.publish_with_refs(|s, m, c, refs| Self::$stage(s, m, c, refs, rows))
        }
    };
}

macro_rules! partitioned_table_methods {
    ($field:ident, $row:ty, $read:ident, $read_range:ident, $stage:ident, $publish:ident $(, $visit:ident)?) => {
        pub fn $read(&self, year: i32) -> Result<Vec<$row>, StoreError> {
            self.$read_range(year, year)
        }

        pub fn $read_range(&self, start_year: i32, end_year: i32) -> Result<Vec<$row>, StoreError> {
            let manifest = self.read_manifest()?;
            let table = manifest
                .tables
                .$field
                .as_ref()
                .ok_or_else(|| missing_table(<$row>::NAME))?;
            self.read_dataset_years::<$row>(table, start_year..=end_year)
        }

        $(
            pub fn $visit(
                &self,
                start_year: i32,
                end_year: i32,
                columns: &[&str],
                visitor: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
            ) -> Result<(), StoreError> {
                let manifest = self.read_manifest()?;
                let name = <$row>::NAME;
                let table = manifest.tables.$field.as_ref().ok_or_else(|| missing_table(name))?;
                table.validate_partitions(name)?;
                self.visit_partitioned_columns(
                    name,
                    &table.partitions,
                    start_year..=end_year,
                    columns,
                    visitor,
                )
            }
        )?

        pub fn $stage(
            session: &mut PublishSession<'_>,
            manifest: &mut Manifest,
            calendar: &TradingCalendar,
            securities: &[SecurityInfo],
            rows_by_year: &BTreeMap<i32, Vec<$row>>,
        ) -> Result<(), StoreError> {
            manifest.tables.$field =
                Some(session.stage_dataset(calendar, securities, rows_by_year)?);
            Ok(())
        }

        pub fn $publish(
            &self,
            rows_by_year: &BTreeMap<i32, Vec<$row>>,
        ) -> Result<Manifest, StoreError> {
            self.publish_with_refs(|s, m, c, refs| Self::$stage(s, m, c, refs, rows_by_year))
        }
    };
}

fn missing_table(name: &str) -> StoreError {
    StoreError::InvariantViolation(format!("{name} missing from manifest"))
}

impl DataStore {
    /// Creates a `DataStore` handle rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            resolver: None,
            pinned_manifest: None,
        }
    }
    pub fn with_resolver(root: impl Into<PathBuf>, resolver: Arc<dyn MarketFileResolver>) -> Self {
        Self {
            root: root.into(),
            resolver: Some(resolver),
            pinned_manifest: None,
        }
    }

    /// Returns the pinned manifest ID if this handle is an immutable snapshot view.
    pub fn pinned_manifest_id(&self) -> Option<&str> {
        self.pinned_manifest.as_ref().map(|p| p.0.as_str())
    }

    /// Resolves and verifies the raw JSON bytes of a specific immutable manifest by ID.
    /// Never falls back to the current `manifest.json` when the requested ID is missing or corrupt.
    pub fn resolve_manifest_bytes(&self, manifest_id: &str) -> Result<Vec<u8>, StoreError> {
        let norm = normalize_manifest_id(manifest_id)?;
        if let Some(resolver) = &self.resolver {
            let bytes = resolver.read_manifest_bytes(&self.root, &norm)?;
            if manifest_id_of_bytes(&bytes) != norm {
                return Err(StoreError::IntegrityMismatch {
                    path: format!("manifests/{norm}.json"),
                    detail: "manifest digest mismatch".into(),
                });
            }
            let manifest: Manifest = serde_json::from_slice(&bytes)?;
            manifest.validate_header()?;
            return Ok(bytes);
        }
        resolve_local_manifest_bytes(&self.root, &norm).map(|(_, bytes)| bytes)
    }

    /// Opens an immutable read-only `DataStore` view pinned to `manifest_id` (or the current snapshot if `None`).
    pub fn open_snapshot(
        &self,
        manifest_id: Option<&str>,
    ) -> Result<(String, DataStore), StoreError> {
        if let Some(id) = manifest_id {
            let norm = normalize_manifest_id(id)?;
            if let Some(pinned) = &self.pinned_manifest
                && pinned.0 == norm
            {
                return Ok((norm, self.clone()));
            }
            let bytes = self.resolve_manifest_bytes(&norm)?;
            let manifest: Manifest = serde_json::from_slice(&bytes)?;
            manifest.validate_header()?;
            return Ok((
                norm.clone(),
                Self {
                    root: self.root.clone(),
                    resolver: self.resolver.clone(),
                    pinned_manifest: Some(Arc::new((norm, manifest))),
                },
            ));
        }
        if let Some(pinned) = &self.pinned_manifest {
            return Ok((pinned.0.clone(), self.clone()));
        }
        let (id, bytes) = if let Some(resolver) = &self.resolver {
            let (id, bytes) = resolver.read_current_manifest_bytes(&self.root)?;
            let norm = normalize_manifest_id(&id)?;
            if manifest_id_of_bytes(&bytes) != norm {
                return Err(StoreError::IntegrityMismatch {
                    path: MANIFEST_FILE.to_owned(),
                    detail: "current manifest digest mismatch".into(),
                });
            }
            (norm, bytes)
        } else {
            let path = self.manifest_path();
            match optional_metadata(&path)? {
                Some(meta) if meta.is_file() => {
                    let bytes = fs::read(&path)?;
                    (manifest_id_of_bytes(&bytes), bytes)
                }
                Some(_) => {
                    return Err(StoreError::InvariantViolation(format!(
                        "market manifest must be a regular file: {}",
                        path.display()
                    )));
                }
                None => return Err(StoreError::ManifestNotFound(path)),
            }
        };
        let manifest: Manifest = serde_json::from_slice(&bytes)?;
        manifest.validate_header()?;
        Ok((
            id.clone(),
            Self {
                root: self.root.clone(),
                resolver: self.resolver.clone(),
                pinned_manifest: Some(Arc::new((id, manifest))),
            },
        ))
    }

    /// Reads the raw ID of the current on-disk `manifest.json`, or `None` if absent.
    pub fn current_manifest_id(&self) -> Result<Option<String>, StoreError> {
        let path = self.manifest_path();
        match optional_metadata(&path)? {
            None => Ok(None),
            Some(meta) if meta.is_file() => Ok(Some(manifest_id_of_bytes(&fs::read(&path)?))),
            Some(_) => Err(StoreError::InvariantViolation(format!(
                "market manifest must be a regular file: {}",
                path.display()
            ))),
        }
    }
    fn ensure_and_verify_file(
        &self,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<PathBuf, StoreError> {
        let abs = if let Some(resolver) = &self.resolver {
            resolver.ensure_file(&self.root, rel, size, sha)?
        } else {
            self.root.join(rel)
        };
        verify_path_integrity(&abs, rel, size, sha)?;
        Ok(abs)
    }

    pub(crate) fn open_verified_file(
        &self,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<OpenedMarketFile, StoreError> {
        open_verified_market_file(&self.root, self.resolver.as_ref(), rel, size, sha)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn manifest_path(&self) -> PathBuf {
        self.root.join(MANIFEST_FILE)
    }
    pub fn data_dir(&self) -> PathBuf {
        self.root.join(DATA_DIR)
    }
    pub fn daily_bar_dir(&self) -> PathBuf {
        self.root.join(DAILY_BAR_DIR)
    }
    pub fn raw_dir(&self) -> PathBuf {
        self.root.join(RAW_DIR)
    }
    pub fn logs_dir(&self) -> PathBuf {
        self.root.join(LOGS_DIR)
    }
    pub fn staging_dir(&self) -> PathBuf {
        self.root.join(STAGING_DIR)
    }

    /// Creates the required `<data_root>` directory tree if missing.
    pub fn ensure_layout(&self) -> Result<(), StoreError> {
        for dir in [
            &self.root,
            &self.data_dir(),
            &self.daily_bar_dir(),
            &self.raw_dir(),
            &self.logs_dir(),
            &self.staging_dir(),
        ] {
            fs::create_dir_all(dir)?;
        }
        Ok(())
    }

    pub(crate) fn acquire_write_lock(&self) -> Result<MarketLock, StoreError> {
        let lock_path = self.root.join(LOCK_FILE);
        validate_lock_file(&lock_path)?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        lock_file(file, lock_path, File::try_lock)
    }

    pub(crate) fn with_read_lock<T>(
        &self,
        operation: impl Fn() -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let lock = self.acquire_existing_read_lock()?;
        let result = operation();
        if lock.is_none()
            && let Some(_lock) = self.acquire_existing_read_lock()?
        {
            return operation();
        }
        result
    }

    pub(crate) fn acquire_existing_read_lock(&self) -> Result<Option<MarketLock>, StoreError> {
        let lock_path = self.root.join(LOCK_FILE);
        if !validate_lock_file(&lock_path)? {
            return Ok(None);
        }
        let file = File::open(&lock_path)?;
        lock_file(file, lock_path, File::try_lock_shared).map(Some)
    }

    /// Runs `operation` while holding a shared market read lock (if `.lock` exists).
    pub fn with_market_read_lock<T>(
        &self,
        operation: impl Fn() -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.with_read_lock(operation)
    }

    /// Borrow an immutable snapshot for repeated lookups without copying its
    /// partition metadata and daily revision maps.
    pub(crate) fn manifest_view(&self) -> Result<std::borrow::Cow<'_, Manifest>, StoreError> {
        match &self.pinned_manifest {
            Some(pinned) => Ok(std::borrow::Cow::Borrowed(&pinned.1)),
            None => self.read_manifest().map(std::borrow::Cow::Owned),
        }
    }

    /// Lock-free read and header validation of `manifest.json` (or the pinned immutable manifest).
    pub fn read_manifest(&self) -> Result<Manifest, StoreError> {
        if let Some(pinned) = &self.pinned_manifest {
            return Ok(pinned.1.clone());
        }
        let path = self.manifest_path();
        if !path.is_file() {
            return Err(StoreError::ManifestNotFound(path));
        }
        let bytes = fs::read(&path)?;
        let manifest: Manifest = serde_json::from_slice(&bytes)?;
        manifest.validate_header()?;
        Ok(manifest)
    }

    /// Lock-free verification of `manifest.json` and every referenced Parquet file's size & SHA-256.
    pub fn verify_manifest_files(&self) -> Result<Manifest, StoreError> {
        let manifest = self.read_manifest()?;
        for (rel_path, byte_size, sha256) in manifest.referenced_files() {
            self.ensure_and_verify_file(rel_path, byte_size, sha256)?;
        }
        Ok(manifest)
    }

    /// Lock-free read of `trading_calendar` from the active snapshot after integrity verification.
    pub fn read_trading_calendar(&self) -> Result<TradingCalendar, StoreError> {
        let manifest = self.read_manifest()?;
        self.read_calendar_from_manifest(&manifest)
    }

    /// Lock-free verification of manifest files and `TradingCalendar` invariants.
    pub fn verify_trading_calendar(&self) -> Result<TradingCalendar, StoreError> {
        let manifest = self.verify_manifest_files()?;
        let calendar = self.read_calendar_from_manifest(&manifest)?;
        let entry = manifest.tables.trading_calendar.as_ref().ok_or_else(|| {
            StoreError::InvariantViolation("trading_calendar missing from manifest".into())
        })?;
        if entry.row_count != calendar.len() as u64 {
            return Err(StoreError::InvariantViolation(format!(
                "trading_calendar row_count {} != manifest {}",
                calendar.len(),
                entry.row_count
            )));
        }
        let latest = manifest.latest_trade_date()?;
        if calendar.last() != latest {
            return Err(StoreError::InvariantViolation(format!(
                "trading_calendar last date {} != manifest latest_trade_date {latest}",
                calendar.last()
            )));
        }
        Ok(calendar)
    }

    pub(crate) fn read_calendar_from_manifest(
        &self,
        manifest: &Manifest,
    ) -> Result<TradingCalendar, StoreError> {
        let entry = manifest.tables.trading_calendar.as_ref().ok_or_else(|| {
            StoreError::InvariantViolation("trading_calendar missing from manifest".into())
        })?;
        let opened = self.open_verified_file(&entry.path, entry.byte_size, &entry.sha256)?;
        crate::calendar::read_trading_calendar_file(opened.file)
    }

    /// Acquires the exclusive `.lock` and opens a staged Route B publishing session.
    pub fn begin_publish(&self) -> Result<PublishSession<'_>, StoreError> {
        if self.pinned_manifest.is_some() {
            return Err(StoreError::InvariantViolation(
                "cannot publish on a pinned read-only snapshot view".into(),
            ));
        }
        self.ensure_layout()?;
        let lock = self.acquire_write_lock()?;
        let seq = RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let run_id = format!(
            "{}_{}_{}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0),
            std::process::id(),
            seq
        );
        let staging_dir = self.staging_dir().join(run_id);
        fs::create_dir_all(&staging_dir)?;
        Ok(PublishSession {
            store: self,
            _lock: lock,
            staging_dir,
            staged: Vec::new(),
            committed: false,
        })
    }

    /// Atomically publishes `calendar` using an immutable Parquet file and single `manifest.json` switch.
    pub fn publish_trading_calendar(
        &self,
        calendar: &TradingCalendar,
    ) -> Result<Manifest, StoreError> {
        validate_trading_calendar(calendar)?;
        let mut session = self.begin_publish()?;
        let tables = if self.manifest_path().is_file() {
            let existing = self.read_manifest()?;
            if existing.tables.has_other_tables_besides_calendar()
                && calendar.last() != existing.latest_trade_date()?
                && !(existing.tables.index_weight.is_some()
                    && !existing.tables.has_non_index_dependencies()
                    && calendar
                        .dates()
                        .starts_with(self.read_calendar_from_manifest(&existing)?.dates()))
            {
                return Err(StoreError::InvariantViolation(
                    "cannot advance latest_trade_date via calendar-only publish while downstream tables exist".into(),
                ));
            }
            if existing.tables.etf_nav.is_some() {
                self.validate_retained_etf_nav(
                    &existing,
                    calendar,
                    &self.read_security_from_manifest(&existing)?,
                )?;
            }
            if existing.tables.has_tushare_tables() {
                self.validate_retained_tushare(
                    &existing,
                    calendar,
                    &self.read_security_from_manifest(&existing)?,
                )?;
            }
            existing.tables
        } else {
            ManifestTables::default()
        };
        let entry =
            session.stage_file(DATA_DIR, CALENDAR_TABLE_STEM, calendar.len() as u64, |p| {
                write_trading_calendar_parquet(p, calendar)
            })?;
        let mut tables = tables;
        tables.trading_calendar = Some(entry);
        let manifest = Manifest {
            schema_version: CURRENT_SCHEMA_VERSION,
            generated_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            calendar_start_date: CALENDAR_START_DATE.to_string(),
            latest_trade_date: calendar.last().to_string(),
            tables,
        };
        session.commit(manifest)
    }

    pub fn read_security_info(&self) -> Result<Vec<SecurityInfo>, StoreError> {
        let manifest = self.read_manifest()?;
        self.read_security_from_manifest(&manifest)
    }

    pub(crate) fn read_security_from_manifest(
        &self,
        manifest: &Manifest,
    ) -> Result<Vec<SecurityInfo>, StoreError> {
        let entry = security_info_entry(manifest)?;
        let opened = self.open_verified_file(&entry.path, entry.byte_size, &entry.sha256)?;
        crate::security_info::read_security_info_file(opened.file)
    }

    pub fn verify_security_info(&self) -> Result<Vec<SecurityInfo>, StoreError> {
        let manifest = self.verify_manifest_files()?;
        let entry = security_info_entry(&manifest)?;
        let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
        let rows = read_security_info_parquet(&path)?;
        if entry.row_count != rows.len() as u64 {
            return Err(StoreError::InvariantViolation(format!(
                "security_info row_count {} != manifest {}",
                rows.len(),
                entry.row_count
            )));
        }
        Ok(rows)
    }

    fn validate_retained_industry(
        &self,
        manifest: &Manifest,
        securities: &[SecurityInfo],
    ) -> Result<(), StoreError> {
        if let Some(industry) = &manifest.tables.security_industry {
            let path =
                self.ensure_and_verify_file(&industry.path, industry.byte_size, &industry.sha256)?;
            let existing = read_security_industry_parquet(&path)?;
            validate_security_industry_against_refs(&existing, securities)?;
        }
        Ok(())
    }

    pub(crate) fn validate_retained_ownership(
        &self,
        manifest: &Manifest,
        securities: &[SecurityInfo],
        latest_trade_date: TradeDate,
    ) -> Result<(), StoreError> {
        if let Some(ownership) = &manifest.tables.security_ownership {
            let path = self.ensure_and_verify_file(
                &ownership.path,
                ownership.byte_size,
                &ownership.sha256,
            )?;
            let existing = read_security_ownership_parquet(&path)?;
            validate_security_ownership_against_refs(
                &existing,
                securities,
                Some(latest_trade_date),
            )?;
        }
        Ok(())
    }

    fn validate_retained_share_capital(
        &self,
        manifest: &Manifest,
        securities: &[SecurityInfo],
        latest_trade_date: TradeDate,
    ) -> Result<(), StoreError> {
        if let Some(entry) = &manifest.tables.share_capital {
            let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
            let rows = read_share_capital_parquet(&path)?;
            validate_share_capital_against_refs(&rows, securities, latest_trade_date)?;
        }
        Ok(())
    }

    fn validate_retained_etf_nav(
        &self,
        manifest: &Manifest,
        calendar: &TradingCalendar,
        securities: &[SecurityInfo],
    ) -> Result<(), StoreError> {
        if let Some(entry) = &manifest.tables.etf_nav {
            let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
            let rows = read_etf_nav_parquet(&path)?;
            validate_etf_nav_against_refs(&rows, calendar, securities)?;
        }
        Ok(())
    }

    pub fn validate_retained_tushare(
        &self,
        manifest: &Manifest,
        calendar: &TradingCalendar,
        securities: &[SecurityInfo],
    ) -> Result<(), StoreError> {
        if !manifest.tables.has_tushare_tables()
            && manifest.tables.minute_bar.is_none()
            && manifest.tables.intraday_agg_daily.is_none()
        {
            return Ok(());
        }
        let tables = &manifest.tables;
        let securities = SecurityReferences::new(securities);
        let refs = Some((calendar, &securities));
        use crate::verify::{VerifyOptions, validate_partitioned_snapshot};
        let options = VerifyOptions {
            allow_coverage_lag: true,
        };
        if let Some(table) = &tables.daily_basic {
            validate_partitioned_snapshot::<DailyBasic>(
                &self.root,
                table,
                refs,
                calendar.last(),
                options,
            )?;
        }
        if let Some(table) = &tables.margin_trading {
            validate_partitioned_snapshot::<MarginTrading>(
                &self.root,
                table,
                refs,
                calendar.last(),
                options,
            )?;
        }
        if let Some(table) = &tables.money_flow {
            validate_partitioned_snapshot::<MoneyFlow>(
                &self.root,
                table,
                refs,
                calendar.last(),
                options,
            )?;
        }
        if let Some(table) = &tables.intraday_agg_daily {
            validate_partitioned_snapshot::<IntradayAggDaily>(
                &self.root,
                table,
                refs,
                calendar.last(),
                options,
            )?;
        }
        if let Some(table) = &tables.minute_bar {
            crate::minute_bar::validate_minute_bar_snapshot(
                &self.root,
                table,
                refs,
                calendar.last(),
                options,
            )?;
        }
        if let Some(entry) = &tables.financial_report {
            let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
            let rows = read_financial_report_parquet(&path)?;
            validate_financial_refs(&rows, &securities, calendar.last())?;
        }
        crate::verify::inspect_phase2(self.root(), tables, refs, calendar.last(), options)
            .0
            .into_checked()?;
        Ok(())
    }

    pub fn publish_security_info(&self, rows: &[SecurityInfo]) -> Result<Manifest, StoreError> {
        validate_security_info_table(rows)?;
        let mut session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        if manifest.tables.trading_calendar.is_none() {
            return Err(StoreError::InvariantViolation(
                "trading_calendar missing from manifest".into(),
            ));
        }
        self.validate_retained_industry(&manifest, rows)?;
        if manifest.tables.etf_nav.is_some() {
            self.validate_retained_etf_nav(
                &manifest,
                &self.read_calendar_from_manifest(&manifest)?,
                rows,
            )?;
        }
        self.validate_retained_share_capital(&manifest, rows, manifest.latest_trade_date()?)?;
        if manifest.tables.has_tushare_tables()
            || manifest.tables.minute_bar.is_some()
            || manifest.tables.intraday_agg_daily.is_some()
        {
            self.validate_retained_tushare(
                &manifest,
                &self.read_calendar_from_manifest(&manifest)?,
                rows,
            )?;
        }
        manifest.tables.security_info = Some(session.stage_file(
            DATA_DIR,
            SECURITY_INFO_TABLE_STEM,
            rows.len() as u64,
            |path| write_security_info_parquet(path, rows),
        )?);
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit(manifest)
    }

    referenced_table_methods!(
        security_industry,
        SecurityIndustry,
        SECURITY_INDUSTRY_TABLE_STEM,
        read_security_industry,
        verify_security_industry,
        publish_security_industry,
        read_security_industry_parquet,
        write_security_industry_parquet,
        industry_refs,
        stage_industry
    );

    referenced_table_methods!(
        security_ownership,
        SecurityOwnership,
        SECURITY_OWNERSHIP_TABLE_STEM,
        read_security_ownership,
        verify_security_ownership,
        publish_security_ownership,
        read_security_ownership_parquet,
        write_security_ownership_parquet,
        ownership_refs,
        pub stage_ownership
    );

    referenced_table_methods!(
        share_capital,
        ShareCapital,
        SHARE_CAPITAL_TABLE_STEM,
        read_share_capital,
        verify_share_capital,
        publish_share_capital,
        read_share_capital_parquet,
        write_share_capital_parquet,
        share_capital_refs,
        stage_share_capital
    );

    referenced_table_methods!(
        etf_nav,
        EtfNav,
        ETF_NAV_TABLE_STEM,
        read_etf_nav,
        verify_etf_nav,
        publish_etf_nav,
        read_etf_nav_parquet,
        write_etf_nav_parquet,
        validate_etf_nav_against_refs,
        stage_etf_nav
    );

    referenced_table_methods!(
        financial_report,
        FinancialReport,
        FINANCIAL_REPORT_TABLE_STEM,
        read_financial_report,
        verify_financial_report,
        publish_financial_report,
        read_financial_report_parquet,
        write_financial_report_parquet,
        financial_refs,
        pub stage_financial_report
    );

    partitioned_table_methods!(
        daily_basic,
        DailyBasic,
        read_daily_basic_year,
        read_daily_basic_range,
        stage_daily_basic,
        publish_daily_basic,
        visit_daily_basic_columns
    );
    partitioned_table_methods!(
        margin_trading,
        MarginTrading,
        read_margin_trading_year,
        read_margin_trading_range,
        stage_margin_trading,
        publish_margin_trading,
        visit_margin_trading_columns
    );
    partitioned_table_methods!(
        money_flow,
        MoneyFlow,
        read_money_flow_year,
        read_money_flow_range,
        stage_money_flow,
        publish_money_flow,
        visit_money_flow_columns
    );
    partitioned_table_methods!(
        intraday_agg_daily,
        IntradayAggDaily,
        read_intraday_agg_daily_year,
        read_intraday_agg_daily_range,
        stage_intraday_agg_daily,
        publish_intraday_agg_daily,
        visit_intraday_agg_daily_columns
    );

    pub fn read_minute_bar_month(
        &self,
        year: i32,
        month: u8,
    ) -> Result<Vec<MinuteBar>, StoreError> {
        let manifest = self.read_manifest()?;
        let table = manifest
            .tables
            .minute_bar
            .as_ref()
            .ok_or_else(|| missing_table(MINUTE_BAR_TABLE_STEM))?;
        table.validate_partitions(MINUTE_BAR_TABLE_STEM)?;
        let Some(part) = table
            .partitions
            .iter()
            .find(|p| p.year == year && p.month == month)
        else {
            return Ok(Vec::new());
        };
        let path = self.ensure_and_verify_file(&part.path, part.byte_size, &part.sha256)?;
        read_minute_bar_parquet(&path)
    }

    pub fn visit_minute_bar_range(
        &self,
        start: TradeDate,
        end: TradeDate,
        columns: Option<&[&str]>,
        mut visitor: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let manifest = self.read_manifest()?;
        let table = manifest
            .tables
            .minute_bar
            .as_ref()
            .ok_or_else(|| missing_table(MINUTE_BAR_TABLE_STEM))?;
        table.validate_partitions(MINUTE_BAR_TABLE_STEM)?;
        let start_ym = (start.year(), start.month());
        let end_ym = (end.year(), end.month());
        for part in table
            .partitions
            .iter()
            .filter(|p| (start_ym..=end_ym).contains(&(p.year, p.month)))
        {
            let path = self.ensure_and_verify_file(&part.path, part.byte_size, &part.sha256)?;
            let count = visit_minute_bar_batches(&path, columns, &mut visitor)?;
            if count != part.row_count {
                return Err(StoreError::InvariantViolation(format!(
                    "minute_bar {} row_count expected {}, found {count}",
                    part.path, part.row_count
                )));
            }
        }
        Ok(())
    }

    pub fn visit_minute_bar_days_in_year(
        &self,
        year: i32,
        mut visitor: impl FnMut(
            qsuite_core::SecurityId,
            TradeDate,
            &[MinuteBar],
        ) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let manifest = self.read_manifest()?;
        let table = manifest
            .tables
            .minute_bar
            .as_ref()
            .ok_or_else(|| missing_table(MINUTE_BAR_TABLE_STEM))?;
        table.validate_partitions(MINUTE_BAR_TABLE_STEM)?;
        for part in table.partitions.iter().filter(|p| p.year == year) {
            let path = self.ensure_and_verify_file(&part.path, part.byte_size, &part.sha256)?;
            let count = visit_minute_bar_days(&path, &mut visitor)?;
            if count != part.row_count {
                return Err(StoreError::InvariantViolation(format!(
                    "minute_bar {} row_count expected {}, found {count}",
                    part.path, part.row_count
                )));
            }
        }
        Ok(())
    }

    pub fn stage_minute_bar_partition(
        session: &mut PublishSession<'_>,
        year: i32,
        month: u8,
        writer: impl FnOnce(&Path) -> Result<u64, StoreError>,
    ) -> Result<MonthPartition, StoreError> {
        let mut count = 0_u64;
        let entry = session.stage_file(
            crate::minute_bar::MINUTE_BAR_DIR,
            &format!("{year:04}-{month:02}"),
            0,
            |path| {
                count = writer(path)?;
                Ok(())
            },
        )?;
        Ok(MonthPartition {
            year,
            month,
            path: entry.path,
            row_count: count,
            byte_size: entry.byte_size,
            sha256: entry.sha256,
        })
    }

    pub fn publish_minute_bar_partitions(
        &self,
        partitions: Vec<MonthPartition>,
        latest_trade_date: Option<TradeDate>,
    ) -> Result<Manifest, StoreError> {
        let session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        Self::set_minute_bar_manifest(&mut manifest, partitions, latest_trade_date)?;
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit(manifest)
    }

    pub fn set_minute_bar_manifest(
        manifest: &mut Manifest,
        partitions: Vec<MonthPartition>,
        latest_trade_date: Option<TradeDate>,
    ) -> Result<(), StoreError> {
        let row_count = partitions
            .iter()
            .try_fold(0_u64, |sum, p| sum.checked_add(p.row_count))
            .ok_or_else(|| {
                StoreError::InvariantViolation("minute_bar row_count overflow".into())
            })?;
        let table = MonthlyPartitionedTableManifest {
            row_count,
            partitions,
            latest_trade_date: latest_trade_date.map(|d| d.to_string()),
        };
        table.validate_partitions(MINUTE_BAR_TABLE_STEM)?;
        manifest.tables.minute_bar = Some(table);
        Ok(())
    }

    referenced_table_methods!(
        forecast,
        Forecast,
        FORECAST_TABLE_STEM,
        read_forecast,
        verify_forecast,
        publish_forecast,
        read_forecast_parquet,
        write_forecast_parquet,
        phase2_refs,
        pub stage_forecast
    );

    referenced_table_methods!(
        express,
        Express,
        EXPRESS_TABLE_STEM,
        read_express,
        verify_express,
        publish_express,
        read_express_parquet,
        write_express_parquet,
        phase2_refs,
        pub stage_express
    );

    referenced_table_methods!(
        index_weight,
        IndexWeight,
        INDEX_WEIGHT_TABLE_STEM,
        read_index_weight,
        verify_index_weight,
        publish_index_weight,
        read_index_weight_parquet,
        write_index_weight_parquet,
        phase2_refs,
        pub stage_index_weight
    );

    referenced_table_methods!(
        share_float,
        ShareFloat,
        SHARE_FLOAT_TABLE_STEM,
        read_share_float,
        verify_share_float,
        publish_share_float,
        read_share_float_parquet,
        write_share_float_parquet,
        phase2_refs,
        pub stage_share_float
    );

    referenced_table_methods!(
        holder_trade,
        HolderTrade,
        HOLDER_TRADE_TABLE_STEM,
        read_holder_trade,
        verify_holder_trade,
        publish_holder_trade,
        read_holder_trade_parquet,
        write_holder_trade_parquet,
        phase2_refs,
        pub stage_holder_trade
    );

    referenced_table_methods!(
        repurchase,
        Repurchase,
        REPURCHASE_TABLE_STEM,
        read_repurchase,
        verify_repurchase,
        publish_repurchase,
        read_repurchase_parquet,
        write_repurchase_parquet,
        phase2_refs,
        pub stage_repurchase
    );

    referenced_table_methods!(
        holder_number,
        HolderNumber,
        HOLDER_NUMBER_TABLE_STEM,
        read_holder_number,
        verify_holder_number,
        publish_holder_number,
        read_holder_number_parquet,
        write_holder_number_parquet,
        phase2_refs,
        pub stage_holder_number
    );

    partitioned_table_methods!(
        pledge_stat,
        PledgeStat,
        read_pledge_stat_year,
        read_pledge_stat_range,
        stage_pledge_stat,
        publish_pledge_stat
    );

    partitioned_table_methods!(
        fund_share,
        FundShare,
        read_fund_share_year,
        read_fund_share_range,
        stage_fund_share,
        publish_fund_share,
        visit_fund_share_columns
    );

    pub fn read_future_contract(&self) -> Result<Vec<FutureContract>, StoreError> {
        let manifest = self.read_manifest()?;
        let entry = manifest
            .tables
            .future_contract
            .ok_or_else(|| missing_table(FUTURE_CONTRACT_TABLE_STEM))?;
        let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_future_contract_parquet(&path)
    }

    pub fn stage_future_contract(
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        rows: &[FutureContract],
    ) -> Result<(), StoreError> {
        validate_future_contract_table(rows)?;
        manifest.tables.future_contract = Some(session.stage_file(
            DATA_DIR,
            FUTURE_CONTRACT_TABLE_STEM,
            rows.len() as u64,
            |p| write_future_contract_parquet(p, rows),
        )?);
        Ok(())
    }

    pub fn publish_future_contract(&self, rows: &[FutureContract]) -> Result<Manifest, StoreError> {
        let mut session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        Self::stage_future_contract(&mut session, &mut manifest, rows)?;
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit(manifest)
    }

    pub fn read_future_dominant(&self) -> Result<Vec<FutureDominant>, StoreError> {
        let manifest = self.read_manifest()?;
        let entry = manifest
            .tables
            .future_dominant
            .ok_or_else(|| missing_table(FUTURE_DOMINANT_TABLE_STEM))?;
        let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_future_dominant_parquet(&path)
    }

    pub fn stage_future_dominant(
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        rows: &[FutureDominant],
    ) -> Result<(), StoreError> {
        validate_future_dominant_table(rows)?;
        manifest.tables.future_dominant = Some(session.stage_file(
            DATA_DIR,
            FUTURE_DOMINANT_TABLE_STEM,
            rows.len() as u64,
            |p| write_future_dominant_parquet(p, rows),
        )?);
        Ok(())
    }

    pub fn publish_future_dominant(&self, rows: &[FutureDominant]) -> Result<Manifest, StoreError> {
        let mut session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        Self::stage_future_dominant(&mut session, &mut manifest, rows)?;
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit(manifest)
    }

    pub fn read_future_daily_bar_year(&self, year: i32) -> Result<Vec<FutureDailyBar>, StoreError> {
        self.read_future_daily_bar_range(year, year)
    }

    pub fn read_future_daily_bar_range(
        &self,
        start_year: i32,
        end_year: i32,
    ) -> Result<Vec<FutureDailyBar>, StoreError> {
        let manifest = self.read_manifest()?;
        let table = manifest
            .tables
            .future_daily_bar
            .as_ref()
            .ok_or_else(|| missing_table(FUTURE_DAILY_BAR_TABLE_STEM))?;
        table.validate_partitions(FUTURE_DAILY_BAR_TABLE_STEM)?;
        let mut out = Vec::new();
        for part in table
            .partitions
            .iter()
            .filter(|p| (start_year..=end_year).contains(&p.year))
        {
            let path = self.ensure_and_verify_file(&part.path, part.byte_size, &part.sha256)?;
            let rows = read_future_daily_bar_parquet(&path)?;
            validate_future_daily_bar_partition(part.year, &rows)?;
            out.extend(rows);
        }
        Ok(out)
    }

    pub fn stage_future_daily_bar(
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        rows_by_year: &BTreeMap<i32, Vec<FutureDailyBar>>,
    ) -> Result<(), StoreError> {
        let mut partitions = Vec::with_capacity(rows_by_year.len());
        let mut total_rows = 0u64;
        let mut latest_date: Option<TradeDate> = None;
        for (&year, rows) in rows_by_year {
            validate_future_daily_bar_partition(year, rows)?;
            if let Some(last) = rows.last() {
                latest_date = Some(latest_date.map_or(last.trade_date, |d| d.max(last.trade_date)));
            }
            let entry = session.stage_file(
                FUTURE_DAILY_BAR_DIR,
                &year.to_string(),
                rows.len() as u64,
                |p| write_future_daily_bar_parquet(p, rows),
            )?;
            total_rows += entry.row_count;
            partitions.push(YearPartition {
                year,
                path: entry.path,
                row_count: entry.row_count,
                byte_size: entry.byte_size,
                sha256: entry.sha256,
            });
        }
        manifest.tables.future_daily_bar = Some(PartitionedTableManifest {
            row_count: total_rows,
            partitions,
            latest_trade_date: latest_date.map(|d| d.to_string()),
        });
        Ok(())
    }

    pub fn publish_future_daily_bar(
        &self,
        rows_by_year: &BTreeMap<i32, Vec<FutureDailyBar>>,
    ) -> Result<Manifest, StoreError> {
        let mut session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        Self::stage_future_daily_bar(&mut session, &mut manifest, rows_by_year)?;
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit(manifest)
    }

    /// Compute maxima for required Date32 columns in bounded batches, in caller order.
    /// Keep the normal file integrity check even when projecting a subset of columns.
    pub fn latest_dates<const N: usize>(
        &self,
        entry: &TableEntry,
        names: [&str; N],
    ) -> Result<[Option<TradeDate>; N], StoreError> {
        use arrow_array::{Array, Date32Array};
        let opened = self.open_verified_file(&entry.path, entry.byte_size, &entry.sha256)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(opened.file)?;
        let indices = names
            .iter()
            .map(|name| {
                builder.schema().index_of(name).map_err(|_| {
                    StoreError::InvariantViolation(format!(
                        "missing date column {name} in {}",
                        entry.path
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let projection = ProjectionMask::roots(builder.parquet_schema(), indices);
        let reader = builder
            .with_projection(projection)
            .with_batch_size(8192)
            .build()?;
        let mut maxima = [None; N];
        let mut count = 0;
        for batch in reader {
            let batch = batch?;
            count += batch.num_rows() as u64;
            for (name, latest) in names.iter().zip(&mut maxima) {
                let dates = crate::security_info::column::<Date32Array>(&batch, name)?;
                if dates.null_count() != 0 {
                    return Err(StoreError::InvariantViolation(format!(
                        "null date in {name}"
                    )));
                }
                if let Some(&days) = dates.values().iter().max() {
                    *latest = (*latest).max(Some(TradeDate::from_days_since_epoch(days)?));
                }
            }
        }
        if count != entry.row_count {
            return Err(StoreError::InvariantViolation(format!(
                "{} row_count {} != {count}",
                entry.path, entry.row_count
            )));
        }
        Ok(maxima)
    }

    fn visit_partitioned_columns(
        &self,
        name: &str,
        partitions: &[YearPartition],
        years: std::ops::RangeInclusive<i32>,
        columns: &[&str],
        mut visitor: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let mut required = vec!["security_id", "trade_date"];
        for &column in columns {
            if !required.contains(&column) {
                required.push(column);
            }
        }
        for part in partitions.iter().filter(|part| years.contains(&part.year)) {
            let opened = self.open_verified_file(&part.path, part.byte_size, &part.sha256)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(opened.file)?;
            let indices = required
                .iter()
                .map(|col| {
                    builder.schema().index_of(col).map_err(|_| {
                        StoreError::InvariantViolation(format!(
                            "missing column '{col}' in table '{}' ({})",
                            name, part.path
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let projection = ProjectionMask::roots(builder.parquet_schema(), indices);
            let reader = builder
                .with_projection(projection)
                .with_batch_size(65_536)
                .build()?;
            let mut row_count = 0;
            for batch in reader {
                let batch = batch?;
                row_count += batch.num_rows() as u64;
                visitor(&batch)?;
            }
            if row_count != part.row_count {
                return Err(StoreError::InvariantViolation(format!(
                    "{} row_count for {} expected {}, found {row_count}",
                    name, part.path, part.row_count
                )));
            }
        }
        Ok(())
    }

    fn read_dataset_years<T: PartitionedDataset>(
        &self,
        table: &PartitionedTableManifest,
        years: std::ops::RangeInclusive<i32>,
    ) -> Result<Vec<T>, StoreError> {
        table.validate_partitions(T::NAME)?;
        let mut rows = Vec::new();
        for part in table
            .partitions
            .iter()
            .filter(|part| years.contains(&part.year))
        {
            let path = self.ensure_and_verify_file(&part.path, part.byte_size, &part.sha256)?;
            rows.extend(read_dataset_partition_at::<T>(&path, part)?);
        }
        Ok(rows)
    }

    fn table_references(
        &self,
        manifest: &Manifest,
    ) -> Result<(TradingCalendar, Vec<SecurityInfo>), StoreError> {
        let calendar = self.read_calendar_from_manifest(manifest)?;
        let latest = manifest.latest_trade_date()?;
        if calendar.last() != latest {
            return Err(StoreError::InvariantViolation(format!(
                "trading_calendar last date {} != manifest latest_trade_date {latest}",
                calendar.last()
            )));
        }
        Ok((calendar, self.read_security_from_manifest(manifest)?))
    }

    fn publish_with_refs(
        &self,
        stage: impl FnOnce(
            &mut PublishSession<'_>,
            &mut Manifest,
            &TradingCalendar,
            &[SecurityInfo],
        ) -> Result<(), StoreError>,
    ) -> Result<Manifest, StoreError> {
        let mut session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        let (calendar, securities) = self.table_references(&manifest)?;
        stage(&mut session, &mut manifest, &calendar, &securities)?;
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit(manifest)
    }

    referenced_table_methods!(
        index_daily_bar,
        IndexDailyBar,
        INDEX_DAILY_BAR_TABLE_STEM,
        read_index_daily_bar,
        verify_index_daily_bar,
        publish_index_daily_bar,
        read_index_daily_bar_parquet,
        write_index_daily_bar_parquet,
        validate_index_daily_bars_against_refs,
        stage_bars
    );
    referenced_table_methods!(
        index_constituent,
        IndexConstituent,
        INDEX_CONSTITUENT_TABLE_STEM,
        read_index_constituent,
        verify_index_constituent,
        publish_index_constituent,
        read_index_constituent_parquet,
        write_index_constituent_parquet,
        validate_index_constituents_against_refs,
        stage_constituents
    );

    /// Read only published index metadata. Never reconstruct it from price or member history.
    pub fn published_index_info(&self, manifest: &Manifest) -> Result<Vec<IndexInfo>, StoreError> {
        let Some(entry) = &manifest.tables.index_info else {
            return Ok(Vec::new());
        };
        let path = self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_index_info_parquet(&path)
    }

    pub fn read_index_info(&self) -> Result<Vec<IndexInfo>, StoreError> {
        let manifest = self.read_manifest()?;
        let t = &manifest.tables;
        if t.index_info.is_some() {
            return self.published_index_info(&manifest);
        }
        let securities = self.read_security_from_manifest(&manifest)?;
        let path = |entry: &TableEntry| {
            self.ensure_and_verify_file(&entry.path, entry.byte_size, &entry.sha256)
        };
        let bars = t
            .index_daily_bar
            .as_ref()
            .map(|e| read_index_daily_bar_parquet(&path(e)?))
            .transpose()?
            .unwrap_or_default();
        let members = t
            .index_constituent
            .as_ref()
            .map(|e| read_index_constituent_parquet(&path(e)?))
            .transpose()?
            .unwrap_or_default();
        Ok(index_metadata(&securities, &bars, &members))
    }

    pub fn verify_index_info(&self) -> Result<Vec<IndexInfo>, StoreError> {
        let manifest = self.verify_manifest_files()?;
        let t = &manifest.tables;
        let securities = self.read_security_from_manifest(&manifest)?;
        let bars = t
            .index_daily_bar
            .as_ref()
            .map(|e| read_index_daily_bar_parquet(&self.root.join(&e.path)))
            .transpose()?
            .unwrap_or_default();
        let members = t
            .index_constituent
            .as_ref()
            .map(|e| read_index_constituent_parquet(&self.root.join(&e.path)))
            .transpose()?
            .unwrap_or_default();
        let expected = index_metadata(&securities, &bars, &members);
        if let Some(entry) = &t.index_info {
            let rows = read_index_info_parquet(&self.root.join(&entry.path))?;
            if rows.len() as u64 != entry.row_count {
                return Err(StoreError::InvariantViolation(format!(
                    "{INDEX_INFO_TABLE_STEM} row_count {} != {}",
                    rows.len(),
                    entry.row_count
                )));
            }
            if rows != expected {
                return Err(StoreError::InvariantViolation(format!(
                    "{INDEX_INFO_TABLE_STEM} metadata differs from snapshot"
                )));
            }
            return Ok(rows);
        }
        Ok(expected)
    }

    pub fn publish_index_tables(
        &self,
        bars: &[IndexDailyBar],
        constituents: &[IndexConstituent],
    ) -> Result<Manifest, StoreError> {
        self.publish_index_snapshot(None, &[], bars, constituents)
    }

    pub fn publish_index_snapshot(
        &self,
        previous: Option<&Manifest>,
        listings: &[SecurityInfo],
        bars: &[IndexDailyBar],
        constituents: &[IndexConstituent],
    ) -> Result<Manifest, StoreError> {
        self.publish_with_refs(|session, manifest, calendar, securities| {
            if previous.is_some_and(|previous| previous != manifest) {
                return Err(StoreError::InvariantViolation(
                    "snapshot changed during index build".into(),
                ));
            }
            let mut expanded;
            let securities = if listings.is_empty() {
                securities
            } else {
                if listings
                    .iter()
                    .any(|s| s.security_type != qsuite_core::SecurityType::Index)
                {
                    return Err(StoreError::InvariantViolation(
                        "expected index listings".into(),
                    ));
                }
                expanded = securities.to_vec();
                expanded.extend_from_slice(listings);
                expanded.sort_by_key(|s| s.security_id);
                validate_security_info_table(&expanded)?;
                manifest.tables.security_info = Some(session.stage_file(
                    DATA_DIR,
                    SECURITY_INFO_TABLE_STEM,
                    expanded.len() as u64,
                    |path| write_security_info_parquet(path, &expanded),
                )?);
                expanded.as_slice()
            };
            if !bars.is_empty() {
                Self::stage_bars(session, manifest, calendar, securities, bars)?;
            }
            if !constituents.is_empty() {
                Self::stage_constituents(session, manifest, calendar, securities, constituents)?;
            }
            Ok(())
        })
    }
}

fn validate_lock_file(path: &Path) -> Result<bool, StoreError> {
    match optional_metadata(path)? {
        None => Ok(false),
        Some(meta) if meta.is_file() => Ok(true),
        Some(_) => Err(StoreError::InvariantViolation(format!(
            "market lock must be a regular file: {}",
            path.display()
        ))),
    }
}

fn lock_file(
    file: File,
    path: PathBuf,
    try_lock: impl FnOnce(&File) -> Result<(), TryLockError>,
) -> Result<MarketLock, StoreError> {
    if !file.metadata()?.is_file() {
        return Err(StoreError::InvariantViolation(format!(
            "market lock must be a regular file: {}",
            path.display()
        )));
    }
    match try_lock(&file) {
        Ok(()) => Ok(MarketLock(file)),
        Err(TryLockError::WouldBlock) => Err(StoreError::LockBusy(path)),
        Err(TryLockError::Error(e)) => Err(StoreError::Io(e)),
    }
}

pub(crate) struct MarketLock(File);

impl Drop for MarketLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Staged write transaction that commits by single atomic `rename` of `manifest.json`.
pub struct PublishSession<'a> {
    store: &'a DataStore,
    _lock: MarketLock,
    staging_dir: PathBuf,
    staged: Vec<(PathBuf, PathBuf, String)>,
    committed: bool,
}

impl<'a> PublishSession<'a> {
    fn stage_dataset<T: PartitionedDataset>(
        &mut self,
        calendar: &TradingCalendar,
        securities: &[SecurityInfo],
        rows_by_year: &BTreeMap<i32, Vec<T>>,
    ) -> Result<PartitionedTableManifest, StoreError> {
        let securities = SecurityReferences::new(securities);
        let mut partitions = Vec::new();
        let mut latest = None;
        for (&year, rows) in rows_by_year {
            validate_year(year, rows)?;
            validate_partitioned_refs(rows, calendar, &securities, calendar.last())?;
            latest = latest.max(rows.iter().map(|row| row.key().1).max());
            let entry =
                self.stage_file(T::DIR, &format!("{year:04}"), rows.len() as u64, |path| {
                    T::write(path, rows)
                })?;
            partitions.push(YearPartition {
                year,
                path: entry.path,
                row_count: entry.row_count,
                byte_size: entry.byte_size,
                sha256: entry.sha256,
            });
        }
        Ok(PartitionedTableManifest {
            row_count: partitions.iter().map(|part| part.row_count).sum(),
            partitions,
            latest_trade_date: latest.map(|date| date.to_string()),
        })
    }

    /// Resolves a candidate table file to its staged path when staged in this session,
    /// or to the verified existing file under `<data_root>`.
    pub fn resolve_staged_or_stored_path(
        &self,
        rel: &str,
        expected_size: u64,
        expected_sha256: &str,
    ) -> Result<PathBuf, StoreError> {
        let target = self.store.root.join(rel);
        if let Some((staged_path, _, _)) = self
            .staged
            .iter()
            .rev()
            .find(|(_, p, sha)| *p == target && sha == expected_sha256)
        {
            return Ok(staged_path.clone());
        }
        verify_file_integrity(&self.store.root, rel, expected_size, expected_sha256)?;
        Ok(target)
    }

    /// Reads the trading calendar from the candidate manifest (preferring staged files).
    pub fn read_calendar(&self, manifest: &Manifest) -> Result<TradingCalendar, StoreError> {
        let entry = manifest.tables.trading_calendar.as_ref().ok_or_else(|| {
            StoreError::InvariantViolation("trading_calendar missing from manifest".into())
        })?;
        let path =
            self.resolve_staged_or_stored_path(&entry.path, entry.byte_size, &entry.sha256)?;
        read_trading_calendar_parquet(&path)
    }

    /// Reads security metadata from the candidate manifest (preferring staged files).
    pub fn read_securities(&self, manifest: &Manifest) -> Result<Vec<SecurityInfo>, StoreError> {
        let entry = security_info_entry(manifest)?;
        let path =
            self.resolve_staged_or_stored_path(&entry.path, entry.byte_size, &entry.sha256)?;
        read_security_info_parquet(&path)
    }

    pub(crate) fn checked_calendar(
        &self,
        manifest: &Manifest,
    ) -> Result<TradingCalendar, StoreError> {
        let calendar = self.read_calendar(manifest)?;
        let latest = manifest.latest_trade_date()?;
        if calendar.last() != latest {
            return Err(StoreError::InvariantViolation(format!(
                "trading_calendar last date {} != manifest latest_trade_date {latest}",
                calendar.last()
            )));
        }
        Ok(calendar)
    }

    /// Reads calendar and security references from the candidate manifest (preferring staged files).
    pub fn table_references(
        &self,
        manifest: &Manifest,
    ) -> Result<(TradingCalendar, Vec<SecurityInfo>), StoreError> {
        Ok((
            self.checked_calendar(manifest)?,
            self.read_securities(manifest)?,
        ))
    }

    /// Writes a candidate Parquet artifact into `.staging/`, hashes it, and prepares its immutable target.
    pub fn stage_file(
        &mut self,
        rel_dir: &str,
        stem: &str,
        row_count: u64,
        writer: impl FnOnce(&Path) -> Result<(), StoreError>,
    ) -> Result<TableEntry, StoreError> {
        let staged_path = self
            .staging_dir
            .join(format!("{stem}.{}.parquet", self.staged.len()));
        writer(&staged_path)?;
        let (byte_size, sha256) = hash_and_size_file(&staged_path)?;
        let mut rel_path = immutable_rel_path(rel_dir, stem, &sha256);
        let mut target_path = self.store.root.join(&rel_path);
        // Guard against short-hash collision: never overwrite differing content.
        let staged_collision = self
            .staged
            .iter()
            .any(|(_, p, s)| *p == target_path && *s != sha256);
        let disk_collision = target_path.is_file() && hash_and_size_file(&target_path)?.1 != sha256;
        if staged_collision || disk_collision {
            rel_path = format!("{rel_dir}/{stem}.{sha256}.parquet");
            target_path = self.store.root.join(&rel_path);
        }
        self.staged.push((staged_path, target_path, sha256.clone()));
        Ok(TableEntry {
            path: rel_path,
            row_count,
            byte_size,
            sha256,
        })
    }

    /// Moves immutable Parquet files into `data/` without overwriting, then atomically switches `manifest.json`.
    pub fn commit(self, manifest: Manifest) -> Result<Manifest, StoreError> {
        self.commit_checked(manifest, |_| Ok(()))
    }

    fn sync_indexes(&mut self, manifest: &mut Manifest) -> Result<(), StoreError> {
        let t = &mut manifest.tables;
        let (Some(cal), Some(sec)) = (&t.trading_calendar, &t.security_info) else {
            return Ok(());
        };
        let staged = |entry: &TableEntry| {
            let target = self.store.root.join(&entry.path);
            self.staged
                .iter()
                .find(|(_, p, _)| *p == target)
                .map(|(path, _, _)| path.clone())
        };
        if ![
            Some(cal),
            Some(sec),
            t.index_daily_bar.as_ref(),
            t.index_constituent.as_ref(),
            t.index_weight.as_ref(),
        ]
        .into_iter()
        .flatten()
        .any(|entry| staged(entry).is_some())
        {
            return Ok(());
        }
        let path = |entry: &TableEntry| {
            if let Some(path) = staged(entry) {
                return Ok(path);
            }
            verify_file_integrity(
                &self.store.root,
                &entry.path,
                entry.byte_size,
                &entry.sha256,
            )?;
            Ok::<_, StoreError>(self.store.root.join(&entry.path))
        };
        let securities = read_security_info_parquet(&path(sec)?)?;
        let calendar = read_trading_calendar_parquet(&path(cal)?)?;
        let bars = t
            .index_daily_bar
            .as_ref()
            .map(|e| read_index_daily_bar_parquet(&path(e)?))
            .transpose()?
            .unwrap_or_default();
        let members = t
            .index_constituent
            .as_ref()
            .map(|e| read_index_constituent_parquet(&path(e)?))
            .transpose()?
            .unwrap_or_default();
        if staged(cal).is_some() && !bars.is_empty() {
            validate_index_daily_bars_against_refs(&bars, &calendar, &securities)?;
        }
        let weights = t
            .index_weight
            .as_ref()
            .map(|e| read_index_weight_parquet(&path(e)?))
            .transpose()?
            .unwrap_or_default();
        let derived = derive_members(&calendar, &securities, &members, &weights);
        if derived == members && staged(cal).is_some() && !members.is_empty() {
            validate_index_constituents_against_refs(&members, &calendar, &securities)?;
        }
        if derived != members {
            if let Some(old) = t.index_constituent.take() {
                self.staged
                    .retain(|(_, target, _)| *target != self.store.root.join(&old.path));
            }
            if !derived.is_empty() {
                DataStore::stage_constituents(self, manifest, &calendar, &securities, &derived)?;
            }
        }
        let info = index_metadata(&securities, &bars, &derived);
        manifest.tables.index_info = if info.is_empty() {
            None
        } else {
            Some(
                self.stage_file(DATA_DIR, INDEX_INFO_TABLE_STEM, info.len() as u64, |p| {
                    write_index_info_parquet(p, &info)
                })?,
            )
        };
        Ok(())
    }

    pub fn commit_checked(
        mut self,
        mut manifest: Manifest,
        validate: impl FnOnce(&Manifest) -> Result<(), StoreError>,
    ) -> Result<Manifest, StoreError> {
        manifest.validate_header()?;
        // Compare against the live revision under the publish lock, including
        // manifest-only restores. Reject before moving any candidate files.
        if optional_metadata(&self.store.manifest_path())?.is_some() {
            self.check_industry_coverage(&self.store.read_manifest()?, &manifest)?;
        }
        self.sync_indexes(&mut manifest)?;
        for (staged_path, target_path, sha256) in &self.staged {
            if let Some(parent) = target_path.parent() {
                fs::create_dir_all(parent)?;
            }
            if target_path.is_file() {
                if hash_and_size_file(target_path)?.1 == *sha256 {
                    fs::remove_file(staged_path)?;
                } else {
                    return Err(StoreError::IntegrityMismatch {
                        path: target_path.display().to_string(),
                        detail: "refusing to overwrite existing immutable Parquet with differing SHA-256".into(),
                    });
                }
            } else {
                fs::rename(staged_path, target_path)?;
                if let Some(parent) = target_path.parent() {
                    sync_dir(parent)?;
                }
            }
        }
        validate_publish_references(self.store.root(), &manifest)?;
        validate(&manifest)?;
        let mut json = serde_json::to_vec_pretty(&manifest)?;
        json.push(b'\n');
        archive_previous_manifest(self.store, &json)?;
        write_manifest_atomic(&self.store.manifest_path(), &json)?;
        self.committed = true;
        let _ = fs::remove_dir_all(&self.staging_dir);
        Ok(manifest)
    }
}

pub(crate) fn write_manifest_atomic(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    atomic_write_bytes(path, bytes).map_err(|err| match err {
        StorageError::Io { source, .. } => StoreError::Io(source),
        other => StoreError::Io(std::io::Error::other(other)),
    })
}

impl Drop for PublishSession<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = fs::remove_dir_all(&self.staging_dir);
        }
    }
}

use crate::{DailyBarManifest, YearPartition, market::*};
use qsuite_core::{CorporateAction, DailyBar};
use std::collections::BTreeMap;

pub(crate) fn read_dataset_partition<T: PartitionedDataset>(
    root: &Path,
    part: &YearPartition,
) -> Result<Vec<T>, StoreError> {
    read_dataset_partition_at::<T>(&root.join(&part.path), part)
}

pub(crate) fn read_dataset_partition_at<T: PartitionedDataset>(
    path: &Path,
    part: &YearPartition,
) -> Result<Vec<T>, StoreError> {
    let rows = T::read(path)?;
    validate_year(part.year, &rows)?;
    if rows.len() as u64 != part.row_count {
        return Err(StoreError::InvariantViolation(format!(
            "{} row_count for {} expected {}, found {}",
            T::NAME,
            part.path,
            part.row_count,
            rows.len()
        )));
    }
    Ok(rows)
}

pub(crate) fn daily_manifest(manifest: &Manifest) -> Result<&DailyBarManifest, StoreError> {
    let daily = manifest
        .tables
        .daily_bar
        .as_ref()
        .ok_or_else(|| missing_table(DAILY_BAR_TABLE_STEM))?;
    if !daily
        .partitions
        .iter()
        .map(|p| p.year)
        .is_sorted_by(|a, b| a < b)
        || daily
            .partitions
            .iter()
            .try_fold(0u64, |sum, p| sum.checked_add(p.row_count))
            != Some(daily.row_count)
    {
        return Err(StoreError::InvariantViolation(
            "invalid daily_bar partition metadata".into(),
        ));
    }
    Ok(daily)
}
impl DataStore {
    referenced_table_methods!(
        corporate_action,
        CorporateAction,
        CORPORATE_ACTION_TABLE_STEM,
        read_corporate_action,
        verify_corporate_action,
        publish_corporate_action,
        read_corporate_action_parquet,
        write_corporate_action_parquet,
        validate_corporate_actions_against_refs,
        stage_actions
    );

    fn read_partition(&self, p: &YearPartition) -> Result<Vec<DailyBar>, StoreError> {
        let path = self.ensure_and_verify_file(&p.path, p.byte_size, &p.sha256)?;
        let rows = read_bar_partition(&path, p.year)?;
        if rows.len() as u64 != p.row_count {
            return Err(StoreError::InvariantViolation(format!(
                "daily_bar row count mismatch for {}",
                p.year
            )));
        }
        Ok(rows)
    }
    pub fn read_daily_bar_year(&self, year: i32) -> Result<Vec<DailyBar>, StoreError> {
        let manifest = self.read_manifest()?;
        let partitions = &daily_manifest(&manifest)?.partitions;
        partitions
            .iter()
            .find(|p| p.year == year)
            .map_or_else(|| Ok(Vec::new()), |p| self.read_partition(p))
    }
    pub fn read_daily_bar_range(
        &self,
        start_year: i32,
        end_year: i32,
    ) -> Result<Vec<DailyBar>, StoreError> {
        let manifest = self.read_manifest()?;
        let mut rows = Vec::new();
        for p in &daily_manifest(&manifest)?.partitions {
            if (start_year..=end_year).contains(&p.year) {
                rows.extend(self.read_partition(p)?);
            }
        }
        Ok(rows)
    }
    pub fn visit_daily_bar_columns(
        &self,
        start_year: i32,
        end_year: i32,
        columns: &[&str],
        visitor: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let manifest = self.read_manifest()?;
        self.visit_partitioned_columns(
            DAILY_BAR_TABLE_STEM,
            &daily_manifest(&manifest)?.partitions,
            start_year..=end_year,
            columns,
            visitor,
        )
    }
    pub fn scan_daily_bar_range(
        &self,
        start_year: i32,
        end_year: i32,
        mut on_batch: impl FnMut(RawDailyBarBatch<'_>) -> Result<(), StoreError>,
    ) -> Result<usize, StoreError> {
        let manifest = self.read_manifest()?;
        let mut total = 0;
        for p in &daily_manifest(&manifest)?.partitions {
            if !(start_year..=end_year).contains(&p.year) {
                continue;
            }
            let path = if let Some(resolver) = &self.resolver {
                resolver.ensure_file(&self.root, &p.path, p.byte_size, &p.sha256)?
            } else {
                self.root.join(&p.path)
            };
            let size = match fs::metadata(&path) {
                Ok(meta) if meta.is_file() => meta.len(),
                Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
                _ => {
                    return Err(StoreError::IntegrityMismatch {
                        path: p.path.clone(),
                        detail: "file missing".into(),
                    });
                }
            };
            if size != p.byte_size {
                return Err(StoreError::IntegrityMismatch {
                    path: p.path.clone(),
                    detail: format!("byte_size {size} != expected {}", p.byte_size),
                });
            }
            let rows = scan_daily_bar_parquet(&path, &mut on_batch)?;
            if rows != p.row_count {
                return Err(StoreError::InvariantViolation(format!(
                    "daily_bar row count mismatch for {}",
                    p.year
                )));
            }
            total += rows;
        }
        usize::try_from(total)
            .map_err(|_| StoreError::InvariantViolation("daily_bar row count overflow".into()))
    }
    pub fn verify_daily_bar(&self) -> Result<Vec<DailyBar>, StoreError> {
        self.verify_daily_bar_with_progress(|_, _, _, _| {})
    }
    pub fn verify_daily_bar_with_progress(
        &self,
        mut on_partition: impl FnMut(usize, usize, i32, u64),
    ) -> Result<Vec<DailyBar>, StoreError> {
        let manifest = self.read_manifest()?;
        let (calendar, securities) = self.table_references(&manifest)?;
        let partitions = &daily_manifest(&manifest)?.partitions;
        let total = partitions.len();
        let mut rows = Vec::new();
        for (idx, p) in partitions.iter().enumerate() {
            let partition = self.read_partition(p)?;
            validate_daily_bars_against_refs(&partition, &calendar, &securities)?;
            on_partition(idx + 1, total, p.year, p.row_count);
            rows.extend(partition);
        }
        Ok(rows)
    }
    pub fn publish_market_tables(
        &self,
        actions: &[CorporateAction],
        bars_by_year: &BTreeMap<i32, Vec<DailyBar>>,
        force_full_rebuild: bool,
    ) -> Result<Manifest, StoreError> {
        self.publish_market_tables_from_snapshot(
            &self.read_manifest()?,
            actions,
            bars_by_year,
            force_full_rebuild,
        )
    }

    pub fn publish_market_tables_from_snapshot(
        &self,
        previous: &Manifest,
        actions: &[CorporateAction],
        bars_by_year: &BTreeMap<i32, Vec<DailyBar>>,
        force_full_rebuild: bool,
    ) -> Result<Manifest, StoreError> {
        self.publish_market_tables_from_snapshot_with_progress(
            previous,
            actions,
            bars_by_year,
            force_full_rebuild,
            |_| {},
        )
    }

    pub fn publish_market_tables_from_snapshot_with_progress(
        &self,
        previous: &Manifest,
        actions: &[CorporateAction],
        bars_by_year: &BTreeMap<i32, Vec<DailyBar>>,
        force_full_rebuild: bool,
        mut on_stage: impl FnMut(&str),
    ) -> Result<Manifest, StoreError> {
        self.publish_with_refs(|session, manifest, calendar, securities| {
            if manifest != previous {
                return Err(StoreError::InvariantViolation(
                    "snapshot changed during market build".into(),
                ));
            }
            on_stage(&format!("corporate_action (rows={})", actions.len()));
            Self::stage_actions(session, manifest, calendar, securities, actions)?;
            self.stage_partitions(
                session,
                manifest,
                calendar,
                securities,
                bars_by_year,
                force_full_rebuild,
                &mut on_stage,
            )
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_partitions(
        &self,
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        calendar: &TradingCalendar,
        securities: &[SecurityInfo],
        bars_by_year: &BTreeMap<i32, Vec<DailyBar>>,
        force_full_rebuild: bool,
        on_stage: &mut dyn FnMut(&str),
    ) -> Result<(), StoreError> {
        let mut parts = BTreeMap::new();
        let stage = |session: &mut PublishSession<'_>,
                     year,
                     rows: &[DailyBar],
                     on_stage: &mut dyn FnMut(&str)|
         -> Result<YearPartition, StoreError> {
            on_stage(&format!("daily_bar/{year} (rows={})", rows.len()));
            validate_daily_bars_against_refs(rows, calendar, securities)?;
            let e = session.stage_file(
                DAILY_BAR_DIR,
                &format!("{year:04}"),
                rows.len() as u64,
                |p| write_daily_bar_parquet(p, year, rows),
            )?;
            Ok(YearPartition {
                year,
                path: e.path,
                byte_size: e.byte_size,
                sha256: e.sha256,
                row_count: e.row_count,
            })
        };
        if !force_full_rebuild && manifest.tables.daily_bar.is_some() {
            for p in &daily_manifest(manifest)?.partitions {
                if bars_by_year.contains_key(&p.year) {
                    continue;
                }
                let part = if p.year < calendar.last().year() {
                    self.ensure_and_verify_file(&p.path, p.byte_size, &p.sha256)?;
                    on_stage(&format!(
                        "daily_bar/{} (frozen, rows={})",
                        p.year, p.row_count
                    ));
                    p.clone()
                } else {
                    stage(session, p.year, &self.read_partition(p)?, on_stage)?
                };
                parts.insert(p.year, part);
            }
        }
        for (&year, rows) in bars_by_year {
            parts.insert(year, stage(session, year, rows, on_stage)?);
        }
        manifest.tables.daily_bar = Some(DailyBarManifest {
            row_count: parts.values().map(|p| p.row_count).sum(),
            partitions: parts.into_values().collect(),
        });
        Ok(())
    }

    /// Advance the shared watermark only after every dependent table has been staged.
    pub fn publish_snapshot(
        &self,
        previous: &Manifest,
        rows: SnapshotTables<'_>,
        force: bool,
    ) -> Result<Manifest, StoreError> {
        self.publish_snapshot_with_progress(previous, rows, force, |_| {})
    }

    /// Advance the shared watermark while reporting each staging and cross-table verification phase.
    pub fn publish_snapshot_with_progress(
        &self,
        previous: &Manifest,
        rows: SnapshotTables<'_>,
        force: bool,
        on_stage: impl FnMut(&str),
    ) -> Result<Manifest, StoreError> {
        self.publish_snapshot_with_share_capital(previous, rows, None, force, on_stage)
    }

    pub fn publish_snapshot_with_share_capital(
        &self,
        previous: &Manifest,
        rows: SnapshotTables<'_>,
        share_capital: Option<&[ShareCapital]>,
        force: bool,
        on_stage: impl FnMut(&str),
    ) -> Result<Manifest, StoreError> {
        self.publish_snapshot_with_optional_tables(
            previous,
            rows,
            share_capital,
            None,
            force,
            on_stage,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn stage_snapshot_into(
        &self,
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        rows: SnapshotTables<'_>,
        share_capital: Option<&[ShareCapital]>,
        etf_nav: Option<&[EtfNav]>,
        force: bool,
        mut on_stage: impl FnMut(&str),
    ) -> Result<(), StoreError> {
        let calendar = rows.calendar;
        let securities = rows.securities;
        validate_security_info_table(securities)?;
        on_stage(&format!("trading_calendar (rows={})", calendar.len()));
        manifest.tables.trading_calendar = Some(session.stage_file(
            DATA_DIR,
            CALENDAR_TABLE_STEM,
            calendar.len() as u64,
            |p| write_trading_calendar_parquet(p, calendar),
        )?);
        on_stage(&format!("security_info (rows={})", securities.len()));
        manifest.tables.security_info = Some(session.stage_file(
            DATA_DIR,
            SECURITY_INFO_TABLE_STEM,
            securities.len() as u64,
            |p| write_security_info_parquet(p, securities),
        )?);
        if let Some(industry) = rows.industry {
            on_stage(&format!("security_industry (rows={})", industry.len()));
            Self::stage_industry(session, manifest, calendar, securities, industry)?;
        } else {
            self.validate_retained_industry(manifest, securities)?;
        }
        self.validate_retained_ownership(manifest, securities, calendar.last())?;
        if let Some(rows) = share_capital {
            on_stage(&format!("share_capital (rows={})", rows.len()));
            Self::stage_share_capital(session, manifest, calendar, securities, rows)?;
        } else {
            self.validate_retained_share_capital(manifest, securities, calendar.last())?;
        }
        if let Some(rows) = etf_nav {
            on_stage(&format!("etf_nav (rows={})", rows.len()));
            Self::stage_etf_nav(session, manifest, calendar, securities, rows)?;
        } else {
            self.validate_retained_etf_nav(manifest, calendar, securities)?;
        }
        if let Some((bars, members)) = rows.index {
            if !bars.is_empty() {
                on_stage(&format!("index_daily_bar (rows={})", bars.len()));
                Self::stage_bars(session, manifest, calendar, securities, bars)?;
            }
            if !members.is_empty() {
                on_stage(&format!("index_constituent (rows={})", members.len()));
                Self::stage_constituents(session, manifest, calendar, securities, members)?;
            }
        }
        on_stage(&format!("corporate_action (rows={})", rows.actions.len()));
        Self::stage_actions(session, manifest, calendar, securities, rows.actions)?;
        self.stage_partitions(
            session,
            manifest,
            calendar,
            securities,
            rows.bars_by_year,
            force,
            &mut on_stage,
        )?;
        manifest.latest_trade_date = calendar.last().to_string();
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        Ok(())
    }

    pub fn publish_snapshot_with_optional_tables(
        &self,
        previous: &Manifest,
        rows: SnapshotTables<'_>,
        share_capital: Option<&[ShareCapital]>,
        etf_nav: Option<&[EtfNav]>,
        force: bool,
        mut on_stage: impl FnMut(&str),
    ) -> Result<Manifest, StoreError> {
        let mut session = self.begin_publish()?;
        let mut manifest = self.read_manifest()?;
        if manifest != *previous {
            return Err(StoreError::InvariantViolation(
                "snapshot changed during build".into(),
            ));
        }
        let calendar = rows.calendar;
        let securities = rows.securities;
        self.stage_snapshot_into(
            &mut session,
            &mut manifest,
            rows,
            share_capital,
            etf_nav,
            force,
            &mut on_stage,
        )?;
        session.commit_checked(manifest, |candidate| {
            if candidate.tables.security_industry.is_some() {
                on_stage("snapshot_cross_table_verify");
                self.inspect_snapshot(candidate)?.into_checked()?;
            } else {
                self.validate_retained_tushare(candidate, calendar, securities)?;
            }
            Ok(())
        })
    }
}

pub struct SnapshotTables<'a> {
    pub calendar: &'a TradingCalendar,
    pub securities: &'a [SecurityInfo],
    pub index: Option<(&'a [IndexDailyBar], &'a [IndexConstituent])>,
    pub industry: Option<&'a [SecurityIndustry]>,
    pub actions: &'a [CorporateAction],
    pub bars_by_year: &'a BTreeMap<i32, Vec<DailyBar>>,
}

#[cfg(test)]
mod projected_tests {
    use super::*;
    use arrow_array::{Array, Decimal64Array, StringArray};
    use qsuite_core::{Decimal, RATIO_SCALE};

    #[test]
    fn daily_projection_matches_range_and_checks_missing_columns() {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let trade_date: TradeDate = "2024-01-02".parse().unwrap();
        let row = DailyBasic {
            security_id: "600000.SH".parse().unwrap(),
            trade_date,
            turnover_rate: Some(Decimal::new(5807, RATIO_SCALE)),
            turnover_rate_f: None,
            pe: None,
            pe_ttm: None,
            pb: None,
            ps: None,
            ps_ttm: None,
            dv_ratio: None,
            dv_ttm: None,
            free_share: Some(1000),
        };
        let path = "daily_basic_2024.parquet";
        let file = dir.path().join(path);
        crate::daily_basic::write_daily_basic_parquet(&file, &[row]).unwrap();
        let (byte_size, sha256) = hash_and_size_file(&file).unwrap();
        let manifest = Manifest {
            schema_version: CURRENT_SCHEMA_VERSION,
            generated_at: "2024-01-02T00:00:00Z".into(),
            calendar_start_date: CALENDAR_START_DATE.to_string(),
            latest_trade_date: trade_date.to_string(),
            tables: ManifestTables {
                daily_basic: Some(PartitionedTableManifest {
                    row_count: 1,
                    partitions: vec![YearPartition {
                        year: 2024,
                        path: path.into(),
                        row_count: 1,
                        byte_size,
                        sha256,
                    }],
                    latest_trade_date: Some(trade_date.to_string()),
                }),
                ..Default::default()
            },
        };
        fs::write(
            store.manifest_path(),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        let expected = store.read_daily_basic_range(2024, 2024).unwrap();
        let mut seen = 0;
        store
            .visit_daily_basic_columns(
                2024,
                2024,
                &["turnover_rate", "security_id", "turnover_rate"],
                |batch| {
                    assert_eq!(batch.num_columns(), 3);
                    assert!(batch.column_by_name("free_share").is_none());
                    let ids = batch
                        .column_by_name("security_id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    let dates = batch
                        .column_by_name("trade_date")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<arrow_array::Date32Array>()
                        .unwrap();
                    let rates = batch
                        .column_by_name("turnover_rate")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Decimal64Array>()
                        .unwrap();
                    for index in 0..batch.num_rows() {
                        let row = &expected[seen];
                        assert!(rates.is_valid(index));
                        assert_eq!(ids.value(index), row.security_id.to_string());
                        assert_eq!(dates.value(index), row.trade_date.days_since_epoch());
                        assert_eq!(
                            qsuite_core::from_scaled_i64(rates.value(index), RATIO_SCALE).unwrap(),
                            row.turnover_rate.unwrap(),
                        );
                        seen += 1;
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(seen, expected.len());
        store
            .visit_daily_basic_columns(2023, 2023, &[], |_| unreachable!())
            .unwrap();
        assert!(matches!(
            store.visit_daily_basic_columns(2024, 2024, &["unknown"], |_| unreachable!()),
            Err(StoreError::InvariantViolation(message))
                if message == format!("missing column 'unknown' in table 'daily_basic' ({path})")
        ));
        assert!(matches!(
            store.visit_margin_trading_columns(2024, 2024, &[], |_| unreachable!()),
            Err(StoreError::InvariantViolation(message)) if message == "margin_trading missing from manifest"
        ));
    }
}
