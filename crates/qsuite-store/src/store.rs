use std::collections::HashSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use chrono::Utc;
use qsuite_core::{
    CALENDAR_START_DATE, EtfNav, SecurityInfo, ShareCapital, TradeDate, TradingCalendar,
};
use qsuite_storage::{StorageError, fs::atomic_write_bytes};

use crate::calendar::{
    CALENDAR_TABLE_STEM, read_trading_calendar_parquet, validate_trading_calendar,
    write_trading_calendar_parquet,
};
use crate::error::StoreError;
use crate::etf_nav::*;
use crate::index::*;
use crate::industry::*;
use crate::manifest::{
    CURRENT_SCHEMA_VERSION, Manifest, ManifestTables, TableEntry, hash_and_size_file,
    immutable_rel_path,
};
use qsuite_core::SecurityIndustry;
use qsuite_core::{IndexConstituent, IndexDailyBar};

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
const PARQUET_EXT: &str = "parquet";

static RUN_SEQ: AtomicU64 = AtomicU64::new(0);

/// Summary of files reclaimed by [`DataStore::gc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcReport {
    pub removed_files: usize,
    pub reclaimed_bytes: u64,
}

/// Handle to a `<data_root>` directory managing atomic snapshot reads, writes, and GC.
#[derive(Debug, Clone)]
pub struct DataStore {
    root: PathBuf,
}

fn sync_dir(dir: &Path) -> Result<(), StoreError> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn verify_file_integrity(
    root: &Path,
    rel_path: &str,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<(), StoreError> {
    let abs = root.join(rel_path);
    if !abs.is_file() {
        return Err(StoreError::IntegrityMismatch {
            path: rel_path.to_owned(),
            detail: "file missing".into(),
        });
    }
    let (actual_size, actual_sha256) = hash_and_size_file(&abs)?;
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

fn is_older_than(
    meta: &fs::Metadata,
    min_age: Duration,
    now: SystemTime,
) -> Result<bool, StoreError> {
    if min_age.is_zero() {
        return Ok(true);
    }
    let modified = meta.modified()?;
    Ok(now.duration_since(modified).unwrap_or(Duration::ZERO) >= min_age)
}

fn sweep_unreferenced_parquet(
    dir: &Path,
    referenced: &HashSet<PathBuf>,
    min_age: Duration,
    now: SystemTime,
    report: &mut GcReport,
) -> Result<(), StoreError> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some(PARQUET_EXT) {
            continue;
        }
        let meta = entry.metadata()?;
        if !meta.is_file() || referenced.contains(&path) || !is_older_than(&meta, min_age, now)? {
            continue;
        }
        fs::remove_file(&path)?;
        report.removed_files += 1;
        report.reclaimed_bytes += meta.len();
    }
    Ok(())
}

fn industry_refs(
    rows: &[SecurityIndustry],
    _: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_security_industry_against_refs(rows, securities)
}

fn share_capital_refs(
    rows: &[ShareCapital],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_share_capital_against_refs(rows, securities, calendar.last())
}

macro_rules! referenced_table_methods {
    ($field:ident, $row:ty, $stem:ident, $read:ident, $verify:ident, $publish:ident,
     $decode:ident, $write:ident, $validate:ident, $stage:ident) => {
        pub fn $read(&self) -> Result<Vec<$row>, StoreError> {
            let manifest = self.read_manifest()?;
            let entry = manifest.tables.$field.ok_or_else(|| missing_table($stem))?;
            verify_file_integrity(&self.root, &entry.path, entry.byte_size, &entry.sha256)?;
            $decode(&self.root.join(entry.path))
        }

        pub fn $verify(&self) -> Result<Vec<$row>, StoreError> {
            let manifest = self.verify_manifest_files()?;
            let entry = manifest.tables.$field.as_ref();
            let entry = entry.ok_or_else(|| missing_table($stem))?;
            let rows = $decode(&self.root.join(&entry.path))?;
            if rows.len() as u64 != entry.row_count {
                let message = format!("{} row_count {} != {}", $stem, rows.len(), entry.row_count);
                return Err(StoreError::InvariantViolation(message));
            }
            let (calendar, securities) = self.table_references(&manifest)?;
            $validate(&rows, &calendar, &securities)?;
            Ok(rows)
        }

        fn $stage(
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

fn missing_table(name: &str) -> StoreError {
    StoreError::InvariantViolation(format!("{name} missing from manifest"))
}

impl DataStore {
    /// Creates a `DataStore` handle rooted at `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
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

    fn acquire_write_lock(&self) -> Result<WriteLock, StoreError> {
        let lock_path = self.root.join(LOCK_FILE);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(WriteLock(file)),
            Err(TryLockError::WouldBlock) => Err(StoreError::LockBusy(lock_path)),
            Err(TryLockError::Error(e)) => Err(StoreError::Io(e)),
        }
    }

    /// Lock-free read and header validation of `manifest.json`.
    pub fn read_manifest(&self) -> Result<Manifest, StoreError> {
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
            verify_file_integrity(&self.root, rel_path, byte_size, sha256)?;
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

    fn read_calendar_from_manifest(
        &self,
        manifest: &Manifest,
    ) -> Result<TradingCalendar, StoreError> {
        let entry = manifest.tables.trading_calendar.as_ref().ok_or_else(|| {
            StoreError::InvariantViolation("trading_calendar missing from manifest".into())
        })?;
        verify_file_integrity(&self.root, &entry.path, entry.byte_size, &entry.sha256)?;
        read_trading_calendar_parquet(&self.root.join(&entry.path))
    }

    /// Acquires the exclusive `.lock` and opens a staged Route B publishing session.
    pub fn begin_publish(&self) -> Result<PublishSession<'_>, StoreError> {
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

    fn read_security_from_manifest(
        &self,
        manifest: &Manifest,
    ) -> Result<Vec<SecurityInfo>, StoreError> {
        let entry = security_info_entry(manifest)?;
        verify_file_integrity(&self.root, &entry.path, entry.byte_size, &entry.sha256)?;
        read_security_info_parquet(&self.root.join(&entry.path))
    }

    pub fn verify_security_info(&self) -> Result<Vec<SecurityInfo>, StoreError> {
        let manifest = self.verify_manifest_files()?;
        let entry = security_info_entry(&manifest)?;
        let rows = read_security_info_parquet(&self.root.join(&entry.path))?;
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
            verify_file_integrity(
                &self.root,
                &industry.path,
                industry.byte_size,
                &industry.sha256,
            )?;
            let existing = read_security_industry_parquet(&self.root.join(&industry.path))?;
            validate_security_industry_against_refs(&existing, securities)?;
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
            verify_file_integrity(&self.root, &entry.path, entry.byte_size, &entry.sha256)?;
            let rows = read_share_capital_parquet(&self.root.join(&entry.path))?;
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
            verify_file_integrity(&self.root, &entry.path, entry.byte_size, &entry.sha256)?;
            let rows = read_etf_nav_parquet(&self.root.join(&entry.path))?;
            validate_etf_nav_against_refs(&rows, calendar, securities)?;
        }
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

    pub fn publish_index_tables(
        &self,
        bars: &[IndexDailyBar],
        constituents: &[IndexConstituent],
    ) -> Result<Manifest, StoreError> {
        self.publish_with_refs(|session, manifest, calendar, securities| {
            Self::stage_bars(session, manifest, calendar, securities, bars)?;
            Self::stage_constituents(session, manifest, calendar, securities, constituents)
        })
    }

    /// Reclaims unreferenced immutable Parquet files and stale `.staging/` runs older than `min_age`.
    pub fn gc(&self, min_age: Duration) -> Result<GcReport, StoreError> {
        self.ensure_layout()?;
        let _lock = self.acquire_write_lock()?;
        let manifest = self.read_manifest()?;
        let referenced: HashSet<PathBuf> = manifest
            .referenced_paths()
            .into_iter()
            .map(|rel| self.root.join(rel))
            .collect();
        let now = SystemTime::now();
        let mut report = GcReport {
            removed_files: 0,
            reclaimed_bytes: 0,
        };
        sweep_unreferenced_parquet(&self.data_dir(), &referenced, min_age, now, &mut report)?;
        sweep_unreferenced_parquet(
            &self.daily_bar_dir(),
            &referenced,
            min_age,
            now,
            &mut report,
        )?;
        if self.staging_dir().exists() {
            for entry in fs::read_dir(self.staging_dir())? {
                let entry = entry?;
                let meta = entry.metadata()?;
                if meta.is_dir() && is_older_than(&meta, min_age, now)? {
                    fs::remove_dir_all(entry.path())?;
                }
            }
        }
        Ok(report)
    }
}

struct WriteLock(File);

impl Drop for WriteLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Staged write transaction that commits by single atomic `rename` of `manifest.json`.
pub struct PublishSession<'a> {
    store: &'a DataStore,
    _lock: WriteLock,
    staging_dir: PathBuf,
    staged: Vec<(PathBuf, PathBuf, String)>,
    committed: bool,
}

impl<'a> PublishSession<'a> {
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
        let rel_path = immutable_rel_path(rel_dir, stem, &sha256);
        let target_path = self.store.root.join(&rel_path);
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

    fn commit_checked(
        mut self,
        manifest: Manifest,
        validate: impl FnOnce(&Manifest) -> Result<(), StoreError>,
    ) -> Result<Manifest, StoreError> {
        manifest.validate_header()?;
        for (staged_path, target_path, sha256) in &self.staged {
            if let Some(parent) = target_path.parent() {
                fs::create_dir_all(parent)?;
            }
            if target_path.is_file() && hash_and_size_file(target_path)?.1 == *sha256 {
                fs::remove_file(staged_path)?;
            } else {
                fs::rename(staged_path, target_path)?;
                if let Some(parent) = target_path.parent() {
                    sync_dir(parent)?;
                }
            }
        }
        validate(&manifest)?;
        let mut json = serde_json::to_vec_pretty(&manifest)?;
        json.push(b'\n');
        atomic_write_bytes(&self.store.manifest_path(), &json).map_err(|err| match err {
            StorageError::Io { source, .. } => StoreError::Io(source),
            other => StoreError::Io(std::io::Error::other(other)),
        })?;
        self.committed = true;
        let _ = fs::remove_dir_all(&self.staging_dir);
        Ok(manifest)
    }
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
        verify_file_integrity(&self.root, &p.path, p.byte_size, &p.sha256)?;
        let rows = read_bar_partition(&self.root.join(&p.path), p.year)?;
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
            let path = self.root.join(&p.path);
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
                    verify_file_integrity(&self.root, &p.path, p.byte_size, &p.sha256)?;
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
            Self::stage_industry(&mut session, &mut manifest, calendar, securities, industry)?;
        } else {
            self.validate_retained_industry(&manifest, securities)?;
        }
        if let Some(rows) = share_capital {
            on_stage(&format!("share_capital (rows={})", rows.len()));
            Self::stage_share_capital(&mut session, &mut manifest, calendar, securities, rows)?;
        } else {
            self.validate_retained_share_capital(&manifest, securities, calendar.last())?;
        }
        if let Some(rows) = etf_nav {
            on_stage(&format!("etf_nav (rows={})", rows.len()));
            Self::stage_etf_nav(&mut session, &mut manifest, calendar, securities, rows)?;
        } else {
            self.validate_retained_etf_nav(&manifest, calendar, securities)?;
        }
        if let Some((bars, members)) = rows.index {
            on_stage(&format!("index_daily_bar (rows={})", bars.len()));
            Self::stage_bars(&mut session, &mut manifest, calendar, securities, bars)?;
            if members.is_empty() {
                manifest.tables.index_constituent = None;
            } else {
                on_stage(&format!("index_constituent (rows={})", members.len()));
                Self::stage_constituents(
                    &mut session,
                    &mut manifest,
                    calendar,
                    securities,
                    members,
                )?;
            }
        } else {
            manifest.tables.index_daily_bar = None;
            manifest.tables.index_constituent = None;
        }
        on_stage(&format!("corporate_action (rows={})", rows.actions.len()));
        Self::stage_actions(
            &mut session,
            &mut manifest,
            calendar,
            securities,
            rows.actions,
        )?;
        self.stage_partitions(
            &mut session,
            &mut manifest,
            calendar,
            securities,
            rows.bars_by_year,
            force,
            &mut on_stage,
        )?;
        manifest.latest_trade_date = calendar.last().to_string();
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        session.commit_checked(manifest, |candidate| {
            if candidate.tables.security_industry.is_some() {
                on_stage("snapshot_cross_table_verify");
                self.inspect_snapshot(candidate)?.into_checked()?;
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
