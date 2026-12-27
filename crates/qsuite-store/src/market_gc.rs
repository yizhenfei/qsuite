use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, Metadata};
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, NaiveDateTime, Utc};
use qsuite_storage::archive::ArchiveStore;
use serde::Deserialize;

use crate::manifest::{manifest_id_of_bytes, normalize_manifest_id};
use crate::store::{
    MarketLock, daily_manifest, sync_dir, verify_path_integrity_with_check, write_manifest_atomic,
};
use crate::{
    DataStore, LOCK_FILE, LOGS_DIR, MANIFEST_FILE, Manifest, RAW_DIR, STAGING_DIR, StoreError,
};

const HISTORY_DIR: &str = "manifest.history";
const ARCHIVE_TIMESTAMP_FORMAT: &str = "%Y%m%dT%H%M%S%.9fZ";
const APPLY_BATCH_SIZE: usize = 64;
const RAW_GENERATION_RETENTION_SECS: u64 = 30 * 24 * 60 * 60;
const AUDIT_LOG_RETENTION_SECS: u64 = 90 * 24 * 60 * 60;

type Check<'a> = &'a dyn Fn() -> Result<(), StoreError>;
const UNINTERRUPTIBLE: Check<'static> = &|| Ok(());

/// Minimum retention age enforced for market orphan Parquet files and expired history manifests.
pub const MIN_MARKET_GC_AGE: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcReport {
    pub deleted_parquet_files: usize,
    pub freed_bytes: u64,
    pub pruned_manifests: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MarketGcConfig {
    pub keep_history: usize,
    pub min_age: Duration,
}

impl Default for MarketGcConfig {
    fn default() -> Self {
        Self {
            keep_history: 5,
            min_age: MIN_MARKET_GC_AGE,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MarketGcCategorySummary {
    pub count: usize,
    pub bytes: u64,
}

impl MarketGcCategorySummary {
    fn add(&mut self, bytes: u64) {
        self.count += 1;
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MarketGcSummary {
    pub parquet_orphans: MarketGcCategorySummary,
    pub expired_manifests: MarketGcCategorySummary,
    pub stale_staging: MarketGcCategorySummary,
    pub retained_reasons: BTreeMap<String, MarketGcCategorySummary>,
    pub warnings: Vec<String>,
}

impl MarketGcSummary {
    pub fn to_gc_report(&self) -> GcReport {
        GcReport {
            deleted_parquet_files: self.parquet_orphans.count,
            freed_bytes: self.parquet_orphans.bytes,
            pruned_manifests: self.expired_manifests.count,
        }
    }

    fn retain(&mut self, reason: &str, bytes: u64) {
        self.retained_reasons
            .entry(reason.to_owned())
            .or_default()
            .add(bytes);
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OnlineArchiveReclaimReport {
    pub deleted_raw_generations: usize,
    pub deleted_audit_segments: usize,
    pub freed_bytes: u64,
    pub uneligible_bytes: u64,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    len: u64,
    modified: SystemTime,
}

impl FileIdentity {
    fn from_meta(meta: &Metadata) -> Result<Self, StoreError> {
        Ok(Self {
            #[cfg(unix)]
            dev: meta.dev(),
            #[cfg(unix)]
            ino: meta.ino(),
            len: meta.len(),
            modified: meta.modified()?,
        })
    }

    fn matches(&self, meta: &Metadata) -> bool {
        let Ok(modified) = meta.modified() else {
            return false;
        };
        #[cfg(unix)]
        {
            self.dev == meta.dev()
                && self.ino == meta.ino()
                && self.len == meta.len()
                && self.modified == modified
        }
        #[cfg(not(unix))]
        {
            self.len == meta.len() && self.modified == modified
        }
    }
}

pub fn validate_market_manifest(root: &Path) -> Result<Manifest, StoreError> {
    let store = DataStore::new(root);
    validate_market_root(&store)?;
    store.with_read_lock(|| verified_current(&store, UNINTERRUPTIBLE).map(|(manifest, _)| manifest))
}

/// Plans market GC on a fixed clock using an existing read lock (zero mutations).
pub fn plan_market_gc_at(
    root: &Path,
    config: MarketGcConfig,
    now: SystemTime,
    pinned_manifest_ids: &HashSet<String>,
) -> Result<MarketGcSummary, StoreError> {
    let store = DataStore::new(root);
    validate_market_root(&store)?;
    let lock = store.acquire_existing_read_lock()?;
    let summary = collect_gc(&store, config, now, pinned_manifest_ids, UNINTERRUPTIBLE)?.summary;
    drop(lock);
    Ok(summary)
}

/// Executes market GC on a fixed clock, re-planning fresh inside the market write lock.
pub fn execute_market_gc_at(
    root: &Path,
    config: MarketGcConfig,
    now: SystemTime,
    pinned_manifest_ids: &HashSet<String>,
) -> Result<MarketGcSummary, StoreError> {
    let store = DataStore::new(root);
    let _lock = acquire_gc_lock(&store, UNINTERRUPTIBLE)?;
    collect_gc(&store, config, now, pinned_manifest_ids, UNINTERRUPTIBLE)?
        .apply(config.min_age, now)
}

/// Executes market GC following strict lock order:
/// 1. `collect_pins_and_guard()` acquires pin coordination lock and snapshots persistent + active pins (NO DB write tx held across file lock).
/// 2. Acquires the market write lock.
/// 3. Drops the coordination guard.
/// 4. Re-plans fresh inside the market lock and applies deletions with per-batch identity re-verification.
pub fn execute_market_gc_coordinated<G, E, F>(
    root: &Path,
    config: MarketGcConfig,
    now: SystemTime,
    collect_pins_and_guard: F,
) -> Result<MarketGcSummary, E>
where
    F: FnOnce() -> Result<(HashSet<String>, G), E>,
    E: From<StoreError>,
{
    execute_market_gc_coordinated_cancellable(root, config, now, collect_pins_and_guard, || false)
}

/// Uses the same lock order as [`execute_market_gc_coordinated`]. The cancellation
/// probe runs under those locks and must not block. [`StoreError::MarketGcCancelled`]
/// means no plan was applied. Once application starts it always runs to completion or error.
pub fn execute_market_gc_coordinated_cancellable<G, E, F>(
    root: &Path,
    config: MarketGcConfig,
    now: SystemTime,
    collect_pins_and_guard: F,
    cancelled: impl Fn() -> bool,
) -> Result<MarketGcSummary, E>
where
    F: FnOnce() -> Result<(HashSet<String>, G), E>,
    E: From<StoreError>,
{
    let check = || {
        if cancelled() {
            Err(StoreError::MarketGcCancelled)
        } else {
            Ok(())
        }
    };
    check()?;
    let store = DataStore::new(root);
    let (pinned_manifest_ids, guard) = collect_pins_and_guard()?;
    let _lock = acquire_gc_lock(&store, &check)?;
    drop(guard);
    let plan = collect_gc(&store, config, now, &pinned_manifest_ids, &check)?;
    check()?;
    Ok(plan.apply(config.min_age, now)?)
}

pub fn gc_unreferenced_parquet(
    root: &Path,
    keep_history: usize,
    min_age: Duration,
) -> Result<GcReport, StoreError> {
    gc_unreferenced_parquet_with_pins(root, keep_history, min_age, &HashSet::new())
}

pub fn gc_unreferenced_parquet_with_pins(
    root: &Path,
    keep_history: usize,
    min_age: Duration,
    pinned_manifest_ids: &HashSet<String>,
) -> Result<GcReport, StoreError> {
    execute_market_gc_at(
        root,
        MarketGcConfig {
            keep_history,
            min_age,
        },
        SystemTime::now(),
        pinned_manifest_ids,
    )
    .map(|s| s.to_gc_report())
}

pub fn gc_unreferenced_parquet_locked<E, F>(
    root: &Path,
    keep_history: usize,
    min_age: Duration,
    collect_pins: F,
) -> Result<GcReport, E>
where
    F: FnOnce() -> Result<HashSet<String>, E>,
    E: From<StoreError>,
{
    execute_market_gc_coordinated(
        root,
        MarketGcConfig {
            keep_history,
            min_age,
        },
        SystemTime::now(),
        || Ok((collect_pins()?, ())),
    )
    .map(|s| s.to_gc_report())
}

pub fn preview_unreferenced_parquet(
    root: &Path,
    keep_history: usize,
    min_age: Duration,
) -> Result<GcReport, StoreError> {
    preview_unreferenced_parquet_with_pins(root, keep_history, min_age, &HashSet::new())
}

pub fn preview_unreferenced_parquet_with_pins(
    root: &Path,
    keep_history: usize,
    min_age: Duration,
    pinned_manifest_ids: &HashSet<String>,
) -> Result<GcReport, StoreError> {
    plan_market_gc_at(
        root,
        MarketGcConfig {
            keep_history,
            min_age,
        },
        SystemTime::now(),
        pinned_manifest_ids,
    )
    .map(|s| s.to_gc_report())
}

pub fn preview_unreferenced_parquet_locked<E, F>(
    root: &Path,
    keep_history: usize,
    min_age: Duration,
    collect_pins: F,
) -> Result<GcReport, E>
where
    F: FnOnce() -> Result<HashSet<String>, E>,
    E: From<StoreError>,
{
    let store = DataStore::new(root);
    validate_market_root(&store)?;
    let lock = store.acquire_existing_read_lock()?;
    let pinned_manifest_ids = collect_pins()?;
    let report = collect_gc(
        &store,
        MarketGcConfig {
            keep_history,
            min_age,
        },
        SystemTime::now(),
        &pinned_manifest_ids,
        UNINTERRUPTIBLE,
    )?
    .summary
    .to_gc_report();
    drop(lock);
    Ok(report)
}

#[derive(Deserialize)]
struct RawGenMetaLite {
    sha256: String,
    #[serde(default)]
    payload_file: Option<String>,
    #[serde(default)]
    compressed_size: Option<u64>,
    #[serde(default)]
    byte_size: u64,
    #[serde(default)]
    sealed_at: Option<String>,
}

#[derive(Deserialize)]
struct AuditSegMetaLite {
    uncompressed_sha256: String,
    #[serde(default)]
    compressed_size: u64,
    sealed_at: String,
}

/// Control-plane-safe metadata-only reclamation of archived superseded `raw/` generations (>= 30d)
/// and sealed `logs/*.jsonl.gz` segments (>= 90d). NEVER reads payload bytes or decompresses files.
pub fn reclaim_archived_raw_and_logs_batch(
    market_root: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    max_deletions: usize,
    dry_run: bool,
) -> Result<OnlineArchiveReclaimReport, StoreError> {
    let mut report = OnlineArchiveReclaimReport::default();
    let mut deleted = 0usize;

    let raw_root = market_root.join(RAW_DIR);
    if optional_metadata(&raw_root)?.is_some_and(|m| m.is_dir()) {
        reclaim_raw_generations_dir(
            &raw_root,
            now,
            archive,
            max_deletions,
            dry_run,
            &mut deleted,
            &mut report,
        )?;
    }

    if deleted < max_deletions {
        let logs_root = market_root.join(LOGS_DIR);
        if optional_metadata(&logs_root)?.is_some_and(|m| m.is_dir()) {
            reclaim_audit_logs_dir(
                &logs_root,
                now,
                archive,
                max_deletions,
                dry_run,
                &mut deleted,
                &mut report,
            )?;
        }
    }

    Ok(report)
}

fn reclaim_raw_generations_dir(
    dir: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    max_deletions: usize,
    dry_run: bool,
    deleted: &mut usize,
    report: &mut OnlineArchiveReclaimReport,
) -> Result<(), StoreError> {
    let mut active_shas = HashSet::new();
    let mut gen_dir = None;
    for entry in fs::read_dir(dir)? {
        if *deleted >= max_deletions {
            return Ok(());
        }
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            report
                .warnings
                .push(format!("skipped symlink in raw cache: {}", path.display()));
            continue;
        }
        if meta.is_dir() {
            if entry.file_name() == ".generations" {
                gen_dir = Some(path);
            } else {
                reclaim_raw_generations_dir(
                    &path,
                    now,
                    archive,
                    max_deletions,
                    dry_run,
                    deleted,
                    report,
                )?;
            }
        } else if meta.is_file()
            && path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".meta.json"))
            && let Ok(bytes) = fs::read(&path)
            && let Ok(parsed) = serde_json::from_slice::<RawGenMetaLite>(&bytes)
        {
            active_shas.insert(parsed.sha256.to_ascii_lowercase());
        }
    }
    let Some(gen_dir) = gen_dir else {
        return Ok(());
    };
    let min_age = chrono::TimeDelta::seconds(RAW_GENERATION_RETENTION_SECS as i64);
    for entry in fs::read_dir(&gen_dir)? {
        if *deleted >= max_deletions {
            return Ok(());
        }
        let entry = entry?;
        let gpath = entry.path();
        let gmeta = fs::symlink_metadata(&gpath)?;
        if gmeta.file_type().is_symlink() || !gmeta.is_dir() {
            continue;
        }
        let mut meta_file = None;
        let mut total_bytes = 0u64;
        for fentry in fs::read_dir(&gpath)? {
            let fentry = fentry?;
            let fp = fentry.path();
            let fm = fs::symlink_metadata(&fp)?;
            if fm.file_type().is_symlink() {
                total_bytes = 0;
                meta_file = None;
                report.warnings.push(format!(
                    "skipped raw generation containing symlink: {}",
                    gpath.display()
                ));
                break;
            }
            if fm.is_file() {
                total_bytes = total_bytes.saturating_add(fm.len());
                if fp
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".meta.json"))
                {
                    meta_file = Some(fp);
                }
            }
        }
        let Some(meta_file) = meta_file else {
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(total_bytes);
            continue;
        };
        let Ok(raw_bytes) = fs::read(&meta_file) else {
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(total_bytes);
            continue;
        };
        let Ok(parsed) = serde_json::from_slice::<RawGenMetaLite>(&raw_bytes) else {
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(total_bytes);
            continue;
        };
        let sha = parsed.sha256.to_ascii_lowercase();
        let sealed_ok = parsed
            .sealed_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .is_some_and(|dt| now.signed_duration_since(dt.with_timezone(&Utc)) >= min_age);
        let archived_ok = match archive {
            Some(store) => store
                .has_verified_entry(&sha)
                .map_err(|e| StoreError::InvariantViolation(format!("check archive entry: {e}")))?,
            None => false,
        };
        if active_shas.contains(&sha) || !sealed_ok || !archived_ok {
            let size = parsed
                .compressed_size
                .unwrap_or(parsed.byte_size)
                .max(total_bytes);
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(size);
            continue;
        }
        let _ = parsed.payload_file;
        if !dry_run {
            match fs::remove_dir_all(&gpath) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            }
        }
        *deleted += 1;
        report.deleted_raw_generations += 1;
        report.freed_bytes = report.freed_bytes.saturating_add(total_bytes);
    }
    Ok(())
}

fn reclaim_audit_logs_dir(
    logs_root: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    max_deletions: usize,
    dry_run: bool,
    deleted: &mut usize,
    report: &mut OnlineArchiveReclaimReport,
) -> Result<(), StoreError> {
    let min_age = chrono::TimeDelta::seconds(AUDIT_LOG_RETENTION_SECS as i64);
    for entry in fs::read_dir(logs_root)? {
        if *deleted >= max_deletions {
            return Ok(());
        }
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(base) = name.strip_suffix(".jsonl.gz.meta.json") else {
            continue;
        };
        let gz_path = logs_root.join(format!("{base}.jsonl.gz"));
        let Ok(Some(gz_meta)) = optional_metadata(&gz_path) else {
            continue;
        };
        if !gz_meta.is_file() {
            continue;
        }
        let total_bytes = meta.len().saturating_add(gz_meta.len());
        let Ok(raw_bytes) = fs::read(&path) else {
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(total_bytes);
            continue;
        };
        let Ok(parsed) = serde_json::from_slice::<AuditSegMetaLite>(&raw_bytes) else {
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(total_bytes);
            continue;
        };
        let sealed_ok = DateTime::parse_from_rfc3339(&parsed.sealed_at)
            .ok()
            .is_some_and(|dt| now.signed_duration_since(dt.with_timezone(&Utc)) >= min_age);
        let archived_ok = match archive {
            Some(store) => store
                .has_verified_entry(&parsed.uncompressed_sha256)
                .map_err(|e| StoreError::InvariantViolation(format!("check archive entry: {e}")))?,
            None => false,
        };
        if !sealed_ok || !archived_ok {
            let size = parsed.compressed_size.max(gz_meta.len());
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(size);
            continue;
        }
        if !dry_run {
            match fs::remove_file(&gz_path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        *deleted += 1;
        report.deleted_audit_segments += 1;
        report.freed_bytes = report.freed_bytes.saturating_add(total_bytes);
    }
    Ok(())
}

fn validate_market_root(store: &DataStore) -> Result<(), StoreError> {
    let root: PathBuf = store.root().components().collect();
    match optional_metadata(&root)? {
        Some(meta) if meta.is_dir() => Ok(()),
        None => Err(StoreError::ManifestNotFound(store.manifest_path())),
        Some(_) => Err(StoreError::InvariantViolation(format!(
            "market root must be a directory: {}",
            store.root().display()
        ))),
    }
}

fn acquire_gc_lock(store: &DataStore, check: Check<'_>) -> Result<MarketLock, StoreError> {
    check()?;
    validate_market_root(store)?;
    if optional_metadata(&store.root().join(LOCK_FILE))?.is_none() {
        verified_current(store, check)?;
        check()?;
    }
    store.acquire_write_lock()
}

pub(crate) fn optional_metadata(path: &Path) -> Result<Option<Metadata>, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn current_bytes(store: &DataStore) -> Result<Option<Vec<u8>>, StoreError> {
    let path = store.manifest_path();
    match optional_metadata(&path)? {
        None => Ok(None),
        Some(meta) if meta.is_file() => Ok(Some(fs::read(path)?)),
        Some(_) => Err(StoreError::InvariantViolation(format!(
            "market manifest must be a regular file: {}",
            path.display()
        ))),
    }
}

fn parse_manifest(bytes: &[u8]) -> Result<Manifest, StoreError> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    manifest.validate_header()?;
    Ok(manifest)
}

fn verified_current(
    store: &DataStore,
    check: Check<'_>,
) -> Result<(Manifest, References), StoreError> {
    let bytes =
        current_bytes(store)?.ok_or_else(|| StoreError::ManifestNotFound(store.manifest_path()))?;
    let manifest = parse_manifest(&bytes)?;
    let references = active_references(store.root(), &manifest, true, check)?;
    Ok((manifest, references))
}

fn history_exists(path: &Path) -> Result<bool, StoreError> {
    match optional_metadata(path)? {
        None => Ok(false),
        Some(meta) if meta.is_dir() => Ok(true),
        Some(_) => Err(StoreError::InvariantViolation(format!(
            "manifest history must be a directory: {}",
            path.display()
        ))),
    }
}

pub(crate) fn archive_previous_manifest(
    store: &DataStore,
    new_bytes: &[u8],
) -> Result<(), StoreError> {
    let Some(previous) = current_bytes(store)? else {
        return Ok(());
    };
    if previous == new_bytes {
        return Ok(());
    }
    archive_manifest_bytes(store.root(), &previous)
}

pub(crate) fn archive_previous_manifest_at(root: &Path) -> Result<(), StoreError> {
    let manifest_path = root.join(crate::store::MANIFEST_FILE);
    let Some(meta) = optional_metadata(&manifest_path)? else {
        return Ok(());
    };
    if !meta.is_file() {
        return Err(StoreError::InvariantViolation(format!(
            "market manifest must be a regular file: {}",
            manifest_path.display()
        )));
    }
    let previous = fs::read(&manifest_path)?;
    archive_manifest_bytes(root, &previous)
}

fn archive_manifest_bytes(root: &Path, previous: &[u8]) -> Result<(), StoreError> {
    let old_id = manifest_id_of_bytes(previous);
    let history = root.join(HISTORY_DIR);
    if !history_exists(&history)? {
        fs::create_dir(&history)?;
    }
    let dest = history.join(format!("{old_id}.json"));
    match optional_metadata(&dest)? {
        Some(meta) if meta.is_file() => {
            let existing = fs::read(&dest)?;
            if manifest_id_of_bytes(&existing) != old_id {
                return Err(StoreError::IntegrityMismatch {
                    path: format!("{HISTORY_DIR}/{old_id}.json"),
                    detail: "archived manifest digest mismatch".into(),
                });
            }
            if let Ok(file) = fs::OpenOptions::new().write(true).open(&dest) {
                let _ = file.set_modified(SystemTime::now());
            }
        }
        Some(_) => {
            return Err(StoreError::IntegrityMismatch {
                path: format!("{HISTORY_DIR}/{old_id}.json"),
                detail: "archived manifest must be a regular file".into(),
            });
        }
        None => {
            write_manifest_atomic(&dest, previous)?;
            sync_dir(&history)?;
        }
    }
    sync_dir(root)
}

pub(crate) fn is_hex_manifest_id(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn resolve_local_manifest_bytes(
    root: &Path,
    manifest_id: &str,
) -> Result<(String, Vec<u8>), StoreError> {
    resolve_local_manifest_bytes_with_check(root, manifest_id, UNINTERRUPTIBLE)
}

fn resolve_local_manifest_bytes_with_check(
    root: &Path,
    manifest_id: &str,
    check: Check<'_>,
) -> Result<(String, Vec<u8>), StoreError> {
    let norm = normalize_manifest_id(manifest_id)?;
    let store = DataStore::new(root);
    if let Some(bytes) = current_bytes(&store)?
        && manifest_id_of_bytes(&bytes) == norm
    {
        parse_manifest(&bytes)?;
        return Ok((norm, bytes));
    }
    let history = root.join(HISTORY_DIR);
    if history_exists(&history)? {
        let direct = history.join(format!("{norm}.json"));
        match optional_metadata(&direct)? {
            Some(meta) if meta.is_file() => {
                let bytes = fs::read(&direct)?;
                if manifest_id_of_bytes(&bytes) != norm {
                    return Err(StoreError::IntegrityMismatch {
                        path: format!("{HISTORY_DIR}/{norm}.json"),
                        detail: "manifest digest mismatch".into(),
                    });
                }
                parse_manifest(&bytes)?;
                return Ok((norm, bytes));
            }
            Some(_) => {
                return Err(StoreError::IntegrityMismatch {
                    path: format!("{HISTORY_DIR}/{norm}.json"),
                    detail: "manifest history entry must be a regular file".into(),
                });
            }
            None => {}
        }
        for entry in fs::read_dir(&history)? {
            check()?;
            let entry = entry?;
            let path = entry.path();
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if is_hex_manifest_id(stem) {
                continue;
            }
            let meta = fs::symlink_metadata(&path)?;
            if !meta.is_file() {
                continue;
            }
            let bytes = fs::read(&path)?;
            if manifest_id_of_bytes(&bytes) == norm {
                parse_manifest(&bytes)?;
                return Ok((norm, bytes));
            }
        }
    }
    Err(StoreError::ManifestNotFound(
        history.join(format!("{norm}.json")),
    ))
}

#[cfg(test)]
fn next_archive_path(history: &Path, mut timestamp: DateTime<Utc>) -> Result<PathBuf, StoreError> {
    loop {
        let stamp = timestamp.format(ARCHIVE_TIMESTAMP_FORMAT);
        let path = history.join(format!("{stamp}.json"));
        if optional_metadata(&path)?.is_none() {
            return Ok(path);
        }
        timestamp += chrono::TimeDelta::nanoseconds(1);
    }
}

fn reference_file(root: &Path, rel: &str) -> Result<(PathBuf, Option<Metadata>), StoreError> {
    let mut path = PathBuf::new();
    for component in Path::new(rel).components() {
        match component {
            Component::Normal(part) => path.push(part),
            Component::CurDir => (),
            _ => return Err(invalid_reference(rel, "expected a relative Parquet path")),
        }
    }
    if rel.contains('\0') || path.extension().is_none_or(|ext| ext != "parquet") {
        return Err(invalid_reference(rel, "expected a relative Parquet path"));
    }

    let mut absolute = root.to_path_buf();
    let mut components = path.components().peekable();
    let mut file = None;
    while let Some(component) = components.next() {
        absolute.push(component);
        match optional_metadata(&absolute)? {
            None => break,
            Some(meta) if components.peek().is_none() && meta.is_file() => file = Some(meta),
            Some(meta) if components.peek().is_some() && meta.is_dir() => (),
            Some(_) => {
                return Err(invalid_reference(
                    rel,
                    "expected a regular file within market",
                ));
            }
        }
    }
    Ok((path, file))
}

fn invalid_reference(path: &str, detail: &str) -> StoreError {
    StoreError::IntegrityMismatch {
        path: path.to_owned(),
        detail: detail.to_owned(),
    }
}

#[derive(Default)]
struct References {
    paths: HashSet<PathBuf>,
    #[cfg(unix)]
    files: HashSet<(u64, u64)>,
}

impl References {
    fn insert(&mut self, path: PathBuf, meta: &Metadata) {
        self.paths.insert(path);
        #[cfg(unix)]
        self.files.insert((meta.dev(), meta.ino()));
        #[cfg(not(unix))]
        let _ = meta;
    }

    fn extend(&mut self, other: Self) {
        self.paths.extend(other.paths);
        #[cfg(unix)]
        self.files.extend(other.files);
    }

    fn contains(&self, path: &Path, meta: &Metadata) -> bool {
        #[cfg(unix)]
        if self.files.contains(&(meta.dev(), meta.ino())) {
            return true;
        }
        #[cfg(not(unix))]
        let _ = meta;
        self.paths.contains(path)
    }
}

fn active_references(
    root: &Path,
    manifest: &Manifest,
    verify_hashes: bool,
    check: Check<'_>,
) -> Result<References, StoreError> {
    if manifest.tables.daily_bar.is_some() {
        daily_manifest(manifest)?;
    }
    let mut references = References::default();
    for (rel, bytes, digest) in manifest.referenced_files() {
        check()?;
        let (path, meta) = reference_file(root, rel)?;
        let meta = meta.ok_or_else(|| invalid_reference(rel, "file missing"))?;
        if verify_hashes {
            verify_path_integrity_with_check(&root.join(rel), rel, bytes, digest, check)?;
        } else if meta.len() != bytes {
            return Err(invalid_reference(rel, "unexpected byte size"));
        }
        references.insert(path, &meta);
    }
    Ok(references)
}

pub(crate) fn validate_publish_references(
    root: &Path,
    manifest: &Manifest,
) -> Result<(), StoreError> {
    active_references(root, manifest, false, UNINTERRUPTIBLE).map(|_| ())
}

struct GcPlan {
    root: PathBuf,
    history: Option<PathBuf>,
    references: References,
    expired: Vec<(PathBuf, FileIdentity, bool)>,
    migrations: Vec<(PathBuf, String, PathBuf, SystemTime)>,
    orphans: Vec<(PathBuf, PathBuf, FileIdentity)>,
    stale_staging: Vec<(PathBuf, FileIdentity)>,
    summary: MarketGcSummary,
}

impl GcPlan {
    fn apply(self, min_age: Duration, now: SystemTime) -> Result<MarketGcSummary, StoreError> {
        if let Some(history) = &self.history {
            require_own_history(history)?;
        }
        let mut applied = MarketGcSummary {
            retained_reasons: self.summary.retained_reasons,
            warnings: self.summary.warnings,
            ..MarketGcSummary::default()
        };

        let mut deleted_any_manifest = false;
        for chunk in self.expired.chunks(APPLY_BATCH_SIZE) {
            for (path, ident, age_gated) in chunk {
                let Some(meta) = optional_metadata(path)? else {
                    continue;
                };
                if meta.file_type().is_symlink() || !meta.is_file() || !ident.matches(&meta) {
                    applied.warnings.push(format!(
                        "skipped changed manifest candidate during apply: {}",
                        path.display()
                    ));
                    continue;
                }
                if *age_gated
                    && !now
                        .duration_since(meta.modified()?)
                        .is_ok_and(|age| age >= min_age)
                {
                    applied.retain("expired_manifest_within_min_age", meta.len());
                    continue;
                }
                match fs::remove_file(path) {
                    Ok(()) => {
                        applied.expired_manifests.add(ident.len);
                        deleted_any_manifest = true;
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }
        }

        for (src, id, dst, ts) in &self.migrations {
            match optional_metadata(dst)? {
                Some(meta) if meta.is_file() => {
                    let existing = fs::read(dst)?;
                    if manifest_id_of_bytes(&existing) != *id {
                        return Err(StoreError::IntegrityMismatch {
                            path: dst.display().to_string(),
                            detail: "content-addressed manifest digest mismatch during migration"
                                .into(),
                        });
                    }
                    if meta.modified().ok().is_some_and(|m| *ts > m)
                        && let Ok(file) = fs::OpenOptions::new().write(true).open(dst)
                    {
                        let _ = file.set_modified(*ts);
                    }
                    fs::remove_file(src)?;
                }
                Some(_) => {
                    return Err(StoreError::IntegrityMismatch {
                        path: dst.display().to_string(),
                        detail: "manifest history entry must be a regular file".into(),
                    });
                }
                None => {
                    fs::rename(src, dst)?;
                    if let Ok(file) = fs::OpenOptions::new().write(true).open(dst) {
                        let _ = file.set_modified(*ts);
                    }
                }
            }
        }

        if (deleted_any_manifest || !self.migrations.is_empty())
            && let Some(history) = &self.history
        {
            sync_dir(history)?;
        }

        for chunk in self.orphans.chunks(APPLY_BATCH_SIZE) {
            for (path, rel, ident) in chunk {
                let Some(meta) = optional_metadata(path)? else {
                    continue;
                };
                if meta.file_type().is_symlink() || !meta.is_file() || !ident.matches(&meta) {
                    applied.warnings.push(format!(
                        "skipped changed orphan candidate during apply: {}",
                        path.display()
                    ));
                    continue;
                }
                if self.references.contains(rel, &meta) {
                    applied.retain("referenced", meta.len());
                    continue;
                }
                if !now
                    .duration_since(meta.modified()?)
                    .is_ok_and(|age| age >= min_age)
                {
                    applied.retain("within_min_age", meta.len());
                    continue;
                }
                // An independent publisher may adopt an existing file without
                // changing its identity. Its lock is distinct from ours.
                if has_marked_parent(&self.root, rel)? {
                    applied.retain("nested_store", meta.len());
                    continue;
                }
                match fs::remove_file(path) {
                    Ok(()) => applied.parquet_orphans.add(ident.len),
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }
        }

        for chunk in self.stale_staging.chunks(APPLY_BATCH_SIZE) {
            for (path, ident) in chunk {
                let Some(meta) = optional_metadata(path)? else {
                    continue;
                };
                if meta.file_type().is_symlink() || !meta.is_dir() || !ident.matches(&meta) {
                    applied.warnings.push(format!(
                        "skipped changed staging candidate during apply: {}",
                        path.display()
                    ));
                    continue;
                }
                let Ok(rel) = path.strip_prefix(&self.root) else {
                    continue;
                };
                if self.references.paths.iter().any(|p| p.starts_with(rel)) {
                    applied.retain("referenced", meta.len());
                    continue;
                }
                if !now
                    .duration_since(meta.modified()?)
                    .is_ok_and(|age| age >= min_age)
                {
                    applied.retain("within_min_age", meta.len());
                    continue;
                }
                if has_marked_parent(&self.root, rel)?
                    || staging_contains_store(path, UNINTERRUPTIBLE)?
                {
                    applied.retain("nested_store", meta.len());
                    continue;
                }
                match fs::remove_dir_all(path) {
                    Ok(()) => applied.stale_staging.add(ident.len),
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
            }
        }

        Ok(applied)
    }
}

fn collect_gc(
    store: &DataStore,
    config: MarketGcConfig,
    now: SystemTime,
    pinned_manifest_ids: &HashSet<String>,
    check: Check<'_>,
) -> Result<GcPlan, StoreError> {
    check()?;
    let current_raw =
        current_bytes(store)?.ok_or_else(|| StoreError::ManifestNotFound(store.manifest_path()))?;
    let current_id = manifest_id_of_bytes(&current_raw);
    let (_, mut references) = verified_current(store, check)?;
    let mut normalized_pins = HashSet::with_capacity(pinned_manifest_ids.len());
    for pin in pinned_manifest_ids {
        check()?;
        normalized_pins.insert(normalize_manifest_id(pin)?);
    }
    // Fail-closed: every pinned manifest must exist and validate before deleting anything.
    for pin_id in &normalized_pins {
        check()?;
        if *pin_id == current_id {
            continue;
        }
        let (_, bytes) = resolve_local_manifest_bytes_with_check(store.root(), pin_id, check)?;
        let manifest = parse_manifest(&bytes)?;
        let pinned_refs = active_references(store.root(), &manifest, true, check)?;
        references.extend(pinned_refs);
    }

    let mut summary = MarketGcSummary::default();
    let history = store.root().join(HISTORY_DIR);
    let mut expired = Vec::new();
    let mut migrations = Vec::new();

    if history_exists(&history)? {
        require_own_history(&history)?;
        let (ordered, duplicates) = history_snapshots(&history, &mut summary, check)?;
        for (dup_path, dup_meta) in duplicates {
            check()?;
            expired.push((dup_path, FileIdentity::from_meta(&dup_meta)?, false));
            summary.expired_manifests.add(dup_meta.len());
        }
        let mut retained = 0;
        for (ts, id, path) in ordered.into_iter().rev() {
            check()?;
            let meta = fs::symlink_metadata(&path)?;
            if id == current_id {
                summary.retain("current_manifest", meta.len());
                continue;
            }
            let is_pinned = normalized_pins.contains(&id);
            // An interrupted read is never evidence that a history can be pruned.
            let archived = match history_references(store.root(), &path, check) {
                Ok(archived) => archived,
                Err(err @ (StoreError::Io(_) | StoreError::MarketGcCancelled)) => return Err(err),
                Err(err) if is_pinned => return Err(err),
                Err(_) => {
                    expired.push((path, FileIdentity::from_meta(&meta)?, false));
                    summary.expired_manifests.add(meta.len());
                    continue;
                }
            };
            if !is_pinned && retained >= config.keep_history {
                let mtime = meta.modified()?;
                if mtime > now {
                    references.extend(archived);
                    summary.retain("future_mtime", meta.len());
                    summary.warnings.push(format!(
                        "preserved history manifest with future mtime: {}",
                        path.display()
                    ));
                } else if now
                    .duration_since(mtime)
                    .is_ok_and(|age| age < config.min_age)
                {
                    references.extend(archived);
                    summary.retain("expired_manifest_within_min_age", meta.len());
                } else {
                    expired.push((path, FileIdentity::from_meta(&meta)?, true));
                    summary.expired_manifests.add(meta.len());
                }
                continue;
            }
            references.extend(archived);
            let is_hex = path
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(is_hex_manifest_id);
            if !is_hex {
                let dst = history.join(format!("{id}.json"));
                migrations.push((path, id, dst, SystemTime::from(ts)));
            }
            if is_pinned {
                summary.retain("pinned_manifest", meta.len());
            } else {
                retained += 1;
                summary.retain("retained_history", meta.len());
            }
        }
    }

    let stale_staging =
        stale_staging_dirs(store, &references, config.min_age, now, &mut summary, check)?;

    let mut orphans = Vec::new();
    let mut directories = vec![store.root().to_path_buf()];
    while let Some(dir) = directories.pop() {
        check()?;
        if dir != store.root() && has_store_marker(&dir)? {
            continue;
        }
        for entry in fs::read_dir(&dir)? {
            check()?;
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_symlink() {
                if let Ok(meta) = fs::symlink_metadata(&path) {
                    summary.retain("symlink", meta.len());
                }
                summary
                    .warnings
                    .push(format!("skipped symlink: {}", path.display()));
                continue;
            }
            if file_type.is_dir() {
                if dir == store.root()
                    && matches!(
                        entry.file_name().to_str(),
                        Some(HISTORY_DIR | STAGING_DIR | RAW_DIR | LOGS_DIR | "crypto")
                    )
                {
                    continue;
                }
                directories.push(path);
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let meta = fs::symlink_metadata(&path)?;
            if path.extension().is_none_or(|ext| ext != "parquet") {
                if path.starts_with(store.data_dir()) {
                    summary.retain("unknown_file", meta.len());
                }
                continue;
            }
            let rel = path
                .strip_prefix(store.root())
                .expect("entry within market")
                .to_path_buf();
            if references.contains(&rel, &meta) {
                summary.retain("referenced", meta.len());
                continue;
            }
            let mtime = meta.modified()?;
            if mtime > now {
                summary.retain("future_mtime", meta.len());
                summary.warnings.push(format!(
                    "preserved orphan parquet with future mtime: {}",
                    path.display()
                ));
                continue;
            }
            if now
                .duration_since(mtime)
                .is_ok_and(|age| age < config.min_age)
            {
                summary.retain("within_min_age", meta.len());
                continue;
            }
            let ident = FileIdentity::from_meta(&meta)?;
            summary.parquet_orphans.add(ident.len);
            orphans.push((path, rel, ident));
        }
    }

    Ok(GcPlan {
        root: store.root().to_path_buf(),
        history: history_exists(&history)?.then_some(history),
        references,
        expired,
        migrations,
        orphans,
        stale_staging,
        summary,
    })
}

// Another store owns its entire subtree, including files absent from its current
// manifest. Never open the manifest or take its lock to decide ownership.
fn has_store_marker(dir: &Path) -> Result<bool, StoreError> {
    if optional_metadata(dir)?.is_none_or(|meta| !meta.is_dir()) {
        return Ok(true);
    }
    for marker in [MANIFEST_FILE, LOCK_FILE, HISTORY_DIR] {
        if optional_metadata(&dir.join(marker))?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

// Skipping an ambiguous history directory would lose its retained references.
fn require_own_history(history: &Path) -> Result<(), StoreError> {
    if has_store_marker(history)? {
        return Err(StoreError::InvariantViolation(format!(
            "ambiguous market history ownership: {}",
            history.display()
        )));
    }
    Ok(())
}

fn has_marked_parent(root: &Path, relative: &Path) -> Result<bool, StoreError> {
    let mut dir = root.to_path_buf();
    for part in relative.parent().into_iter().flatten() {
        dir.push(part);
        if has_store_marker(&dir)? {
            return Ok(true);
        }
    }
    Ok(false)
}

// Staging is removed as a whole. A nested store anywhere below a stale run
// protects that run, even when its own directory timestamp is old.
fn staging_contains_store(path: &Path, check: Check<'_>) -> Result<bool, StoreError> {
    let mut dirs = vec![path.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        check()?;
        if has_store_marker(&dir)? {
            return Ok(true);
        }
        for entry in fs::read_dir(dir)? {
            check()?;
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                dirs.push(entry.path());
            }
        }
    }
    Ok(false)
}

fn stale_staging_dirs(
    store: &DataStore,
    references: &References,
    min_age: Duration,
    now: SystemTime,
    summary: &mut MarketGcSummary,
    check: Check<'_>,
) -> Result<Vec<(PathBuf, FileIdentity)>, StoreError> {
    let mut stale = Vec::new();
    let staging = store.staging_dir();
    if optional_metadata(&staging)?.is_some_and(|meta| meta.is_dir())
        && !has_store_marker(&staging)?
    {
        for entry in fs::read_dir(staging)? {
            check()?;
            let entry = entry?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.file_type().is_symlink() {
                summary.retain("symlink", meta.len());
                summary
                    .warnings
                    .push(format!("skipped staging symlink: {}", path.display()));
                continue;
            }
            if !meta.is_dir() {
                continue;
            }
            let relative = path
                .strip_prefix(store.root())
                .expect("entry within market");
            if references.paths.iter().any(|p| p.starts_with(relative)) {
                summary.retain("referenced", meta.len());
                continue;
            }
            let mtime = meta.modified()?;
            if mtime > now {
                summary.retain("future_mtime", meta.len());
                summary.warnings.push(format!(
                    "preserved staging directory with future mtime: {}",
                    path.display()
                ));
                continue;
            }
            if now.duration_since(mtime).is_ok_and(|age| age < min_age) {
                summary.retain("within_min_age", meta.len());
                continue;
            }
            if staging_contains_store(&path, check)? {
                continue;
            }
            let ident = FileIdentity::from_meta(&meta)?;
            summary.stale_staging.add(ident.len);
            stale.push((path, ident));
        }
    }
    Ok(stale)
}

#[allow(clippy::type_complexity)]
fn history_snapshots(
    history: &Path,
    summary: &mut MarketGcSummary,
    check: Check<'_>,
) -> Result<
    (
        Vec<(DateTime<Utc>, String, PathBuf)>,
        Vec<(PathBuf, Metadata)>,
    ),
    StoreError,
> {
    let mut by_id: HashMap<String, (DateTime<Utc>, PathBuf, Metadata, bool)> = HashMap::new();
    let mut duplicates = Vec::new();
    for entry in fs::read_dir(history)? {
        check()?;
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            summary.retain("symlink", meta.len());
            summary
                .warnings
                .push(format!("skipped history symlink: {}", path.display()));
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        if path.extension().is_none_or(|ext| ext != "json") {
            summary.retain("unknown_file", meta.len());
            continue;
        }
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        let is_hex = is_hex_manifest_id(stem);
        let stamp = NaiveDateTime::parse_from_str(stem, ARCHIVE_TIMESTAMP_FORMAT)
            .ok()
            .map(|naive| naive.and_utc());
        let timestamp: DateTime<Utc> = match stamp {
            Some(ts) => ts,
            None => meta.modified()?.into(),
        };
        let bytes = fs::read(&path)?;
        let actual_id = manifest_id_of_bytes(&bytes);
        if is_hex && stem.to_ascii_lowercase() != actual_id {
            return Err(StoreError::IntegrityMismatch {
                path: path.display().to_string(),
                detail: "content-addressed manifest digest mismatch".into(),
            });
        }
        if let Some((prev_ts, prev_path, prev_meta, prev_is_hex)) = by_id.get_mut(&actual_id) {
            let newest_ts = (*prev_ts).max(timestamp);
            let replace_path = match (is_hex, *prev_is_hex) {
                (true, false) => true,
                (false, true) => false,
                _ => timestamp > *prev_ts || (timestamp == *prev_ts && path > *prev_path),
            };
            *prev_ts = newest_ts;
            if replace_path {
                let old_path = std::mem::replace(prev_path, path);
                let old_meta = std::mem::replace(prev_meta, meta);
                *prev_is_hex = is_hex;
                duplicates.push((old_path, old_meta));
            } else {
                duplicates.push((path, meta));
            }
        } else {
            by_id.insert(actual_id, (timestamp, path, meta, is_hex));
        }
    }
    let mut snapshots: Vec<(DateTime<Utc>, String, PathBuf)> = by_id
        .into_iter()
        .map(|(id, (ts, path, _, _))| (ts, id, path))
        .collect();
    snapshots.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok((snapshots, duplicates))
}

fn history_references(
    root: &Path,
    path: &Path,
    check: Check<'_>,
) -> Result<References, StoreError> {
    let bytes = fs::read(path)?;
    let manifest = parse_manifest(&bytes)?;
    active_references(root, &manifest, true, check)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_timestamp_collisions_advance_to_the_next_available_nanosecond() {
        let dir = tempfile::tempdir().unwrap();
        let history = dir.path();
        let timestamp = DateTime::from_timestamp(1_767_225_599, 999_999_999).unwrap();
        let first = next_archive_path(history, timestamp).unwrap();
        fs::write(&first, b"first").unwrap();
        let second = next_archive_path(history, timestamp).unwrap();
        fs::write(&second, b"second").unwrap();
        let third = next_archive_path(history, timestamp).unwrap();

        assert_eq!(first, history.join("20251231T235959.999999999Z.json"));
        assert_eq!(second, history.join("20260101T000000.000000000Z.json"));
        assert_eq!(third, history.join("20260101T000000.000000001Z.json"));
        assert_eq!(fs::read(first).unwrap(), b"first");
        assert_eq!(fs::read(second).unwrap(), b"second");
    }
}
