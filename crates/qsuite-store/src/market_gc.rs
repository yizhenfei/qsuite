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
use crate::{DataStore, LOCK_FILE, LOGS_DIR, MANIFEST_FILE, Manifest, RAW_DIR, StoreError};

pub(crate) const HISTORY_DIR: &str = "manifest.history";
const ARCHIVE_TIMESTAMP_FORMAT: &str = "%Y%m%dT%H%M%S%.9fZ";
const APPLY_BATCH_SIZE: usize = 64;
const AUDIT_LOG_RETENTION_SECS: u64 = 90 * 24 * 60 * 60;

type Check<'a> = &'a dyn Fn() -> Result<(), StoreError>;
const UNINTERRUPTIBLE: Check<'static> = &|| Ok(());

/// Minimum retention age for expired market history manifests.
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
    /// Preserved for callers. No Parquet path establishes exclusive store ownership.
    pub parquet_orphans: MarketGcCategorySummary,
    pub expired_manifests: MarketGcCategorySummary,
    /// Preserved for callers. Only the active publisher cleans its own staging run.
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
    validate_market_root(root)?;
    store.with_read_lock(|| verified_current(&store, UNINTERRUPTIBLE))
}

/// Plans market GC on a fixed clock using an existing read lock (zero mutations).
pub fn plan_market_gc_at(
    root: &Path,
    config: MarketGcConfig,
    now: SystemTime,
    pinned_manifest_ids: &HashSet<String>,
) -> Result<MarketGcSummary, StoreError> {
    let store = DataStore::new(root);
    validate_market_root(root)?;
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
    validate_market_root(root)?;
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
struct AuditSegMetaLite {
    uncompressed_sha256: String,
    #[serde(default)]
    compressed_size: u64,
    sealed_at: String,
}

/// Metadata-only maintenance cannot verify a raw archive's current contents.
/// Leave sealed generations for qdata and retain the existing audit log policy.
pub fn reclaim_archived_raw_and_logs_batch(
    market_root: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    max_deletions: usize,
    dry_run: bool,
) -> Result<OnlineArchiveReclaimReport, StoreError> {
    let mut report = OnlineArchiveReclaimReport::default();
    let mut deleted = 0;
    let raw_root = market_root.join(RAW_DIR);
    if optional_metadata(&raw_root)?.is_some_and(|m| m.is_dir()) {
        report.uneligible_bytes = retained_raw_bytes(&raw_root)?;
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

// Count only direct regular files under a generation. Unknown subtrees belong
// to neither the raw byte count nor an implicit recursive deletion.
fn retained_raw_bytes(dir: &Path) -> Result<u64, StoreError> {
    let mut bytes = 0_u64;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        if entry.file_name() != ".generations" {
            bytes = bytes.saturating_add(retained_raw_bytes(&entry.path())?);
            continue;
        }
        for generation in fs::read_dir(entry.path())? {
            let generation = generation?;
            if !generation.file_type()?.is_dir() {
                continue;
            }
            for file in fs::read_dir(generation.path())? {
                let meta = file?.metadata()?;
                if meta.is_file() {
                    bytes = bytes.saturating_add(meta.len());
                }
            }
        }
    }
    Ok(bytes)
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

pub(crate) fn validate_market_root(root: &Path) -> Result<(), StoreError> {
    let root: PathBuf = root.components().collect();
    match optional_metadata(&root)? {
        Some(meta) if meta.is_dir() => Ok(()),
        None => Err(StoreError::ManifestNotFound(root.join(MANIFEST_FILE))),
        Some(_) => Err(StoreError::InvariantViolation(format!(
            "market root must be a directory: {}",
            root.display()
        ))),
    }
}

fn acquire_gc_lock(store: &DataStore, check: Check<'_>) -> Result<MarketLock, StoreError> {
    check()?;
    validate_market_root(store.root())?;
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

fn verified_current(store: &DataStore, check: Check<'_>) -> Result<Manifest, StoreError> {
    let bytes =
        current_bytes(store)?.ok_or_else(|| StoreError::ManifestNotFound(store.manifest_path()))?;
    let manifest = parse_manifest(&bytes)?;
    validate_references(store.root(), &manifest, true, check)?;
    Ok(manifest)
}

pub(crate) fn history_exists(path: &Path) -> Result<bool, StoreError> {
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

fn reference_file(root: &Path, rel: &str) -> Result<Option<Metadata>, StoreError> {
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
    Ok(file)
}

fn invalid_reference(path: &str, detail: &str) -> StoreError {
    StoreError::IntegrityMismatch {
        path: path.to_owned(),
        detail: detail.to_owned(),
    }
}

fn validate_references(
    root: &Path,
    manifest: &Manifest,
    verify_hashes: bool,
    check: Check<'_>,
) -> Result<(), StoreError> {
    if manifest.tables.daily_bar.is_some() {
        daily_manifest(manifest)?;
    }
    for (rel, bytes, digest) in manifest.referenced_files() {
        check()?;
        let meta =
            reference_file(root, rel)?.ok_or_else(|| invalid_reference(rel, "file missing"))?;
        if verify_hashes {
            verify_path_integrity_with_check(&root.join(rel), rel, bytes, digest, check)?;
        } else if meta.len() != bytes {
            return Err(invalid_reference(rel, "unexpected byte size"));
        }
    }
    Ok(())
}

pub(crate) fn validate_publish_references(
    root: &Path,
    manifest: &Manifest,
) -> Result<(), StoreError> {
    validate_references(root, manifest, false, UNINTERRUPTIBLE)
}

// All normal publishers can adopt existing Parquet paths relative to their
// own roots. That includes an ancestor claiming a file directly in this root.
// Only this store's archive namespace can be pruned without a cross-store lock.
struct GcPlan {
    history: Option<PathBuf>,
    expired: Vec<(PathBuf, FileIdentity, bool)>,
    migrations: Vec<(PathBuf, String, PathBuf, SystemTime)>,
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
    verified_current(store, check)?;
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
        validate_references(store.root(), &manifest, true, check)?;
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
            match history_references(store.root(), &path, check) {
                Ok(()) => (),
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
                    summary.retain("future_mtime", meta.len());
                    summary.warnings.push(format!(
                        "preserved history manifest with future mtime: {}",
                        path.display()
                    ));
                } else if now
                    .duration_since(mtime)
                    .is_ok_and(|age| age < config.min_age)
                {
                    summary.retain("expired_manifest_within_min_age", meta.len());
                } else {
                    expired.push((path, FileIdentity::from_meta(&meta)?, true));
                    summary.expired_manifests.add(meta.len());
                }
                continue;
            }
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

    Ok(GcPlan {
        history: history_exists(&history)?.then_some(history),
        expired,
        migrations,
        summary,
    })
}

// Skipping a conflicting history directory would hide the ambiguity from
// operators. A marker counts even if unreadable or a dangling symlink.
pub(crate) fn require_own_history(history: &Path) -> Result<(), StoreError> {
    for marker in [MANIFEST_FILE, LOCK_FILE, HISTORY_DIR] {
        if optional_metadata(&history.join(marker))?.is_some() {
            return Err(StoreError::InvariantViolation(format!(
                "ambiguous market history ownership: {}",
                history.display()
            )));
        }
    }
    Ok(())
}

// Only direct archive names can be GC candidates. A store started in the
// history directory publishes manifest.json and archives one level deeper.
// No independent store can adopt an archive as a relative Parquet reference.
pub(crate) struct GcArchive {
    pub(crate) id: String,
    pub(crate) timestamp: Option<DateTime<Utc>>,
    pub(crate) bytes: Vec<u8>,
}

pub(crate) fn read_gc_archive(path: &Path) -> Result<Option<GcArchive>, StoreError> {
    if path.extension().is_none_or(|ext| ext != "json") {
        return Ok(None);
    }
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let timestamp = NaiveDateTime::parse_from_str(stem, ARCHIVE_TIMESTAMP_FORMAT)
        .ok()
        .map(|naive| naive.and_utc());
    if timestamp.is_none() && !is_hex_manifest_id(stem) {
        return Ok(None);
    }
    let bytes = fs::read(path)?;
    let id = manifest_id_of_bytes(&bytes);
    if timestamp.is_none() && !stem.eq_ignore_ascii_case(&id) {
        return Err(StoreError::IntegrityMismatch {
            path: path.display().to_string(),
            detail: "content-addressed manifest digest mismatch".into(),
        });
    }
    Ok(Some(GcArchive {
        id,
        timestamp,
        bytes,
    }))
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
        let Some(archive) = read_gc_archive(&path)? else {
            summary.retain("unknown_file", meta.len());
            continue;
        };
        if parse_manifest(&archive.bytes).is_err() {
            summary.retain("unknown_file", meta.len());
            continue;
        }
        let actual_id = archive.id;
        let is_hex = archive.timestamp.is_none();
        let timestamp = match archive.timestamp {
            Some(ts) => ts,
            None => meta.modified()?.into(),
        };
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

fn history_references(root: &Path, path: &Path, check: Check<'_>) -> Result<(), StoreError> {
    let bytes = fs::read(path)?;
    let manifest = parse_manifest(&bytes)?;
    validate_references(root, &manifest, true, check)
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
