use std::collections::HashSet;
use std::fs::{self, Metadata};
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, NaiveDateTime, TimeDelta, Utc};
use sha2::{Digest, Sha256};

use crate::store::{
    MarketLock, daily_manifest, sync_dir, verify_file_integrity, write_manifest_atomic,
};
use crate::{DataStore, LOCK_FILE, LegacyGcReport, Manifest, StoreError};

const HISTORY_DIR: &str = "manifest.history";
const ARCHIVE_TIMESTAMP_FORMAT: &str = "%Y%m%dT%H%M%S%.9fZ";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcReport {
    pub deleted_parquet_files: usize,
    pub freed_bytes: u64,
    pub pruned_manifests: usize,
}

pub fn validate_market_manifest(root: &Path) -> Result<Manifest, StoreError> {
    let store = DataStore::new(root);
    validate_market_root(&store)?;
    store.with_read_lock(|| verified_current(&store).map(|(manifest, _)| manifest))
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
    let store = DataStore::new(root);
    let _lock = acquire_gc_lock(&store)?;
    collect_gc(
        &store,
        GcMode::Market(keep_history),
        min_age,
        SystemTime::now(),
        pinned_manifest_ids,
    )?
    .apply()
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
    let store = DataStore::new(root);
    validate_market_root(&store)?;
    store.with_read_lock(|| {
        Ok(collect_gc(
            &store,
            GcMode::Market(keep_history),
            min_age,
            SystemTime::now(),
            pinned_manifest_ids,
        )?
        .report())
    })
}

pub(crate) fn gc_legacy(
    store: &DataStore,
    min_age: Duration,
) -> Result<LegacyGcReport, StoreError> {
    let _lock = acquire_gc_lock(store)?;
    let report = collect_gc(
        store,
        GcMode::Legacy,
        min_age,
        SystemTime::now(),
        &HashSet::new(),
    )?
    .apply()?;
    Ok(LegacyGcReport {
        removed_files: report.deleted_parquet_files,
        reclaimed_bytes: report.freed_bytes,
    })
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

fn acquire_gc_lock(store: &DataStore) -> Result<MarketLock, StoreError> {
    validate_market_root(store)?;
    if optional_metadata(&store.root().join(LOCK_FILE))?.is_none() {
        verified_current(store)?;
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

fn verified_current(store: &DataStore) -> Result<(Manifest, References), StoreError> {
    let bytes =
        current_bytes(store)?.ok_or_else(|| StoreError::ManifestNotFound(store.manifest_path()))?;
    let manifest = parse_manifest(&bytes)?;
    let references = active_references(store.root(), &manifest, true)?;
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

pub(crate) fn archive_previous_manifest(store: &DataStore) -> Result<(), StoreError> {
    let Some(previous) = current_bytes(store)? else {
        return Ok(());
    };
    let history = store.root().join(HISTORY_DIR);
    if !history_exists(&history)? {
        fs::create_dir(&history)?;
    }
    write_manifest_atomic(&next_archive_path(&history, Utc::now())?, &previous)?;
    sync_dir(store.root())
}

fn next_archive_path(history: &Path, mut timestamp: DateTime<Utc>) -> Result<PathBuf, StoreError> {
    loop {
        let stamp = timestamp.format(ARCHIVE_TIMESTAMP_FORMAT);
        let path = history.join(format!("{stamp}.json"));
        if optional_metadata(&path)?.is_none() {
            return Ok(path);
        }
        timestamp += TimeDelta::nanoseconds(1);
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
) -> Result<References, StoreError> {
    if manifest.tables.daily_bar.is_some() {
        daily_manifest(manifest)?;
    }
    let mut references = References::default();
    for (rel, bytes, digest) in manifest.referenced_files() {
        let (path, meta) = reference_file(root, rel)?;
        let meta = meta.ok_or_else(|| invalid_reference(rel, "file missing"))?;
        if verify_hashes {
            verify_file_integrity(root, rel, bytes, digest)?;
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
    active_references(root, manifest, false).map(|_| ())
}

struct GcPlan {
    history: Option<PathBuf>,
    expired: Vec<PathBuf>,
    orphans: Vec<(PathBuf, u64)>,
    stale_staging: Vec<PathBuf>,
}

impl GcPlan {
    fn report(&self) -> GcReport {
        GcReport {
            deleted_parquet_files: self.orphans.len(),
            freed_bytes: self.orphans.iter().map(|(_, bytes)| bytes).sum(),
            pruned_manifests: self.expired.len(),
        }
    }

    fn apply(self) -> Result<GcReport, StoreError> {
        for path in &self.expired {
            fs::remove_file(path)?;
        }
        if !self.expired.is_empty()
            && let Some(history) = &self.history
        {
            sync_dir(history)?;
        }
        for (path, _) in &self.orphans {
            fs::remove_file(path)?;
        }
        for path in &self.stale_staging {
            fs::remove_dir_all(path)?;
        }
        Ok(self.report())
    }
}

#[derive(Clone, Copy)]
enum GcMode {
    Market(usize),
    Legacy,
}

fn collect_gc(
    store: &DataStore,
    mode: GcMode,
    min_age: Duration,
    now: SystemTime,
    pinned_manifest_ids: &HashSet<String>,
) -> Result<GcPlan, StoreError> {
    let (_, mut references) = verified_current(store)?;
    let history = store.root().join(HISTORY_DIR);
    let mut plan = GcPlan {
        history: history_exists(&history)?.then_some(history),
        expired: Vec::new(),
        orphans: Vec::new(),
        stale_staging: Vec::new(),
    };
    if let Some(history) = &plan.history {
        let keep_history = match mode {
            GcMode::Market(keep_history) => Some(keep_history),
            GcMode::Legacy => None,
        };
        let mut retained = 0;
        for (_, path) in history_snapshots(history)?.into_iter().rev() {
            let is_pinned = !pinned_manifest_ids.is_empty()
                && fs::read(&path).ok().is_some_and(|bytes| {
                    let id = format!("{:x}", Sha256::digest(&bytes));
                    pinned_manifest_ids.contains(&id)
                });
            if !is_pinned && keep_history == Some(retained) {
                plan.expired.push(path);
                continue;
            }
            match history_references(store.root(), &path, mode) {
                Ok(archived) => {
                    references.extend(archived);
                    if !is_pinned {
                        retained += 1;
                    }
                }
                Err(StoreError::Io(err)) => return Err(err.into()),
                Err(_) if keep_history.is_some() && !is_pinned => plan.expired.push(path),
                Err(_) => (),
            }
        }
    }

    let mut directories = Vec::new();
    match mode {
        GcMode::Market(_) => directories.push(store.root().to_path_buf()),
        GcMode::Legacy => {
            let data = store.data_dir();
            if optional_metadata(&data)?.is_some_and(|meta| meta.is_dir()) {
                directories.push(data);
                for rel in [
                    crate::DAILY_BAR_DIR,
                    crate::DAILY_BASIC_DIR,
                    crate::MARGIN_TRADING_DIR,
                    crate::MONEY_FLOW_DIR,
                    crate::PLEDGE_STAT_DIR,
                    crate::FUND_SHARE_DIR,
                ] {
                    let partition_dir = store.root().join(rel);
                    if optional_metadata(&partition_dir)?.is_some_and(|meta| meta.is_dir()) {
                        directories.push(partition_dir);
                    }
                }
            }
            plan.stale_staging = stale_staging_dirs(store, &references, min_age, now)?;
        }
    }
    while let Some(dir) = directories.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            if file_type.is_dir() && matches!(mode, GcMode::Market(_)) {
                directories.push(path);
                continue;
            }
            if !file_type.is_file() || path.extension().is_none_or(|ext| ext != "parquet") {
                continue;
            }
            let meta = entry.metadata()?;
            let rel = path
                .strip_prefix(store.root())
                .expect("entry within market");
            if !references.contains(rel, &meta)
                && now
                    .duration_since(meta.modified()?)
                    .is_ok_and(|age| age >= min_age)
            {
                plan.orphans.push((path, meta.len()));
            }
        }
    }
    Ok(plan)
}

fn stale_staging_dirs(
    store: &DataStore,
    references: &References,
    min_age: Duration,
    now: SystemTime,
) -> Result<Vec<PathBuf>, StoreError> {
    let mut stale = Vec::new();
    let staging = store.staging_dir();
    if optional_metadata(&staging)?.is_some_and(|meta| meta.is_dir()) {
        for entry in fs::read_dir(staging)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            let path = entry.path();
            let relative = path
                .strip_prefix(store.root())
                .expect("entry within market");
            if meta.is_dir()
                && now
                    .duration_since(meta.modified()?)
                    .is_ok_and(|age| age >= min_age)
                && !references
                    .paths
                    .iter()
                    .any(|path| path.starts_with(relative))
            {
                stale.push(path);
            }
        }
    }
    Ok(stale)
}

fn history_snapshots(history: &Path) -> Result<Vec<(DateTime<Utc>, PathBuf)>, StoreError> {
    let mut snapshots = Vec::new();
    for entry in fs::read_dir(history)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json") || !entry.file_type()?.is_file() {
            continue;
        }
        let stamp = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| NaiveDateTime::parse_from_str(stem, ARCHIVE_TIMESTAMP_FORMAT).ok());
        let timestamp = match stamp {
            Some(stamp) => stamp.and_utc(),
            None => entry.metadata()?.modified()?.into(),
        };
        snapshots.push((timestamp, path));
    }
    snapshots.sort_unstable();
    Ok(snapshots)
}

fn history_references(root: &Path, path: &Path, mode: GcMode) -> Result<References, StoreError> {
    let bytes = fs::read(path)?;
    if matches!(mode, GcMode::Market(_)) {
        let manifest = parse_manifest(&bytes)?;
        return active_references(root, &manifest, true);
    }

    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    let mut references = References::default();
    for rel in manifest.referenced_paths() {
        match reference_file(root, rel) {
            Ok((path, Some(meta))) => references.insert(path, &meta),
            Err(StoreError::Io(err)) => return Err(err.into()),
            _ => (),
        }
    }
    Ok(references)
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
