use std::collections::{HashMap, HashSet};
use std::fs::{self, Metadata};
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};

use chrono::{DateTime, NaiveDateTime, Utc};

use crate::manifest::{manifest_id_of_bytes, normalize_manifest_id};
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
    gc_unreferenced_parquet_locked(root, keep_history, min_age, || {
        Ok(pinned_manifest_ids.clone())
    })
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
    let store = DataStore::new(root);
    let _lock = acquire_gc_lock(&store)?;
    let pinned_manifest_ids = collect_pins()?;
    Ok(collect_gc(
        &store,
        GcMode::Market(keep_history),
        min_age,
        SystemTime::now(),
        &pinned_manifest_ids,
    )?
    .apply()?)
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
    preview_unreferenced_parquet_locked(root, keep_history, min_age, || {
        Ok(pinned_manifest_ids.clone())
    })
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
        GcMode::Market(keep_history),
        min_age,
        SystemTime::now(),
        &pinned_manifest_ids,
    )?
    .report();
    drop(lock);
    Ok(report)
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
    let old_id = manifest_id_of_bytes(&previous);
    let history = store.root().join(HISTORY_DIR);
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
            // Refresh recency so re-archiving the same manifest keeps it at the head of history.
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
            write_manifest_atomic(&dest, &previous)?;
            sync_dir(&history)?;
        }
    }
    sync_dir(store.root())
}

pub(crate) fn is_hex_manifest_id(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

pub(crate) fn resolve_local_manifest_bytes(
    root: &Path,
    manifest_id: &str,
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
        // Legacy fallback: scan only non-content-addressed (timestamp-named) files.
        for entry in fs::read_dir(&history)? {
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
    migrations: Vec<(PathBuf, String, PathBuf, SystemTime)>,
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
        if (!self.expired.is_empty() || !self.migrations.is_empty())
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
    let current_raw =
        current_bytes(store)?.ok_or_else(|| StoreError::ManifestNotFound(store.manifest_path()))?;
    let current_id = manifest_id_of_bytes(&current_raw);
    let (_, mut references) = verified_current(store)?;
    let mut normalized_pins = HashSet::with_capacity(pinned_manifest_ids.len());
    for pin in pinned_manifest_ids {
        normalized_pins.insert(normalize_manifest_id(pin)?);
    }
    // Fail-closed: every pinned manifest must exist and validate before deleting anything.
    for pin_id in &normalized_pins {
        if *pin_id == current_id {
            continue;
        }
        let (_, bytes) = resolve_local_manifest_bytes(store.root(), pin_id)?;
        let manifest = parse_manifest(&bytes)?;
        let pinned_refs =
            active_references(store.root(), &manifest, matches!(mode, GcMode::Market(_)))?;
        references.extend(pinned_refs);
    }
    let history = store.root().join(HISTORY_DIR);
    let mut plan = GcPlan {
        history: history_exists(&history)?.then_some(history),
        expired: Vec::new(),
        migrations: Vec::new(),
        orphans: Vec::new(),
        stale_staging: Vec::new(),
    };
    if let Some(history) = &plan.history {
        let keep_history = match mode {
            GcMode::Market(keep_history) => Some(keep_history),
            GcMode::Legacy => None,
        };
        let (ordered, duplicates) = history_snapshots(history)?;
        plan.expired.extend(duplicates);
        let mut retained = 0;
        for (ts, id, path) in ordered.into_iter().rev() {
            if id == current_id {
                // Current ID never consumes a history retention slot.
                continue;
            }
            let is_pinned = normalized_pins.contains(&id);
            if !is_pinned && keep_history == Some(retained) {
                plan.expired.push(path);
                continue;
            }
            match history_references(store.root(), &path, mode) {
                Ok(archived) => {
                    references.extend(archived);
                    if keep_history.is_some() {
                        let is_hex = path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .is_some_and(is_hex_manifest_id);
                        if !is_hex {
                            let dst = history.join(format!("{id}.json"));
                            plan.migrations.push((path, id, dst, SystemTime::from(ts)));
                        }
                    }
                    if !is_pinned {
                        retained += 1;
                    }
                }
                Err(StoreError::Io(err)) => return Err(err.into()),
                Err(err) if is_pinned => return Err(err),
                Err(_) if keep_history.is_some() => plan.expired.push(path),
                Err(err) => return Err(err),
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

#[allow(clippy::type_complexity)]
fn history_snapshots(
    history: &Path,
) -> Result<(Vec<(DateTime<Utc>, String, PathBuf)>, Vec<PathBuf>), StoreError> {
    let mut by_id: HashMap<String, (DateTime<Utc>, PathBuf, bool)> = HashMap::new();
    let mut duplicates = Vec::new();
    for entry in fs::read_dir(history)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() {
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
        if let Some((prev_ts, prev_path, prev_is_hex)) = by_id.get_mut(&actual_id) {
            let newest_ts = (*prev_ts).max(timestamp);
            let replace_path = match (is_hex, *prev_is_hex) {
                (true, false) => true,
                (false, true) => false,
                _ => timestamp > *prev_ts || (timestamp == *prev_ts && path > *prev_path),
            };
            *prev_ts = newest_ts;
            if replace_path {
                let old_path = std::mem::replace(prev_path, path);
                *prev_is_hex = is_hex;
                duplicates.push(old_path);
            } else {
                duplicates.push(path);
            }
        } else {
            by_id.insert(actual_id, (timestamp, path, is_hex));
        }
    }
    let mut snapshots: Vec<(DateTime<Utc>, String, PathBuf)> = by_id
        .into_iter()
        .map(|(id, (ts, path, _))| (ts, id, path))
        .collect();
    snapshots.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok((snapshots, duplicates))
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
