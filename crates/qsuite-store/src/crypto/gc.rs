use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use crate::crypto::manifest::CryptoManifest;
use crate::crypto::store::CryptoDataStore;
use crate::error::StoreError;
use crate::market_gc::GcReport;
use crate::store::{DATA_DIR, MANIFEST_FILE, STAGING_DIR, verify_file_integrity};

const HISTORY_DIR: &str = "manifest.history";

pub fn validate_crypto_manifest(crypto_root: &Path) -> Result<CryptoManifest, StoreError> {
    let store = CryptoDataStore::new(crypto_root);
    store.with_read_lock(|| {
        let manifest = store.read_manifest()?;
        for (rel, expected_size, expected_sha) in manifest.referenced_files() {
            verify_file_integrity(crypto_root, rel, expected_size, expected_sha)?;
        }
        Ok(manifest)
    })
}

pub fn gc_unreferenced_crypto_parquet(
    crypto_root: &Path,
    keep_history: usize,
    min_age: Duration,
) -> Result<GcReport, StoreError> {
    let store = CryptoDataStore::new(crypto_root);
    if !store.manifest_path().is_file() {
        return Ok(GcReport::default());
    }
    let _lock = store.acquire_write_lock()?;
    collect_and_apply(&store, keep_history, min_age, false)
}

pub fn preview_unreferenced_crypto_parquet(
    crypto_root: &Path,
    keep_history: usize,
    min_age: Duration,
) -> Result<GcReport, StoreError> {
    let store = CryptoDataStore::new(crypto_root);
    if !store.manifest_path().is_file() {
        return Ok(GcReport::default());
    }
    store.with_read_lock(|| collect_and_apply(&store, keep_history, min_age, true))
}

fn collect_and_apply(
    store: &CryptoDataStore,
    keep_history: usize,
    min_age: Duration,
    dry_run: bool,
) -> Result<GcReport, StoreError> {
    let now = SystemTime::now();
    let mut keep_paths: HashSet<String> = HashSet::new();
    let current = store.read_manifest()?;
    for (rel, _, _) in current.referenced_files() {
        keep_paths.insert(rel.to_owned());
    }

    let history_dir = store.root().join(HISTORY_DIR);
    let mut pruned_manifests = Vec::new();
    if history_dir.is_dir() {
        let mut entries: Vec<PathBuf> = fs::read_dir(&history_dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("json"))
            .collect();
        entries.sort();
        let split = entries.len().saturating_sub(keep_history);
        let (to_prune, to_keep) = entries.split_at(split);
        pruned_manifests.extend(to_prune.iter().cloned());
        for p in to_keep {
            if let Ok(bytes) = fs::read(p)
                && let Ok(m) = serde_json::from_slice::<CryptoManifest>(&bytes)
                && m.validate_header().is_ok()
            {
                for (rel, _, _) in m.referenced_files() {
                    keep_paths.insert(rel.to_owned());
                }
            }
        }
    }

    let mut report = GcReport::default();
    let data_dir = store.root().join(DATA_DIR);
    let mut parquet_files = Vec::new();
    if data_dir.is_dir() {
        collect_parquet_files(&data_dir, &mut parquet_files)?;
    }

    for path in parquet_files {
        let rel = path
            .strip_prefix(store.root())
            .map_err(|_| StoreError::InvariantViolation("gc path outside crypto root".into()))?
            .to_string_lossy()
            .replace('\\', "/");
        if keep_paths.contains(&rel) || rel == MANIFEST_FILE {
            continue;
        }
        let meta = fs::metadata(&path)?;
        if !is_old_enough(&meta, now, min_age) {
            continue;
        }
        report.deleted_parquet_files += 1;
        report.freed_bytes += meta.len();
        if !dry_run {
            let _ = fs::remove_file(&path);
        }
    }

    for path in pruned_manifests {
        let meta = fs::metadata(&path)?;
        if !is_old_enough(&meta, now, min_age) {
            continue;
        }
        report.pruned_manifests += 1;
        if !dry_run {
            let _ = fs::remove_file(&path);
        }
    }

    let staging = store.root().join(STAGING_DIR);
    if !dry_run && staging.is_dir() {
        for entry in fs::read_dir(&staging)? {
            let path = entry?.path();
            if let Ok(meta) = fs::metadata(&path)
                && is_old_enough(&meta, now, min_age)
            {
                if path.is_dir() {
                    let _ = fs::remove_dir_all(&path);
                } else {
                    let _ = fs::remove_file(&path);
                }
            }
        }
    }

    Ok(report)
}

fn collect_parquet_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), StoreError> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_parquet_files(&path, out)?;
        } else if path.extension().and_then(|s| s.to_str()) == Some("parquet") {
            out.push(path);
        }
    }
    Ok(())
}

fn is_old_enough(meta: &fs::Metadata, now: SystemTime, min_age: Duration) -> bool {
    if min_age.is_zero() {
        return true;
    }
    meta.modified()
        .ok()
        .and_then(|m| now.duration_since(m).ok())
        .is_some_and(|age| age >= min_age)
}
