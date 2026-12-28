use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use crate::crypto::manifest::CryptoManifest;
use crate::crypto::store::CryptoDataStore;
use crate::error::StoreError;
use crate::market_gc::{
    GcReport, HISTORY_DIR, history_exists, read_gc_archive, require_own_history,
    validate_market_root,
};
use crate::store::verify_file_integrity;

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
    validate_market_root(crypto_root)?;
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
    validate_market_root(crypto_root)?;
    store.with_read_lock(|| collect_and_apply(&store, keep_history, min_age, true))
}

fn collect_and_apply(
    store: &CryptoDataStore,
    keep_history: usize,
    min_age: Duration,
    dry_run: bool,
) -> Result<GcReport, StoreError> {
    // Like the outer store, crypto cannot own all of data/ or staging.
    // Its independently published archives still follow the same retention order.
    store.read_manifest()?;
    let mut report = GcReport::default();
    let history = store.root().join(HISTORY_DIR);
    if !history_exists(&history)? {
        return Ok(report);
    }
    require_own_history(&history)?;
    let mut entries = Vec::new();
    for entry in fs::read_dir(&history)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let path = entry.path();
        let Some(archive) = read_gc_archive(&path)? else {
            continue;
        };
        if let Ok(manifest) = serde_json::from_slice::<CryptoManifest>(&archive.bytes)
            && manifest.validate_header().is_ok()
        {
            entries.push(path);
        }
    }
    entries.sort();
    let now = SystemTime::now();
    for path in entries
        .iter()
        .take(entries.len().saturating_sub(keep_history))
    {
        let meta = fs::symlink_metadata(path)?;
        if meta.is_file() && is_old_enough(&meta, now, min_age) {
            if !dry_run {
                fs::remove_file(path)?;
            }
            report.pruned_manifests += 1;
        }
    }
    Ok(report)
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
