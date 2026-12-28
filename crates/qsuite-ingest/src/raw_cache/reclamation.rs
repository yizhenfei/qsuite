//! Only a previously archived, sealed raw pair can leave the local cache.
//! A generation directory may also contain an independently published store.
use super::{
    GENERATIONS_DIR, META_EXTENSION, RAW_GENERATION_MIN_RETENTION, RawMaintenanceReport, RawMeta,
    verify_payload_and_read,
};
use crate::IngestError;
use chrono::{DateTime, Utc};
use qsuite_store::{ArchiveEntry, ArchiveKind, ArchiveStore, blob_path};
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::time::SystemTime;

// Do not descend into another publisher's namespace, even if a marker is
// unreadable. Only explicit raw names are removable if a new store appears.
pub(super) fn belongs_to_market(dir: &Path) -> bool {
    dir.file_name().is_some_and(|name| name == "manifest.history")
        || [".lock", "manifest.json", "manifest.history"].iter().any(|marker| {
            !matches!(fs::symlink_metadata(dir.join(marker)), Err(err) if err.kind() == ErrorKind::NotFound)
        })
}

// RawCache replaces the original extension with .meta.json. A matching stem
// alone cannot identify the payload (notably .parquet and manifest.json).
pub(super) fn raw_payload_matches_meta(meta: &Path, payload: &Path) -> bool {
    let Some(name) = payload.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    let plain = name.strip_suffix(".gz").unwrap_or(name);
    let path = payload.with_file_name(plain);
    !plain.eq_ignore_ascii_case("manifest.json")
        && !plain.ends_with(".meta.json")
        && !plain.ends_with(".done.json")
        && matches!(
            path.extension().and_then(|s| s.to_str()),
            Some("txt" | "json" | "csv" | "zip" | "xls" | "xlsx" | "js" | "html" | "bin")
        )
        && path.with_extension(META_EXTENSION) == meta
        && fs::symlink_metadata(payload).is_ok_and(|m| m.is_file())
}

#[derive(PartialEq)]
struct RawPair {
    payload: PathBuf,
    sidecar: PathBuf,
    meta_bytes: Vec<u8>,
    modified: SystemTime,
    size: u64,
}

fn inactive(parent: &Path, sidecar: &Path, hash: &str) -> Option<bool> {
    let mut current_exists = false;
    for entry in fs::read_dir(parent).ok()? {
        let entry = entry.ok()?;
        if entry.file_name().to_str()?.ends_with(".meta.json") {
            if !entry.file_type().ok()?.is_file() {
                return None;
            }
            let meta: RawMeta = serde_json::from_slice(&fs::read(entry.path()).ok()?).ok()?;
            if meta.sha256.len() != 64 || !meta.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            current_exists |= entry.file_name() == sidecar.file_name()?;
            if meta.sha256.eq_ignore_ascii_case(hash) {
                return Some(false);
            }
        }
    }
    Some(current_exists)
}

fn paired_generation(
    root: &Path,
    entry: &ArchiveEntry,
    archive: &ArchiveStore,
    now: DateTime<Utc>,
    report: &mut RawMaintenanceReport,
) -> Option<RawPair> {
    let relative = Path::new(&entry.original_rel_path);
    let generation = relative.parent()?;
    let generations = generation.parent()?;
    if entry.kind != ArchiveKind::RawGeneration
        || DateTime::parse_from_rfc3339(&entry.verified_at).is_err()
        || relative.starts_with("intraday")
        || generations.file_name()? != GENERATIONS_DIR
        || generation.file_name()?.to_str()? != entry.sha256
        || relative
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return None;
    }
    let payload = root.join(relative);
    if !fs::symlink_metadata(root).ok()?.is_dir() || belongs_to_market(root) {
        return None;
    }
    let mut dir = root.to_path_buf();
    for component in generation.components() {
        dir.push(component);
        if !fs::symlink_metadata(&dir).ok()?.is_dir() || belongs_to_market(&dir) {
            return None;
        }
    }
    let name = relative.file_name()?.to_str()?;
    let plain = if entry.compressed {
        name.strip_suffix(".gz")?
    } else {
        name
    };
    let sidecar = dir.join(plain).with_extension(META_EXTENSION);
    if !raw_payload_matches_meta(&sidecar, &payload)
        || !fs::symlink_metadata(&sidecar).ok()?.is_file()
        || !inactive(&root.join(generations.parent()?), &sidecar, &entry.sha256)?
    {
        return None;
    }
    let bytes = fs::read(&sidecar).ok()?;
    let meta: RawMeta = serde_json::from_slice(&bytes).ok()?;
    let sealed = DateTime::parse_from_rfc3339(meta.sealed_at.as_ref()?).ok()?;
    let min_age = chrono::TimeDelta::seconds(RAW_GENERATION_MIN_RETENTION.as_secs() as i64);
    let file = fs::symlink_metadata(&payload).ok()?;
    let blob = blob_path(&archive.blobs_dir(), &entry.stored_sha256).ok()?;
    if now.signed_duration_since(sealed) < min_age
        || meta.payload_file.as_deref()? != name
        || meta.sha256 != entry.sha256
        || meta.byte_size != entry.original_size
        || file.len() != entry.stored_size
    {
        return None;
    }
    if entry.compressed {
        if meta.compression.as_deref() != Some("gzip")
            || meta.compressed_sha256.as_ref()? != &entry.stored_sha256
            || meta.compressed_size? != entry.stored_size
        {
            return None;
        }
    } else if meta.compression.is_some() || entry.stored_sha256 != meta.sha256 {
        return None;
    }
    // Streaming checks cover the local copy and the actual archived bytes,
    // including the digest and uncompressed size of gzip members.
    if !fs::symlink_metadata(&blob).is_ok_and(|m| m.is_file() && m.len() == entry.stored_size)
        || verify_payload_and_read(name, &payload, &meta, false).is_err()
        || verify_payload_and_read(name, &blob, &meta, false).is_err()
    {
        report.warnings.push(format!(
            "preserved unverified raw generation: {}",
            entry.sha256
        ));
        return None;
    }
    Some(RawPair {
        payload,
        sidecar,
        meta_bytes: bytes,
        modified: file.modified().ok()?,
        size: file.len(),
    })
}

#[derive(Default)]
pub(super) struct RawReclaimPlan(Vec<(ArchiveEntry, RawPair)>);

impl RawReclaimPlan {
    pub(super) fn collect(
        root: &Path,
        now: DateTime<Utc>,
        archive: Option<&ArchiveStore>,
        report: &mut RawMaintenanceReport,
    ) -> Result<Self, IngestError> {
        let mut plan = Self::default();
        let Some(archive) = archive else {
            return Ok(plan);
        };
        let Some(manifest) = archive.load_manifest().map_err(std::io::Error::other)? else {
            return Ok(plan);
        };
        for (hash, entry) in manifest.entries {
            if hash != entry.sha256 || entry.kind != ArchiveKind::RawGeneration {
                continue;
            }
            if let Some(pair) = paired_generation(root, &entry, archive, now, report) {
                plan.0.push((entry, pair));
            }
        }
        Ok(plan)
    }

    pub(super) fn apply(
        self,
        root: &Path,
        now: DateTime<Utc>,
        archive: Option<&ArchiveStore>,
        dry_run: bool,
        report: &mut RawMaintenanceReport,
    ) -> Result<(), IngestError> {
        let Some(archive) = archive.filter(|_| !self.0.is_empty()) else {
            return Ok(());
        };
        let Some(manifest) = archive.load_manifest().map_err(std::io::Error::other)? else {
            return Ok(());
        };
        for (entry, pair) in self.0 {
            if manifest.entries.get(&entry.sha256) != Some(&entry)
                || paired_generation(root, &entry, archive, now, report).as_ref() != Some(&pair)
            {
                report.warnings.push(format!(
                    "preserved changed raw generation: {}",
                    entry.sha256
                ));
                continue;
            }
            if !dry_run {
                fs::remove_file(&pair.payload)?;
                fs::remove_file(&pair.sidecar)?;
                if let Some(dir) = pair.payload.parent()
                    && let Err(err) = fs::remove_dir(dir)
                    && !matches!(
                        err.kind(),
                        ErrorKind::NotFound | ErrorKind::DirectoryNotEmpty
                    )
                {
                    return Err(err.into());
                }
            }
            report.deleted_generations += 1;
            let freed = pair.size.saturating_add(pair.meta_bytes.len() as u64);
            report.uneligible_bytes = report.uneligible_bytes.saturating_sub(freed);
            report.freed_bytes = report.freed_bytes.saturating_add(freed);
        }
        Ok(())
    }
}
