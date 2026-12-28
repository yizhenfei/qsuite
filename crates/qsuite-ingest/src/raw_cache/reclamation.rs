//! Only a previously archived, sealed raw pair can leave the local cache.
//! A generation directory may also contain an independently published store.
use super::coordination::{FileStamp, MaintenanceLocks, ReadWindow, Source, owner, raw_namespace};
use super::{
    GENERATIONS_DIR, META_EXTENSION, RAW_GENERATION_MIN_RETENTION, RawMaintenanceReport, RawMeta,
    verify_payload_and_read,
};
use crate::IngestError;
use chrono::{DateTime, Utc};
use qsuite_store::{ArchiveEntry, ArchiveKind, ArchiveStore, blob_path};
use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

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
    source: Source,
    blob: PathBuf,
    archived: FileStamp,
    meta: RawMeta,
    active: (String, Option<u64>, String),
}

// Compare the active generation, not its gzip representation. The current
// maintenance run may itself compress the live response between the scans.
fn active_generation(
    parent: &Path,
    sidecar: &Path,
    hash: &str,
) -> Option<(String, Option<u64>, String)> {
    let mut current = None;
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
            if meta.sha256.eq_ignore_ascii_case(hash) {
                return None;
            }
            if entry.file_name() == sidecar.file_name()? {
                current = Some((meta.sha256, meta.generation, meta.fetched_at));
            }
        }
    }
    current
}

fn inspect(
    root: &Path,
    entry: &ArchiveEntry,
    archive: &ArchiveStore,
    now: DateTime<Utc>,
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
    let dir = root.join(generation);
    if !raw_namespace(root, &dir) {
        return None;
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
    {
        return None;
    }
    let active = active_generation(&root.join(generations.parent()?), &sidecar, &entry.sha256)?;
    let bytes = fs::read(&sidecar).ok()?;
    let meta: RawMeta = serde_json::from_slice(&bytes).ok()?;
    let sealed = DateTime::parse_from_rfc3339(meta.sealed_at.as_ref()?).ok()?;
    let min_age = chrono::TimeDelta::seconds(RAW_GENERATION_MIN_RETENTION.as_secs() as i64);
    let source = Source::read(&sidecar, &payload, &meta).ok()?;
    let blob = blob_path(&archive.blobs_dir(), &entry.stored_sha256).ok()?;
    if now.signed_duration_since(sealed) < min_age
        || meta.payload_file.as_deref()? != name
        || meta.sha256 != entry.sha256
        || meta.byte_size != entry.original_size
        || fs::symlink_metadata(&payload).ok()?.len() != entry.stored_size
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
    let archived = FileStamp::read(&blob).ok()?;
    if archived.size != entry.stored_size {
        return None;
    }
    Some(RawPair {
        payload,
        sidecar,
        meta_bytes: bytes,
        source,
        blob,
        archived,
        meta,
        active,
    })
}

impl RawPair {
    fn verified(&self) -> bool {
        let name = self.payload.to_string_lossy();
        verify_payload_and_read(&name, &self.payload, &self.meta, false).is_ok()
            && verify_payload_and_read(&name, &self.blob, &self.meta, false).is_ok()
    }

    fn unchanged(&self, root: &Path) -> bool {
        self.source.matches(root, &self.sidecar, &self.payload) && self.archived.matches(&self.blob)
    }
}

#[derive(Default)]
pub(super) struct RawReclaimPlan {
    pairs: Vec<(ArchiveEntry, RawPair)>,
    // Do not change the representation of a previously archived plaintext
    // candidate during maintenance. Its preview and apply must name one pair.
    pub archived_plain: HashSet<PathBuf>,
    pub locks: MaintenanceLocks,
}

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
            let Some(pair) = inspect(root, &entry, archive, now) else {
                continue;
            };
            if plan
                .locks
                .acquire(owner(&pair.sidecar), true, report)
                .is_none()
            {
                continue;
            }
            if pair.verified() && pair.unchanged(root) {
                if !entry.compressed {
                    plan.archived_plain.insert(pair.payload.clone());
                }
                plan.pairs.push((entry, pair));
            } else {
                report.warnings.push(format!(
                    "preserved unverified raw generation: {}",
                    entry.sha256
                ));
            }
        }
        Ok(plan)
    }

    pub(super) fn apply(
        mut self,
        root: &Path,
        now: DateTime<Utc>,
        archive: Option<&ArchiveStore>,
        dry_run: bool,
        report: &mut RawMaintenanceReport,
    ) -> Result<(), IngestError> {
        let Some(archive) = archive.filter(|_| !self.pairs.is_empty()) else {
            return Ok(());
        };
        // A different generation may have been archived since planning.
        // Bind this round's parsed entries to the manifest file we actually read.
        let path = archive.manifest_path();
        let Ok(stamp) = FileStamp::read(&path) else {
            report
                .warnings
                .push("preserved raw generations: archive manifest unavailable".into());
            return Ok(());
        };
        let Some(manifest) = archive.load_manifest().map_err(std::io::Error::other)? else {
            return Ok(());
        };
        for (entry, pair) in self.pairs {
            let dir = owner(&pair.sidecar);
            if self.locks.acquire(dir, true, report).is_none() {
                continue;
            }
            let Ok(window) = ReadWindow::start(&[&pair.payload, &pair.sidecar, &pair.blob, &path])
            else {
                report.warnings.push(format!(
                    "preserved unobservable raw generation: {}",
                    entry.sha256
                ));
                continue;
            };
            if manifest.entries.get(&entry.sha256) != Some(&entry)
                || !pair.unchanged(root)
                || !pair.verified()
            {
                report.warnings.push(format!(
                    "preserved changed raw generation: {}",
                    entry.sha256
                ));
                continue;
            }
            // The last decompression may have run through an unlinked handle.
            // Recheck the names, both pairs, all active references and the
            // manifest under the writer's lock, then keep it through unlink.
            let Some(_guard) = self.locks.acquire(dir, dry_run, report) else {
                continue;
            };
            if inspect(root, &entry, archive, now).as_ref() != Some(&pair)
                || !stamp.matches(&path)
                || !window.unchanged()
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
            let freed = entry
                .stored_size
                .saturating_add(pair.meta_bytes.len() as u64);
            report.uneligible_bytes = report.uneligible_bytes.saturating_sub(freed);
            report.freed_bytes = report.freed_bytes.saturating_add(freed);
        }
        Ok(())
    }
}
