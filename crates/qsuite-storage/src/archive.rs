use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Result, StorageError,
    blobs::{blob_path, put_blob, validate_sha256, verify_blob},
    fs::{atomic_write_bytes, ensure_dir},
};

const ARCHIVE_MANIFEST_VERSION: u32 = 1;
const ARCHIVE_DIR_NAME: &str = "archive";
const ARCHIVE_MANIFEST_FILE: &str = "manifest.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveKind {
    RawGeneration,
    AuditLog,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveEntry {
    pub sha256: String,
    pub kind: ArchiveKind,
    pub original_rel_path: String,
    pub original_size: u64,
    pub stored_sha256: String,
    pub stored_size: u64,
    pub compressed: bool,
    pub verified_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveManifest {
    pub version: u32,
    pub entries: BTreeMap<String, ArchiveEntry>,
}

impl Default for ArchiveManifest {
    fn default() -> Self {
        Self {
            version: ARCHIVE_MANIFEST_VERSION,
            entries: BTreeMap::new(),
        }
    }
}

/// Content-addressed archive manifest reusing `<backup_dir>/blobs/` and `<backup_dir>/archive/manifest.json`.
#[derive(Debug, Clone)]
pub struct ArchiveStore {
    backup_dir: PathBuf,
}

/// A verified CAS copy. The source owner can recheck its generation under
/// its own commit lock before adding the archive reference.
pub struct StagedArchive<'a> {
    store: &'a ArchiveStore,
    stored_sha: String,
    stored_size: u64,
}

impl ArchiveStore {
    pub fn new(backup_dir: impl Into<PathBuf>) -> Self {
        Self {
            backup_dir: backup_dir.into(),
        }
    }

    pub fn backup_dir(&self) -> &Path {
        &self.backup_dir
    }

    pub fn archive_dir(&self) -> PathBuf {
        self.backup_dir.join(ARCHIVE_DIR_NAME)
    }

    pub fn manifest_path(&self) -> PathBuf {
        self.archive_dir().join(ARCHIVE_MANIFEST_FILE)
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.backup_dir.join("blobs")
    }

    /// Loads `archive/manifest.json`, returning `Ok(None)` when absent and erroring if corrupt.
    pub fn load_manifest(&self) -> Result<Option<ArchiveManifest>> {
        let path = self.manifest_path();
        match fs::symlink_metadata(&path) {
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(StorageError::io("inspect archive manifest", &path, err)),
            Ok(meta) if !meta.is_file() => {
                return Err(StorageError::io(
                    "inspect archive manifest",
                    &path,
                    std::io::Error::new(
                        ErrorKind::InvalidData,
                        "archive manifest must be a regular file",
                    ),
                ));
            }
            Ok(_) => {}
        }
        let bytes =
            fs::read(&path).map_err(|e| StorageError::io("read archive manifest", &path, e))?;
        let manifest: ArchiveManifest = serde_json::from_slice(&bytes).map_err(|e| {
            StorageError::io(
                "parse archive manifest",
                &path,
                std::io::Error::new(ErrorKind::InvalidData, e),
            )
        })?;
        if manifest.version != ARCHIVE_MANIFEST_VERSION {
            return Err(StorageError::io(
                "validate archive manifest",
                &path,
                std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("unsupported archive manifest version {}", manifest.version),
                ),
            ));
        }
        Ok(Some(manifest))
    }

    /// Archives `src_path` into `<backup_dir>/blobs/`, read-back verifies the stored blob, and
    /// atomically updates `archive/manifest.json`. Deduplicated by `original_sha256` and `stored_sha256`.
    #[allow(clippy::too_many_arguments)]
    pub fn archive_file(
        &self,
        src_path: &Path,
        kind: ArchiveKind,
        original_rel_path: &str,
        original_sha256: &str,
        original_size: u64,
        compressed: bool,
        now: DateTime<Utc>,
    ) -> Result<ArchiveEntry> {
        let orig_sha = original_sha256.to_ascii_lowercase();
        validate_sha256(&orig_sha)?;

        self.stage_file(src_path)?.publish(
            kind,
            original_rel_path,
            &orig_sha,
            original_size,
            compressed,
            now,
        )
    }

    /// Copy and verify the large payload without holding a source-directory lock.
    pub fn stage_file(&self, src_path: &Path) -> Result<StagedArchive<'_>> {
        let bytes = fs::read(src_path)
            .map_err(|e| StorageError::io("read archive source file", src_path, e))?;
        let expected_stored_sha = format!("{:x}", Sha256::digest(&bytes));
        let expected_stored_size = bytes.len() as u64;

        let blobs_dir = self.blobs_dir();
        ensure_dir(&blobs_dir, 0o700)?;
        let stored_sha = put_blob(&blobs_dir, &bytes)?;
        if stored_sha != expected_stored_sha {
            return Err(StorageError::BlobHashMismatch {
                path: blob_path(&blobs_dir, &stored_sha)?,
                expected: expected_stored_sha,
                found: stored_sha,
            });
        }
        // Mandatory read-back verification before marking the archive entry verified.
        verify_blob(&blobs_dir, &stored_sha)?;
        let stored_path = blob_path(&blobs_dir, &stored_sha)?;
        let stored_size = fs::symlink_metadata(&stored_path)
            .map_err(|e| StorageError::io("stat archived blob", &stored_path, e))?
            .len();
        if stored_size != expected_stored_size {
            return Err(StorageError::io(
                "verify archived blob size",
                &stored_path,
                std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("expected {expected_stored_size} bytes, got {stored_size}"),
                ),
            ));
        }

        Ok(StagedArchive {
            store: self,
            stored_sha,
            stored_size,
        })
    }
}

impl StagedArchive<'_> {
    pub fn stored_sha256(&self) -> &str {
        &self.stored_sha
    }

    pub fn stored_size(&self) -> u64 {
        self.stored_size
    }

    /// Publish only after the caller has revalidated the source generation.
    pub fn publish(
        self,
        kind: ArchiveKind,
        original_rel_path: &str,
        original_sha256: &str,
        original_size: u64,
        compressed: bool,
        now: DateTime<Utc>,
    ) -> Result<ArchiveEntry> {
        let Self {
            store,
            stored_sha,
            stored_size,
        } = self;
        let orig_sha = original_sha256.to_ascii_lowercase();
        validate_sha256(&orig_sha)?;
        let mut manifest = store.load_manifest()?.unwrap_or_default();
        if let Some(existing) = manifest.entries.get(&orig_sha)
            && !existing.verified_at.is_empty()
            && existing.stored_sha256 == stored_sha
            && existing.stored_size == stored_size
        {
            return Ok(existing.clone());
        }

        let entry = ArchiveEntry {
            sha256: orig_sha.clone(),
            kind,
            original_rel_path: original_rel_path.to_owned(),
            original_size,
            stored_sha256: stored_sha,
            stored_size,
            compressed,
            verified_at: now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        };
        manifest.entries.insert(orig_sha, entry.clone());
        ensure_dir(&store.archive_dir(), 0o700)?;
        let mut raw = serde_json::to_vec_pretty(&manifest).map_err(|e| {
            StorageError::io(
                "serialize archive manifest",
                &store.manifest_path(),
                std::io::Error::new(ErrorKind::InvalidData, e),
            )
        })?;
        raw.push(b'\n');
        atomic_write_bytes(&store.manifest_path(), &raw)?;
        Ok(entry)
    }
}

impl ArchiveStore {
    /// Fast metadata-only check suitable for the control plane (zero full-file reads).
    pub fn has_verified_entry(&self, original_sha256: &str) -> Result<bool> {
        let orig_sha = original_sha256.to_ascii_lowercase();
        let Some(manifest) = self.load_manifest()? else {
            return Ok(false);
        };
        let Some(entry) = manifest.entries.get(&orig_sha) else {
            return Ok(false);
        };
        if entry.verified_at.is_empty() {
            return Ok(false);
        }
        let Ok(path) = blob_path(&self.blobs_dir(), &entry.stored_sha256) else {
            return Ok(false);
        };
        match fs::symlink_metadata(&path) {
            Ok(meta) => Ok(meta.is_file() && meta.len() == entry.stored_size),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
            Err(err) => Err(StorageError::io("inspect archived blob", &path, err)),
        }
    }

    /// Full SHA-256 read-back verification for offline tools and tests.
    pub fn verify_entry_readback(&self, original_sha256: &str) -> Result<Option<ArchiveEntry>> {
        let orig_sha = original_sha256.to_ascii_lowercase();
        let Some(manifest) = self.load_manifest()? else {
            return Ok(None);
        };
        let Some(entry) = manifest.entries.get(&orig_sha) else {
            return Ok(None);
        };
        if entry.verified_at.is_empty() {
            return Ok(None);
        }
        verify_blob(&self.blobs_dir(), &entry.stored_sha256)?;
        Ok(Some(entry.clone()))
    }

    /// Restores an archived blob to `dest` after verifying its SHA-256 digest.
    pub fn restore_file(&self, original_sha256: &str, dest: &Path) -> Result<ArchiveEntry> {
        let orig_sha = original_sha256.to_ascii_lowercase();
        let manifest = self.load_manifest()?.ok_or_else(|| {
            StorageError::io(
                "load archive manifest",
                &self.manifest_path(),
                std::io::Error::new(ErrorKind::NotFound, "archive manifest missing"),
            )
        })?;
        let entry = manifest.entries.get(&orig_sha).ok_or_else(|| {
            StorageError::io(
                "lookup archive entry",
                &self.manifest_path(),
                std::io::Error::new(
                    ErrorKind::NotFound,
                    format!("archive entry {orig_sha} not found"),
                ),
            )
        })?;
        let bytes = crate::blobs::read_blob(&self.blobs_dir(), &entry.stored_sha256)?;
        if bytes.len() as u64 != entry.stored_size {
            return Err(StorageError::io(
                "verify restored archive size",
                dest,
                std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("expected {} bytes, got {}", entry.stored_size, bytes.len()),
                ),
            ));
        }
        if let Some(parent) = dest.parent()
            && !parent.as_os_str().is_empty()
        {
            ensure_dir(parent, 0o750)?;
        }
        atomic_write_bytes(dest, &bytes)?;
        Ok(entry.clone())
    }

    /// Returns all `stored_sha256` blob hashes referenced by the archive manifest.
    pub fn referenced_blob_hashes(&self) -> Result<BTreeSet<String>> {
        let Some(manifest) = self.load_manifest()? else {
            return Ok(BTreeSet::new());
        };
        Ok(manifest
            .entries
            .into_values()
            .map(|e| e.stored_sha256)
            .collect())
    }
}
