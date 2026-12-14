use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Datelike, FixedOffset, Utc};
use qsuite_core::TradeDate;
use qsuite_store::hash_and_size_file;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::IngestError;

const META_EXTENSION: &str = "meta.json";
const BEIJING_OFFSET_SECS: i32 = 8 * 3600;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Metadata persisted alongside each raw payload under `<data_root>/raw/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawMeta {
    pub url: String,
    pub fetched_at: String,
    pub status: u16,
    pub byte_size: u64,
    pub sha256: String,
}

/// Atomic cache manager for raw HTTP responses and `*.meta.json` sidecars.
#[derive(Debug, Clone)]
pub struct RawCache {
    root: PathBuf,
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

pub(crate) fn atomic_write_bytes(target: &Path, bytes: &[u8]) -> Result<(), IngestError> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = target.with_extension(format!("tmp.{}.{}", std::process::id(), seq));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        qsuite_store::sync_file_for_path(&f, &tmp)?;
    }
    fs::rename(&tmp, target)?;
    Ok(())
}

impl RawCache {
    /// Creates a `RawCache` rooted at `<data_root>/raw`.
    pub fn new(raw_root: impl Into<PathBuf>) -> Self {
        Self {
            root: raw_root.into(),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn data_path(&self, rel_path: &str) -> PathBuf {
        self.root.join(rel_path)
    }

    pub fn meta_path(&self, rel_path: &str) -> PathBuf {
        self.root.join(rel_path).with_extension(META_EXTENSION)
    }

    /// Atomically persists a raw payload and its companion `*.meta.json`.
    pub fn write(
        &self,
        rel_path: &str,
        url: &str,
        status: u16,
        body: &[u8],
    ) -> Result<RawMeta, IngestError> {
        let meta = RawMeta {
            url: url.to_owned(),
            fetched_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            status,
            byte_size: body.len() as u64,
            sha256: sha256_hex(body),
        };
        let mut meta_bytes = serde_json::to_vec_pretty(&meta)?;
        meta_bytes.push(b'\n');
        atomic_write_bytes(&self.data_path(rel_path), body)?;
        atomic_write_bytes(&self.meta_path(rel_path), &meta_bytes)?;
        Ok(meta)
    }

    /// Reads and parses `*.meta.json` for `rel_path`.
    pub fn read_meta(&self, rel_path: &str) -> Result<RawMeta, IngestError> {
        let bytes = fs::read(self.meta_path(rel_path))?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Reads `rel_path` after verifying byte size and SHA-256 against `*.meta.json`.
    pub fn read_verified(&self, rel_path: &str) -> Result<(Vec<u8>, RawMeta), IngestError> {
        let meta = self.read_meta(rel_path)?;
        let data_path = self.data_path(rel_path);
        if !data_path.is_file() {
            return Err(IngestError::RawIntegrityMismatch {
                path: rel_path.to_owned(),
                detail: "payload file missing".into(),
            });
        }
        let (size, sha256) = hash_and_size_file(&data_path)?;
        if size != meta.byte_size || sha256 != meta.sha256 {
            return Err(IngestError::RawIntegrityMismatch {
                path: rel_path.to_owned(),
                detail: format!(
                    "expected ({}, {}), got ({size}, {sha256})",
                    meta.byte_size, meta.sha256
                ),
            });
        }
        Ok((fs::read(&data_path)?, meta))
    }

    /// Returns `true` if both payload and sidecar exist and pass SHA-256 verification.
    pub fn is_valid(&self, rel_path: &str) -> bool {
        let Ok(meta) = self.read_meta(rel_path) else {
            return false;
        };
        let data_path = self.data_path(rel_path);
        matches!(
            hash_and_size_file(&data_path),
            Ok((size, sha256)) if size == meta.byte_size && sha256 == meta.sha256
        )
    }

    /// Returns `true` if a historical segment ended before `cutoff_date`, was fetched after `segment_end`, and passes integrity checks.
    pub fn should_skip_frozen(
        &self,
        rel_path: &str,
        segment_end: TradeDate,
        cutoff_date: TradeDate,
        force: bool,
    ) -> bool {
        if force || segment_end >= cutoff_date {
            return false;
        }
        self.fetched_beijing_date(rel_path)
            .is_some_and(|date| date > segment_end)
            && self.is_valid(rel_path)
    }

    pub fn is_fresh_on(&self, rel_path: &str, min_date: TradeDate, force: bool) -> bool {
        !force
            && self
                .fetched_beijing_date(rel_path)
                .is_some_and(|date| date >= min_date)
            && self.is_valid(rel_path)
    }

    fn fetched_beijing_date(&self, rel_path: &str) -> Option<TradeDate> {
        let meta = self.read_meta(rel_path).ok()?;
        let dt = DateTime::parse_from_rfc3339(&meta.fetched_at).ok()?;
        let local = dt.with_timezone(&FixedOffset::east_opt(BEIJING_OFFSET_SECS)?);
        TradeDate::from_ymd(local.year(), local.month() as u8, local.day() as u8).ok()
    }
}
