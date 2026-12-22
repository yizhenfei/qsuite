use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Datelike, FixedOffset, Utc};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use qsuite_core::TradeDate;
use qsuite_store::{ArchiveKind, ArchiveStore, hash_and_size_file};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::IngestError;

const META_EXTENSION: &str = "meta.json";
const GENERATIONS_DIR: &str = ".generations";
const BEIJING_OFFSET_SECS: i32 = 8 * 3600;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Minimum retention period for sealed superseded `raw/` generations (30 days).
pub const RAW_GENERATION_MIN_RETENTION: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// Metadata persisted alongside each raw payload under `<data_root>/raw/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawMeta {
    pub url: String,
    pub fetched_at: String,
    pub status: u16,
    pub byte_size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compressed_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compressed_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_at: Option<String>,
}

/// Summary of `raw/` cache compression, archiving, and generation GC.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RawMaintenanceReport {
    pub compressed_files: usize,
    pub deduplicated_files: usize,
    pub archived_generations: usize,
    pub deleted_generations: usize,
    pub saved_bytes: u64,
    pub freed_bytes: u64,
    pub uneligible_bytes: u64,
    pub warnings: Vec<String>,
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

fn hash_and_size_reader(mut reader: impl Read) -> Result<(u64, String), std::io::Error> {
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    Ok((total, hex))
}

fn temp_sibling(target: &Path, suffix: &str) -> PathBuf {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "payload".into());
    target.with_file_name(format!(".{name}.{suffix}.{}.{}", std::process::id(), seq))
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

fn gzip_sibling_path(plain_path: &Path) -> PathBuf {
    let name = plain_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    plain_path.with_file_name(format!("{name}.gz"))
}

fn resolve_payload_path(data_path: &Path, meta: &RawMeta) -> PathBuf {
    match meta.payload_file.as_deref() {
        Some(name) => data_path.parent().unwrap_or(Path::new(".")).join(name),
        None if meta.compression.as_deref() == Some("gzip") => gzip_sibling_path(data_path),
        None => data_path.to_path_buf(),
    }
}

fn verify_payload_and_read(
    label: &str,
    payload_path: &Path,
    meta: &RawMeta,
    load_bytes: bool,
) -> Result<Option<Vec<u8>>, IngestError> {
    if !payload_path.is_file() {
        return Err(IngestError::RawIntegrityMismatch {
            path: label.to_owned(),
            detail: "payload file missing".into(),
        });
    }
    match meta.compression.as_deref() {
        None => {
            let (size, sha256) = hash_and_size_file(payload_path)?;
            if size != meta.byte_size || sha256 != meta.sha256 {
                return Err(IngestError::RawIntegrityMismatch {
                    path: label.to_owned(),
                    detail: format!(
                        "expected ({}, {}), got ({size}, {sha256})",
                        meta.byte_size, meta.sha256
                    ),
                });
            }
            if load_bytes {
                Ok(Some(fs::read(payload_path)?))
            } else {
                Ok(None)
            }
        }
        Some("gzip") => {
            let (c_size, c_sha) = hash_and_size_file(payload_path)?;
            if let Some(expected_c_size) = meta.compressed_size
                && c_size != expected_c_size
            {
                return Err(IngestError::RawIntegrityMismatch {
                    path: label.to_owned(),
                    detail: format!("compressed size expected {expected_c_size}, got {c_size}"),
                });
            }
            if let Some(expected_c_sha) = meta.compressed_sha256.as_deref()
                && c_sha != expected_c_sha
            {
                return Err(IngestError::RawIntegrityMismatch {
                    path: label.to_owned(),
                    detail: format!("compressed sha256 expected {expected_c_sha}, got {c_sha}"),
                });
            }
            let file = File::open(payload_path)?;
            let mut decoder = GzDecoder::new(file);
            if load_bytes {
                let mut out = Vec::with_capacity(meta.byte_size.min(64 * 1024 * 1024) as usize);
                decoder.read_to_end(&mut out)?;
                let sha256 = sha256_hex(&out);
                let size = out.len() as u64;
                if size != meta.byte_size || sha256 != meta.sha256 {
                    return Err(IngestError::RawIntegrityMismatch {
                        path: label.to_owned(),
                        detail: format!(
                            "decompressed expected ({}, {}), got ({size}, {sha256})",
                            meta.byte_size, meta.sha256
                        ),
                    });
                }
                Ok(Some(out))
            } else {
                let (size, sha256) = hash_and_size_reader(&mut decoder)?;
                if size != meta.byte_size || sha256 != meta.sha256 {
                    return Err(IngestError::RawIntegrityMismatch {
                        path: label.to_owned(),
                        detail: format!(
                            "decompressed expected ({}, {}), got ({size}, {sha256})",
                            meta.byte_size, meta.sha256
                        ),
                    });
                }
                Ok(None)
            }
        }
        Some(other) => Err(IngestError::RawIntegrityMismatch {
            path: label.to_owned(),
            detail: format!("unsupported raw compression: {other}"),
        }),
    }
}

fn write_meta_atomic(meta_path: &Path, meta: &RawMeta) -> Result<(), IngestError> {
    let mut meta_bytes = serde_json::to_vec_pretty(meta)?;
    meta_bytes.push(b'\n');
    atomic_write_bytes(meta_path, &meta_bytes)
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
        self.write_at(rel_path, url, status, body, Utc::now())
    }

    /// Atomically persists a raw payload at `now`, archiving any superseded different-content
    /// generation into sibling `.generations/<old_sha256>/` with `sealed_at`.
    pub fn write_at(
        &self,
        rel_path: &str,
        url: &str,
        status: u16,
        body: &[u8],
        now: DateTime<Utc>,
    ) -> Result<RawMeta, IngestError> {
        let new_sha = sha256_hex(body);
        let data_path = self.data_path(rel_path);
        let meta_path = self.meta_path(rel_path);
        let mut next_generation = 1u64;
        let mut stale_payload_to_remove: Option<PathBuf> = None;

        if let Ok(prev_meta) = self.read_meta(rel_path) {
            next_generation = prev_meta.generation.unwrap_or(1).saturating_add(1);
            let prev_payload = resolve_payload_path(&data_path, &prev_meta);
            if prev_meta.sha256 != new_sha
                && verify_payload_and_read(rel_path, &prev_payload, &prev_meta, false).is_ok()
            {
                let parent = data_path.parent().unwrap_or(&self.root);
                let gen_dir = parent
                    .join(GENERATIONS_DIR)
                    .join(prev_meta.sha256.to_ascii_lowercase());
                fs::create_dir_all(&gen_dir)?;
                let payload_name = prev_payload
                    .file_name()
                    .ok_or_else(|| IngestError::RawIntegrityMismatch {
                        path: rel_path.to_owned(),
                        detail: "missing payload file name".into(),
                    })?
                    .to_owned();
                let gen_payload = gen_dir.join(&payload_name);
                if !gen_payload.exists() {
                    let bytes = fs::read(&prev_payload)?;
                    atomic_write_bytes(&gen_payload, &bytes)?;
                }
                let mut sealed = prev_meta.clone();
                sealed.payload_file = Some(payload_name.to_string_lossy().into_owned());
                sealed.sealed_at = Some(now.format("%Y-%m-%dT%H:%M:%SZ").to_string());
                let meta_name =
                    meta_path
                        .file_name()
                        .ok_or_else(|| IngestError::RawIntegrityMismatch {
                            path: rel_path.to_owned(),
                            detail: "missing meta file name".into(),
                        })?;
                let gen_meta = gen_dir.join(meta_name);
                write_meta_atomic(&gen_meta, &sealed)?;
                if prev_payload != data_path {
                    stale_payload_to_remove = Some(prev_payload);
                }
            }
        }

        let meta = RawMeta {
            url: url.to_owned(),
            fetched_at: now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            status,
            byte_size: body.len() as u64,
            sha256: new_sha,
            compression: None,
            payload_file: None,
            compressed_size: None,
            compressed_sha256: None,
            generation: Some(next_generation),
            sealed_at: None,
        };
        atomic_write_bytes(&data_path, body)?;
        write_meta_atomic(&meta_path, &meta)?;
        if let Some(old) = stale_payload_to_remove {
            let _ = fs::remove_file(old);
        }
        Ok(meta)
    }

    /// Reads and parses `*.meta.json` for `rel_path`.
    pub fn read_meta(&self, rel_path: &str) -> Result<RawMeta, IngestError> {
        let bytes = fs::read(self.meta_path(rel_path))?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Reads `rel_path` after verifying byte size and SHA-256 against `*.meta.json`
    /// (transparently decompressing gzipped payloads).
    pub fn read_verified(&self, rel_path: &str) -> Result<(Vec<u8>, RawMeta), IngestError> {
        let meta = self.read_meta(rel_path)?;
        let payload_path = resolve_payload_path(&self.data_path(rel_path), &meta);
        let bytes = verify_payload_and_read(rel_path, &payload_path, &meta, true)?
            .expect("bytes requested");
        Ok((bytes, meta))
    }

    /// Returns `true` if both payload and sidecar exist and pass SHA-256 verification.
    pub fn is_valid(&self, rel_path: &str) -> bool {
        let Ok(meta) = self.read_meta(rel_path) else {
            return false;
        };
        let payload_path = resolve_payload_path(&self.data_path(rel_path), &meta);
        verify_payload_and_read(rel_path, &payload_path, &meta, false).is_ok()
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

fn find_plain_sibling_for_meta(meta_path: &Path) -> Option<PathBuf> {
    let dir = meta_path.parent()?;
    let meta_name = meta_path.file_name()?.to_str()?;
    let stem = meta_name.strip_suffix(".meta.json")?;
    for entry in fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let name = match path.file_name().and_then(|n| n.to_str()) {
            Some(n) => n,
            None => continue,
        };
        if name.ends_with(".meta.json")
            || name.ends_with(".gz")
            || name.ends_with(".lock")
            || name.contains(".tmp.")
        {
            continue;
        }
        if path.with_extension(META_EXTENSION) == meta_path
            || path
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s == stem)
        {
            return Some(path);
        }
    }
    None
}

fn compress_and_verify_raw_entry(
    raw_root: &Path,
    meta_path: &Path,
    plain_path: &Path,
    meta: &RawMeta,
    dry_run: bool,
    report: &mut RawMaintenanceReport,
) -> Result<RawMeta, IngestError> {
    let rel_label = meta_path
        .strip_prefix(raw_root)
        .unwrap_or(meta_path)
        .display()
        .to_string();
    // Verify plaintext before compressing.
    verify_payload_and_read(&rel_label, plain_path, meta, false)?;
    let gz_path = gzip_sibling_path(plain_path);
    let gz_name = gz_path
        .file_name()
        .ok_or_else(|| IngestError::RawIntegrityMismatch {
            path: rel_label.clone(),
            detail: "missing gz filename".into(),
        })?
        .to_string_lossy()
        .into_owned();

    if dry_run {
        report.compressed_files += 1;
        return Ok(meta.clone());
    }

    let tmp_gz = temp_sibling(&gz_path, "gz.tmp");
    {
        let mut input = File::open(plain_path)?;
        let out_file = File::create(&tmp_gz)?;
        let mut encoder = GzEncoder::new(out_file, Compression::default());
        std::io::copy(&mut input, &mut encoder)?;
        let out_file = encoder.finish()?;
        qsuite_store::sync_file_for_path(&out_file, &tmp_gz)?;
    }

    let (compressed_size, compressed_sha256) = hash_and_size_file(&tmp_gz)?;
    let mut updated = meta.clone();
    updated.compression = Some("gzip".into());
    updated.payload_file = Some(gz_name);
    updated.compressed_size = Some(compressed_size);
    updated.compressed_sha256 = Some(compressed_sha256);

    // Read-back decompress & verify SHA-256 before atomic swap.
    if let Err(err) = verify_payload_and_read(&rel_label, &tmp_gz, &updated, false) {
        let _ = fs::remove_file(&tmp_gz);
        return Err(err);
    }

    fs::rename(&tmp_gz, &gz_path)?;
    write_meta_atomic(meta_path, &updated)?;
    if let Some(parent) = meta_path.parent() {
        let _ = qsuite_store::sync_dir_for_path(parent);
    }
    match fs::remove_file(plain_path) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }
    report.compressed_files += 1;
    report.saved_bytes = report
        .saved_bytes
        .saturating_add(meta.byte_size.saturating_sub(compressed_size));
    Ok(updated)
}

/// Offline maintenance for `<data_root>/raw/`: compresses sealed/active plaintext entries with
/// read-back verification, handles crash-recovery duplicate plaintext cleanup, archives sealed
/// generations when `archive` is configured, and deletes superseded generations ONLY when sealed
/// for >= 30 days AND verified in the archive manifest AND not active.
pub fn maintain_raw_cache(
    raw_root: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    compress_and_seal: bool,
    dry_run: bool,
) -> Result<RawMaintenanceReport, IngestError> {
    let mut report = RawMaintenanceReport::default();
    match fs::symlink_metadata(raw_root) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(report),
        Err(err) => return Err(err.into()),
        Ok(meta) if meta.file_type().is_symlink() => {
            report
                .warnings
                .push(format!("skipped symlink raw root: {}", raw_root.display()));
            return Ok(report);
        }
        Ok(meta) if !meta.is_dir() => {
            report.warnings.push(format!(
                "raw root is not a directory: {}",
                raw_root.display()
            ));
            return Ok(report);
        }
        Ok(_) => {}
    }
    maintain_raw_dir(
        raw_root,
        raw_root,
        now,
        archive,
        compress_and_seal,
        dry_run,
        &mut report,
    )?;
    Ok(report)
}

fn maintain_raw_dir(
    raw_root: &Path,
    dir: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    compress_and_seal: bool,
    dry_run: bool,
    report: &mut RawMaintenanceReport,
) -> Result<(), IngestError> {
    let mut active_shas = HashSet::new();
    let mut meta_files = Vec::new();
    let mut payload_files = Vec::new();
    let mut subdirs = Vec::new();
    let mut gen_dir = None;

    for entry in fs::read_dir(dir)? {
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
            if entry.file_name() == GENERATIONS_DIR {
                gen_dir = Some(path);
            } else if dir == raw_root && entry.file_name() == "intraday" {
                // `raw/intraday/` stores self-managed ZSTD Parquet archives with `.meta.json`.
                continue;
            } else {
                subdirs.push(path);
            }
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".meta.json") {
            meta_files.push(path);
        } else if name != ".write.lock" && !name.ends_with(".done.json") && !name.contains(".tmp.")
        {
            payload_files.push(path);
        }
    }

    let mut known_payloads = HashSet::new();
    for meta_path in meta_files {
        let rel_label = meta_path
            .strip_prefix(raw_root)
            .unwrap_or(&meta_path)
            .display()
            .to_string();
        let Ok(bytes) = fs::read(&meta_path) else {
            report
                .warnings
                .push(format!("unreadable raw metadata: {rel_label}"));
            continue;
        };
        let Ok(mut parsed) = serde_json::from_slice::<RawMeta>(&bytes) else {
            report
                .warnings
                .push(format!("corrupt raw metadata: {rel_label}"));
            continue;
        };
        active_shas.insert(parsed.sha256.to_ascii_lowercase());

        let plain_candidate = find_plain_sibling_for_meta(&meta_path);
        if let Some(ref plain) = plain_candidate {
            known_payloads.insert(plain.clone());
        }
        let payload_path = match parsed.payload_file.as_deref() {
            Some(name) => dir.join(name),
            None if parsed.compression.as_deref() == Some("gzip") => {
                match plain_candidate.as_deref() {
                    Some(p) => gzip_sibling_path(p),
                    None => continue,
                }
            }
            None => match plain_candidate.clone() {
                Some(p) => p,
                None => {
                    report
                        .warnings
                        .push(format!("missing payload for raw metadata: {rel_label}"));
                    continue;
                }
            },
        };
        known_payloads.insert(payload_path.clone());

        if parsed.compression.as_deref() == Some("gzip") {
            match verify_payload_and_read(&rel_label, &payload_path, &parsed, false) {
                Ok(_) => {
                    // Crash recovery: remove duplicate verified plaintext if still present.
                    if let Some(plain) = plain_candidate
                        && plain != payload_path
                        && plain.is_file()
                        && let Ok((psize, psha)) = hash_and_size_file(&plain)
                        && psize == parsed.byte_size
                        && psha == parsed.sha256
                    {
                        if !dry_run {
                            let _ = fs::remove_file(&plain);
                        }
                        report.deduplicated_files += 1;
                    }
                }
                Err(err) => {
                    report.warnings.push(format!(
                        "raw gzip integrity check failed for {rel_label}: {err}"
                    ));
                }
            }
        } else if compress_and_seal {
            match compress_and_verify_raw_entry(
                raw_root,
                &meta_path,
                &payload_path,
                &parsed,
                dry_run,
                report,
            ) {
                Ok(updated) => {
                    parsed = updated;
                    let _ = parsed;
                }
                Err(err) => {
                    report
                        .warnings
                        .push(format!("failed to compress raw entry {rel_label}: {err}"));
                }
            }
        }
    }

    for payload in payload_files {
        if !known_payloads.contains(&payload) {
            report.warnings.push(format!(
                "preserved raw payload without matching metadata: {}",
                payload.display()
            ));
        }
    }

    if let Some(gen_dir) = gen_dir {
        maintain_raw_generations(
            raw_root,
            &gen_dir,
            &active_shas,
            now,
            archive,
            compress_and_seal,
            dry_run,
            report,
        )?;
    }

    for sub in subdirs {
        maintain_raw_dir(
            raw_root,
            &sub,
            now,
            archive,
            compress_and_seal,
            dry_run,
            report,
        )?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn maintain_raw_generations(
    raw_root: &Path,
    gen_dir: &Path,
    active_shas: &HashSet<String>,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    compress_and_seal: bool,
    dry_run: bool,
    report: &mut RawMaintenanceReport,
) -> Result<(), IngestError> {
    let min_age = chrono::TimeDelta::seconds(RAW_GENERATION_MIN_RETENTION.as_secs() as i64);
    for entry in fs::read_dir(gen_dir)? {
        let entry = entry?;
        let gpath = entry.path();
        let gmeta = fs::symlink_metadata(&gpath)?;
        if gmeta.file_type().is_symlink() {
            report.warnings.push(format!(
                "skipped symlink in raw generations: {}",
                gpath.display()
            ));
            continue;
        }
        if !gmeta.is_dir() {
            continue;
        }
        let mut meta_file = None;
        let mut has_symlink = false;
        let mut dir_bytes = 0u64;
        for fentry in fs::read_dir(&gpath)? {
            let fentry = fentry?;
            let fp = fentry.path();
            let fm = fs::symlink_metadata(&fp)?;
            if fm.file_type().is_symlink() {
                has_symlink = true;
                report.warnings.push(format!(
                    "skipped raw generation with symlink: {}",
                    gpath.display()
                ));
                break;
            }
            if fm.is_file() {
                dir_bytes = dir_bytes.saturating_add(fm.len());
                if fp
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".meta.json"))
                {
                    meta_file = Some(fp);
                }
            }
        }
        if has_symlink {
            continue;
        }
        let Some(meta_file) = meta_file else {
            report.warnings.push(format!(
                "preserved raw generation without metadata: {}",
                gpath.display()
            ));
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(dir_bytes);
            continue;
        };
        let rel_label = meta_file
            .strip_prefix(raw_root)
            .unwrap_or(&meta_file)
            .display()
            .to_string();
        let Ok(raw_bytes) = fs::read(&meta_file) else {
            report
                .warnings
                .push(format!("unreadable raw generation metadata: {rel_label}"));
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(dir_bytes);
            continue;
        };
        let Ok(mut meta) = serde_json::from_slice::<RawMeta>(&raw_bytes) else {
            report
                .warnings
                .push(format!("corrupt raw generation metadata: {rel_label}"));
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(dir_bytes);
            continue;
        };

        let Some(payload_name) = meta.payload_file.clone() else {
            report
                .warnings
                .push(format!("raw generation missing payload_file: {rel_label}"));
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(dir_bytes);
            continue;
        };
        let mut payload_path = gpath.join(&payload_name);
        if verify_payload_and_read(&rel_label, &payload_path, &meta, false).is_err() {
            report
                .warnings
                .push(format!("preserved corrupt raw generation: {rel_label}"));
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(dir_bytes);
            continue;
        }

        if meta.compression.is_none() && compress_and_seal {
            match compress_and_verify_raw_entry(
                raw_root,
                &meta_file,
                &payload_path,
                &meta,
                dry_run,
                report,
            ) {
                Ok(updated) => {
                    meta = updated;
                    if let Some(new_name) = meta.payload_file.as_deref() {
                        payload_path = gpath.join(new_name);
                    }
                }
                Err(err) => {
                    report.warnings.push(format!(
                        "failed to compress raw generation {rel_label}: {err}"
                    ));
                }
            }
        } else if meta.compression.as_deref() == Some("gzip")
            && let Some(plain_name) = payload_name.strip_suffix(".gz")
        {
            let plain = gpath.join(plain_name);
            if plain.is_file()
                && let Ok((psize, psha)) = hash_and_size_file(&plain)
                && psize == meta.byte_size
                && psha == meta.sha256
            {
                if !dry_run {
                    let _ = fs::remove_file(&plain);
                }
                report.deduplicated_files += 1;
            }
        }

        if let Some(store) = archive
            && compress_and_seal
            && !dry_run
        {
            let already = store
                .has_verified_entry(&meta.sha256)
                .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?;
            if !already {
                let rel_payload = payload_path
                    .strip_prefix(raw_root)
                    .unwrap_or(&payload_path)
                    .display()
                    .to_string();
                store
                    .archive_file(
                        &payload_path,
                        ArchiveKind::RawGeneration,
                        &rel_payload,
                        &meta.sha256,
                        meta.byte_size,
                        meta.compression.as_deref() == Some("gzip"),
                        now,
                    )
                    .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?;
                report.archived_generations += 1;
            }
        }

        let sha = meta.sha256.to_ascii_lowercase();
        let sealed_ok = meta
            .sealed_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .is_some_and(|dt| now.signed_duration_since(dt.with_timezone(&Utc)) >= min_age);
        let archived_ok = match archive {
            Some(store) => store
                .has_verified_entry(&sha)
                .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?,
            None => false,
        };
        if active_shas.contains(&sha) || !sealed_ok || !archived_ok {
            let size = meta.compressed_size.unwrap_or(meta.byte_size);
            report.uneligible_bytes = report.uneligible_bytes.saturating_add(size);
            continue;
        }
        let freed = fs::metadata(&payload_path).map(|m| m.len()).unwrap_or(0)
            + fs::metadata(&meta_file).map(|m| m.len()).unwrap_or(0);
        if !dry_run {
            fs::remove_dir_all(&gpath)?;
        }
        report.deleted_generations += 1;
        report.freed_bytes = report.freed_bytes.saturating_add(freed);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_generations_compress_read_dedup_archive_and_gc_after_30d() {
        let dir = tempfile::tempdir().unwrap();
        let raw_root = dir.path().join("raw");
        let backup_dir = dir.path().join("backups");
        let cache = RawCache::new(&raw_root);
        let t0: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
        let t1: DateTime<Utc> = "2026-01-02T00:00:00Z".parse().unwrap();
        let t_29d: DateTime<Utc> = "2026-01-31T23:59:59Z".parse().unwrap();
        let t_30d: DateTime<Utc> = "2026-02-01T00:00:00Z".parse().unwrap();

        let body1 = b"first raw payload repeated repeated repeated repeated repeated".to_vec();
        let body2 = b"second raw payload updated updated updated updated updated".to_vec();
        let rel = "calendar/sina.txt";
        let m1 = cache
            .write_at(rel, "https://example.test/1", 200, &body1, t0)
            .unwrap();
        let m2 = cache
            .write_at(rel, "https://example.test/2", 200, &body2, t1)
            .unwrap();
        assert_eq!(m2.generation, Some(2));
        let gen_dir = raw_root
            .join("calendar")
            .join(GENERATIONS_DIR)
            .join(&m1.sha256);
        assert!(gen_dir.is_dir());

        // Compress both active and sealed generation (without archive configured yet).
        let r1 = maintain_raw_cache(&raw_root, t1, None, true, false).unwrap();
        assert_eq!(r1.compressed_files, 2);
        assert_eq!(r1.deleted_generations, 0);
        assert!(r1.uneligible_bytes > 0);
        assert!(!cache.data_path(rel).exists());
        let (read_back, meta_after) = cache.read_verified(rel).unwrap();
        assert_eq!(read_back, body2);
        assert_eq!(meta_after.compression.as_deref(), Some("gzip"));
        assert!(cache.is_valid(rel));

        // Crash-recovery duplicate plaintext cleanup.
        fs::write(cache.data_path(rel), &body2).unwrap();
        let r_dedup = maintain_raw_cache(&raw_root, t1, None, true, false).unwrap();
        assert_eq!(r_dedup.deduplicated_files, 1);
        assert!(!cache.data_path(rel).exists());

        // After 30d WITHOUT archive: sealed generation must be retained with uneligible_bytes.
        let r_no_archive = maintain_raw_cache(&raw_root, t_30d, None, true, false).unwrap();
        assert_eq!(r_no_archive.deleted_generations, 0);
        assert!(r_no_archive.uneligible_bytes > 0);
        assert!(gen_dir.is_dir());

        // WITH archive, at 29d23h59m59s: archives & verifies, but does NOT delete before 30d.
        let archive = ArchiveStore::new(&backup_dir);
        let r_before = maintain_raw_cache(&raw_root, t_29d, Some(&archive), true, false).unwrap();
        assert_eq!(r_before.archived_generations, 1);
        assert_eq!(r_before.deleted_generations, 0);
        assert!(gen_dir.is_dir());

        // At 30d WITH verified archive: deletes local sealed generation and restores cleanly!
        let r_after = maintain_raw_cache(&raw_root, t_30d, Some(&archive), true, false).unwrap();
        assert_eq!(r_after.deleted_generations, 1);
        assert!(!gen_dir.exists());
        let restored_gz = dir.path().join("restored_gen.gz");
        let entry = archive.restore_file(&m1.sha256, &restored_gz).unwrap();
        assert!(entry.compressed);
        let mut restored_plain = Vec::new();
        GzDecoder::new(File::open(&restored_gz).unwrap())
            .read_to_end(&mut restored_plain)
            .unwrap();
        assert_eq!(restored_plain, body1);
    }
}
