use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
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

mod coordination;
#[cfg(test)]
mod coordination_tests;
mod publication;
mod reclamation;
pub(crate) use coordination::WRITE_LOCK;
use coordination::{MaintenanceLocks, ReadWindow, Source, changed, missing, owner};
use publication::PendingFile;
#[cfg(test)]
mod reclamation_tests;
use reclamation::{RawReclaimPlan, belongs_to_market, raw_payload_matches_meta};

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
    /// Direct generation file bytes at entry, excluding reclaimable pairs.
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

pub(crate) fn install_new_bytes(target: &Path, bytes: &[u8]) -> Result<(), IngestError> {
    PendingFile::stage(target, bytes)?.install(target)?;
    Ok(())
}

pub(crate) fn atomic_write_bytes(target: &Path, bytes: &[u8]) -> Result<(), IngestError> {
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    let pending = PendingFile::stage(target, bytes)?;
    fs::rename(&pending.0, target)?;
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
            let bytes = load_bytes.then(|| fs::read(payload_path)).transpose()?;
            let (size, sha256) = if let Some(buf) = &bytes {
                (buf.len() as u64, sha256_hex(buf))
            } else {
                hash_and_size_file(payload_path)?
            };
            if size != meta.byte_size || sha256 != meta.sha256 {
                return Err(IngestError::RawIntegrityMismatch {
                    path: label.to_owned(),
                    detail: format!(
                        "expected ({}, {}), got ({size}, {sha256})",
                        meta.byte_size, meta.sha256
                    ),
                });
            }
            Ok(bytes)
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

fn meta_bytes(meta: &RawMeta) -> Result<Vec<u8>, IngestError> {
    let mut meta_bytes = serde_json::to_vec_pretty(meta)?;
    meta_bytes.push(b'\n');
    Ok(meta_bytes)
}

fn write_meta_atomic(meta_path: &Path, meta: &RawMeta) -> Result<(), IngestError> {
    atomic_write_bytes(meta_path, &meta_bytes(meta)?)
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
        self.publish(rel_path, url, status, body, now, None)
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
    let mut found = None;
    for entry in fs::read_dir(dir).ok()? {
        let path = entry.ok()?.path();
        let name = match path.file_name().and_then(|n| n.to_str()) {
            Some(n) => n,
            None => continue,
        };
        if name.ends_with(".gz") || name.contains(".tmp.") {
            continue;
        }
        if raw_payload_matches_meta(meta_path, &path) {
            if found.is_some() {
                return None;
            }
            found = Some(path);
        }
    }
    found
}

struct Maintenance<'a> {
    root: &'a Path,
    now: DateTime<Utc>,
    archive: Option<&'a ArchiveStore>,
    compress_and_seal: bool,
    dry_run: bool,
    locks: &'a mut MaintenanceLocks,
    archived_plain: &'a HashSet<PathBuf>,
}

impl Maintenance<'_> {
    fn compress_and_verify_raw_entry(
        &mut self,
        meta_path: &Path,
        plain_path: &Path,
        meta: &RawMeta,
        report: &mut RawMaintenanceReport,
    ) -> Result<RawMeta, IngestError> {
        let raw_root = self.root;
        let rel_label = meta_path
            .strip_prefix(raw_root)
            .unwrap_or(meta_path)
            .display()
            .to_string();
        let gz_path = gzip_sibling_path(plain_path);
        if !missing(&gz_path)
            || meta.compression.is_some()
            || plain_path.extension().is_some_and(|ext| ext == "gz")
        {
            return Err(changed(&gz_path));
        }
        let mut window = ReadWindow::start(&[meta_path, plain_path])?;
        let source = Source::read(meta_path, plain_path, meta)?;
        verify_payload_and_read(&rel_label, plain_path, meta, false)?;
        let dir = owner(meta_path);
        if self.dry_run {
            let _lock = self
                .locks
                .acquire(dir, true, report)
                .ok_or_else(|| changed(dir))?;
            if !source.matches(raw_root, meta_path, plain_path)
                || !missing(&gz_path)
                || !window.unchanged()
            {
                return Err(changed(plain_path));
            }
            report.compressed_files += 1;
            return Ok(meta.clone());
        }

        let (pending, out) = PendingFile::create(&gz_path, "gz.tmp")?;
        let mut input = File::open(plain_path)?;
        let mut encoder = GzEncoder::new(out, Compression::default());
        std::io::copy(&mut input, &mut encoder)?;
        let out = encoder.finish()?;
        qsuite_store::sync_file_for_path(&out, &pending.0)?;
        drop(out);
        window.watch(&pending.0)?;
        let (compressed_size, compressed_sha256) = hash_and_size_file(&pending.0)?;
        let mut updated = meta.clone();
        updated.compression = Some("gzip".into());
        updated.payload_file = Some(
            gz_path
                .file_name()
                .ok_or_else(|| changed(&gz_path))?
                .to_string_lossy()
                .into_owned(),
        );
        updated.compressed_size = Some(compressed_size);
        updated.compressed_sha256 = Some(compressed_sha256);
        verify_payload_and_read(&rel_label, &pending.0, &updated, false)?;
        let metadata = PendingFile::stage(meta_path, &meta_bytes(&updated)?)?;
        let _lock = self
            .locks
            .acquire(dir, false, report)
            .ok_or_else(|| changed(dir))?;
        if !source.matches(raw_root, meta_path, plain_path) || !window.unchanged() {
            return Err(changed(plain_path));
        }
        pending.install(&gz_path)?;
        fs::rename(&metadata.0, meta_path)?;
        qsuite_store::sync_dir_for_path(meta_path.parent().ok_or_else(|| changed(meta_path))?)?;
        fs::remove_file(plain_path)?;
        report.compressed_files += 1;
        report.saved_bytes = report
            .saved_bytes
            .saturating_add(meta.byte_size.saturating_sub(compressed_size));
        Ok(updated)
    }

    // The compressed pair AND the extra plaintext must still be the files
    // verified outside the lock. Never use the digest of a stale open handle.
    fn verify_and_deduplicate(
        &mut self,
        sidecar: &Path,
        gzip: &Path,
        meta: &RawMeta,
        report: &mut RawMaintenanceReport,
    ) -> Result<(), IngestError> {
        let source = Source::read(sidecar, gzip, meta)?;
        let name = gzip
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|s| s.strip_suffix(".gz"))
            .ok_or_else(|| changed(gzip))?;
        let plain = gzip.with_file_name(name);
        let duplicate = if raw_payload_matches_meta(sidecar, &plain) {
            Some(ReadWindow::start(&[sidecar, gzip, &plain])?)
        } else {
            None
        };
        verify_payload_and_read(&gzip.display().to_string(), gzip, meta, false)?;
        if let Some(duplicate) = duplicate {
            let (size, sha) = hash_and_size_file(&plain)?;
            if size != meta.byte_size || sha != meta.sha256 {
                return Err(changed(&plain));
            }
            let dir = owner(sidecar);
            let _lock = self
                .locks
                .acquire(dir, self.dry_run, report)
                .ok_or_else(|| changed(dir))?;
            if !source.matches(self.root, sidecar, gzip) || !duplicate.unchanged() {
                return Err(changed(&plain));
            }
            if !self.dry_run {
                fs::remove_file(&plain)?;
            }
            report.deduplicated_files += 1;
        }
        Ok(())
    }
}

/// Offline maintenance for `<data_root>/raw/`: compresses sealed/active plaintext entries with
/// read-back verification, handles crash-recovery duplicate plaintext cleanup, archives sealed
/// generations when `archive` is configured, and deletes superseded generations ONLY when sealed
/// for >= 30 days AND already archived at entry AND inactive. Re-read both copies before removal.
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
    // Freeze the deletion set before any compression or archive publication.
    // A newly verified archive can authorize reclamation only on a later pass.
    let mut plan = RawReclaimPlan::collect(raw_root, now, archive, &mut report)?;
    let mut maintenance = Maintenance {
        root: raw_root,
        now,
        archive,
        compress_and_seal,
        dry_run,
        locks: &mut plan.locks,
        archived_plain: &plan.archived_plain,
    };
    maintain_raw_dir(&mut maintenance, raw_root, &mut report)?;
    plan.apply(raw_root, now, archive, dry_run, &mut report)?;
    Ok(report)
}

fn maintain_raw_dir(
    run: &mut Maintenance<'_>,
    dir: &Path,
    report: &mut RawMaintenanceReport,
) -> Result<(), IngestError> {
    let raw_root = run.root;
    if belongs_to_market(dir) {
        return Ok(());
    }
    let mut meta_files = Vec::new();
    let mut payload_files = Vec::new();
    let mut subdirs = Vec::new();
    let mut gen_dir = None;

    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_name().to_string_lossy().contains(".tmp.") {
            continue;
        }
        let meta = match fs::symlink_metadata(&path) {
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            other => other?,
        };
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
        } else if name != WRITE_LOCK && !name.ends_with(".done.json") && !name.contains(".tmp.") {
            payload_files.push(path);
        }
    }

    if (!meta_files.is_empty() || gen_dir.is_some())
        && run.locks.acquire(dir, true, report).is_none()
    {
        // A busy parent does not own the locks of ordinary subdirectories.
        for sub in subdirs {
            maintain_raw_dir(run, &sub, report)?;
        }
        return Ok(());
    }
    let mut known_payloads = HashSet::new();
    for meta_path in meta_files {
        if run.locks.skipped(dir) {
            break;
        }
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
        let Ok(parsed) = serde_json::from_slice::<RawMeta>(&bytes) else {
            report
                .warnings
                .push(format!("corrupt raw metadata: {rel_label}"));
            continue;
        };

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
        if !raw_payload_matches_meta(&meta_path, &payload_path) {
            report
                .warnings
                .push(format!("unpaired raw payload: {rel_label}"));
            continue;
        }
        known_payloads.insert(payload_path.clone());

        if parsed.compression.as_deref() == Some("gzip") {
            if let Err(err) = run.verify_and_deduplicate(&meta_path, &payload_path, &parsed, report)
            {
                report.warnings.push(format!(
                    "raw gzip integrity check failed for {rel_label}: {err}"
                ));
            }
        } else if run.compress_and_seal
            && let Err(err) =
                run.compress_and_verify_raw_entry(&meta_path, &payload_path, &parsed, report)
        {
            report
                .warnings
                .push(format!("failed to compress raw entry {rel_label}: {err}"));
        }
    }

    for payload in payload_files {
        if !run.locks.skipped(dir) && !known_payloads.contains(&payload) {
            report.warnings.push(format!(
                "preserved raw payload without matching metadata: {}",
                payload.display()
            ));
        }
    }

    if let Some(gen_dir) = gen_dir
        && !run.locks.skipped(dir)
        && !belongs_to_market(&gen_dir)
    {
        maintain_raw_generations(run, &gen_dir, report)?;
    }
    for sub in subdirs {
        maintain_raw_dir(run, &sub, report)?;
    }
    Ok(())
}

fn maintain_raw_generations(
    run: &mut Maintenance<'_>,
    gen_dir: &Path,
    report: &mut RawMaintenanceReport,
) -> Result<(), IngestError> {
    let raw_root = run.root;
    for entry in fs::read_dir(gen_dir)? {
        if gen_dir.parent().is_some_and(|dir| run.locks.skipped(dir)) {
            break;
        }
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
        if !gmeta.is_dir() || belongs_to_market(&gpath) {
            continue;
        }
        let mut meta_file = None;
        let mut has_symlink = false;
        let mut dir_bytes = 0u64;
        for fentry in fs::read_dir(&gpath)? {
            let fentry = fentry?;
            let fp = fentry.path();
            let fm = match fs::symlink_metadata(&fp) {
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                other => other?,
            };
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
        // Use pre-compression sizes so preview and execution describe the same input.
        report.uneligible_bytes = report.uneligible_bytes.saturating_add(dir_bytes);
        let Some(meta_file) = meta_file else {
            report.warnings.push(format!(
                "preserved raw generation without metadata: {}",
                gpath.display()
            ));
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
            continue;
        };
        let Ok(mut meta) = serde_json::from_slice::<RawMeta>(&raw_bytes) else {
            report
                .warnings
                .push(format!("corrupt raw generation metadata: {rel_label}"));
            continue;
        };

        let Some(payload_name) = meta.payload_file.clone() else {
            report
                .warnings
                .push(format!("raw generation missing payload_file: {rel_label}"));
            continue;
        };
        let mut payload_path = gpath.join(&payload_name);
        if !raw_payload_matches_meta(&meta_file, &payload_path)
            || gpath.file_name() != Some(std::ffi::OsStr::new(&meta.sha256))
        {
            report
                .warnings
                .push(format!("preserved corrupt raw generation: {rel_label}"));
            continue;
        }

        if run.archived_plain.contains(&payload_path) {
            continue;
        }
        if meta.compression.is_none() && run.compress_and_seal {
            match run.compress_and_verify_raw_entry(&meta_file, &payload_path, &meta, report) {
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
                    continue;
                }
            }
        } else if meta.compression.as_deref() == Some("gzip") {
            if let Err(err) = run.verify_and_deduplicate(&meta_file, &payload_path, &meta, report) {
                report.warnings.push(format!(
                    "preserved corrupt raw generation {rel_label}: {err}"
                ));
                continue;
            }
        } else if verify_payload_and_read(&rel_label, &payload_path, &meta, false).is_err() {
            report
                .warnings
                .push(format!("preserved corrupt raw generation: {rel_label}"));
            continue;
        }

        if let Some(store) = run.archive
            && run.compress_and_seal
            && !run.dry_run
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
                let Ok(source) = Source::read(&meta_file, &payload_path, &meta) else {
                    report
                        .warnings
                        .push(format!("preserved changed raw generation: {rel_label}"));
                    continue;
                };
                let dir = owner(&meta_file);
                if run.locks.acquire(dir, true, report).is_none() {
                    continue;
                }
                let staged = match store.stage_file(&payload_path) {
                    Ok(staged) => staged,
                    Err(_) if !source.matches(raw_root, &meta_file, &payload_path) => {
                        report
                            .warnings
                            .push(format!("preserved changed raw generation: {rel_label}"));
                        continue;
                    }
                    Err(err) => return Err(std::io::Error::other(err).into()),
                };
                let blob = qsuite_store::blob_path(&store.blobs_dir(), staged.stored_sha256())
                    .map_err(std::io::Error::other)?;
                let Ok(window) = ReadWindow::start(&[&blob, &meta_file, &payload_path]) else {
                    report.warnings.push(format!(
                        "preserved unobservable raw generation: {rel_label}"
                    ));
                    continue;
                };
                let Some(_guard) = run.locks.acquire(dir, false, report) else {
                    continue;
                };
                if !source.matches(raw_root, &meta_file, &payload_path)
                    || meta.compressed_sha256.as_deref() != Some(staged.stored_sha256())
                    || meta.compressed_size != Some(staged.stored_size())
                    || !window.unchanged()
                {
                    report
                        .warnings
                        .push(format!("preserved changed raw generation: {rel_label}"));
                    continue;
                }
                staged
                    .publish(
                        ArchiveKind::RawGeneration,
                        &rel_payload,
                        &meta.sha256,
                        meta.byte_size,
                        true,
                        run.now,
                    )
                    .map_err(std::io::Error::other)?;
                report.archived_generations += 1;
            }
        }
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
