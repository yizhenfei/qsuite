use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{BufRead, BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use qsuite_store::{ArchiveKind, ArchiveStore, hash_and_size_file};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::IngestError;

static LOG_SEQ: AtomicU64 = AtomicU64::new(0);
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Default maximum size for a single JSONL audit segment (16 MiB).
pub const DEFAULT_AUDIT_MAX_SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
/// Minimum retention period for sealed `logs/*.jsonl.gz` segments (90 days).
pub const AUDIT_LOG_MIN_RETENTION: Duration = Duration::from_secs(90 * 24 * 60 * 60);

/// Structured audit events appended to `<data_root>/logs/*.jsonl`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AuditEvent {
    RunStarted {
        command: String,
        cutoff_date: String,
    },
    DiscrepancyResolved {
        entity: String,
        key: String,
        chosen: String,
        majority_sources: Vec<String>,
        dissenting_source: String,
        dissenting_value: String,
    },
    SingleSourceFallback {
        entity: String,
        key: String,
        source: String,
        value: String,
        reason: String,
    },
    IndustryUnassigned {
        security_id: String,
        reason: String,
    },
    QuorumError {
        entity: String,
        key: String,
        detail: String,
    },
    SpecialRuleApplied {
        entity: String,
        key: String,
        rule: String,
        detail: String,
    },
    SnapshotVerified {
        report: serde_json::Value,
    },
    RunFinished {
        command: String,
        elapsed_ms: u64,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

/// Timestamped JSONL audit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub timestamp: String,
    #[serde(flatten)]
    pub event: AuditEvent,
}

/// Sidecar metadata for a sealed gzipped audit log segment (`*.jsonl.gz.meta.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditSegmentMeta {
    pub command: String,
    pub segment_name: String,
    pub line_count: u64,
    pub uncompressed_size: u64,
    pub uncompressed_sha256: String,
    pub compressed_size: u64,
    pub compressed_sha256: String,
    pub sealed_at: String,
}

/// Summary of `logs/*.jsonl` sealing, archiving, and retention GC.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditMaintenanceReport {
    pub sealed_segments: usize,
    pub deduplicated_segments: usize,
    pub archived_segments: usize,
    pub deleted_segments: usize,
    pub skipped_active: usize,
    pub skipped_truncated: usize,
    pub saved_bytes: u64,
    pub freed_bytes: u64,
    pub uneligible_bytes: u64,
    pub warnings: Vec<String>,
}

fn lock_path_for(jsonl_path: &Path) -> PathBuf {
    let name = jsonl_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    jsonl_path.with_file_name(format!("{name}.lock"))
}

fn gz_path_for(jsonl_path: &Path) -> PathBuf {
    let name = jsonl_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    jsonl_path.with_file_name(format!("{name}.gz"))
}

fn meta_path_for(jsonl_path: &Path) -> PathBuf {
    let name = jsonl_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    jsonl_path.with_file_name(format!("{name}.gz.meta.json"))
}

fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn inspect_jsonl_stats(path: &Path) -> Result<(u64, u64, String), IngestError> {
    let bytes = fs::read(path)?;
    if !bytes.is_empty() && !bytes.ends_with(b"\n") {
        return Err(IngestError::RawIntegrityMismatch {
            path: path.display().to_string(),
            detail: "truncated JSONL segment (missing trailing newline)".into(),
        });
    }
    let mut line_count = 0u64;
    for (idx, raw_line) in bytes.split(|b| *b == b'\n').enumerate() {
        if raw_line.is_empty() {
            continue;
        }
        serde_json::from_slice::<serde_json::Value>(raw_line).map_err(|e| {
            IngestError::RawIntegrityMismatch {
                path: path.display().to_string(),
                detail: format!("invalid JSON on line {}: {e}", idx + 1),
            }
        })?;
        line_count += 1;
    }
    Ok((line_count, bytes.len() as u64, hex_sha256(&bytes)))
}

fn verify_sealed_gz(gz_path: &Path, meta: &AuditSegmentMeta) -> Result<(), IngestError> {
    let (c_size, c_sha) = hash_and_size_file(gz_path)?;
    if c_size != meta.compressed_size || c_sha != meta.compressed_sha256 {
        return Err(IngestError::RawIntegrityMismatch {
            path: gz_path.display().to_string(),
            detail: format!(
                "compressed digest mismatch: expected ({}, {}), got ({c_size}, {c_sha})",
                meta.compressed_size, meta.compressed_sha256
            ),
        });
    }
    let file = File::open(gz_path)?;
    let mut decoder = GzDecoder::new(file);
    let mut hasher = Sha256::new();
    let mut uncompressed_size = 0u64;
    let mut line_count = 0u64;
    let mut line_buf = Vec::new();
    let mut reader = BufReader::new(&mut decoder);
    loop {
        line_buf.clear();
        let n = reader.read_until(b'\n', &mut line_buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&line_buf);
        uncompressed_size += n as u64;
        let trimmed = line_buf.strip_suffix(b"\n").unwrap_or(&line_buf);
        if !trimmed.is_empty() {
            serde_json::from_slice::<serde_json::Value>(trimmed).map_err(|e| {
                IngestError::RawIntegrityMismatch {
                    path: gz_path.display().to_string(),
                    detail: format!("invalid JSON inside gzip segment: {e}"),
                }
            })?;
            line_count += 1;
        }
    }
    let mut trailing = [0u8; 1];
    if decoder.read(&mut trailing)? != 0 {
        return Err(IngestError::RawIntegrityMismatch {
            path: gz_path.display().to_string(),
            detail: "unexpected trailing gzip bytes".into(),
        });
    }
    let digest = hasher.finalize();
    let mut u_sha = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(u_sha, "{b:02x}");
    }
    if uncompressed_size != meta.uncompressed_size
        || u_sha != meta.uncompressed_sha256
        || line_count != meta.line_count
    {
        return Err(IngestError::RawIntegrityMismatch {
            path: gz_path.display().to_string(),
            detail: format!(
                "uncompressed mismatch: expected (lines={}, size={}, sha={}), got (lines={line_count}, size={uncompressed_size}, sha={u_sha})",
                meta.line_count, meta.uncompressed_size, meta.uncompressed_sha256
            ),
        });
    }
    Ok(())
}

/// Streams a closed `.jsonl` segment into `.jsonl.gz` with full read-back verification of line
/// count, uncompressed SHA-256, and compressed SHA-256, then atomically writes `.jsonl.gz.meta.json`
/// and renames `.jsonl.gz` into place. Caller removes `.jsonl` after `Ok`.
pub fn seal_jsonl_segment(
    jsonl_path: &Path,
    command: &str,
    now: DateTime<Utc>,
) -> Result<Option<AuditSegmentMeta>, IngestError> {
    let (line_count, uncompressed_size, uncompressed_sha256) = inspect_jsonl_stats(jsonl_path)?;
    if uncompressed_size == 0 {
        return Ok(None);
    }
    let gz_path = gz_path_for(jsonl_path);
    let meta_path = meta_path_for(jsonl_path);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_gz = jsonl_path.with_file_name(format!(
        ".{}.gz.tmp.{}.{}",
        jsonl_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
        std::process::id(),
        seq
    ));
    {
        let mut input = File::open(jsonl_path)?;
        let out_file = File::create(&tmp_gz)?;
        let mut encoder = GzEncoder::new(out_file, Compression::default());
        std::io::copy(&mut input, &mut encoder)?;
        let out_file = encoder.finish()?;
        qsuite_store::sync_file_for_path(&out_file, &tmp_gz)?;
    }
    let (compressed_size, compressed_sha256) = hash_and_size_file(&tmp_gz)?;
    let segment_name = jsonl_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let meta = AuditSegmentMeta {
        command: command.to_owned(),
        segment_name,
        line_count,
        uncompressed_size,
        uncompressed_sha256,
        compressed_size,
        compressed_sha256,
        sealed_at: now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    };
    if let Err(err) = verify_sealed_gz(&tmp_gz, &meta) {
        let _ = fs::remove_file(&tmp_gz);
        return Err(err);
    }
    let mut meta_bytes = serde_json::to_vec_pretty(&meta)?;
    meta_bytes.push(b'\n');
    crate::raw_cache::atomic_write_bytes(&meta_path, &meta_bytes)?;
    fs::rename(&tmp_gz, &gz_path)?;
    if let Some(parent) = jsonl_path.parent() {
        let _ = qsuite_store::sync_dir_for_path(parent);
    }
    Ok(Some(meta))
}

fn infer_command_from_filename(name: &str) -> String {
    let stem = name.strip_suffix(".jsonl").unwrap_or(name);
    let stem = stem.split_once("_part").map_or(stem, |(prefix, _)| prefix);
    stem.rsplit('_').next().unwrap_or("unknown").to_owned()
}

fn open_segment_with_lock(path: &Path) -> Result<(File, File), IngestError> {
    let lock_path = lock_path_for(path);
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            return Err(IngestError::Io(std::io::Error::new(
                ErrorKind::WouldBlock,
                format!("audit segment lock busy: {}", lock_path.display()),
            )));
        }
        Err(TryLockError::Error(err)) => return Err(err.into()),
    }
    let file = File::create(path)?;
    Ok((file, lock))
}

/// Append-only JSON Lines audit logger for `fetch`, `build`, and `verify` with per-segment
/// exclusive lease locks and record-boundary rotation at 16 MiB or UTC midnight.
pub struct AuditLog {
    logs_dir: PathBuf,
    command: String,
    stamp: String,
    pid: u32,
    seq: u64,
    part_idx: u32,
    max_segment_bytes: u64,
    segment_day: NaiveDate,
    segment_bytes: u64,
    path: PathBuf,
    writer: BufWriter<File>,
    lock: Option<File>,
}

impl AuditLog {
    /// Creates a unique JSONL audit log file under `logs_dir`.
    pub fn create(logs_dir: &Path, command: &str) -> Result<Self, IngestError> {
        Self::create_with_limits(
            logs_dir,
            command,
            DEFAULT_AUDIT_MAX_SEGMENT_BYTES,
            Utc::now(),
        )
    }

    /// Creates a unique JSONL audit log file with explicit size limit and start timestamp.
    pub fn create_with_limits(
        logs_dir: &Path,
        command: &str,
        max_segment_bytes: u64,
        now: DateTime<Utc>,
    ) -> Result<Self, IngestError> {
        fs::create_dir_all(logs_dir)?;
        let seq = LOG_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let stamp = now.format("%Y%m%dT%H%M%SZ").to_string();
        let path = logs_dir.join(format!("{stamp}_{pid}_{seq}_{command}.jsonl"));
        let (file, lock) = open_segment_with_lock(&path)?;
        Ok(Self {
            logs_dir: logs_dir.to_path_buf(),
            command: command.to_owned(),
            stamp,
            pid,
            seq,
            part_idx: 0,
            max_segment_bytes,
            segment_day: now.date_naive(),
            segment_bytes: 0,
            path,
            writer: BufWriter::new(file),
            lock: Some(lock),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Writes and flushes a single timestamped `AuditEvent`.
    pub fn record(&mut self, event: AuditEvent) -> Result<(), IngestError> {
        self.record_at(event, Utc::now())
    }

    /// Writes and flushes a single timestamped `AuditEvent` using explicit `now`, rotating on
    /// record boundary when crossing UTC midnight or exceeding `max_segment_bytes`.
    pub fn record_at(&mut self, event: AuditEvent, now: DateTime<Utc>) -> Result<(), IngestError> {
        let rec = AuditRecord {
            timestamp: now.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            event,
        };
        let mut line = serde_json::to_vec(&rec)?;
        line.push(b'\n');

        let should_rotate = self.segment_bytes > 0
            && (now.date_naive() != self.segment_day
                || self.segment_bytes.saturating_add(line.len() as u64) > self.max_segment_bytes);
        if should_rotate {
            self.rotate(now)?;
        }

        self.writer.write_all(&line)?;
        self.writer.flush()?;
        self.segment_bytes = self.segment_bytes.saturating_add(line.len() as u64);
        Ok(())
    }

    fn rotate(&mut self, now: DateTime<Utc>) -> Result<(), IngestError> {
        self.writer.flush()?;
        qsuite_store::sync_file_for_path(self.writer.get_ref(), &self.path)?;

        let old_path = self.path.clone();
        let next_part = self.part_idx + 1;
        let next_path = self.logs_dir.join(format!(
            "{}_{}_{}_{}_part{:04}.jsonl",
            self.stamp, self.pid, self.seq, self.command, next_part
        ));
        let (next_file, next_lock) = open_segment_with_lock(&next_path)?;
        let old_lock = self.lock.replace(next_lock);
        self.writer = BufWriter::new(next_file);
        self.path = next_path;
        self.part_idx = next_part;
        self.segment_day = now.date_naive();
        self.segment_bytes = 0;

        // Seal closed old segment before dropping its lock and removing the plaintext copy.
        seal_jsonl_segment(&old_path, &self.command, now)?;
        match fs::remove_file(&old_path) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
        drop(old_lock);
        let _ = fs::remove_file(lock_path_for(&old_path));
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), IngestError> {
        self.writer.flush()?;
        Ok(())
    }
}

impl Drop for AuditLog {
    fn drop(&mut self) {
        let _ = self.writer.flush();
        let lock_path = lock_path_for(&self.path);
        drop(self.lock.take());
        let _ = fs::remove_file(lock_path);
    }
}

/// Reads an audit log segment as UTF-8 text, transparently decompressing `.jsonl.gz` files.
pub fn read_audit_log_text(path: &Path) -> Result<String, IngestError> {
    if path
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(".jsonl.gz"))
    {
        let file = File::open(path)?;
        let mut decoder = GzDecoder::new(file);
        let mut text = String::new();
        decoder.read_to_string(&mut text)?;
        Ok(text)
    } else {
        Ok(fs::read_to_string(path)?)
    }
}

/// Offline maintenance for `<logs_dir>/*.jsonl`: skips actively locked segments, preserves & warns
/// on truncated/corrupt segments, seals closed `.jsonl` via verified gzip + `.meta.json`, cleans up
/// crash-recovery duplicates, archives sealed segments when `archive` is provided, and deletes
/// sealed `.jsonl.gz` segments ONLY when sealed >= 90 days AND archive-verified.
pub fn maintain_audit_logs(
    logs_dir: &Path,
    now: DateTime<Utc>,
    archive: Option<&ArchiveStore>,
    compress_and_seal: bool,
    dry_run: bool,
) -> Result<AuditMaintenanceReport, IngestError> {
    let mut report = AuditMaintenanceReport::default();
    match fs::symlink_metadata(logs_dir) {
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(report),
        Err(err) => return Err(err.into()),
        Ok(meta) if meta.file_type().is_symlink() => {
            report
                .warnings
                .push(format!("skipped symlink logs dir: {}", logs_dir.display()));
            return Ok(report);
        }
        Ok(meta) if !meta.is_dir() => return Ok(report),
        Ok(_) => {}
    }

    let mut jsonl_files = Vec::new();
    let mut gz_meta_files = Vec::new();
    for entry in fs::read_dir(logs_dir)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            report
                .warnings
                .push(format!("skipped symlink in logs dir: {}", path.display()));
            continue;
        }
        if !meta.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".jsonl") {
            jsonl_files.push(path);
        } else if name.ends_with(".jsonl.gz.meta.json") {
            gz_meta_files.push(path);
        }
    }

    for jsonl_path in jsonl_files {
        let lock_path = lock_path_for(&jsonl_path);
        let lock_file = if dry_run {
            match OpenOptions::new().read(true).write(false).open(&lock_path) {
                Ok(f) => match f.try_lock_shared() {
                    Ok(()) => Some(f),
                    Err(TryLockError::WouldBlock) => {
                        report.skipped_active += 1;
                        continue;
                    }
                    Err(TryLockError::Error(err)) => {
                        report.warnings.push(format!(
                            "could not probe audit lock {}: {err}",
                            lock_path.display()
                        ));
                        continue;
                    }
                },
                Err(err) if err.kind() == ErrorKind::NotFound => None,
                Err(err) => {
                    report.warnings.push(format!(
                        "could not open audit lock {}: {err}",
                        lock_path.display()
                    ));
                    continue;
                }
            }
        } else {
            let f = match OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(&lock_path)
            {
                Ok(f) => f,
                Err(err) => {
                    report.warnings.push(format!(
                        "could not open audit lock {}: {err}",
                        lock_path.display()
                    ));
                    continue;
                }
            };
            match f.try_lock() {
                Ok(()) => Some(f),
                Err(TryLockError::WouldBlock) => {
                    report.skipped_active += 1;
                    continue;
                }
                Err(TryLockError::Error(err)) => return Err(err.into()),
            }
        };
        let release_lock = |lock_file: Option<File>| {
            drop(lock_file);
            if !dry_run {
                let _ = fs::remove_file(&lock_path);
            }
        };

        // Crash recovery: if a matching verified .jsonl.gz + .meta.json already exists, deduplicate.
        let gz_path = gz_path_for(&jsonl_path);
        let meta_path = meta_path_for(&jsonl_path);
        if gz_path.is_file()
            && meta_path.is_file()
            && let Ok(raw) = fs::read(&meta_path)
            && let Ok(seg_meta) = serde_json::from_slice::<AuditSegmentMeta>(&raw)
            && let Ok((lines, size, sha)) = inspect_jsonl_stats(&jsonl_path)
            && lines == seg_meta.line_count
            && size == seg_meta.uncompressed_size
            && sha == seg_meta.uncompressed_sha256
            && verify_sealed_gz(&gz_path, &seg_meta).is_ok()
        {
            if !dry_run {
                let _ = fs::remove_file(&jsonl_path);
            }
            release_lock(lock_file);
            report.deduplicated_segments += 1;
            continue;
        }

        if !compress_and_seal {
            release_lock(lock_file);
            continue;
        }

        let (lines, u_size, _) = match inspect_jsonl_stats(&jsonl_path) {
            Ok(stats) => stats,
            Err(err) => {
                report.skipped_truncated += 1;
                report.warnings.push(format!(
                    "preserved truncated/invalid audit segment {}: {err}",
                    jsonl_path.display()
                ));
                release_lock(lock_file);
                continue;
            }
        };
        if lines == 0 {
            release_lock(lock_file);
            continue;
        }

        if dry_run {
            report.sealed_segments += 1;
            release_lock(lock_file);
            continue;
        }

        let name = jsonl_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let command = infer_command_from_filename(&name);
        match seal_jsonl_segment(&jsonl_path, &command, now) {
            Ok(Some(seg_meta)) => {
                fs::remove_file(&jsonl_path)?;
                report.sealed_segments += 1;
                report.saved_bytes = report
                    .saved_bytes
                    .saturating_add(u_size.saturating_sub(seg_meta.compressed_size));
                if !gz_meta_files.contains(&meta_path) {
                    gz_meta_files.push(meta_path);
                }
            }
            Ok(None) => {}
            Err(err) => {
                report.skipped_truncated += 1;
                report.warnings.push(format!(
                    "failed to seal audit segment {}: {err}",
                    jsonl_path.display()
                ));
            }
        }
        release_lock(lock_file);
    }

    let min_age = chrono::TimeDelta::seconds(AUDIT_LOG_MIN_RETENTION.as_secs() as i64);
    for meta_path in gz_meta_files {
        let Some(name) = meta_path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(base) = name.strip_suffix(".jsonl.gz.meta.json") else {
            continue;
        };
        let gz_path = logs_dir.join(format!("{base}.jsonl.gz"));
        if !gz_path.is_file() {
            report.warnings.push(format!(
                "missing gzip payload for audit metadata: {}",
                meta_path.display()
            ));
            continue;
        }
        let Ok(raw) = fs::read(&meta_path) else {
            report.warnings.push(format!(
                "unreadable audit metadata: {}",
                meta_path.display()
            ));
            continue;
        };
        let Ok(seg_meta) = serde_json::from_slice::<AuditSegmentMeta>(&raw) else {
            report
                .warnings
                .push(format!("corrupt audit metadata: {}", meta_path.display()));
            continue;
        };
        if let Err(err) = verify_sealed_gz(&gz_path, &seg_meta) {
            report.warnings.push(format!(
                "preserved corrupt sealed audit segment {}: {err}",
                gz_path.display()
            ));
            report.uneligible_bytes = report
                .uneligible_bytes
                .saturating_add(seg_meta.compressed_size);
            continue;
        }

        if let Some(store) = archive
            && compress_and_seal
            && !dry_run
        {
            let already = store
                .has_verified_entry(&seg_meta.uncompressed_sha256)
                .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?;
            if !already {
                let rel_name = gz_path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                store
                    .archive_file(
                        &gz_path,
                        ArchiveKind::AuditLog,
                        &rel_name,
                        &seg_meta.uncompressed_sha256,
                        seg_meta.uncompressed_size,
                        true,
                        now,
                    )
                    .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?;
                report.archived_segments += 1;
            }
        }

        let sealed_ok = DateTime::parse_from_rfc3339(&seg_meta.sealed_at)
            .ok()
            .is_some_and(|dt| now.signed_duration_since(dt.with_timezone(&Utc)) >= min_age);
        let archived_ok = match archive {
            Some(store) => store
                .has_verified_entry(&seg_meta.uncompressed_sha256)
                .map_err(|e| IngestError::Io(std::io::Error::other(e.to_string())))?,
            None => false,
        };
        if !sealed_ok || !archived_ok {
            report.uneligible_bytes = report
                .uneligible_bytes
                .saturating_add(seg_meta.compressed_size);
            continue;
        }
        let freed = fs::metadata(&gz_path).map(|m| m.len()).unwrap_or(0)
            + fs::metadata(&meta_path).map(|m| m.len()).unwrap_or(0);
        if !dry_run {
            fs::remove_file(&gz_path)?;
            fs::remove_file(&meta_path)?;
        }
        report.deleted_segments += 1;
        report.freed_bytes = report.freed_bytes.saturating_add(freed);
    }

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_log_rotates_by_size_and_utc_midnight_seals_recovers_and_gcs_after_90d() {
        let dir = tempfile::tempdir().unwrap();
        let logs_dir = dir.path().join("logs");
        let backup_dir = dir.path().join("backups");
        let t0: DateTime<Utc> = "2026-01-01T23:59:50Z".parse().unwrap();
        let t_next_day: DateTime<Utc> = "2026-01-02T00:00:10Z".parse().unwrap();
        let t_89d: DateTime<Utc> = "2026-04-01T23:59:59Z".parse().unwrap();
        let t_90d: DateTime<Utc> = "2026-04-02T00:00:10Z".parse().unwrap();

        let mut log = AuditLog::create_with_limits(&logs_dir, "build", 180, t0).unwrap();
        let p0 = log.path().to_path_buf();
        log.record_at(
            AuditEvent::RunStarted {
                command: "build".into(),
                cutoff_date: "2026-01-01".into(),
            },
            t0,
        )
        .unwrap();
        // Crossing UTC midnight rotates & seals p0.
        log.record_at(
            AuditEvent::RunStarted {
                command: "build".into(),
                cutoff_date: "2026-01-02".into(),
            },
            t_next_day,
        )
        .unwrap();
        let p1 = log.path().to_path_buf();
        assert_ne!(p0, p1);
        assert!(!p0.exists());
        assert!(gz_path_for(&p0).is_file());
        assert!(meta_path_for(&p0).is_file());
        let text0 = read_audit_log_text(&gz_path_for(&p0)).unwrap();
        assert!(text0.contains("2026-01-01"));

        // Size limit rotates p1 -> p2.
        log.record_at(
            AuditEvent::IndustryUnassigned {
                security_id: "000001.SZ".into(),
                reason: "missing classification padding padding padding padding".into(),
            },
            t_next_day,
        )
        .unwrap();
        let p2 = log.path().to_path_buf();
        assert_ne!(p1, p2);
        assert!(gz_path_for(&p1).is_file());

        // Active lease lock must be skipped during maintenance (both dry-run and real).
        let r_active_dry = maintain_audit_logs(&logs_dir, t_next_day, None, true, true).unwrap();
        assert_eq!(r_active_dry.skipped_active, 1);
        let r_active = maintain_audit_logs(&logs_dir, t_next_day, None, true, false).unwrap();
        assert_eq!(r_active.skipped_active, 1);
        assert!(p2.is_file());
        drop(log);

        // Truncated segment must be preserved & warned.
        let truncated = logs_dir.join("20260101T000000Z_1_99_fetch.jsonl");
        fs::write(&truncated, "{\"event\":\"run_started\"").unwrap();

        // Crash recovery: duplicate plaintext matching verified sealed gz is removed.
        fs::write(&p0, &text0).unwrap();
        let r_seal = maintain_audit_logs(&logs_dir, t_next_day, None, true, false).unwrap();
        assert_eq!(r_seal.deduplicated_segments, 1);
        assert_eq!(r_seal.sealed_segments, 1); // p2 sealed
        assert_eq!(r_seal.skipped_truncated, 1);
        assert!(truncated.is_file());
        assert!(!p0.exists());
        assert!(gz_path_for(&p2).is_file());

        // After 90d WITHOUT archive: sealed segments retained with uneligible_bytes.
        let r_no_archive = maintain_audit_logs(&logs_dir, t_90d, None, true, false).unwrap();
        assert_eq!(r_no_archive.deleted_segments, 0);
        assert!(r_no_archive.uneligible_bytes > 0);

        // WITH archive, before 90d: archives all 3 sealed segments, deletes 0.
        let archive = ArchiveStore::new(&backup_dir);
        let r_before = maintain_audit_logs(&logs_dir, t_89d, Some(&archive), true, false).unwrap();
        assert_eq!(r_before.archived_segments, 3);
        assert_eq!(r_before.deleted_segments, 0);

        // At 90d WITH verified archive: deletes all 3 sealed segments and restores p0 cleanly!
        let p0_meta: AuditSegmentMeta =
            serde_json::from_slice(&fs::read(meta_path_for(&p0)).unwrap()).unwrap();
        let r_after = maintain_audit_logs(&logs_dir, t_90d, Some(&archive), true, false).unwrap();
        assert_eq!(r_after.deleted_segments, 3);
        assert!(!gz_path_for(&p0).exists());
        assert!(!gz_path_for(&p1).exists());
        assert!(!gz_path_for(&p2).exists());
        let restored_gz = dir.path().join("restored_p0.jsonl.gz");
        archive
            .restore_file(&p0_meta.uncompressed_sha256, &restored_gz)
            .unwrap();
        assert_eq!(read_audit_log_text(&restored_gz).unwrap(), text0);
    }
}
