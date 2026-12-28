use crate::{LogChunk, Result, Store, store::TerminalTaskLog};
use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use flate2::{Compression, GzBuilder, read::MultiGzDecoder};
use qsuite_storage::{StorageLayout, StorageSettings, fs::atomic_write_file};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs::{self, File, FileTimes, Metadata, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

const LOG_NAME: &str = "run.log";
const GZIP_SIZE_FIELD: &[u8] = b"QS\x08\x00";

#[derive(Debug, Default, Serialize)]
pub struct JobLogReport {
    pub compressed_logs: u64,
    pub deleted_logs: u64,
    pub failures: Vec<JobLogFailure>,
}

#[derive(Debug, Serialize)]
pub struct JobLogFailure {
    pub job_id: i64,
    pub path: PathBuf,
    pub operation: &'static str,
    pub error: String,
}

impl JobLogReport {
    fn record_failure(
        &mut self,
        job_id: i64,
        path: &Path,
        operation: &'static str,
        error: impl std::fmt::Display,
    ) {
        tracing::warn!(job_id, path = %path.display(), operation, %error, "job log maintenance failed");
        self.failures.push(JobLogFailure {
            job_id,
            path: path.to_path_buf(),
            operation,
            error: error.to_string(),
        });
    }
}

#[derive(Clone)]
pub(crate) struct RollingLog {
    path: PathBuf,
    max_bytes: u64,
}

impl RollingLog {
    pub(crate) fn new(path: PathBuf, max_bytes: u64) -> Self {
        Self { path, max_bytes }
    }

    pub(crate) async fn write(&self, line: String) -> Result<()> {
        let log = self.clone();
        tokio::task::spawn_blocking(move || log.write_if(line.as_bytes(), || Ok(true)))
            .await
            .map_err(io::Error::other)?
    }

    pub(crate) fn write_if(
        &self,
        mut bytes: &[u8],
        condition: impl FnOnce() -> Result<bool>,
    ) -> Result<()> {
        let parent = log_directory(&self.path)?;
        qsuite_storage::fs::ensure_dir(parent, 0o750).map_err(io::Error::other)?;
        let Some(dir) = lock_log_dir(&self.path, true)? else {
            return Err(
                io::Error::new(io::ErrorKind::NotFound, "job log directory is missing").into(),
            );
        };
        if !condition()? {
            return Ok(());
        }
        let mut size = regular_file(&self.path)?.map_or(0, |metadata| metadata.len());
        while !bytes.is_empty() {
            if size >= self.max_bytes {
                self.roll(&dir)?;
                size = 0;
            }
            let length = (self.max_bytes - size).min(bytes.len() as u64) as usize;
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)?
                .write_all(&bytes[..length])?;
            bytes = &bytes[length..];
            size += length as u64;
        }
        if size == self.max_bytes {
            self.roll(&dir)?;
        }
        Ok(())
    }

    fn roll(&self, dir: &File) -> Result<()> {
        let parent = log_directory(&self.path)?;
        let last = log_segments(parent)?
            .keys()
            .filter_map(|id| match id {
                SegmentId::Rolled(number) => Some(*number),
                SegmentId::Tail => None,
            })
            .max()
            .unwrap_or(0);
        let next = last
            .checked_add(1)
            .ok_or_else(|| io::Error::other("job log segment number overflow"))?;
        let staged = parent.join(format!("{LOG_NAME}.{next}"));
        let current = File::open(&self.path)?;
        qsuite_storage::fs::sync_file_for_path(&current, &self.path)?;
        fs::rename(&self.path, &staged)?;
        File::create_new(&self.path)?;
        qsuite_storage::fs::sync_file_for_path(dir, parent)?;
        compress(&staged, false).map(|_| ())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum SegmentId {
    Rolled(u64),
    Tail,
}

#[derive(Default)]
struct LogSegment {
    plain: Option<PathBuf>,
    gzip: Option<PathBuf>,
}

fn log_directory(path: &Path) -> io::Result<&Path> {
    match path.parent() {
        Some(parent) if path.file_name().is_some_and(|name| name == LOG_NAME) => Ok(parent),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid job log path",
        )),
    }
}

fn lock_log_dir(path: &Path, exclusive: bool) -> io::Result<Option<File>> {
    let parent = log_directory(path)?;
    match fs::symlink_metadata(parent) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "job log directory must be a directory",
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }
    let dir = File::open(parent)?;
    if exclusive {
        dir.lock()?;
    } else {
        dir.lock_shared()?;
    }
    Ok(Some(dir))
}

fn regular_file(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "job log must be a regular file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn log_segments(dir: &Path) -> io::Result<BTreeMap<SegmentId, LogSegment>> {
    let mut logs = BTreeMap::<SegmentId, LogSegment>::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let (base, gzip) = match name.strip_suffix(".gz") {
            Some(base) => (base, true),
            None => (name, false),
        };
        let id = if base == LOG_NAME {
            SegmentId::Tail
        } else if let Some(number) = base.strip_prefix("run.log.")
            && !number.starts_with('0')
            && number.bytes().all(|byte| byte.is_ascii_digit())
            && let Ok(number) = number.parse()
        {
            SegmentId::Rolled(number)
        } else {
            continue;
        };
        let segment = logs.entry(id).or_default();
        if gzip {
            segment.gzip = Some(entry.path());
        } else {
            segment.plain = Some(entry.path());
        }
    }
    Ok(logs)
}

fn compress(path: &Path, dry_run: bool) -> Result<bool> {
    let Some(metadata) = regular_file(path)? else {
        return Ok(false);
    };
    let mut name = path.as_os_str().to_owned();
    name.push(".gz");
    let destination = PathBuf::from(name);
    regular_file(&destination)?;
    if dry_run {
        return Ok(true);
    }
    let mut source = File::open(path)?;
    let mut extra = GZIP_SIZE_FIELD.to_vec();
    extra.extend_from_slice(&metadata.len().to_le_bytes());
    atomic_write_file(&destination, |file| {
        let mut encoder = GzBuilder::new()
            .extra(extra)
            .write(file, Compression::fast());
        io::copy(&mut source, &mut encoder)?;
        encoder
            .finish()?
            .set_times(FileTimes::new().set_modified(metadata.modified()?))
    })?;
    fs::remove_file(path)?;
    Ok(true)
}

pub fn maintain_job_logs(
    store: &Store,
    layout: &StorageLayout,
    settings: &StorageSettings,
    now: DateTime<Utc>,
    dry_run: bool,
) -> Result<JobLogReport> {
    let logs = Store::terminal_task_logs_in(&store.pool().read())?;
    maintain_logs(logs, layout, settings, now, dry_run)
}

pub fn preview_job_logs_in(
    db: &rusqlite::Connection,
    layout: &StorageLayout,
    settings: &StorageSettings,
    now: DateTime<Utc>,
) -> Result<JobLogReport> {
    let logs = Store::terminal_task_logs_in(db)?;
    maintain_logs(logs, layout, settings, now, true)
}

fn maintain_logs(
    logs: Vec<TerminalTaskLog>,
    layout: &StorageLayout,
    settings: &StorageSettings,
    now: DateTime<Utc>,
    dry_run: bool,
) -> Result<JobLogReport> {
    let mut report = JobLogReport::default();
    for job in logs {
        let job_id = job.id;
        let path = layout.task_log_path(job_id);
        let _lock = match lock_log_dir(&path, !dry_run) {
            Ok(Some(lock)) => lock,
            Ok(None) => continue,
            Err(error) => {
                report.record_failure(job_id, &path, "lock log directory", error);
                continue;
            }
        };
        let finished_at = match job.finished_at.as_deref().map(str::parse::<DateTime<Utc>>) {
            Some(Ok(finished_at)) => finished_at,
            Some(Err(error)) => {
                report.record_failure(job_id, &path, "parse finished_at", error);
                continue;
            }
            None => {
                report.record_failure(
                    job_id,
                    &path,
                    "parse finished_at",
                    "missing terminal timestamp",
                );
                continue;
            }
        };
        let segments = match log_directory(&path).and_then(log_segments) {
            Ok(segments) => segments,
            Err(error) => {
                report.record_failure(job_id, &path, "list log segments", error);
                continue;
            }
        };
        let mut compressible = Vec::new();
        let expired_job = terminal_age_exceeds(now, finished_at, settings.job_log_retain_days);
        for (id, segment) in segments {
            let path = segment
                .plain
                .as_deref()
                .or(segment.gzip.as_deref())
                .expect("discovered log segment");
            let expired = if expired_job || id == SegmentId::Tail {
                expired_job
            } else {
                match regular_file(path)
                    .and_then(|file| file.map(|file| file.modified()).transpose())
                {
                    Ok(Some(modified)) => {
                        rolled_slice_has_aged(now, modified.into(), settings.job_log_retain_days)
                    }
                    Ok(None) => continue,
                    Err(error) => {
                        report.record_failure(job_id, path, "inspect log segment", error);
                        continue;
                    }
                }
            };
            if expired {
                for file in [segment.gzip, segment.plain].into_iter().flatten() {
                    match delete(&file, dry_run) {
                        Ok(true) => report.deleted_logs += 1,
                        Ok(false) => {}
                        Err(error) => {
                            report.record_failure(job_id, &file, "delete log segment", error);
                            break;
                        }
                    }
                }
            } else if let Some(plain) = segment.plain {
                compressible.push(plain);
            }
        }
        if terminal_age_exceeds(now, finished_at, settings.job_log_compress_after_days) {
            for path in compressible {
                match compress(&path, dry_run) {
                    Ok(true) => report.compressed_logs += 1,
                    Ok(false) => {}
                    Err(error) => {
                        report.record_failure(job_id, &path, "compress log segment", error)
                    }
                }
            }
        }
        if expired_job && !dry_run {
            drop(_lock);
            let _ = fs::remove_dir(layout.task_log_dir(job_id));
        }
    }
    if layout.log_dir.is_dir() {
        for entry in fs::read_dir(&layout.log_dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(suffix) = name.to_str().and_then(|s| s.strip_prefix("qsuited.log.")) else {
                continue;
            };
            let raw = suffix.strip_suffix(".gz").unwrap_or(suffix);
            let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d") else {
                continue;
            };
            if date >= now.date_naive() || date.to_string() != raw {
                continue;
            }
            let end = date.and_hms_opt(23, 59, 59).unwrap().and_utc();
            if terminal_age_exceeds(now, end, settings.job_log_retain_days) {
                if delete(&entry.path(), dry_run)? {
                    report.deleted_logs += 1;
                }
            } else if raw == suffix
                && terminal_age_exceeds(now, end, settings.job_log_compress_after_days)
                && compress(&entry.path(), dry_run)?
            {
                report.compressed_logs += 1;
            }
        }
    }
    Ok(report)
}

fn delete(path: &Path, dry_run: bool) -> io::Result<bool> {
    if regular_file(path)?.is_none() {
        return Ok(false);
    }
    if !dry_run {
        fs::remove_file(path)?;
    }
    Ok(true)
}

fn terminal_age_exceeds(now: DateTime<Utc>, finished_at: DateTime<Utc>, days: u64) -> bool {
    i64::try_from(days)
        .ok()
        .and_then(TimeDelta::try_days)
        .is_some_and(|limit| now.signed_duration_since(finished_at) > limit)
}

fn rolled_slice_has_aged(now: DateTime<Utc>, then: DateTime<Utc>, days: u64) -> bool {
    now >= then && now.signed_duration_since(then).num_days() as u64 >= days
}

fn gzip_size(file: File) -> io::Result<u64> {
    let mut reader = MultiGzDecoder::new(file);
    if let Some(size) = reader
        .header()
        .and_then(|header| header.extra())
        .and_then(|extra| extra.strip_prefix(GZIP_SIZE_FIELD))
        .and_then(|size| size.try_into().ok())
    {
        return Ok(u64::from_le_bytes(size));
    }
    io::copy(&mut reader, &mut io::sink())
}

pub(crate) fn read_logs(path: &Path, offset: u64, limit: u64) -> Result<LogChunk> {
    read_logs_with_context(path, offset, limit, 0, |_, page, _| {
        String::from_utf8_lossy(page).into_owned()
    })
}

/// Read a bounded window across plain and compressed segments. Only the
/// requested page advances the raw byte cursor, regardless of display length.
pub(crate) fn read_logs_with_context(
    path: &Path,
    offset: u64,
    limit: u64,
    context: u64,
    render: impl FnOnce(&[u8], &[u8], &[u8]) -> String,
) -> Result<LogChunk> {
    let mut segments = Vec::new();
    let mut file_size = 0_u64;
    let lock = lock_log_dir(path, false)?;
    if lock.is_some() {
        for segment in log_segments(log_directory(path)?)?.into_values() {
            let (path, gzip) = match (segment.plain, segment.gzip) {
                (Some(path), _) => (path, false),
                (None, Some(path)) => (path, true),
                (None, None) => unreachable!("discovered log segment"),
            };
            let Some(metadata) = regular_file(&path)? else {
                continue;
            };
            let size = if gzip {
                gzip_size(File::open(&path)?)?
            } else {
                metadata.len()
            };
            let start = file_size;
            file_size = file_size
                .checked_add(size)
                .ok_or_else(|| io::Error::other("job log length overflow"))?;
            segments.push((path, gzip, start, file_size));
        }
    }
    let offset = offset.min(file_size);
    let length = limit.min(256 * 1024).min(file_size - offset);
    let mut bytes = Vec::new();
    let mut page = 0..0;
    if length > 0 {
        let start = offset.saturating_sub(context);
        let end = offset + (length + 3 + context).min(file_size - offset);
        for (path, gzip, base, stop) in segments {
            let from = start.max(base);
            let to = end.min(stop);
            if from >= to {
                continue;
            }
            let mut file = File::open(path)?;
            let used = bytes.len();
            bytes.resize(used + (to - from) as usize, 0);
            let target = &mut bytes[used..];
            if gzip {
                let mut reader = MultiGzDecoder::new(file);
                io::copy(&mut Read::take(&mut reader, from - base), &mut io::sink())?;
                reader.read_exact(target)?;
            } else {
                file.seek(SeekFrom::Start(from - base))?;
                file.read_exact(target)?;
            }
        }
        let skip = (offset - start) as usize;
        page = skip..skip + length as usize;
        if let Err(error) = std::str::from_utf8(&bytes[page.clone()])
            && error.error_len().is_none()
        {
            while page.end < bytes.len() && bytes[page.end] & 0b1100_0000 == 0b1000_0000 {
                page.end += 1;
            }
        }
    }
    drop(lock);
    let next_offset = offset + page.len() as u64;
    Ok(LogChunk {
        content: render(
            &bytes[..page.start],
            &bytes[page.clone()],
            &bytes[page.end..],
        ),
        offset,
        next_offset,
        file_size,
        eof: next_offset >= file_size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_threshold_roll_creates_empty_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LOG_NAME);
        let log = RollingLog::new(path.clone(), 4);

        log.write_if(b"abcd", || Ok(true)).unwrap();

        assert!(fs::read(&path).unwrap().is_empty());
        let archive = File::open(dir.path().join("run.log.1.gz")).unwrap();
        let mut contents = Vec::new();
        MultiGzDecoder::new(archive)
            .read_to_end(&mut contents)
            .unwrap();
        assert_eq!(contents.as_slice(), b"abcd");

        log.write_if(b"ef", || Ok(true)).unwrap();
        let chunk = read_logs(&path, 2, 4).unwrap();
        assert_eq!(chunk.content, "cdef");
        assert_eq!(
            (chunk.offset, chunk.next_offset, chunk.file_size),
            (2, 6, 6)
        );
    }

    #[test]
    fn terminal_age_must_exceed_the_configured_duration() {
        let finished_at = "2026-12-01T00:00:00Z".parse().unwrap();
        let at_limit = finished_at + TimeDelta::days(3);
        let past_limit = at_limit + TimeDelta::nanoseconds(1);

        assert!(!terminal_age_exceeds(at_limit, finished_at, 3));
        assert!(terminal_age_exceeds(past_limit, finished_at, 3));
        assert!(!terminal_age_exceeds(
            past_limit,
            finished_at,
            i64::MAX as u64
        ));
        assert!(!terminal_age_exceeds(past_limit, finished_at, u64::MAX));
    }
}
