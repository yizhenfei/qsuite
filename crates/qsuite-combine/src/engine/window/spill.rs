use crate::CombineError;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::{Path, PathBuf},
};

const SCRATCH_BLOCK_BYTES: u64 = 4096;
const SCRATCH_MIN_MARGIN_BYTES: u64 = 4 * 1024 * 1024;
const SCRATCH_MAX_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScratchVolumeStats {
    pub volume_id: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
}

pub trait ScratchLease: Send + Sync {
    fn record_high_water(&self, bytes: u64);
}

pub trait ScratchAdmission: Send + Sync {
    fn reserve(
        &self,
        logical_bytes: u64,
        required_bytes: u64,
    ) -> Result<Box<dyn ScratchLease>, CombineError>;
}

impl dyn ScratchAdmission {
    /// Create an anonymous file on the same volume as window spills. The caller
    /// owns the reservation and handles quota errors from both allocation and writes.
    pub fn preallocated_file(bytes: u64) -> io::Result<File> {
        let mut file = tempfile::tempfile_in(default_scratch_dir())?;
        file.preallocate(bytes)?;
        Ok(file)
    }
}

pub fn default_scratch_dir() -> PathBuf {
    tempfile::env::temp_dir()
}

pub fn scratch_reserve_bytes(total_bytes: u64, configured_reserve: Option<u64>) -> u64 {
    configured_reserve.unwrap_or_else(|| (total_bytes / 20).min(SCRATCH_MAX_RESERVE_BYTES))
}

pub fn estimate_combine_window_bytes(
    max_fold_days: usize,
    securities_hint: usize,
    features: usize,
) -> Option<u64> {
    (max_fold_days as u64)
        .checked_mul(securities_hint as u64)?
        .checked_mul(features as u64)?
        .checked_mul(size_of::<f32>() as u64)
}

pub fn combine_scratch_required_bytes(
    logical_window_bytes: u64,
    memory_limit_bytes: u64,
) -> Option<u64> {
    if logical_window_bytes <= memory_limit_bytes {
        return Some(0);
    }
    let rounded = logical_window_bytes
        .checked_add(SCRATCH_BLOCK_BYTES - 1)?
        .checked_div(SCRATCH_BLOCK_BYTES)?
        .checked_mul(SCRATCH_BLOCK_BYTES)?;
    let margin = (logical_window_bytes / 20).max(SCRATCH_MIN_MARGIN_BYTES);
    rounded.checked_add(margin)
}

pub fn probe_scratch_volume(dir: &Path) -> Option<ScratchVolumeStats> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::fs::MetadataExt;
        let stats = rustix::fs::statvfs(dir).ok()?;
        let total_bytes = available(stats.f_blocks, stats.f_frsize)?;
        let available_bytes = available(stats.f_bavail, stats.f_frsize)?;
        let dev = std::fs::metadata(dir).ok()?.dev();
        let digest = Sha256::digest(dev.to_le_bytes());
        let mut hex = String::with_capacity(20);
        hex.push_str("vol:");
        for b in &digest[..8] {
            use std::fmt::Write as _;
            let _ = write!(&mut hex, "{b:02x}");
        }
        Some(ScratchVolumeStats {
            volume_id: hex,
            total_bytes,
            available_bytes,
        })
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = dir;
        None
    }
}

pub(in crate::engine) trait WindowFile: Read + Write + Seek {
    fn available_bytes(&self) -> Option<u64>;
    fn preallocate(&mut self, _bytes: u64) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn available(blocks: u64, unit: u64) -> Option<u64> {
    if unit == 0 {
        return None;
    }
    blocks.checked_mul(unit)
}

impl WindowFile for File {
    fn available_bytes(&self) -> Option<u64> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let stats = rustix::fs::fstatvfs(self).ok()?;
            available(stats.f_bavail, stats.f_frsize)
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        None
    }
    fn preallocate(&mut self, bytes: u64) -> io::Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            match rustix::fs::fallocate(&*self, rustix::fs::FallocateFlags::empty(), 0, bytes) {
                Ok(()) => return Ok(()),
                Err(rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::NOSYS) => {}
                Err(err) => return Err(io::Error::from_raw_os_error(err.raw_os_error())),
            }
        }
        if let Some(free) = self.available_bytes()
            && free < bytes
        {
            return Err(io::Error::from(ErrorKind::StorageFull));
        }
        Ok(())
    }
}

fn directory_available(dir: &Path) -> Option<u64> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let stats = rustix::fs::statvfs(dir).ok()?;
        available(stats.f_bavail, stats.f_frsize)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = dir;
        None
    }
}

// The ring is filled contiguously before any slot can be overwritten.
// Its logical high water is therefore min(total bytes written, capacity).
struct Progress {
    planned: usize,
    written: u128,
    page: Range<usize>,
}

impl Progress {
    fn failure(
        &self,
        operation: &'static str,
        error: io::Error,
        free: Option<u64>,
    ) -> CombineError {
        // Never format the OS or application error text: it may include paths or host names.
        let kind = match error.kind() {
            ErrorKind::StorageFull => "ENOSPC".to_owned(),
            ErrorKind::QuotaExceeded => "EDQUOT".to_owned(),
            other => format!("{other:?}"),
        };
        let code = error
            .raw_os_error()
            .map_or_else(|| "unknown".into(), |n| n.to_string());
        let available = free.map_or_else(|| "unknown".into(), |n| n.to_string());
        CombineError::Data(format!(
            "feature grid temporary file: operation={operation} kind={kind} os_error={code} \
             planned_bytes={} written_bytes={} page_range={}..{} high_water_bytes={} available_bytes={available}",
            self.planned,
            self.written,
            self.page.start,
            self.page.end,
            self.written.min(self.planned as u128),
        ))
    }
}

pub(super) struct Spill<F> {
    pub(super) file: F,
    progress: Progress,
    lease: Option<Box<dyn ScratchLease>>,
}

impl<F: WindowFile> Spill<F> {
    pub(super) fn new(
        bytes: usize,
        admission: Option<&dyn ScratchAdmission>,
        create: impl FnOnce(&Path) -> io::Result<F>,
    ) -> Result<Self, CombineError> {
        let required = combine_scratch_required_bytes(bytes as u64, 0)
            .ok_or_else(|| CombineError::Data("feature window size overflow".into()))?;
        let lease = admission
            .map(|a| a.reserve(bytes as u64, required))
            .transpose()?;
        let progress = Progress {
            planned: bytes,
            written: 0,
            page: 0..0,
        };
        let dir = default_scratch_dir();
        let mut file =
            create(&dir).map_err(|e| progress.failure("create", e, directory_available(&dir)))?;
        if let Err(e) = file.preallocate(bytes as u64) {
            return Err(progress.failure("preallocate", e, file.available_bytes()));
        }
        Ok(Self {
            file,
            progress,
            lease,
        })
    }

    fn failure(&self, operation: &'static str, error: io::Error) -> CombineError {
        self.progress
            .failure(operation, error, self.file.available_bytes())
    }

    pub(super) fn write_page(&mut self, start: usize, mut data: &[u8]) -> Result<(), CombineError> {
        self.progress.page = start..start;
        self.file
            .seek(SeekFrom::Start(start as u64))
            .map_err(|e| self.failure("seek_write", e))?;
        while !data.is_empty() {
            match self.file.write(data) {
                Ok(0) => return Err(self.failure("write", ErrorKind::WriteZero.into())),
                Ok(count) => {
                    self.progress.page.end += count;
                    self.progress.written += count as u128;
                    if let Some(lease) = &self.lease {
                        lease.record_high_water(
                            self.progress.written.min(self.progress.planned as u128) as u64,
                        );
                    }
                    data = &data[count..];
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(self.failure("write", e)),
            }
        }
        Ok(())
    }

    pub(super) fn seek_read(&mut self, start: usize) -> Result<(), CombineError> {
        self.file
            .seek(SeekFrom::Start(start as u64))
            .map_err(|e| self.failure("seek_read", e))?;
        Ok(())
    }

    pub(super) fn read_page(&mut self, data: &mut [u8]) -> Result<(), CombineError> {
        self.file
            .read_exact(data)
            .map_err(|e| self.failure("read", e))
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[test]
fn available_uses_the_allocation_unit_and_checks_overflow() {
    assert_eq!(available(0, 4096), Some(0));
    assert_eq!(available(7, 4096), Some(28672));
    assert_eq!(available(1, 0), None);
    assert_eq!(available(u64::MAX, 2), None);
    assert!(directory_available(&tempfile::env::temp_dir()).is_some());
    assert!(tempfile::tempfile().unwrap().available_bytes().is_some());
}
