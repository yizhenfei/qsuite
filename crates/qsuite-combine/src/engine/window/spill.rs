use crate::CombineError;
use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::Path,
};

pub(in crate::engine) trait WindowFile: Read + Write + Seek {
    fn available_bytes(&self) -> Option<u64>;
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
}

impl<F: WindowFile> Spill<F> {
    pub(super) fn new(
        bytes: usize,
        create: impl FnOnce(&Path) -> io::Result<F>,
    ) -> Result<Self, CombineError> {
        let progress = Progress {
            planned: bytes,
            written: 0,
            page: 0..0,
        };
        let dir = tempfile::env::temp_dir();
        let file =
            create(&dir).map_err(|e| progress.failure("create", e, directory_available(&dir)))?;
        Ok(Self { file, progress })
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
