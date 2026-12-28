//! The directory containing the live sidecars also owns its .generations.
//! Keep the lock file in place. Replacing it would create a second lock domain.
use super::{GENERATIONS_DIR, RawMaintenanceReport, RawMeta, belongs_to_market};
use crate::IngestError;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

pub(crate) const WRITE_LOCK: &str = ".write.lock";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FileStamp {
    pub size: u64,
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl FileStamp {
    pub fn read(path: &Path) -> io::Result<Self> {
        let info = fs::symlink_metadata(path)?;
        if !info.is_file() {
            return Err(io::Error::other(format!(
                "expected regular file: {}",
                path.display()
            )));
        }
        Ok(Self {
            size: info.len(),
            modified: info.modified()?,
            #[cfg(unix)]
            identity: {
                use std::os::unix::fs::MetadataExt;
                (info.dev(), info.ino(), info.ctime(), info.ctime_nsec())
            },
        })
    }

    pub fn matches(&self, path: &Path) -> bool {
        Self::read(path).as_ref().ok() == Some(self)
    }
}

pub(super) fn missing(path: &Path) -> bool {
    matches!(fs::symlink_metadata(path), Err(err) if err.kind() == ErrorKind::NotFound)
}

pub(super) fn changed(path: &Path) -> IngestError {
    IngestError::RawIntegrityMismatch {
        path: path.display().to_string(),
        detail: "raw file changed, unpaired or already occupied".into(),
    }
}

fn open_lock(dir: &Path, create: bool) -> io::Result<File> {
    let path = dir.join(WRITE_LOCK);
    if !missing(&path) {
        FileStamp::read(&path)?;
    }
    File::options()
        .read(true)
        .write(create)
        .create(create)
        .truncate(false)
        .open(path)
}

pub(super) fn writer_lock(dir: &Path) -> io::Result<File> {
    fs::create_dir_all(dir)?;
    let file = open_lock(dir, true)?;
    file.lock()?;
    Ok(file)
}

// Absence is acceptable for a read-only probe in a legacy cache. Every mutation
// requires a real exclusive lock, including the first maintenance after upgrade.
#[derive(Default)]
pub(super) struct MaintenanceLocks {
    skipped: HashSet<PathBuf>,
}

pub(super) struct MaintenanceGuard {
    _file: Option<File>,
}

impl MaintenanceLocks {
    pub fn skipped(&self, dir: &Path) -> bool {
        self.skipped.contains(dir)
    }

    pub fn acquire(
        &mut self,
        dir: &Path,
        dry: bool,
        report: &mut RawMaintenanceReport,
    ) -> Option<MaintenanceGuard> {
        if self.skipped.contains(dir) {
            return None;
        }
        #[cfg(test)]
        if !dry {
            super::coordination_tests::before_commit();
        }
        let error = match open_lock(dir, !dry) {
            Ok(file) => match file.try_lock() {
                Ok(()) => return Some(MaintenanceGuard { _file: Some(file) }),
                Err(err) => io::Error::from(err),
            },
            Err(err) if dry && err.kind() == ErrorKind::NotFound => {
                return Some(MaintenanceGuard { _file: None });
            }
            Err(err) => err,
        };
        self.skipped.insert(dir.to_owned());
        report.warnings.push(format!(
            "skipped busy or unavailable raw directory {}: {error}",
            dir.display()
        ));
        None
    }
}

pub(super) fn owner(sidecar: &Path) -> &Path {
    let parent = sidecar.parent().unwrap_or(sidecar);
    if let Some(generations) = parent.parent()
        && generations
            .file_name()
            .is_some_and(|s| s == GENERATIONS_DIR)
        && let Some(dir) = generations.parent()
    {
        return dir;
    }
    parent
}

pub(super) fn raw_namespace(root: &Path, path: &Path) -> bool {
    path.starts_with(root)
        && path
            .ancestors()
            .take_while(|p| p.starts_with(root))
            .all(|dir| {
                fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir()) && !belongs_to_market(dir)
            })
}

/// Bind an out-of-lock content check to both names at commit. A new response
/// with identical bytes can still have a different generation or seal time.
#[derive(PartialEq)]
pub(super) struct Source {
    sidecar: FileStamp,
    payload: FileStamp,
}

impl Source {
    pub fn read(sidecar: &Path, payload: &Path, meta: &RawMeta) -> Result<Self, IngestError> {
        let source = Self {
            sidecar: FileStamp::read(sidecar)?,
            payload: FileStamp::read(payload)?,
        };
        if &serde_json::from_slice::<RawMeta>(&fs::read(sidecar)?)? != meta {
            return Err(changed(sidecar));
        }
        Ok(source)
    }

    pub fn matches(&self, root: &Path, sidecar: &Path, payload: &Path) -> bool {
        sidecar.parent().is_some_and(|dir| raw_namespace(root, dir))
            && self.sidecar.matches(sidecar)
            && self.payload.matches(payload)
    }
}

// ctime can have the same granularity as a whole small-file check. On the
// deployment platform also observe writes, moves and unlinks during that
// check. Use a single transient descriptor per candidate, never per plan.
// This is evidence of change, not a substitute for the directory lock.
pub(super) struct ReadWindow {
    files: Vec<(PathBuf, FileStamp)>,
    #[cfg(target_os = "linux")]
    events: rustix::fd::OwnedFd,
}

impl ReadWindow {
    pub fn start(paths: &[&Path]) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        use rustix::fs::inotify::{self, CreateFlags};
        let mut window = Self {
            files: Vec::with_capacity(paths.len()),
            #[cfg(target_os = "linux")]
            events: inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK)?,
        };
        for path in paths {
            window.watch(path)?;
        }
        Ok(window)
    }

    pub fn watch(&mut self, path: &Path) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use rustix::fs::inotify::{self, WatchFlags};
            inotify::add_watch(
                &self.events,
                path,
                WatchFlags::DONT_FOLLOW
                    | WatchFlags::MODIFY
                    | WatchFlags::CLOSE_WRITE
                    | WatchFlags::ATTRIB
                    | WatchFlags::MOVE_SELF
                    | WatchFlags::DELETE_SELF,
            )?;
        }
        self.files.push((path.to_owned(), FileStamp::read(path)?));
        Ok(())
    }

    pub fn unchanged(&self) -> bool {
        if !self.files.iter().all(|(path, stamp)| stamp.matches(path)) {
            return false;
        }
        // Any event (including watch loss or queue overflow) or unexpected
        // read error invalidates the candidate. Never wait with a writer lock.
        #[cfg(target_os = "linux")]
        {
            matches!(
                rustix::io::read(&self.events, &mut [0_u8; 512]),
                Err(rustix::io::Errno::WOULDBLOCK)
            )
        }
        #[cfg(not(target_os = "linux"))]
        {
            true
        }
    }
}
