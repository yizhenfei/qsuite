use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use qsuite_storage::{StorageLayout, StorageSettings, sqlite};

use crate::{JobsError, Result};

// The release agent consumes this same percentage at its final pre-stop check.
const ROLLBACK_PERCENT: u128 = include!("../../../../data/rollback-safety-percent.txt");

#[derive(Clone, Copy)]
pub(super) struct Volume {
    pub dev: u64,
    pub total: u128,
    pub available: u128,
    pub block: u128,
}

pub(super) type Probe = fn(&Path) -> io::Result<Volume>;

pub(super) fn volume(path: &Path) -> io::Result<Volume> {
    let stats = rustix::fs::statvfs(path)?;
    let block = u128::from(stats.f_frsize);
    if block == 0 || stats.f_blocks == 0 || stats.f_bavail > stats.f_blocks {
        return Err(io::Error::other("invalid statvfs result"));
    }
    Ok(Volume {
        dev: fs::metadata(path)?.dev(),
        total: u128::from(stats.f_blocks) * block,
        available: u128::from(stats.f_bavail) * block,
        block,
    })
}

// Deploy writes to <compose_dir>/backups even with a redirected managed backup root.
pub(super) fn release_backups(layout: &StorageLayout) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    let default = layout.home_dir.join("backups");
    let mut roots = vec![&default];
    if layout.backup_dir != default {
        roots.push(&layout.backup_dir);
    }
    for root in roots {
        if !root.try_exists()? {
            continue;
        }
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("pre-release-")
                && name.ends_with(".db")
                && entry.file_type()?.is_file()
            {
                paths.push(entry.path());
            }
        }
    }
    Ok(paths)
}

pub(super) enum Allocation {
    Vacuum,
    VacuumProgress,
    StageCopy(u64),
    Remaining(u64),
}

#[derive(Clone)]
pub(super) struct Headroom {
    layout: StorageLayout,
    bytes: u64,
    percent: u8,
    probe: Probe,
}

impl Headroom {
    pub(super) fn new(layout: &StorageLayout, settings: &StorageSettings, probe: Probe) -> Self {
        Self {
            layout: layout.clone(),
            bytes: settings.disk_warn_free_bytes,
            percent: settings.disk_warn_free_percent,
            probe,
        }
    }

    fn live_size(&self) -> Result<u128> {
        let mut live = 0;
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.layout.db_path().into_os_string();
            path.push(suffix);
            match fs::symlink_metadata(&path) {
                Ok(meta) if meta.is_file() => live += u128::from(meta.len()),
                Ok(_) => {
                    return Err(JobsError::Invalid(format!(
                        "invalid live database file {path:?}"
                    )));
                }
                Err(e) if !suffix.is_empty() && e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(live)
    }

    fn probe(&self, path: &Path) -> Result<Volume> {
        (self.probe)(path).map_err(|e| {
            JobsError::External(format!(
                "space probe failed at {}: {e}; available and shortfall unknown",
                path.display()
            ))
        })
    }

    pub(super) fn check(&self, path: &Path, allocation: Allocation) -> Result<()> {
        let live = self.live_size()?;
        let mut largest = live;
        for release in release_backups(&self.layout)? {
            largest = largest.max(u128::from(fs::metadata(release)?.len()));
        }
        let rollback = (largest * ROLLBACK_PERCENT).div_ceil(100);
        let db_dir = self.layout.db_dir();
        let db = self.probe(&db_dir)?;
        let dest = self.probe(path)?;
        // Charge a private directory and, for VACUUM, its initial rollback
        // journal. During a copy statvfs already accounts for allocated blocks.
        let (bytes, overhead) = match allocation {
            Allocation::Vacuum => (live, 2),
            Allocation::VacuumProgress => {
                // The private stage contains SQLite's output and possibly
                // its journal. Only output blocks count toward the estimate.
                let mut remaining = live;
                for entry in fs::read_dir(path)? {
                    let entry = entry?;
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name.starts_with(".vacuum.") && !name.ends_with("-journal") {
                        let allocated = u128::from(entry.metadata()?.blocks()) * 512;
                        remaining = remaining.saturating_sub(allocated);
                    }
                }
                (remaining, 0)
            }
            Allocation::StageCopy(bytes) => (u128::from(bytes), 1),
            Allocation::Remaining(bytes) => (u128::from(bytes), 0),
        };
        let peak = (bytes.div_ceil(dest.block) + overhead) * dest.block;
        if db.dev != dest.dev {
            self.admit(&db_dir, db, 0, rollback)?;
            self.admit(path, dest, peak, 0)
        } else {
            self.admit(path, dest, peak, rollback)
        }
    }

    fn admit(&self, path: &Path, volume: Volume, peak: u128, rollback: u128) -> Result<()> {
        let business =
            u128::from(self.bytes).max((volume.total * u128::from(self.percent)).div_ceil(100));
        let required = peak + business + rollback;
        if volume.available < required {
            return Err(JobsError::External(format!(
                "insufficient space at {} (bytes): available={}, required={required}, shortfall={}, temporary={peak}, business={business}, rollback={rollback}",
                path.display(),
                volume.available,
                required - volume.available
            )));
        }
        Ok(())
    }

    pub(super) fn vacuum(&self, db: &mut rusqlite::Connection, path: &Path) -> Result<()> {
        let dir = super::backup_parent(path).to_owned();
        // This is the private read-only source connection, never a pooled writer.
        let check = self.clone();
        let failure = Arc::new(OnceLock::new());
        let reason = failure.clone();
        let mut last = None;
        db.progress_handler(
            10_000,
            Some(move || {
                if last.is_none_or(|time: Instant| time.elapsed() >= Duration::from_millis(250)) {
                    last = Some(Instant::now());
                    if let Err(error) = check.check(&dir, Allocation::VacuumProgress) {
                        reason.get_or_init(|| error);
                        return true;
                    }
                }
                false
            }),
        )?;
        let result = sqlite::vacuum_into(db, path);
        db.progress_handler(0, None::<fn() -> bool>)?;
        if let Some(error) = Arc::into_inner(failure).and_then(OnceLock::into_inner) {
            return Err(error);
        }
        Ok(result?)
    }
}
