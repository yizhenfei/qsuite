use std::ffi::OsString;
use std::fs::{DirBuilder, File, Metadata, OpenOptions, TryLockError};
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{self, Command};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{Result, StorageError, StorageLayout, error::require_path};

pub fn ensure_dir(path: &Path, mode: u32) -> Result<()> {
    require_path(path, "directory")?;
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(mode);
    #[cfg(not(unix))]
    let _ = mode;
    builder
        .create(path)
        .map_err(|err| StorageError::io("create directory", path, err))
}

pub fn check_config_permissions(path: &Path) -> Option<String> {
    let metadata = std::fs::metadata(path).ok()?;
    config_permission_warning(path, &metadata)
}

#[cfg(unix)]
pub(crate) fn config_permission_warning(path: &Path, metadata: &Metadata) -> Option<String> {
    let mode = metadata.permissions().mode() & 0o777;
    (mode & 0o077 != 0).then(|| {
        format!(
            "warning: configuration {} has permissions {mode:04o}; restrict it to 0600",
            path.display()
        )
    })
}

#[cfg(not(unix))]
pub(crate) fn config_permission_warning(_path: &Path, _metadata: &Metadata) -> Option<String> {
    None
}

pub fn sync_file_for_path(file: &File, path: &Path) -> io::Result<()> {
    #[cfg(debug_assertions)]
    if is_ephemeral_temp_path(path) {
        return Ok(());
    }
    #[cfg(not(debug_assertions))]
    let _ = path;
    file.sync_all()
}

pub fn sync_dir_for_path(dir: &Path) -> io::Result<()> {
    let file = File::open(dir)?;
    sync_file_for_path(&file, dir)
}

#[cfg(debug_assertions)]
fn is_ephemeral_temp_path(path: &Path) -> bool {
    use std::path::PathBuf;
    use std::sync::OnceLock;

    static TEMP_ROOTS: OnceLock<Vec<PathBuf>> = OnceLock::new();
    let roots = TEMP_ROOTS.get_or_init(|| {
        let mut dirs = Vec::new();
        let env_tmp = std::env::temp_dir();
        if let Ok(canon) = env_tmp.canonicalize() {
            dirs.push(canon);
        }
        if !dirs.contains(&env_tmp) {
            dirs.push(env_tmp);
        }
        #[cfg(unix)]
        for extra in ["/tmp", "/private/tmp"] {
            let p = PathBuf::from(extra);
            if !dirs.contains(&p) {
                dirs.push(p);
            }
        }
        dirs
    });

    if path.is_absolute() {
        roots.iter().any(|root| path.starts_with(root))
    } else {
        std::env::current_dir()
            .ok()
            .is_some_and(|cwd| roots.iter().any(|root| cwd.starts_with(root)))
    }
}

pub fn atomic_write_str(path: &Path, contents: &str) -> Result<()> {
    atomic_write_bytes(path, contents.as_bytes())
}

pub fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    atomic_write_file(path, |file| file.write_all(bytes))
}

pub fn atomic_write_file(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> Result<()> {
    let name = path.file_name().ok_or_else(|| {
        let err = io::Error::new(
            io::ErrorKind::InvalidInput,
            "destination must have a file name",
        );
        StorageError::io("write file", path, err)
    })?;
    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    #[cfg(unix)]
    let parent_file =
        File::open(parent).map_err(|err| StorageError::io("open parent directory", parent, err))?;

    let mut prefix = OsString::from(".tmp.");
    if name.len() <= 128 {
        prefix.push(name);
        prefix.push(".");
    }
    prefix.push(format!("{}.", process::id()));
    let mut temp = tempfile::Builder::new()
        .prefix(&prefix)
        .tempfile_in(parent)
        .map_err(|err| StorageError::io("create temporary file for", path, err))?;
    write(temp.as_file_mut())
        .map_err(|err| StorageError::io("write temporary file for", path, err))?;
    sync_file_for_path(temp.as_file(), path)
        .map_err(|err| StorageError::io("sync temporary file for", path, err))?;
    temp.persist(path)
        .map_err(|err| StorageError::io("replace file", path, err.error))?;
    #[cfg(unix)]
    sync_file_for_path(&parent_file, parent)
        .map_err(|err| StorageError::io("sync parent directory", parent, err))?;
    Ok(())
}

#[derive(Debug)]
#[must_use]
pub struct InstanceLock {
    file: File,
}

impl Drop for InstanceLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

#[derive(Serialize)]
struct LockMetadata<'a> {
    pid: u32,
    started_at: DateTime<Utc>,
    version: &'a str,
    bind: SocketAddr,
}

#[derive(Deserialize)]
struct LockHolder {
    pid: u32,
}

impl InstanceLock {
    pub fn acquire(
        layout: &StorageLayout,
        started_at: DateTime<Utc>,
        version: &str,
        bind: SocketAddr,
    ) -> Result<Self> {
        ensure_dir(&layout.home_dir, 0o750)?;
        let path = layout.lock_file();
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let mut file = options
            .open(&path)
            .map_err(|err| StorageError::io("open instance lock", &path, err))?;
        let metadata = file
            .metadata()
            .map_err(|err| StorageError::io("inspect instance lock", &path, err))?;
        if !metadata.is_file() {
            let err = io::Error::new(
                io::ErrorKind::InvalidInput,
                "instance lock must be a regular file",
            );
            return Err(StorageError::io("open instance lock", &path, err));
        }

        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                let pid = serde_json::from_reader::<_, LockHolder>(file.take(4096))
                    .ok()
                    .map(|holder| holder.pid);
                return Err(StorageError::InstanceLocked { path, pid });
            }
            Err(TryLockError::Error(err)) => {
                return Err(StorageError::io("acquire instance lock", &path, err));
            }
        }

        let metadata = serde_json::to_vec(&LockMetadata {
            pid: process::id(),
            started_at,
            version,
            bind,
        })
        .map_err(StorageError::LockMetadata)?;
        file.write_all(&metadata)
            .and_then(|()| file.set_len(metadata.len() as u64))
            .and_then(|()| sync_file_for_path(&file, &path))
            .map_err(|err| StorageError::io("write instance lock", &path, err))?;
        Ok(Self { file })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct DiskUsage {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub free_percent: u8,
}

pub fn disk_usage(path: &Path) -> Result<DiskUsage> {
    let absolute = std::path::absolute(path)
        .map_err(|err| StorageError::io("resolve disk path", path, err))?;
    let output = Command::new("df")
        .arg("-Pk")
        .arg(absolute)
        .env("LC_ALL", "C")
        .output()
        .map_err(|err| StorageError::io("run df -Pk for", path, err))?;
    if !output.status.success() {
        return Err(StorageError::DiskQuery {
            path: path.to_path_buf(),
            status: output.status,
        });
    }
    parse_df(&String::from_utf8_lossy(&output.stdout)).ok_or_else(|| StorageError::DiskOutput {
        path: path.to_path_buf(),
    })
}

fn parse_df(output: &str) -> Option<DiskUsage> {
    let mut lines = output.lines().filter(|line| !line.trim().is_empty());
    let header = lines.next()?;
    if !header.split_ascii_whitespace().eq([
        "Filesystem",
        "1024-blocks",
        "Used",
        "Available",
        "Capacity",
        "Mounted",
        "on",
    ]) {
        return None;
    }
    let fields: Vec<_> = lines.next()?.split_ascii_whitespace().collect();
    if lines.next().is_some() {
        return None;
    }

    let mut matches = fields.windows(6).filter_map(|fields| {
        let total = fields[1].parse::<u64>().ok()?;
        fields[2].parse::<u64>().ok()?;
        let free = fields[3].parse::<i128>().ok()?.max(0);
        fields[4].strip_suffix('%')?.parse::<u64>().ok()?;
        Some((total, free))
    });
    let (total, free) = matches.next()?;
    if matches.next().is_some() || total == 0 || free > i128::from(total) {
        return None;
    }
    let free = u64::try_from(free).ok()?;
    Some(DiskUsage {
        total_bytes: total.checked_mul(1024)?,
        free_bytes: free.checked_mul(1024)?,
        free_percent: (u128::from(free) * 100 / u128::from(total)) as u8,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PathSource;

    #[cfg(unix)]
    #[test]
    fn config_permissions_warn_when_group_or_other_bits_are_set() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        atomic_write_str(&path, "").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(check_config_permissions(&path).is_none());

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        let warning = check_config_permissions(&path).unwrap();
        assert!(warning.contains("0640"));
        assert!(warning.contains("0600"));
    }

    #[test]
    fn atomic_write_keeps_the_old_file_on_writer_failure() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("manifest.json");
        atomic_write_bytes(&path, b"original").unwrap();
        let result = atomic_write_file(&path, |file| {
            file.write_all(b"partial replacement")?;
            Err(io::Error::other("writer failed"))
        });
        assert!(result.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"original");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        atomic_write_bytes(&path, b"replacement").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    }

    #[test]
    fn instance_lock_reports_holder_and_releases_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        let started_at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let bind = "127.0.0.1:7878".parse().unwrap();
        let lock = InstanceLock::acquire(&layout, started_at, "running-version", bind).unwrap();
        let before = std::fs::read(layout.lock_file()).unwrap();
        let metadata: serde_json::Value = serde_json::from_slice(&before).unwrap();
        assert_eq!(metadata["pid"], process::id());
        assert_eq!(metadata["started_at"], "2023-11-14T22:13:20Z");
        assert_eq!(metadata["version"], "running-version");
        assert_eq!(metadata["bind"], "127.0.0.1:7878");
        let result = InstanceLock::acquire(&layout, started_at, "other", bind);
        assert!(
            matches!(result, Err(StorageError::InstanceLocked { pid: Some(pid), .. }) if pid == process::id())
        );
        assert_eq!(std::fs::read(layout.lock_file()).unwrap(), before);

        #[cfg(unix)]
        let duplicate = lock.file.try_clone().unwrap();
        drop(lock);
        let _lock = InstanceLock::acquire(&layout, started_at, "new", bind).unwrap();
        #[cfg(unix)]
        drop(duplicate);
        let after: serde_json::Value =
            serde_json::from_slice(&std::fs::read(layout.lock_file()).unwrap()).unwrap();
        assert_eq!(after["version"], "new");
    }

    #[cfg(unix)]
    #[test]
    fn instance_lock_rejects_a_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let config = dir.path().join("qsuited.toml");
        std::fs::write(&config, "original").unwrap();
        std::os::unix::fs::symlink(&config, layout.lock_file()).unwrap();
        let started_at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let bind = "127.0.0.1:7878".parse().unwrap();
        assert!(InstanceLock::acquire(&layout, started_at, "test", bind).is_err());
        assert_eq!(std::fs::read_to_string(config).unwrap(), "original");
    }

    const DF_HEADER: &str = "Filesystem 1024-blocks Used Available Capacity Mounted on";

    #[test]
    fn df_handles_spaces_and_uses_available_blocks() {
        let output = format!("{DF_HEADER}\n/dev/my disk 100 60 30 67% /my mount\n");
        assert_eq!(
            parse_df(&output),
            Some(DiskUsage {
                total_bytes: 102_400,
                free_bytes: 30_720,
                free_percent: 30,
            })
        );
        let output = format!("{DF_HEADER}\n/dev/disk 100 102 -2 102% /\n");
        assert_eq!(parse_df(&output).unwrap().free_bytes, 0);
    }

    #[test]
    fn df_rejects_bad_columns_and_overflow() {
        for row in [
            "/dev/disk 100 80 20",
            "/dev/disk 0 0 0 0% /",
            "/dev/disk 1 0 2 0% /",
            "/dev/disk 18446744073709551615 0 0 0% /",
            "/dev/disk 100 80 20 x% /",
            "/dev/disk 100 80 20 80% /\n/dev/other 200 60 140 30% /other",
            "/dev/disk 100 80 20 80% / 200 60 140 30% /other",
        ] {
            assert!(
                parse_df(&format!("{DF_HEADER}\n{row}\n")).is_none(),
                "{row}"
            );
        }
    }

    #[cfg(debug_assertions)]
    #[test]
    fn ephemeral_temp_detection_only_matches_temp_roots() {
        let dir = tempfile::tempdir().unwrap();
        assert!(is_ephemeral_temp_path(&dir.path().join("sample.parquet")));
        assert!(!is_ephemeral_temp_path(Path::new(
            "/Volumes/qsuite-prod/market/manifest.json"
        )));
    }
}
