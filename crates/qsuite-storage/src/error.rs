use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;

pub type Result<T> = std::result::Result<T, StorageError>;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("{operation} {}: {source}", path.display())]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid TOML configuration in {file}{location}", file = path.display())]
    InvalidConfig { path: PathBuf, location: String },
    #[error("missing storage home: specify --home, QSUITE_HOME or [paths].home_dir")]
    MissingHomeDir,
    #[error("{setting} must specify a non-empty path")]
    EmptyPath { setting: &'static str },
    #[error("another QSuite instance holds {}{}", path.display(), lock_holder(*.pid))]
    InstanceLocked { path: PathBuf, pid: Option<u32> },
    #[error("could not serialize instance lock metadata: {0}")]
    LockMetadata(#[source] serde_json::Error),
    #[error("df -Pk failed for {}: {status}", path.display())]
    DiskQuery { path: PathBuf, status: ExitStatus },
    #[error("invalid df -Pk output for {}", path.display())]
    DiskOutput { path: PathBuf },
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error("{0} exceeds SQLite's range")]
    InvalidSqliteConfig(&'static str),
    #[error("could not enable WAL for {} (journal mode: {mode})", path.display())]
    JournalMode { path: PathBuf, mode: String },
    #[error(
        "invalid migration namespace at version {version}: expected {expected:?}, found {found:?}"
    )]
    MigrationNamespace {
        version: i64,
        expected: String,
        found: &'static str,
    },
    #[error(
        "invalid schema migration sequence for {namespace:?}: expected version {expected}, found {found}"
    )]
    MigrationSequence {
        namespace: String,
        expected: i64,
        found: i64,
    },
    #[error("unsupported schema version {found} for {namespace:?} (maximum {supported})")]
    UnsupportedSchemaVersion {
        namespace: String,
        found: i64,
        supported: i64,
    },
    #[error("invalid baseline version {version} for {namespace:?}")]
    InvalidBaselineVersion { namespace: String, version: i64 },
    #[error(
        "schema migration checksum mismatch for {namespace:?} version {version}: expected {expected}, found {found}"
    )]
    MigrationChecksumMismatch {
        namespace: String,
        version: i64,
        expected: String,
        found: String,
    },
}

impl StorageError {
    pub(crate) fn io(operation: &'static str, path: &Path, source: io::Error) -> Self {
        Self::Io {
            operation,
            path: path.to_path_buf(),
            source,
        }
    }
}

fn lock_holder(pid: Option<u32>) -> String {
    match pid {
        Some(pid) => format!(" (holder PID {pid})"),
        None => " (holder PID unavailable)".to_owned(),
    }
}

pub(crate) fn require_path(path: &Path, setting: &'static str) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Err(StorageError::EmptyPath { setting });
    }
    Ok(())
}
