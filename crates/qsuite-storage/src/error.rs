use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;

pub type Result<T> = std::result::Result<T, StorageError>;

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("invalid blob SHA-256: {0:?}")]
    InvalidBlobHash(String),
    #[error("SHA-256 mismatch for blob {} (expected {expected}, found {found})", path.display())]
    BlobHashMismatch {
        path: PathBuf,
        expected: String,
        found: String,
    },
    #[error("invalid input: {0}")]
    InvalidInput(&'static str),
    #[error("unsafe backup layout: {} overlaps {}", .0.display(), .1.display())]
    BackupOverlap(PathBuf, PathBuf),
    #[error("task migration failed: {0}")]
    TaskMigration(String),
    #[error("{0}")]
    LegacySplitDatabases(String),
    #[error("task {0} version, epoch or state conflict")]
    TaskConflict(i64),
    #[error("invalid task snapshot pin: {0}")]
    InvalidSnapshotPin(String),
    #[error("{operation} {}: {source}", path.display())]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("invalid TOML configuration in {file}{location}", file = path.display())]
    InvalidConfig { path: PathBuf, location: String },
    #[error(
        "no qsuited.toml configuration found (checked the current directory, user configuration and system configuration); specify --config or QSUITE_CONFIG"
    )]
    MissingConfig,
    #[error("missing [paths].home_dir in configuration {}. Set [paths].home_dir in this file or choose a valid config via --config or QSUITE_CONFIG", path.display())]
    MissingHomeDir { path: PathBuf },
    #[error("market directory {} is read-only ([paths].market_read_only)", .0.display())]
    ReadOnlyMarket(PathBuf),
    #[error("writable storage directory {} overlaps read-only market directory {}", path.display(), market.display())]
    ReadOnlyMarketOverlap { path: PathBuf, market: PathBuf },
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
    #[cfg(feature = "sqlite")]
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
    #[error("foreign key violation after migration {version} for {namespace:?}")]
    MigrationForeignKeyViolation { namespace: String, version: i64 },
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
