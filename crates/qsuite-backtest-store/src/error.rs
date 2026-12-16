use std::{error::Error, fmt, io};

use qsuite_storage::StorageError;

#[derive(Debug)]
pub enum BacktestStoreError {
    UnsupportedVersion { found: i64, supported: i64 },
    InvalidInput(String),
    Conflict(String),
    NotFound(String),
    DuplicateName(String),
    Sqlite(rusqlite::Error),
    Json(serde_json::Error),
    Io(io::Error),
    Storage(StorageError),
}

impl fmt::Display for BacktestStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { found, supported } => {
                write!(
                    f,
                    "unsupported database version {found} (maximum {supported})"
                )
            }
            Self::InvalidInput(e) => write!(f, "invalid input: {e}"),
            Self::Conflict(e) => write!(f, "conflict: {e}"),
            Self::NotFound(target) => write!(f, "{target:?} not found"),
            Self::DuplicateName(name) => write!(f, "name {name:?} already exists"),
            Self::Sqlite(error) => error.fmt(f),
            Self::Json(error) => error.fmt(f),
            Self::Io(error) => error.fmt(f),
            Self::Storage(error) => error.fmt(f),
        }
    }
}

impl Error for BacktestStoreError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Sqlite(error) => Some(error),
            Self::Json(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Storage(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StorageError> for BacktestStoreError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::UnsupportedSchemaVersion {
                found, supported, ..
            } => Self::UnsupportedVersion { found, supported },
            StorageError::Sqlite(error) => Self::Sqlite(error),
            StorageError::Io { source, .. } => Self::Io(source),
            other => Self::Storage(other),
        }
    }
}

impl From<rusqlite::Error> for BacktestStoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<serde_json::Error> for BacktestStoreError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl From<io::Error> for BacktestStoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
