use std::fmt;
use std::path::PathBuf;

use qsuite_core::CoreError;

/// Errors returned by local Parquet storage, manifest validation, and atomic publishing.
#[derive(Debug)]
pub enum StoreError {
    /// Filesystem I/O failure.
    Io(std::io::Error),
    /// Manifest JSON serialization or deserialization failure.
    Json(serde_json::Error),
    /// Parquet read or write failure.
    Parquet(parquet::errors::ParquetError),
    /// Arrow schema or array construction failure.
    Arrow(arrow_schema::ArrowError),
    /// Domain type or invariant failure from `qsuite-core`.
    Core(CoreError),
    /// Another writer currently holds `<data_root>/.lock`.
    LockBusy(PathBuf),
    /// The caller stopped market GC before the plan was applied.
    MarketGcCancelled,
    /// Published `schema_version` does not match the version supported by this binary.
    UnsupportedSchemaVersion { found: u32, expected: u32 },
    /// Expected `manifest.json` was not found at `<data_root>`.
    ManifestNotFound(PathBuf),
    /// File size or SHA-256 digest does not match `manifest.json`.
    IntegrityMismatch { path: String, detail: String },
    /// Dataset violated a structural or domain invariant.
    InvariantViolation(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "i/o error: {e}"),
            Self::Json(e) => write!(f, "manifest json error: {e}"),
            Self::Parquet(e) => write!(f, "parquet error: {e}"),
            Self::Arrow(e) => write!(f, "arrow error: {e}"),
            Self::Core(e) => write!(f, "core error: {e}"),
            Self::LockBusy(p) => write!(f, "data store lock busy: {}", p.display()),
            Self::MarketGcCancelled => f.write_str("market GC cancelled before apply"),
            Self::UnsupportedSchemaVersion { found, expected } => write!(
                f,
                "unsupported schema_version {found} (expected {expected}); rebuild dataset"
            ),
            Self::ManifestNotFound(p) => write!(f, "manifest not found: {}", p.display()),
            Self::IntegrityMismatch { path, detail } => {
                write!(f, "integrity mismatch for {path}: {detail}")
            }
            Self::InvariantViolation(msg) => write!(f, "invariant violation: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Json(e) => Some(e),
            Self::Parquet(e) => Some(e),
            Self::Arrow(e) => Some(e),
            Self::Core(e) => Some(e),
            _ => None,
        }
    }
}

macro_rules! impl_from_err {
    ($src:ty => $variant:ident) => {
        impl From<$src> for StoreError {
            fn from(err: $src) -> Self {
                Self::$variant(err)
            }
        }
    };
}

impl_from_err!(std::io::Error => Io);
impl_from_err!(serde_json::Error => Json);
impl_from_err!(parquet::errors::ParquetError => Parquet);
impl_from_err!(arrow_schema::ArrowError => Arrow);
impl_from_err!(CoreError => Core);
