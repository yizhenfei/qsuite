use std::fmt;

use qsuite_core::CoreError;
use qsuite_store::StoreError;

/// Errors returned by HTTP fetching, `raw/` caching, audit logging, and quorum resolution.
#[derive(Debug)]
pub enum IngestError {
    Io(std::io::Error),
    Json(serde_json::Error),
    Core(CoreError),
    Store(StoreError),
    InvalidUrl(String),
    Http {
        url: String,
        detail: String,
    },
    HttpStatus {
        url: String,
        status: u16,
    },
    RawIntegrityMismatch {
        path: String,
        detail: String,
    },
    Parse {
        source: String,
        detail: String,
    },
    QuorumFailed {
        entity: String,
        key: String,
        detail: String,
    },
    Config(String),
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "i/o error: {e}"),
            Self::Json(e) => write!(f, "json error: {e}"),
            Self::Core(e) => write!(f, "core error: {e}"),
            Self::Store(e) => write!(f, "store error: {e}"),
            Self::InvalidUrl(u) => write!(f, "invalid url: {u}"),
            Self::Http { url, detail } => write!(f, "http request failed for {url}: {detail}"),
            Self::HttpStatus { url, status } => write!(f, "http status {status} for {url}"),
            Self::RawIntegrityMismatch { path, detail } => {
                write!(f, "raw integrity mismatch for {path}: {detail}")
            }
            Self::Parse { source, detail } => {
                write!(f, "parse error from {source}: {detail}")
            }
            Self::QuorumFailed {
                entity,
                key,
                detail,
            } => {
                write!(f, "quorum failed for {entity}[{key}]: {detail}")
            }
            Self::Config(msg) => write!(f, "config error: {msg}"),
        }
    }
}

impl std::error::Error for IngestError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Json(e) => Some(e),
            Self::Core(e) => Some(e),
            Self::Store(e) => Some(e),
            _ => None,
        }
    }
}

macro_rules! impl_from_err {
    ($src:ty => $variant:ident) => {
        impl From<$src> for IngestError {
            fn from(err: $src) -> Self {
                Self::$variant(err)
            }
        }
    };
}

impl_from_err!(std::io::Error => Io);
impl_from_err!(serde_json::Error => Json);
impl_from_err!(CoreError => Core);
impl_from_err!(StoreError => Store);
