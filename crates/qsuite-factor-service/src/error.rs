use qsuite_factor::FactorError;
use qsuite_storage::StorageError;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FactorServiceError {
    Cne5Pending(crate::Cne5Pending),
    Interrupted(String),
    Conflict(String),
    InvalidInput(String),
    NotFound(String),
    StudyNotFound(String),
    StudyBoundaryViolation(String),
    InvalidStatusTransition(String),
    Factor(FactorError),
    DuplicateExprHash {
        existing_id: i64,
        expr_hash: String,
    },
    DuplicateFactor {
        existing_id: i64,
        equivalence: qsuite_factor::ExprEquivalence,
    },
    DuplicateName {
        existing_id: i64,
        name: String,
    },
    UnsupportedVersion {
        found: i64,
        supported: i64,
    },
    MigrationChecksumMismatch {
        version: i64,
        expected: String,
        found: String,
    },
    /// The task exhausted its separate snapshot binding wait.
    MarketLockTimeout(String),
    Storage(String),
}

impl FactorServiceError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Cne5Pending(_)
            | Self::StudyNotFound(_)
            | Self::StudyBoundaryViolation(_)
            | Self::Interrupted(_)
            | Self::Conflict(_)
            | Self::InvalidInput(_)
            | Self::NotFound(_)
            | Self::InvalidStatusTransition(_) => 1,
            Self::Factor(_)
            | Self::DuplicateExprHash { .. }
            | Self::DuplicateFactor { .. }
            | Self::DuplicateName { .. } => 2,
            Self::UnsupportedVersion { .. }
            | Self::MigrationChecksumMismatch { .. }
            | Self::MarketLockTimeout(_)
            | Self::Storage(_) => 3,
        }
    }
}

impl fmt::Display for FactorServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cne5Pending(p) => write!(
                f,
                "{} CNE5 diagnostics pending in study {} segment {}",
                p.missing_count, p.study_id, p.segment
            ),
            Self::StudyNotFound(s) => write!(f, "study {s:?} not found"),
            Self::StudyBoundaryViolation(s)
            | Self::Interrupted(s)
            | Self::Conflict(s)
            | Self::InvalidInput(s)
            | Self::InvalidStatusTransition(s)
            | Self::MarketLockTimeout(s)
            | Self::Storage(s) => f.write_str(s),
            Self::NotFound(s) => write!(f, "factor {s:?} not found"),
            Self::Factor(e) => e.fmt(f),
            Self::DuplicateExprHash {
                existing_id,
                expr_hash,
            } => write!(
                f,
                "factor #{existing_id} already has expression hash {expr_hash}"
            ),
            Self::DuplicateFactor {
                existing_id,
                equivalence,
            } => write!(
                f,
                "factor #{existing_id} already exists ({equivalence} match)"
            ),
            Self::DuplicateName { existing_id, name } => {
                write!(f, "factor #{existing_id} already has name {name}")
            }
            Self::UnsupportedVersion { found, supported } => write!(
                f,
                "unsupported database version {found} (supported {supported})"
            ),
            Self::MigrationChecksumMismatch {
                version,
                expected,
                found,
            } => write!(
                f,
                "factor schema migration checksum mismatch at version {version}: expected {expected}, found {found}"
            ),
        }
    }
}
impl std::error::Error for FactorServiceError {}

macro_rules! storage_error {
    ($error:ty) => {
        impl From<$error> for FactorServiceError {
            fn from(error: $error) -> Self {
                Self::Storage(error.to_string())
            }
        }
    };
}
storage_error!(rusqlite::Error);
storage_error!(serde_json::Error);
storage_error!(std::io::Error);

impl From<StorageError> for FactorServiceError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::UnsupportedSchemaVersion {
                found, supported, ..
            } => Self::UnsupportedVersion { found, supported },
            StorageError::MigrationChecksumMismatch {
                version,
                expected,
                found,
                ..
            } => Self::MigrationChecksumMismatch {
                version,
                expected,
                found,
            },
            other => Self::Storage(other.to_string()),
        }
    }
}
