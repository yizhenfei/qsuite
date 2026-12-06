use qsuite_factor::FactorError;
use std::fmt;
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvalError {
    InvalidConfig(String),
    Factor(FactorError),
    DataError(String),
}
impl EvalError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::InvalidConfig(_) => 1,
            Self::Factor(FactorError::DataError(_)) | Self::DataError(_) => 3,
            Self::Factor(_) => 2,
        }
    }
}
impl fmt::Display for EvalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(s) | Self::DataError(s) => f.write_str(s),
            Self::Factor(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for EvalError {}
impl From<FactorError> for EvalError {
    fn from(e: FactorError) -> Self {
        Self::Factor(e)
    }
}
impl From<qsuite_store::StoreError> for EvalError {
    fn from(e: qsuite_store::StoreError) -> Self {
        Self::DataError(e.to_string())
    }
}
impl From<qsuite_core::CoreError> for EvalError {
    fn from(e: qsuite_core::CoreError) -> Self {
        Self::DataError(e.to_string())
    }
}
