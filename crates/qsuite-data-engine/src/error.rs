use qsuite_factor::FactorError;

#[derive(thiserror::Error, Debug, Clone, PartialEq, Eq)]
pub enum DataEngineError {
    #[error("{0}")]
    InvalidConfig(String),
    #[error(transparent)]
    Factor(#[from] FactorError),
    #[error("{0}")]
    DataError(String),
}

impl DataEngineError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::InvalidConfig(_) => 1,
            Self::Factor(FactorError::DataError(_)) | Self::DataError(_) => 3,
            Self::Factor(_) => 2,
        }
    }
}

impl From<qsuite_store::StoreError> for DataEngineError {
    fn from(e: qsuite_store::StoreError) -> Self {
        Self::DataError(e.to_string())
    }
}

impl From<qsuite_core::CoreError> for DataEngineError {
    fn from(e: qsuite_core::CoreError) -> Self {
        Self::DataError(e.to_string())
    }
}
