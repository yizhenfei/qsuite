use std::fmt;

use qsuite_core::CoreError;
use qsuite_store::StoreError;

/// Errors returned during factor specification parsing, static checking, or evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FactorError {
    TomlParse(String),
    InvalidSpec(String),
    ParseError {
        step: String,
        offset: usize,
        message: String,
    },
    TypeError {
        step: String,
        offset: usize,
        message: String,
    },
    DataError(String),
    Store(String),
}

impl FactorError {
    pub fn spec(msg: impl Into<String>) -> Self {
        Self::InvalidSpec(msg.into())
    }

    pub fn parse(step: &str, offset: usize, msg: impl Into<String>) -> Self {
        Self::ParseError {
            step: step.to_owned(),
            offset,
            message: msg.into(),
        }
    }

    pub fn ty(step: &str, offset: usize, msg: impl Into<String>) -> Self {
        Self::TypeError {
            step: step.to_owned(),
            offset,
            message: msg.into(),
        }
    }
}

impl fmt::Display for FactorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TomlParse(msg) => write!(f, "TOML parse error: {msg}"),
            Self::InvalidSpec(msg) => write!(f, "invalid factor spec: {msg}"),
            Self::ParseError {
                step,
                offset,
                message,
            } => {
                write!(
                    f,
                    "syntax error in step '{step}' at byte {offset}: {message}"
                )
            }
            Self::TypeError {
                step,
                offset,
                message,
            } => {
                write!(f, "type error in step '{step}' at byte {offset}: {message}")
            }
            Self::DataError(msg) | Self::Store(msg) => write!(f, "market data error: {msg}"),
        }
    }
}

impl std::error::Error for FactorError {}

impl From<CoreError> for FactorError {
    fn from(err: CoreError) -> Self {
        Self::DataError(err.to_string())
    }
}

impl From<StoreError> for FactorError {
    fn from(err: StoreError) -> Self {
        Self::DataError(err.to_string())
    }
}
