use std::{error::Error, fmt, io};

use qsuite_core::CoreError;
use qsuite_store::StoreError;

#[derive(Debug)]
pub enum BacktestError {
    Cancelled,
    Store(StoreError),
    Core(CoreError),
    InvalidConfig(String),
    EmptyTradingRange,
    BenchmarkNotFound(String),
    StrategyError(String),
    Io(io::Error),
}

impl fmt::Display for BacktestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => error.fmt(f),
            Self::Core(error) => error.fmt(f),
            Self::InvalidConfig(message) => write!(f, "invalid backtest configuration: {message}"),
            Self::Cancelled => f.write_str("backtest cancelled"),
            Self::EmptyTradingRange => f.write_str("backtest range contains no trading days"),
            Self::BenchmarkNotFound(id) => write!(f, "benchmark {id} not found"),
            Self::StrategyError(message) => write!(f, "strategy error: {message}"),
            Self::Io(error) => error.fmt(f),
        }
    }
}

impl Error for BacktestError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            Self::Core(error) => Some(error),
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StoreError> for BacktestError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<CoreError> for BacktestError {
    fn from(error: CoreError) -> Self {
        Self::Core(error)
    }
}

impl From<io::Error> for BacktestError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
