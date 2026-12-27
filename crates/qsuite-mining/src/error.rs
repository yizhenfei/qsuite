use qsuite_eval::EvalError;
use qsuite_factor::FactorError;
use qsuite_factor_service::FactorServiceError;
use std::{error::Error, fmt, io};
macro_rules! llm_errors {
    ($($wrapped:ident($ty:ty),)*; $($message:ident: $prefix:literal,)*) => {
        #[derive(Debug)]
        pub enum MiningError { $($wrapped($ty),)* $($message(String),)* }
        impl fmt::Display for MiningError {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $(Self::$wrapped(error) => fmt::Display::fmt(error, f),)*
                    $(Self::$message(text) => write!(f, "{}: {}", $prefix, text),)*
                }
            }
        }

        impl Error for MiningError {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                match self {
                    $(Self::$wrapped(error) => Some(error),)*
                    _ => None,
                }
            }
        }
        $(impl From<$ty> for MiningError {
            fn from(error: $ty) -> Self { Self::$wrapped(error) }
        })*
    };
}

llm_errors! {
    Compute(Box<qsuite_worker_proto::ProtoError>),
    Factor(FactorError), Eval(EvalError), Store(FactorServiceError), Io(io::Error),;
    Config: "invalid mining config",
    Quota: "LLM quota exceeded",
    Http: "HTTP error",
    Parse: "parse error",
}

pub type LlmError = MiningError;

impl From<qsuite_llm_client::LlmError> for MiningError {
    fn from(error: qsuite_llm_client::LlmError) -> Self {
        use qsuite_llm_client::LlmError as ClientError;
        match error {
            ClientError::Io(e) => Self::Io(e),
            ClientError::ConfigValue(e) => Self::Eval(EvalError::InvalidConfig(e)),
            ClientError::Config(e) => Self::Config(e),
            ClientError::Quota(e) => Self::Quota(e),
            ClientError::Http(e) => Self::Http(e),
            ClientError::Parse(e) => Self::Parse(e),
        }
    }
}

impl From<qsuite_worker_proto::ProtoError> for MiningError {
    fn from(err: qsuite_worker_proto::ProtoError) -> Self {
        use qsuite_worker_proto::ProtoError::*;
        match err {
            Factor(e) => Self::Factor(e),
            Eval(e) => Self::Eval(e),
            Config(e) => Self::Config(e),
            Parse(e) => Self::Parse(e),
            Io(e) => Self::Io(e),
            e @ (MarketLockTimeout(_) | Storage(_) | ManifestMismatch(_) | Cancelled) => {
                Self::Compute(Box::new(e))
            }
            other => Self::Parse(other.to_string()),
        }
    }
}
