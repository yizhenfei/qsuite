use qsuite_eval::EvalError;
use qsuite_factor::FactorError;
use qsuite_factor_store::FactorStoreError;
use std::{error::Error, fmt, io};
macro_rules! llm_errors {
    ($($wrapped:ident($ty:ty),)*; $($message:ident: $prefix:literal,)*) => {
        #[derive(Debug)]
        pub enum LlmError { $($wrapped($ty),)* $($message(String),)* }
        impl fmt::Display for LlmError {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $(Self::$wrapped(error) => fmt::Display::fmt(error, f),)*
                    $(Self::$message(text) => write!(f, "{}: {}", $prefix, text),)*
                }
            }
        }

        impl Error for LlmError {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                match self {
                    $(Self::$wrapped(error) => Some(error),)*
                    _ => None,
                }
            }
        }
        $(impl From<$ty> for LlmError {
            fn from(error: $ty) -> Self { Self::$wrapped(error) }
        })*
    };
}

llm_errors! {
    Factor(FactorError), Eval(EvalError), Store(FactorStoreError), Io(io::Error),;
    Config: "invalid mining config",
    Quota: "LLM quota exceeded",
    Http: "HTTP error",
    Parse: "parse error",
}
impl From<ureq::Error> for LlmError {
    fn from(error: ureq::Error) -> Self {
        Self::Http(error.to_string())
    }
}

impl From<qsuite_worker_proto::ProtoError> for LlmError {
    fn from(err: qsuite_worker_proto::ProtoError) -> Self {
        use qsuite_worker_proto::ProtoError::*;
        match err {
            Factor(e) => Self::Factor(e),
            Eval(e) => Self::Eval(e),
            Config(e) => Self::Config(e),
            Parse(e) => Self::Parse(e),
            Io(e) => Self::Io(e),
            other => Self::Parse(other.to_string()),
        }
    }
}
