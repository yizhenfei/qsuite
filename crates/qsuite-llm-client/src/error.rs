use std::{error::Error, fmt, io};

#[derive(Debug)]
pub enum LlmError {
    Io(io::Error),
    Config(String),
    ConfigValue(String),
    Quota(String),
    Http(String),
    Parse(String),
}

impl fmt::Display for LlmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => fmt::Display::fmt(e, f),
            Self::ConfigValue(text) => f.write_str(text),
            Self::Config(text) => write!(f, "invalid mining config: {text}"),
            Self::Quota(text) => write!(f, "LLM quota exceeded: {text}"),
            Self::Http(text) => write!(f, "HTTP error: {text}"),
            Self::Parse(text) => write!(f, "parse error: {text}"),
        }
    }
}

impl Error for LlmError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for LlmError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<ureq::Error> for LlmError {
    fn from(error: ureq::Error) -> Self {
        Self::Http(error.to_string())
    }
}
