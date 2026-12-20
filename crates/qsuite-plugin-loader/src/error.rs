use std::{error::Error, fmt, io};

#[derive(Debug)]
pub enum PluginLoadError {
    Io(io::Error),
    InvalidFile(String),
    DigestMismatch { expected: String, found: String },
    LibraryLoad(String),
    MissingSymbol(String),
    AbiMismatch { expected: u32, found: u32 },
    LayoutMismatch { expected: u64, found: u64 },
    NullInstance,
    MetadataError(String),
}

impl fmt::Display for PluginLoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "plugin file I/O error: {err}"),
            Self::InvalidFile(msg) => write!(f, "invalid plugin file: {msg}"),
            Self::DigestMismatch { expected, found } => {
                write!(
                    f,
                    "plugin SHA-256 mismatch: expected {expected}, found {found}"
                )
            }
            Self::LibraryLoad(err) => write!(f, "failed to load plugin library: {err}"),
            Self::MissingSymbol(err) => write!(f, "missing qbt_plugin_entry: {err}"),
            Self::AbiMismatch { expected, found } => {
                write!(
                    f,
                    "plugin ABI version mismatch: expected {expected}, found {found}"
                )
            }
            Self::LayoutMismatch { expected, found } => {
                write!(
                    f,
                    "plugin layout hash mismatch: expected {expected:#018x}, found {found:#018x}"
                )
            }
            Self::NullInstance => f.write_str("plugin returned a null strategy instance"),
            Self::MetadataError(err) => write!(f, "invalid plugin metadata: {err}"),
        }
    }
}

impl Error for PluginLoadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for PluginLoadError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}
