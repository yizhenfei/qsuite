mod error;
#[allow(unsafe_code)]
mod loader;
#[allow(unsafe_code)]
mod vtable;

pub use error::PluginLoadError;
pub use loader::{DynamicStrategy, PluginInspection, inspect_plugin};
