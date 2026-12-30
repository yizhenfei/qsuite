//! Pure factor-domain data contracts shared across storage, protocol, and compute crates.
//!
//! Export policy: only core factor identity types (`identity::*`) are re-exported at the crate
//! root; domain configurations and reports remain module-qualified (`eval::*`, `combine::*`,
//! `gru::*`, `gp::*`, `gate::*`).

#[macro_use]
mod macros;

pub mod cne5;
pub mod combine;
pub mod eval;
pub mod gate;
pub mod gp;
pub mod gru;
pub mod identity;

pub use identity::*;
