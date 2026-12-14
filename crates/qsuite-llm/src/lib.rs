pub mod client;
pub mod codex;
pub use codex::{
    CodexCliClient, CodexLoginProbe, MINING_CANDIDATES_JSON_SCHEMA, probe_codex_login_status,
    resolve_codex_binary,
};
mod backend;
pub mod error;
pub mod firewall;
pub mod gate;
pub use backend::*;
pub use qsuite_worker_proto::{MiningMemory, MiningMemoryStats};
pub mod orchestrator;
pub mod parser;
pub mod policy;
pub mod probe;
pub mod prompt;
pub use client::{ChatMessage, CompletionResponse, LlmProvider, OpenAiCompatClient, TokenUsage};
pub use error::LlmError;
pub use firewall::{
    LibraryCoverageStats, RoundFeedbackItem, SanitizedAvoidEntry, SanitizedCrowdedEntry,
    SanitizedOutcome, is_etf_universe,
};
pub use gate::*;
pub use orchestrator::*;
pub use parser::{
    GeneratedCandidate, normalize_expr_toml, parse_candidates_response, strip_code_fence,
};
pub use policy::*;
pub use probe::*;
pub use prompt::{build_followup_user_prompt, build_opening_user_prompt, build_system_prompt};

#[cfg(test)]
mod tests;

mod index;
pub use index::FingerprintIndex;
