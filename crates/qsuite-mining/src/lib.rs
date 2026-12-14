pub mod error;
pub mod firewall;
pub mod gate;
mod memory;
pub use memory::{MiningMemory, MiningMemoryStats};
pub mod orchestrator;
pub mod parser;
pub mod policy;
pub mod probe;
pub mod prompt;
pub use error::{LlmError, MiningError};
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
pub use qsuite_llm_client::{
    ChatMessage, CodexCliClient, CodexLoginProbe, CompletionResponse, LlmConfig, LlmProvider,
    MINING_CANDIDATES_JSON_SCHEMA, OpenAiCompatClient, TokenUsage, probe_codex_login_status,
    resolve_codex_binary,
};

#[cfg(test)]
mod tests;
