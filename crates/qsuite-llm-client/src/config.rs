use crate::LlmError;
use serde::{Deserialize, Serialize};

fn default_protocol() -> String {
    "openai_compat".into()
}

fn is_default_protocol(v: &str) -> bool {
    v == "openai_compat"
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LlmConfig {
    #[serde(
        default = "default_protocol",
        skip_serializing_if = "is_default_protocol"
    )]
    pub protocol: String,
    pub endpoint: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    pub api_key_env: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    pub supports_json_object: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    pub max_tokens: Option<u32>,
    pub timeout_secs: u64,
    pub max_retries: usize,
    pub batch_size: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_prompt: Option<String>,
    pub exclude_market_specific_fields: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_field_groups: Vec<String>,
    pub rejected_avoid_limit: usize,
    pub crowded_library_limit: usize,
    pub feedback_window_rounds: usize,
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            protocol: default_protocol(),
            endpoint: String::new(),
            model: String::new(),
            api_key: None,
            api_key_env: String::new(),
            temperature: Some(0.7),
            supports_json_object: true,
            reasoning_effort: None,
            max_tokens: Some(24_576),
            timeout_secs: 300,
            max_retries: 3,
            batch_size: 8,
            extra_prompt: None,
            exclude_market_specific_fields: true,
            exclude_field_groups: Vec::new(),
            rejected_avoid_limit: 36,
            crowded_library_limit: 12,
            feedback_window_rounds: 3,
        }
    }
}

impl LlmConfig {
    pub fn validate(&self) -> Result<(), LlmError> {
        if !matches!(self.protocol.as_str(), "openai_compat" | "codex_cli") {
            return Err(LlmError::Config("llm.protocol".into()));
        }
        if self.temperature.is_some_and(|t| !(0.0..=2.0).contains(&t)) {
            return Err(LlmError::Config("llm.temperature".into()));
        }
        if self
            .reasoning_effort
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            return Err(LlmError::Config("llm.reasoning_effort".into()));
        }
        if self.max_tokens == Some(0) {
            return Err(LlmError::Config("llm.max_tokens".into()));
        }
        if self.timeout_secs == 0 {
            return Err(LlmError::Config("llm.timeout_secs".into()));
        }
        if self.batch_size == 0 {
            return Err(LlmError::Config("llm.batch_size".into()));
        }
        if self
            .exclude_field_groups
            .iter()
            .any(|g| g.trim().is_empty())
        {
            return Err(LlmError::Config("llm.exclude_field_groups".into()));
        }
        if !(1..=64).contains(&self.feedback_window_rounds) {
            return Err(LlmError::Config("llm.feedback_window_rounds".into()));
        }
        Ok(())
    }
}
