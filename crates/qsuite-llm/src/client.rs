use std::{io::ErrorKind, str::FromStr, thread, time::Duration};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use ureq::http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};

use crate::{LlmConfig, LlmError};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub prompt_tokens: u64,
    #[serde(default)]
    pub cached_tokens: u64,
    pub completion_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_miss_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_cost: Option<Decimal>,
}

impl TokenUsage {
    pub fn total(&self) -> u64 {
        self.prompt_tokens.saturating_add(self.completion_tokens)
    }

    pub fn input_cache_miss_tokens(&self) -> u64 {
        self.prompt_cache_miss_tokens
            .unwrap_or_else(|| self.prompt_tokens.saturating_sub(self.cached_tokens))
    }

    pub fn add_assign(&mut self, other: TokenUsage) {
        let self_had_usage = self.total() > 0;
        let other_had_usage = other.total() > 0;
        let miss = self
            .input_cache_miss_tokens()
            .saturating_add(other.input_cache_miss_tokens());
        if self.prompt_cache_miss_tokens.is_some()
            || other.prompt_cache_miss_tokens.is_some()
            || miss
                != self
                    .prompt_tokens
                    .saturating_add(other.prompt_tokens)
                    .saturating_sub(self.cached_tokens.saturating_add(other.cached_tokens))
        {
            self.prompt_cache_miss_tokens = Some(miss);
        }
        self.prompt_tokens = self.prompt_tokens.saturating_add(other.prompt_tokens);
        self.cached_tokens = self.cached_tokens.saturating_add(other.cached_tokens);
        self.completion_tokens = self
            .completion_tokens
            .saturating_add(other.completion_tokens);
        self.reported_cost = match (self.reported_cost, other.reported_cost) {
            (Some(a), Some(b)) => a.checked_add(b),
            (Some(a), None) if !other_had_usage => Some(a),
            (None, Some(b)) if !self_had_usage => Some(b),
            _ => None,
        };
    }
}

#[derive(Debug, Clone)]
pub struct CompletionResponse {
    pub content: String,
    pub reasoning_content: Option<String>,
    pub usage: TokenUsage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self::new("system", content)
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self::new("user", content)
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self::new("assistant", content)
    }

    fn new(role: &str, content: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            content: content.into(),
        }
    }
}

pub trait LlmProvider {
    fn complete(
        &self,
        system_prompt: &str,
        user_prompt: &str,
    ) -> Result<CompletionResponse, LlmError>;

    fn complete_messages(&self, messages: &[ChatMessage]) -> Result<CompletionResponse, LlmError> {
        let (system, conversation): (Vec<_>, Vec<_>) = messages
            .iter()
            .partition(|message| message.role == "system");
        let system = system
            .into_iter()
            .map(|message| message.content.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        if let [message] = conversation.as_slice()
            && message.role == "user"
        {
            return self.complete(&system, &message.content);
        }
        let transcript = conversation
            .into_iter()
            .map(|message| format!("{}:\n{}", message.role, message.content))
            .collect::<Vec<_>>()
            .join("\n\n");
        self.complete(&system, &transcript)
    }
}

pub struct OpenAiCompatClient {
    cfg: LlmConfig,
    api_key: String,
    agent: ureq::Agent,
}

impl OpenAiCompatClient {
    pub fn from_config(cfg: LlmConfig) -> Result<Self, LlmError> {
        let api_key = match cfg.api_key.as_ref().filter(|key| !key.trim().is_empty()) {
            Some(key) => key.clone(),
            None => std::env::var(&cfg.api_key_env).map_err(|_| {
                LlmError::Config("API key environment variable is missing or invalid".into())
            })?,
        };
        Self::with_api_key(cfg, api_key)
    }

    pub fn with_api_key(mut cfg: LlmConfig, api_key: String) -> Result<Self, LlmError> {
        if api_key.trim().is_empty() {
            return Err(LlmError::Config("API key is empty".into()));
        }
        cfg.endpoint = normalize_endpoint(&cfg.endpoint);
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(cfg.timeout_secs)))
            .max_redirects(0)
            .build()
            .into();
        Ok(Self {
            cfg,
            api_key,
            agent,
        })
    }

    pub(super) fn payload(&self, messages: &[ChatMessage]) -> Value {
        let mut payload = json!({
            "model": self.cfg.model,
            "messages": messages,
        });
        if let Some(temp) = self.cfg.temperature {
            payload["temperature"] = json!(temp);
        }
        if self.cfg.supports_json_object {
            payload["response_format"] = json!({"type": "json_object"});
        }
        if let Some(effort) = self
            .cfg
            .reasoning_effort
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            payload["reasoning_effort"] = json!(effort);
        }
        if let Some(max_tokens) = self.cfg.max_tokens {
            payload["max_tokens"] = json!(max_tokens);
        }
        if is_openrouter_endpoint(&self.cfg.endpoint) {
            payload["usage"] = json!({"include": true});
        }
        payload
    }

    fn send(&self, authorization: &HeaderValue, body: &str) -> Result<Vec<u8>, ureq::Error> {
        let mut response = self
            .agent
            .post(&self.cfg.endpoint)
            .header(AUTHORIZATION, authorization.clone())
            .header(CONTENT_TYPE, "application/json")
            .send(body)?;
        if !response.status().is_success() {
            return Err(ureq::Error::StatusCode(response.status().as_u16()));
        }
        response.body_mut().read_to_vec()
    }
}

pub(crate) fn normalize_endpoint(endpoint: &str) -> String {
    let endpoint = endpoint.trim().trim_end_matches('/');
    if endpoint.ends_with("/chat/completions") {
        endpoint.into()
    } else {
        format!("{endpoint}/chat/completions")
    }
}

impl LlmProvider for OpenAiCompatClient {
    fn complete(
        &self,
        system_prompt: &str,
        user_prompt: &str,
    ) -> Result<CompletionResponse, LlmError> {
        self.complete_messages(&[
            ChatMessage::system(system_prompt),
            ChatMessage::user(user_prompt),
        ])
    }

    fn complete_messages(&self, messages: &[ChatMessage]) -> Result<CompletionResponse, LlmError> {
        let mut authorization = HeaderValue::from_str(&format!("Bearer {}", self.api_key))
            .map_err(|_| LlmError::Config("API key is invalid for an HTTP header".into()))?;
        authorization.set_sensitive(true);
        let body = self.payload(messages).to_string();

        let mut attempt = 0;
        loop {
            match self.send(&authorization, &body) {
                Ok(body) => match parse_completion(&body) {
                    Ok(completion) => return Ok(completion),
                    Err(_) if attempt < self.cfg.max_retries => {
                        thread::sleep(Duration::from_millis(500 << attempt.min(4)));
                        attempt += 1;
                    }
                    Err(error) => return Err(error),
                },
                Err(error) if attempt < self.cfg.max_retries && is_transient(&error) => {
                    thread::sleep(Duration::from_millis(500 << attempt.min(4)));
                    attempt += 1;
                }
                Err(error) => return Err(request_error(&error)),
            }
        }
    }
}

pub(crate) fn is_transient(error: &ureq::Error) -> bool {
    match error {
        ureq::Error::StatusCode(429 | 500..=599) | ureq::Error::Timeout(_) => true,
        ureq::Error::Io(error) => matches!(
            error.kind(),
            ErrorKind::TimedOut
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::UnexpectedEof
        ),
        _ => false,
    }
}

fn request_error(error: &ureq::Error) -> LlmError {
    let message = match error {
        ureq::Error::StatusCode(status) => format!("completion endpoint returned status {status}"),
        ureq::Error::Timeout(_) => "completion request timed out".into(),
        ureq::Error::Io(error) => format!("completion request I/O error ({:?})", error.kind()),
        _ => "completion request failed".into(),
    };
    LlmError::Http(message)
}

pub(crate) fn is_openrouter_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split('/').next().unwrap_or("");
    let host = authority.split(':').next().unwrap_or("");
    host.eq_ignore_ascii_case("openrouter.ai")
        || host.to_ascii_lowercase().ends_with(".openrouter.ai")
}

fn parse_non_negative_decimal(value: &Value) -> Option<Decimal> {
    let raw = match value {
        Value::Number(number) => number.to_string(),
        Value::String(text) => text.trim().to_owned(),
        _ => return None,
    };
    let cost = Decimal::from_str(&raw)
        .or_else(|_| Decimal::from_scientific(&raw))
        .ok()?;
    (!cost.is_sign_negative()).then_some(cost)
}

pub(crate) fn parse_completion(body: &[u8]) -> Result<CompletionResponse, LlmError> {
    #[derive(Deserialize)]
    struct Response {
        choices: Vec<Value>,
        usage: Option<Usage>,
    }

    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct Usage {
        prompt_tokens: u64,
        completion_tokens: u64,
        prompt_cache_hit_tokens: Option<u64>,
        #[serde(default)]
        pub prompt_cache_miss_tokens: Option<u64>,
        prompt_tokens_details: Option<PromptTokensDetails>,
        cost: Option<Value>,
    }

    #[derive(Deserialize)]
    struct PromptTokensDetails {
        cached_tokens: Option<u64>,
    }

    let response: Response = serde_json::from_slice(body)
        .map_err(|_| LlmError::Parse("invalid completion response JSON".into()))?;
    let choice = response.choices.first();
    let content = choice
        .and_then(|choice| choice.pointer("/message/content"))
        .and_then(Value::as_str)
        .ok_or_else(|| LlmError::Parse("missing completion message content".into()))?;
    let reasoning_content = ["/message/reasoning_content", "/message/reasoning"]
        .into_iter()
        .find_map(|path| {
            choice
                .and_then(|choice| choice.pointer(path))
                .and_then(Value::as_str)
                .filter(|reasoning| !reasoning.trim().is_empty())
        })
        .map(str::to_owned);
    let usage = response.usage.unwrap_or_default();
    let reported_cost = usage.cost.as_ref().and_then(parse_non_negative_decimal);
    Ok(CompletionResponse {
        content: content.into(),
        reasoning_content,
        usage: TokenUsage {
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
            prompt_cache_miss_tokens: usage.prompt_cache_miss_tokens,
            cached_tokens: usage
                .prompt_cache_hit_tokens
                .or_else(|| usage.prompt_tokens_details.and_then(|d| d.cached_tokens))
                .unwrap_or(0),
            reported_cost,
        },
    })
}
