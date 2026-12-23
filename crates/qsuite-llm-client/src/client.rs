use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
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

#[derive(Debug, Clone, Serialize, Deserialize)]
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

static PROMPT_CACHE_SEQ: AtomicU64 = AtomicU64::new(1);

fn generate_prompt_cache_id() -> String {
    let nanos = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
    let seq = PROMPT_CACHE_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("qsuite-{:x}-{:x}-{:x}", std::process::id(), nanos, seq)
}

pub type RequestGuard = Box<dyn Fn() -> Result<Box<dyn Send>, LlmError> + Send + Sync>;
pub struct OpenAiCompatClient {
    cfg: LlmConfig,
    api_key: String,
    agent: ureq::Agent,
    cancelled: Arc<AtomicBool>,
    prompt_cache_id: Option<String>,
    request_guard: Option<crate::client::RequestGuard>,
    log: Option<Box<dyn Fn(String) + Send + Sync>>,
}

impl OpenAiCompatClient {
    pub fn from_config(cfg: LlmConfig) -> Result<Self, LlmError> {
        let api_key = match cfg.api_key.as_ref().filter(|key| !key.trim().is_empty()) {
            Some(key) => key.clone(),
            None => {
                if cfg.api_key_env.trim().is_empty() {
                    return Err(LlmError::Config(
                        "API key or llm.api_key_env must be explicitly configured".into(),
                    ));
                }
                std::env::var(&cfg.api_key_env).map_err(|_| {
                    LlmError::Config("API key environment variable is missing or invalid".into())
                })?
            }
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
            .http_status_as_error(false)
            .build()
            .into();
        let prompt_cache_id =
            is_volcengine_ark_endpoint(&cfg.endpoint).then(generate_prompt_cache_id);
        Ok(Self {
            cfg,
            api_key,
            agent,
            cancelled: Arc::default(),
            prompt_cache_id,
            log: None,
            request_guard: None,
        })
    }

    pub fn with_prompt_cache_id(mut self, id: impl Into<String>) -> Self {
        let id = id.into();
        let trimmed = id.trim();
        self.prompt_cache_id = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        self
    }

    #[cfg(test)]
    pub(crate) fn prompt_cache_id(&self) -> Option<&str> {
        self.prompt_cache_id.as_deref()
    }

    pub fn cancel_handle(&self) -> impl FnOnce() + Send + use<> {
        let agent = self.agent.clone();
        let cancelled = self.cancelled.clone();
        move || {
            cancelled.store(true, Ordering::Release);
            agent.shutdown();
        }
    }

    pub fn with_request_guard(mut self, guard: crate::client::RequestGuard) -> Self {
        self.request_guard = Some(guard);
        self
    }
    pub fn with_log(mut self, log: impl Fn(String) + Send + Sync + 'static) -> Self {
        self.log = Some(Box::new(log));
        self
    }

    fn retry(&self, line: String, delay_ms: u64) -> Result<(), LlmError> {
        if let Some(log) = &self.log {
            log(line)
        } else {
            eprintln!("{line}")
        }
        for _ in 0..delay_ms / 25 {
            if self.cancelled.load(Ordering::Acquire) {
                return Err(LlmError::Http("cancelled".into()));
            }
            thread::sleep(Duration::from_millis(25));
        }
        Ok(())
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
        let is_openrouter = is_openrouter_endpoint(&self.cfg.endpoint);
        let is_ark = is_volcengine_ark_endpoint(&self.cfg.endpoint);
        if let Some(effort) = self
            .cfg
            .reasoning_effort
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if effort.eq_ignore_ascii_case("none") && is_openrouter {
                payload["reasoning"] = json!({"enabled": false});
            } else if effort.eq_ignore_ascii_case("none") && is_ark {
                payload["thinking"] = json!({"type": "disabled"});
            } else {
                payload["reasoning_effort"] = json!(effort);
            }
        }
        if let Some(max_tokens) = self.cfg.max_tokens {
            payload["max_tokens"] = json!(max_tokens);
        }
        if is_openrouter {
            payload["usage"] = json!({"include": true});
            if is_openrouter_anthropic_model(&self.cfg.model) {
                payload["cache_control"] = json!({"type": "ephemeral"});
            }
        }
        payload
    }

    fn send(&self, authorization: &HeaderValue, body: &str) -> Result<Vec<u8>, SendError> {
        let mut request = self
            .agent
            .post(&self.cfg.endpoint)
            .header(AUTHORIZATION, authorization.clone())
            .header(CONTENT_TYPE, "application/json");
        if let Some(cache_id) = self.prompt_cache_id.as_deref() {
            request = request.header("X-Prompt-Cache-Id", cache_id);
        }
        let mut response = request.send(body).map_err(SendError::Transport)?;
        let status = response.status();
        if !status.is_success() {
            let detail = response
                .body_mut()
                .read_to_vec()
                .ok()
                .and_then(|bytes| extract_error_detail(&bytes));
            return Err(SendError::Status(status.as_u16(), detail));
        }
        response
            .body_mut()
            .read_to_vec()
            .map_err(SendError::Transport)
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

fn retry_timestamp() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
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
        let max_attempts = self.cfg.max_retries + 1;
        loop {
            let delay_ms = 500 << attempt.min(4);
            let sent = {
                let _permit = self
                    .request_guard
                    .as_ref()
                    .map(|acquire| acquire())
                    .transpose()?;
                self.send(&authorization, &body)
            };
            match sent {
                Ok(body) => match parse_completion_with_retryability(&body) {
                    Ok(completion) => return Ok(completion),
                    Err((error, true)) if attempt < self.cfg.max_retries => {
                        self.retry(format!(
                            "[qsuite-llm] timestamp={} model={} attempt {}/{} failed: {error}; retrying in {delay_ms}ms",
                            retry_timestamp(),
                            self.cfg.model,
                            attempt + 1,
                            max_attempts,
                        ),delay_ms)?;
                        attempt += 1;
                    }
                    Err((error, _)) => return Err(error),
                },
                Err(error) if attempt < self.cfg.max_retries && error.is_transient() => {
                    let detail = error.into_llm_error();
                    self.retry(format!(
                        "[qsuite-llm] timestamp={} model={} attempt {}/{} failed (timeout={}s): {detail}; retrying in {delay_ms}ms",
                        retry_timestamp(),
                        self.cfg.model,
                        attempt + 1,
                        max_attempts,
                        self.cfg.timeout_secs,
                    ),delay_ms)?;
                    attempt += 1;
                }
                Err(error) => return Err(error.into_llm_error()),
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

enum SendError {
    Status(u16, Option<String>),
    Transport(ureq::Error),
}

impl SendError {
    fn is_transient(&self) -> bool {
        match self {
            Self::Status(429 | 500..=599, _) => true,
            Self::Status(_, _) => false,
            Self::Transport(error) => is_transient(error),
        }
    }

    fn into_llm_error(self) -> LlmError {
        match self {
            Self::Status(status, Some(detail)) => LlmError::Http(format!(
                "completion endpoint returned status {status}: {detail}"
            )),
            Self::Status(status, None) => {
                LlmError::Http(format!("completion endpoint returned status {status}"))
            }
            Self::Transport(error) => request_error(&error),
        }
    }
}

pub(crate) fn extract_error_detail(body: &[u8]) -> Option<String> {
    let raw = if let Ok(value) = serde_json::from_slice::<Value>(body) {
        value
            .pointer("/error/message")
            .and_then(Value::as_str)
            .or_else(|| value.get("error").and_then(Value::as_str))
            .or_else(|| value.get("message").and_then(Value::as_str))
            .map(str::to_owned)
            .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned())
    } else {
        String::from_utf8_lossy(body).into_owned()
    };
    let compact: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.is_empty() {
        return None;
    }
    let end = compact
        .char_indices()
        .nth(300)
        .map_or(compact.len(), |(idx, _)| idx);
    Some(compact[..end].to_owned())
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

fn endpoint_host(endpoint: &str) -> &str {
    let trimmed = endpoint.trim();
    let without_scheme = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split('/').next().unwrap_or("");
    authority.split(':').next().unwrap_or("")
}

pub(crate) fn is_openrouter_endpoint(endpoint: &str) -> bool {
    let host = endpoint_host(endpoint).to_ascii_lowercase();
    host == "openrouter.ai" || host.ends_with(".openrouter.ai")
}

pub(crate) fn is_volcengine_ark_endpoint(endpoint: &str) -> bool {
    let host = endpoint_host(endpoint).to_ascii_lowercase();
    host == "volces.com"
        || host.ends_with(".volces.com")
        || host == "bytepluses.com"
        || host.ends_with(".bytepluses.com")
}

fn is_openrouter_anthropic_model(model: &str) -> bool {
    let lower = model.trim().to_ascii_lowercase();
    lower.starts_with("anthropic/") || lower.starts_with("claude-")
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

#[cfg(test)]
pub(crate) fn parse_completion(body: &[u8]) -> Result<CompletionResponse, LlmError> {
    parse_completion_with_retryability(body).map_err(|(error, _)| error)
}

pub(crate) fn parse_completion_with_retryability(
    body: &[u8],
) -> Result<CompletionResponse, (LlmError, bool)> {
    #[derive(Deserialize)]
    struct Response {
        choices: Option<Vec<Value>>,
        provider: Option<String>,
        error: Option<Value>,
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
        cache_read_input_tokens: Option<u64>,
        cached_tokens: Option<u64>,
        prompt_tokens_details: Option<PromptTokensDetails>,
        input_tokens_details: Option<PromptTokensDetails>,
        completion_tokens_details: Option<CompletionTokensDetails>,
        cost: Option<Value>,
    }

    #[derive(Deserialize)]
    struct PromptTokensDetails {
        cached_tokens: Option<u64>,
    }

    #[derive(Deserialize)]
    struct CompletionTokensDetails {
        reasoning_tokens: Option<u64>,
    }

    let response: Response = serde_json::from_slice(body).map_err(|_| {
        (
            LlmError::Parse("invalid completion response JSON".into()),
            true,
        )
    })?;
    let Some(choices) = response.choices else {
        if response.error.is_some() {
            let detail = extract_error_detail(body).unwrap_or_else(|| "unknown error".into());
            return Err((
                LlmError::Http(format!(
                    "completion endpoint returned error payload: {detail}"
                )),
                true,
            ));
        }
        return Err((
            LlmError::Parse("invalid completion response JSON".into()),
            true,
        ));
    };
    let choice = choices.first();
    let finish_reason = choice
        .and_then(|choice| choice.get("finish_reason"))
        .and_then(Value::as_str);
    let usage = response.usage.unwrap_or_default();
    let content = choice
        .and_then(|choice| choice.pointer("/message/content"))
        .and_then(Value::as_str)
        .filter(|text| !(finish_reason == Some("length") && text.trim().is_empty()));
    let Some(content) = content else {
        let mut meta = Vec::new();
        if let Some(reason) = finish_reason {
            meta.push(format!("finish_reason={reason}"));
        }
        if let Some(provider) = response
            .provider
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            meta.push(format!("provider={provider}"));
        }
        if usage.completion_tokens > 0 {
            meta.push(format!("completion_tokens={}", usage.completion_tokens));
        }
        if let Some(reasoning_tokens) = usage
            .completion_tokens_details
            .as_ref()
            .and_then(|d| d.reasoning_tokens)
        {
            meta.push(format!("reasoning_tokens={reasoning_tokens}"));
        }
        let message = if meta.is_empty() {
            "missing completion message content".into()
        } else {
            format!("missing completion message content ({})", meta.join(", "))
        };
        let retryable = finish_reason != Some("length");
        return Err((LlmError::Parse(message), retryable));
    };
    let reasoning_content = ["/message/reasoning_content", "/message/reasoning"]
        .into_iter()
        .find_map(|path| {
            choice
                .and_then(|choice| choice.pointer(path))
                .and_then(Value::as_str)
                .filter(|reasoning| !reasoning.trim().is_empty())
        })
        .map(str::to_owned);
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
                .or_else(|| usage.input_tokens_details.and_then(|d| d.cached_tokens))
                .or(usage.cache_read_input_tokens)
                .or(usage.cached_tokens)
                .unwrap_or(0),
            reported_cost,
        },
    })
}
