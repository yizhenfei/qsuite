use std::{io::ErrorKind, thread, time::Duration};

use qsuite_factor::{CheckedFactor, FactorSpec, check_factor};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use ureq::http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};

use crate::{LlmConfig, LlmError, build_repair_prompt, parse_repair_response};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub prompt_tokens: u64,
    #[serde(default)]
    pub cached_tokens: u64,
    pub completion_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_cache_miss_tokens: Option<u64>,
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
    }
}

#[derive(Debug, Clone)]
pub struct CompletionResponse {
    pub content: String,
    pub usage: TokenUsage,
}

pub trait LlmProvider {
    fn complete(
        &self,
        system_prompt: &str,
        user_prompt: &str,
    ) -> Result<CompletionResponse, LlmError>;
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
        let mut authorization = HeaderValue::from_str(&format!("Bearer {}", self.api_key))
            .map_err(|_| LlmError::Config("API key is invalid for an HTTP header".into()))?;
        authorization.set_sensitive(true);
        let mut payload = json!({
            "model": self.cfg.model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": self.cfg.temperature,
            "response_format": {"type": "json_object"},
        });
        if let Some(max_tokens) = self.cfg.max_tokens {
            payload["max_tokens"] = json!(max_tokens);
        }
        let body = payload.to_string();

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
    }

    #[derive(Deserialize)]
    struct PromptTokensDetails {
        cached_tokens: Option<u64>,
    }

    let response: Response = serde_json::from_slice(body)
        .map_err(|_| LlmError::Parse("invalid completion response JSON".into()))?;
    let content = response
        .choices
        .first()
        .and_then(|choice| choice.pointer("/message/content"))
        .and_then(Value::as_str)
        .ok_or_else(|| LlmError::Parse("missing completion message content".into()))?;
    let usage = response.usage.unwrap_or_default();
    Ok(CompletionResponse {
        content: content.into(),
        usage: TokenUsage {
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
            prompt_cache_miss_tokens: usage.prompt_cache_miss_tokens,
            cached_tokens: usage
                .prompt_cache_hit_tokens
                .or_else(|| usage.prompt_tokens_details.and_then(|d| d.cached_tokens))
                .unwrap_or(0),
        },
    })
}

#[derive(Debug, Clone)]
pub struct CheckedCandidate {
    pub spec: FactorSpec,
    pub checked: CheckedFactor,
    pub expr_toml: String,
    pub repair_count: usize,
    pub usage: TokenUsage,
}

#[derive(Debug, Clone)]
pub enum CheckOrRepairFailure {
    ParseError {
        message: String,
        repair_count: usize,
        usage: TokenUsage,
    },
    TypeError {
        message: String,
        repair_count: usize,
        usage: TokenUsage,
    },
}

pub fn check_with_auto_repair(
    provider: &dyn LlmProvider,
    system_prompt: &str,
    initial_expr_toml: &str,
    max_repairs: usize,
) -> Result<CheckedCandidate, CheckOrRepairFailure> {
    let mut expr_toml = initial_expr_toml.to_owned();
    let mut repair_count = 0;
    let mut usage = TokenUsage::default();
    loop {
        let (error, type_error) = match FactorSpec::parse_toml(&expr_toml) {
            Ok(spec) => match check_factor(&spec) {
                Ok(checked) => {
                    return Ok(CheckedCandidate {
                        spec,
                        checked,
                        expr_toml,
                        repair_count,
                        usage,
                    });
                }
                Err(error) => (error, true),
            },
            Err(error) => (error, false),
        };
        let failure = |message| {
            if type_error {
                CheckOrRepairFailure::TypeError {
                    message,
                    repair_count,
                    usage,
                }
            } else {
                CheckOrRepairFailure::ParseError {
                    message,
                    repair_count,
                    usage,
                }
            }
        };
        let message = error.to_string();
        if repair_count == max_repairs {
            return Err(failure(message));
        }
        let response = provider
            .complete(system_prompt, &build_repair_prompt(&expr_toml, &message))
            .map_err(|error| failure(format!("repair request failed: {error}")))?;
        usage.add_assign(response.usage);
        expr_toml = parse_repair_response(&response.content).map_err(|error| {
            CheckOrRepairFailure::ParseError {
                message: error.to_string(),
                repair_count,
                usage,
            }
        })?;
        repair_count += 1;
    }
}
