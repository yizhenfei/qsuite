use super::*;
use serde_json::json;
use std::{cell::RefCell, collections::VecDeque, io};
#[test]
fn llm_config_preserves_toml_defaults_and_validation_errors() {
    let defaults: LlmConfig = toml::from_str("").unwrap();
    assert_eq!(LlmConfig::default().temperature, Some(0.7));
    assert_eq!(
        defaults,
        LlmConfig {
            temperature: None,
            ..Default::default()
        }
    );
    let encoded = toml::to_string(&defaults).unwrap();
    assert!(!encoded.contains("protocol"));
    assert_eq!(toml::from_str::<LlmConfig>(&encoded).unwrap(), defaults);

    let codex: LlmConfig = toml::from_str("protocol = 'codex_cli'").unwrap();
    codex.validate().unwrap();
    assert_eq!(
        toml::from_str::<LlmConfig>(&toml::to_string(&codex).unwrap()).unwrap(),
        codex
    );

    for (input, field) in [
        ("protocol = 'unknown'", "protocol"),
        ("temperature = 2.1", "temperature"),
        ("reasoning_effort = ' '", "reasoning_effort"),
        ("max_tokens = 0", "max_tokens"),
        ("timeout_secs = 0", "timeout_secs"),
        ("batch_size = 0", "batch_size"),
    ] {
        let config: LlmConfig = toml::from_str(input).unwrap();
        assert_eq!(
            config.validate().unwrap_err().to_string(),
            format!("invalid mining config: llm.{field}")
        );
    }
}

#[derive(Default)]
struct MockProvider {
    replies: RefCell<VecDeque<Result<CompletionResponse, LlmError>>>,
    prompts: RefCell<Vec<String>>,
    system_prompt: Option<String>,
}

impl MockProvider {
    fn new(replies: impl IntoIterator<Item = Result<CompletionResponse, LlmError>>) -> Self {
        Self {
            replies: RefCell::new(replies.into_iter().collect()),
            ..Self::default()
        }
    }
}

impl LlmProvider for MockProvider {
    fn complete(
        &self,
        system_prompt: &str,
        user_prompt: &str,
    ) -> Result<CompletionResponse, LlmError> {
        assert_eq!(
            system_prompt,
            self.system_prompt.as_deref().unwrap_or("system prompt")
        );
        self.prompts.borrow_mut().push(user_prompt.into());
        self.replies
            .borrow_mut()
            .pop_front()
            .expect("unexpected provider call")
    }
}

fn usage(prompt_tokens: u64, completion_tokens: u64) -> TokenUsage {
    TokenUsage {
        prompt_tokens,
        cached_tokens: 0,
        prompt_cache_miss_tokens: None,
        completion_tokens,
        reported_cost: None,
    }
}

#[test]
fn legacy_provider_can_complete_a_message_history() {
    let provider = MockProvider::new([Ok(CompletionResponse {
        content: "next answer".into(),
        reasoning_content: None,
        usage: usage(12, 3),
    })]);
    let completion = provider
        .complete_messages(&[
            ChatMessage::system("system prompt"),
            ChatMessage::user("first question"),
            ChatMessage::assistant("first answer"),
            ChatMessage::user("next question"),
        ])
        .unwrap();
    assert_eq!(completion.content, "next answer");
    let prompts = provider.prompts.borrow();
    let prompt = &prompts[0];
    let mut previous = 0;
    for text in ["first question", "first answer", "next question"] {
        let offset = prompt.find(text).unwrap();
        assert!(offset >= previous);
        previous = offset;
    }
}

#[test]
fn completion_payload_respects_model_capabilities() {
    let payload = |cfg| {
        OpenAiCompatClient::with_api_key(cfg, "test".into())
            .unwrap()
            .payload(&[ChatMessage::user("hello")])
    };
    let mut cfg = LlmConfig::default();
    let default = payload(cfg.clone());
    assert_eq!(default["temperature"], 0.7);
    assert_eq!(default["response_format"], json!({"type": "json_object"}));
    assert!(default.get("reasoning_effort").is_none());
    cfg.temperature = None;
    let no_temp = payload(cfg.clone());
    assert!(no_temp.get("temperature").is_none());
    assert!(no_temp.get("response_format").is_some());
    cfg.supports_json_object = false;
    for effort in ["medium", " medium "] {
        cfg.reasoning_effort = Some(effort.into());
        let body = payload(cfg.clone());
        assert!(body.get("response_format").is_none());
        assert_eq!(body["reasoning_effort"], "medium");
    }
    assert!(
        LlmConfig {
            reasoning_effort: Some(" ".into()),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
}

#[test]
fn client_rejects_missing_or_invalid_key_without_exposing_secret() {
    let secret = "test-only-secret";
    let cfg = LlmConfig {
        api_key_env: format!("QSUITE_LLM_MISSING_KEY_{secret}_{}", std::process::id()),
        endpoint: "https://example.invalid/v1".into(),
        model: "test-model".into(),
        ..Default::default()
    };
    let error = OpenAiCompatClient::from_config(cfg.clone()).err().unwrap();
    assert!(matches!(error, LlmError::Config(_)));
    assert!(!error.to_string().contains(secret));

    let error = OpenAiCompatClient::with_api_key(cfg.clone(), " ".into())
        .err()
        .unwrap();
    assert!(matches!(error, LlmError::Config(_)));
    let client = OpenAiCompatClient::with_api_key(cfg, format!("{secret}\n")).unwrap();
    let error = client.complete("system", "user").unwrap_err();
    assert!(matches!(error, LlmError::Config(_)));
    assert!(!error.to_string().contains(secret));
}

#[test]
fn raw_http_trace_logging_is_disabled() {
    assert!(log::STATIC_MAX_LEVEL < log::LevelFilter::Trace);
}

#[test]
fn completion_endpoint_is_normalized() {
    let expected = "https://example.invalid/v1/chat/completions";
    for endpoint in [
        "https://example.invalid/v1",
        "https://example.invalid/v1///",
        "https://example.invalid/v1/chat/completions/",
        expected,
    ] {
        assert_eq!(client::normalize_endpoint(endpoint), expected);
    }
}

#[test]
fn completion_extracts_first_choice_and_defaults_missing_usage() {
    let response = client::parse_completion(
        br#"{
        "choices": [{"message":{"content":"first"}}, {"message":{"content":"second"}}],
        "usage": {"prompt_tokens": 9}
    }"#,
    )
    .unwrap();
    assert_eq!(response.content, "first");
    assert_eq!(response.usage, usage(9, 0));
    let response =
        client::parse_completion(br#"{"choices":[{"message":{"content":"ok"}}]}"#).unwrap();
    assert_eq!(response.usage, TokenUsage::default());
    assert!(matches!(
        client::parse_completion(br#"{"choices":[]}"#),
        Err(LlmError::Parse(_))
    ));
}

#[test]
fn completion_extracts_nonblank_reasoning_from_first_choice() {
    for (primary, fallback, expected) in [
        (json!("  primary\n"), json!("fallback"), Some("  primary\n")),
        (json!(null), json!(" fallback "), Some(" fallback ")),
        (json!(" \t\n"), json!("fallback"), Some("fallback")),
        (json!(42), json!("fallback"), Some("fallback")),
        (json!("  "), json!("\t"), None),
    ] {
        let body = json!({"choices": [
            {"message": {"content": "first", "reasoning_content": primary, "reasoning": fallback}},
            {"message": {"content": "second", "reasoning_content": "second choice"}},
        ]});
        let response = client::parse_completion(body.to_string().as_bytes()).unwrap();
        assert_eq!(response.reasoning_content.as_deref(), expected);
    }
    let response = client::parse_completion(
        br#"{"choices":[{"message":{"content":"ok","reasoning":"fallback only"}}]}"#,
    )
    .unwrap();
    assert_eq!(response.reasoning_content.as_deref(), Some("fallback only"));
}

#[test]
fn completion_extracts_cached_tokens() {
    for (usage, expected) in [
        (serde_json::json!({"prompt_cache_hit_tokens": 7}), 7),
        (
            serde_json::json!({"prompt_tokens_details": {"cached_tokens": 5}}),
            5,
        ),
        (
            serde_json::json!({
                "prompt_cache_hit_tokens": 0,
                "prompt_tokens_details": {"cached_tokens": 5}
            }),
            0,
        ),
        (serde_json::json!({}), 0),
    ] {
        let body = serde_json::json!({
            "choices": [{"message": {"content": "ok"}}],
            "usage": usage
        });
        let response = client::parse_completion(body.to_string().as_bytes()).unwrap();
        assert_eq!(response.usage.cached_tokens, expected);
    }
}

#[test]
fn retries_are_limited_to_transient_errors() {
    for status in [429, 500, 503, 599] {
        assert!(client::is_transient(&ureq::Error::StatusCode(status)));
    }
    for status in [400, 401, 404, 422] {
        assert!(!client::is_transient(&ureq::Error::StatusCode(status)));
    }
    for kind in [io::ErrorKind::TimedOut, io::ErrorKind::ConnectionReset] {
        assert!(client::is_transient(&io::Error::from(kind).into()));
    }
    assert!(!client::is_transient(
        &io::Error::from(io::ErrorKind::PermissionDenied).into()
    ));
}

#[test]
fn extract_error_detail_parses_json_and_truncates_plain_text() {
    let openrouter = br#"{"error":{"message":"This request requires more credits, or fewer max_tokens.","code":402}}"#;
    assert_eq!(
        client::extract_error_detail(openrouter).as_deref(),
        Some("This request requires more credits, or fewer max_tokens.")
    );
    let plain = b"  unsupported\n  region  ";
    assert_eq!(
        client::extract_error_detail(plain).as_deref(),
        Some("unsupported region")
    );
    let long = "x".repeat(400);
    assert_eq!(
        client::extract_error_detail(long.as_bytes())
            .unwrap()
            .chars()
            .count(),
        300
    );
    assert_eq!(client::extract_error_detail(b"   \n\t "), None);
}

#[test]
fn explicit_cache_misses_survive_aggregation_with_legacy_usage() {
    let response = client::parse_completion(br#"{
        "choices":[{"message":{"content":"ok"}}],
        "usage":{"prompt_tokens":100,"prompt_cache_hit_tokens":60,"prompt_cache_miss_tokens":21,"completion_tokens":3}
    }"#).unwrap();
    assert_eq!(response.usage.input_cache_miss_tokens(), 21);
    let legacy: TokenUsage =
        serde_json::from_str(r#"{"prompt_tokens":19,"cached_tokens":9,"completion_tokens":1}"#)
            .unwrap();
    assert_eq!(legacy.input_cache_miss_tokens(), 10);
    let mut total = TokenUsage::default();
    total.add_assign(response.usage);
    total.add_assign(legacy);
    assert_eq!(total.input_cache_miss_tokens(), 31);
    assert_eq!(total.cached_tokens, 69);
    assert_eq!(total.completion_tokens, 4);
}

#[test]
fn openrouter_reported_cost_parses_decimals_and_aggregates_safely() {
    use rust_decimal::Decimal;
    use std::str::FromStr;

    assert!(client::is_openrouter_endpoint(
        "https://openrouter.ai/api/v1/chat/completions"
    ));
    assert!(!client::is_openrouter_endpoint(
        "https://api.deepseek.com/v1/chat/completions"
    ));

    let first = client::parse_completion(
        br#"{
        "choices":[{"message":{"content":"ok"}}],
        "usage":{"prompt_tokens":100,"completion_tokens":20,"cost":0.00125}
    }"#,
    )
    .unwrap();
    let second = client::parse_completion(
        br#"{
        "choices":[{"message":{"content":"ok"}}],
        "usage":{"prompt_tokens":50,"completion_tokens":10,"cost":5e-5}
    }"#,
    )
    .unwrap();
    let negative = client::parse_completion(
        br#"{
        "choices":[{"message":{"content":"ok"}}],
        "usage":{"prompt_tokens":10,"completion_tokens":5,"cost":-0.01}
    }"#,
    )
    .unwrap();

    assert_eq!(
        first.usage.reported_cost,
        Some(Decimal::from_str("0.00125").unwrap())
    );
    assert_eq!(
        second.usage.reported_cost,
        Some(Decimal::from_str("0.00005").unwrap())
    );
    assert_eq!(negative.usage.reported_cost, None);

    let mut total = TokenUsage::default();
    total.add_assign(first.usage);
    total.add_assign(second.usage);
    assert_eq!(
        total.reported_cost,
        Some(Decimal::from_str("0.00130").unwrap())
    );

    // Partial reporting drops back to None so callers fall back to local schedule consistently.
    total.add_assign(usage(10, 5));
    assert_eq!(total.reported_cost, None);

    let cache_read = client::parse_completion(
        br#"{
        "choices":[{"message":{"content":"ok"}}],
        "usage":{"prompt_tokens":200,"completion_tokens":30,"cache_read_input_tokens":150}
    }"#,
    )
    .unwrap();
    assert_eq!(cache_read.usage.cached_tokens, 150);
    assert_eq!(cache_read.usage.input_cache_miss_tokens(), 50);
}

#[test]
fn parse_completion_reads_top_level_cached_tokens_fallback() {
    let body = br#"{
        "choices": [{
            "message": {
                "content": "{\"candidates\":[]}",
                "reasoning_content": "thinking step"
            }
        }],
        "usage": {
            "prompt_tokens": 1000,
            "cached_tokens": 600,
            "completion_tokens": 250
        }
    }"#;
    let completion = crate::client::parse_completion(body).unwrap();
    assert_eq!(
        completion.reasoning_content.as_deref(),
        Some("thinking step")
    );
    assert_eq!(completion.usage.prompt_tokens, 1000);
    assert_eq!(completion.usage.cached_tokens, 600);
    assert_eq!(completion.usage.input_cache_miss_tokens(), 400);
    assert_eq!(completion.usage.completion_tokens, 250);
}

#[test]
fn openrouter_reasoning_none_maps_to_disabled_object() {
    let mut cfg = LlmConfig {
        endpoint: "https://openrouter.ai/api/v1".into(),
        reasoning_effort: Some("none".into()),
        ..LlmConfig::default()
    };
    let body = OpenAiCompatClient::with_api_key(cfg.clone(), "test".into())
        .unwrap()
        .payload(&[ChatMessage::user("hello")]);
    assert!(body.get("reasoning_effort").is_none());
    assert_eq!(body["reasoning"], json!({"enabled": false}));

    cfg.endpoint = "https://api.openai.com/v1".into();
    let openai_body = OpenAiCompatClient::with_api_key(cfg, "test".into())
        .unwrap()
        .payload(&[ChatMessage::user("hello")]);
    assert_eq!(openai_body["reasoning_effort"], "none");
    assert!(openai_body.get("reasoning").is_none());
}

#[test]
fn volcengine_ark_endpoint_detection() {
    for ark in [
        "https://ark.cn-beijing.volces.com/api/v3",
        "https://ark.cn-shanghai.volces.com/api/v3/chat/completions",
        "https://ARK.CN-BEIJING.VOLCES.COM:443/api/v3",
        "https://volces.com/api/v3",
        "https://ark.ap-southeast.bytepluses.com/api/v3",
        "https://bytepluses.com/api/v3",
    ] {
        assert!(client::is_volcengine_ark_endpoint(ark), "{ark}");
    }
    for non_ark in [
        "https://api.deepseek.com/v1",
        "https://evilvolces.com/api/v3",
        "https://evilbytepluses.com/api/v3",
        "https://openrouter.ai/api/v1",
    ] {
        assert!(!client::is_volcengine_ark_endpoint(non_ark), "{non_ark}");
    }
}

#[test]
fn volcengine_ark_reasoning_none_maps_to_thinking_disabled() {
    for effort in ["none", "NONE", " none "] {
        let cfg = LlmConfig {
            endpoint: "https://ark.cn-beijing.volces.com/api/v3".into(),
            reasoning_effort: Some(effort.into()),
            ..LlmConfig::default()
        };
        let body = OpenAiCompatClient::with_api_key(cfg, "test".into())
            .unwrap()
            .payload(&[ChatMessage::user("hello")]);
        assert!(body.get("reasoning_effort").is_none());
        assert_eq!(body["thinking"], json!({"type": "disabled"}));
    }
    for effort in ["low", "high", "max"] {
        let cfg = LlmConfig {
            endpoint: "https://ark.cn-beijing.volces.com/api/v3".into(),
            reasoning_effort: Some(effort.into()),
            ..LlmConfig::default()
        };
        let body = OpenAiCompatClient::with_api_key(cfg, "test".into())
            .unwrap()
            .payload(&[ChatMessage::user("hello")]);
        assert_eq!(body["reasoning_effort"], effort);
        assert!(body.get("thinking").is_none());
    }
    let cfg = LlmConfig {
        endpoint: "https://ark.cn-beijing.volces.com/api/v3".into(),
        reasoning_effort: None,
        ..LlmConfig::default()
    };
    let body = OpenAiCompatClient::with_api_key(cfg, "test".into())
        .unwrap()
        .payload(&[ChatMessage::user("hello")]);
    assert!(body.get("reasoning_effort").is_none());
    assert!(body.get("thinking").is_none());
}

#[test]
fn volcengine_ark_prompt_cache_id_generation_and_header_wire() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::Duration;

    let ark_cfg = LlmConfig {
        endpoint: "https://ark.cn-beijing.volces.com/api/v3".into(),
        model: "coze-2-2-turbo-261215".into(),
        ..LlmConfig::default()
    };
    let first = OpenAiCompatClient::with_api_key(ark_cfg.clone(), "test".into()).unwrap();
    let second = OpenAiCompatClient::with_api_key(ark_cfg, "test".into()).unwrap();
    let id1 = first.prompt_cache_id().unwrap().to_owned();
    let id2 = second.prompt_cache_id().unwrap().to_owned();
    assert!(id1.starts_with("qsuite-"));
    assert!(id2.starts_with("qsuite-"));
    assert_ne!(id1, id2);

    let non_ark = OpenAiCompatClient::with_api_key(
        LlmConfig {
            endpoint: "https://api.deepseek.com/v1".into(),
            ..LlmConfig::default()
        },
        "test".into(),
    )
    .unwrap();
    assert_eq!(non_ark.prompt_cache_id(), None);

    let overridden = first.with_prompt_cache_id("  custom-session-1  ");
    assert_eq!(overridden.prompt_cache_id(), Some("custom-session-1"));
    let cleared = overridden.with_prompt_cache_id("   ");
    assert_eq!(cleared.prompt_cache_id(), None);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut buf = [0u8; 4096];
        let mut raw = Vec::new();
        loop {
            let n = stream.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..n]);
            if raw.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let body = r#"{"choices":[{"message":{"content":"{\"candidates\":[]}"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"input_tokens_details":{"cached_tokens":4}}}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).unwrap();
        String::from_utf8_lossy(&raw).into_owned()
    });

    let wire_client = OpenAiCompatClient::with_api_key(
        LlmConfig {
            endpoint: format!("http://{addr}/api/v3"),
            model: "coze-2-2-turbo-261215".into(),
            max_retries: 0,
            ..LlmConfig::default()
        },
        "test".into(),
    )
    .unwrap()
    .with_prompt_cache_id("qsuite-test-cache-id");
    let completion = wire_client.complete("sys", "user").unwrap();
    let raw_req = handle.join().unwrap();
    let has_cache_header = raw_req.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("x-prompt-cache-id") && value.trim() == "qsuite-test-cache-id"
        })
    });
    assert!(has_cache_header, "missing X-Prompt-Cache-Id in:\n{raw_req}");
    assert_eq!(completion.usage.cached_tokens, 4);
}

#[test]
fn parse_completion_reads_input_tokens_details_cached_tokens_fallback() {
    let input_only = client::parse_completion(
        br#"{
        "choices": [{"message": {"content": "ok"}}],
        "usage": {
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "input_tokens_details": {"cached_tokens": 37}
        }
    }"#,
    )
    .unwrap();
    assert_eq!(input_only.usage.cached_tokens, 37);
    assert_eq!(input_only.usage.input_cache_miss_tokens(), 63);

    let both = client::parse_completion(
        br#"{
        "choices": [{"message": {"content": "ok"}}],
        "usage": {
            "prompt_tokens": 100,
            "completion_tokens": 20,
            "prompt_tokens_details": {"cached_tokens": 12},
            "input_tokens_details": {"cached_tokens": 37}
        }
    }"#,
    )
    .unwrap();
    assert_eq!(both.usage.cached_tokens, 12);
}

#[test]
fn openrouter_anthropic_models_enable_ephemeral_cache_control() {
    let payload_for = |endpoint: &str, model: &str| {
        let cfg = LlmConfig {
            endpoint: endpoint.into(),
            model: model.into(),
            ..LlmConfig::default()
        };
        OpenAiCompatClient::with_api_key(cfg, "test".into())
            .unwrap()
            .payload(&[ChatMessage::user("hello")])
    };
    let claude = payload_for("https://openrouter.ai/api/v1", "anthropic/claude-opus-5.5");
    assert_eq!(claude["cache_control"], json!({"type": "ephemeral"}));

    let gpt = payload_for("https://openrouter.ai/api/v1", "openai/gpt-6.3-astra");
    assert!(gpt.get("cache_control").is_none());

    let non_or = payload_for("https://api.example.com/v1", "anthropic/claude-opus-5.5");
    assert!(non_or.get("cache_control").is_none());
}

#[test]
fn parse_completion_does_not_retry_length_truncated_empty_content() {
    let body = br#"{
        "provider": "Together",
        "choices": [{
            "finish_reason": "length",
            "message": {"content": null, "reasoning": "thinking..."}
        }],
        "usage": {
            "prompt_tokens": 5441,
            "completion_tokens": 24576,
            "completion_tokens_details": {"reasoning_tokens": 24573}
        }
    }"#;
    let (err, retryable) = client::parse_completion_with_retryability(body).unwrap_err();
    assert!(!retryable);
    let msg = err.to_string();
    assert!(msg.contains("finish_reason=length"), "{msg}");
    assert!(msg.contains("provider=Together"), "{msg}");
    assert!(msg.contains("completion_tokens=24576"), "{msg}");
    assert!(msg.contains("reasoning_tokens=24573"), "{msg}");

    let blank_body = br#"{
        "choices": [{
            "finish_reason": "length",
            "message": {"content": "   "}
        }]
    }"#;
    let (_, blank_retryable) = client::parse_completion_with_retryability(blank_body).unwrap_err();
    assert!(!blank_retryable);
}

#[test]
fn parse_completion_surfaces_embedded_error_payload() {
    let body = br#"{"error": {"message": "Provider returned error", "code": 502}}"#;
    let (err, retryable) = client::parse_completion_with_retryability(body).unwrap_err();
    assert!(retryable);
    assert!(matches!(err, LlmError::Http(_)));
    assert!(err.to_string().contains("Provider returned error"), "{err}");
}

#[cfg(unix)]
mod codex_cli {
    use super::*;
    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        thread,
        time::{Duration, Instant},
    };
    fn mock(script: &str) -> (tempfile::TempDir, LlmConfig) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mock");
        fs::write(
            &path,
            format!(
                r#"#!/bin/sh
set -eu
base=$(dirname "$0")
echo "$*" >> "$base/calls"
if [ "$1" = features ]; then
    printf 'plugins stable true\napps removed false\nunknown beta true\n'
    exit 0
fi
if [ "$1" = delete ]; then exit 0; fi
{script}
"#
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        let cfg = LlmConfig {
            protocol: "codex_cli".into(),
            endpoint: path.to_string_lossy().into_owned(),
            model: "mock".into(),
            reasoning_effort: Some(" high ".into()),
            ..Default::default()
        };
        (dir, cfg)
    }

    const SUCCESS: &str = r#"cat > "$base/input"
pwd >> "$base/dirs"
cp instructions.md "$base/system"
if [ -f schema.json ]; then cp schema.json "$base/schema"; fi
echo '{"type":"thread.started","thread_id":"thread-1"}'
echo '{"type":"error","message":"Reconnecting..."}'
echo '{"type":"item.completed","item":{"type":"reasoning","summary":[{"text":"reason"}]}}'
echo '{"type":"item.completed","item":{"type":"agent_message","content":[{"text":"response"}]}}'
if [ "$2" = "resume" ]; then
    echo '{"type":"turn.completed","usage":{"input_tokens":30,"cached_input_tokens":17,"output_tokens":5}}'
else
    echo '{"type":"turn.completed","usage":{"input_tokens":12,"cached_input_tokens":5,"output_tokens":2}}'
fi"#;
    #[test]
    fn session_resume_replay_and_cleanup() {
        let (dir, cfg) = mock(SUCCESS);
        let read = |name: &str| fs::read_to_string(dir.path().join(name)).unwrap();
        let client = CodexCliClient::from_config(cfg.clone())
            .unwrap()
            .with_output_schema(MINING_CANDIDATES_JSON_SCHEMA);
        let mut messages = vec![
            ChatMessage::system("a"),
            ChatMessage::system("b"),
            ChatMessage::user("first"),
        ];
        let response = client.complete_messages(&messages).unwrap();
        assert_eq!(response.reasoning_content.as_deref(), Some("reason"));
        assert_eq!(response.usage.input_cache_miss_tokens(), 7);
        assert_eq!(read("input"), "first");
        assert!(read("system").starts_with("a\n\nb\n\nIMPORTANT:"));
        assert_eq!(read("schema"), MINING_CANDIDATES_JSON_SCHEMA);
        messages.extend([
            ChatMessage::assistant(response.content),
            ChatMessage::user("second"),
        ]);
        client.complete("", "isolated").unwrap();
        let resumed = client.complete_messages(&messages).unwrap();
        assert_eq!(resumed.usage.prompt_tokens, 18);
        assert_eq!(resumed.usage.cached_tokens, 12);
        assert_eq!(resumed.usage.input_cache_miss_tokens(), 6);
        assert_eq!(resumed.usage.completion_tokens, 3);
        assert_eq!(read("input"), "second");
        drop(client);
        assert!(crate::drain_codex_cleanup(Duration::from_secs(2)));
        let dirs = read("dirs");
        let dirs: Vec<_> = dirs.lines().collect();
        assert_eq!(dirs[0], dirs[2]);
        assert_ne!(dirs[0], dirs[1]);
        assert!(!std::path::Path::new(dirs[0]).exists());
        let calls = read("calls");
        let calls: Vec<_> = calls.lines().collect();
        assert_eq!(calls.len(), 5);
        assert_eq!(calls[0], "features list");
        assert!(calls[1].starts_with("exec --skip-git-repo-check"));
        assert!(calls[1].contains("--output-schema ") && calls[1].contains("--disable plugins"));
        assert!(!calls[1].contains("--disable apps"));
        assert!(calls[1].contains("model_reasoning_effort=\"high\""));
        assert!(calls[2].starts_with("exec --ephemeral "));
        assert!(calls[3].starts_with("exec resume ") && calls[3].ends_with(" thread-1 -"));
        assert!(
            !calls[3]
                .split_whitespace()
                .any(|arg| matches!(arg, "-C" | "-s" | "--color"))
        );
        assert_eq!(calls[4], "delete --force thread-1");
        let fresh = CodexCliClient::from_config(cfg).unwrap();
        fresh.complete_messages(&messages).unwrap();
        assert_eq!(
            read("input"),
            "Conversation history so far:\n\n[user]\nfirst\n\n[assistant]\nresponse\n\nCurrent user request:\nsecond"
        );
        fresh.complete_messages(&messages).unwrap();
        assert_eq!(read("calls").matches("delete --force").count(), 2);
    }

    #[test]
    fn permanent_errors_do_not_retry() {
        for (script, quota) in [
            (
                r#"echo '{"type":"turn.failed","error":{"message":"429 usage limit"}}'
exit 1"#,
                true,
            ),
            ("echo 'not logged in' >&2; exit 1", false),
        ] {
            let (dir, cfg) = mock(script);
            let client = CodexCliClient::from_config(cfg)
                .unwrap()
                .with_log(|_| panic!("unexpected retry"));
            let err = client.complete("", "hi").unwrap_err();
            assert!(matches!(
                (&err, quota),
                (LlmError::Quota(_), true) | (LlmError::Config(_), false)
            ));
            assert_eq!(
                fs::read_to_string(dir.path().join("calls"))
                    .unwrap()
                    .lines()
                    .count(),
                2
            );
        }
        let (dir, mut cfg) = mock("exit 1");
        cfg.endpoint = dir.path().join("absent").to_string_lossy().into_owned();
        assert_eq!(
            probe_codex_login_status(&cfg.endpoint).detail.as_deref(),
            Some("未安装 CLI")
        );
        assert!(matches!(
            CodexCliClient::from_config(cfg)
                .unwrap()
                .with_log(|_| panic!())
                .complete("", ""),
            Err(LlmError::Config(_))
        ));

        // Simulate user-mode binfmt emulation (e.g. OrbStack Linux amd64) where spawning a
        // missing target/interpreter exits with code 127 and empty stdout/stderr.
        let (_dir, emulated_127) = mock("exit 127");
        assert_eq!(
            probe_codex_login_status(&emulated_127.endpoint)
                .detail
                .as_deref(),
            Some("未安装 CLI")
        );
        assert!(matches!(
            CodexCliClient::from_config(emulated_127)
                .unwrap()
                .with_log(|_| panic!("unexpected retry on exit 127"))
                .complete("", ""),
            Err(LlmError::Config(_))
        ));

        assert_eq!(
            probe_codex_login_status("qsuite-nonexistent-codex-cli-xyz")
                .detail
                .as_deref(),
            Some("未安装 CLI")
        );
    }

    #[test]
    fn login_status() {
        let (_dir, cfg) = mock(
            r#"[ "$*" = "login status" ]
echo '   Logged   in  ' >&2"#,
        );
        let probe = probe_codex_login_status(&cfg.endpoint);
        assert!(probe.logged_in);
        assert_eq!(probe.detail.as_deref(), Some("Logged in"));
        let (_dir, cfg) = mock("echo 'Not logged in'");
        assert!(!probe_codex_login_status(&cfg.endpoint).logged_in);
    }

    #[test]
    fn cancel_blocked_writer() {
        let (dir, cfg) = mock(
            r#"touch "$base/started"
exec sleep 20"#,
        );
        let client = CodexCliClient::from_config(cfg).unwrap();
        let cancel = client.cancel_handle();
        let task = thread::spawn(move || client.complete("", "x".repeat(2_000_000).as_str()));
        let start = Instant::now();
        while !dir.path().join("started").exists() {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::sleep(Duration::from_millis(10));
        }
        cancel();
        assert!(matches!(task.join().unwrap(),Err(LlmError::Http(s)) if s=="cancelled"));
        assert!(start.elapsed() < Duration::from_secs(6));
    }

    #[test]
    fn retry_empty_completion() {
        let (dir, mut cfg) = mock(&format!(
            r#"if [ ! -e "$base/retry" ]; then
touch "$base/retry"
echo '{{"type":"thread.started","thread_id":"failed"}}'
echo '{{"type":"turn.completed"}}'
exit 0
fi
{SUCCESS}"#
        ));
        cfg.max_retries = 1;
        let client = CodexCliClient::from_config(cfg)
            .unwrap()
            .with_log(|line| assert!(line.contains("missing agent_message")));
        assert_eq!(
            client
                .complete_messages(&[ChatMessage::user("hi")])
                .unwrap()
                .content,
            "response"
        );
        let calls = fs::read_to_string(dir.path().join("calls")).unwrap();
        assert_eq!(calls.lines().nth(2), Some("delete --force failed"));
        assert_eq!(calls.lines().count(), 4);

        let (_dir, mut ts_cfg) =
            mock("echo '2026-12-04T03:00:36.274291Z ERROR stream disconnected' >&2; exit 1");
        ts_cfg.max_retries = 0;
        assert!(matches!(
            CodexCliClient::from_config(ts_cfg)
                .unwrap()
                .complete("", "hi"),
            Err(LlmError::Http(_))
        ));
    }
}
