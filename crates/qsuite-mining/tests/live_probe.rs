use qsuite_mining::{LlmConfig, LlmProvider, OpenAiCompatClient, parse_candidates_response};
use std::env;

#[test]
#[ignore = "requires QSUITE_DEEPSEEK_APIKEY and network access"]
fn deepseek_live_completion_probe() {
    let api_key =
        env::var("QSUITE_DEEPSEEK_APIKEY").expect("set QSUITE_DEEPSEEK_APIKEY for the live probe");
    let config = LlmConfig {
        endpoint: env::var("DEEPSEEK_BASE_URL")
            .unwrap_or_else(|_| "https://api.deepseek.com/v1".into()),
        model: env::var("DEEPSEEK_MODEL").unwrap_or_else(|_| "deepseek-chat".into()),
        max_retries: 0,
        ..LlmConfig::default()
    };
    let client = OpenAiCompatClient::with_api_key(config, api_key).unwrap();
    let response = client
        .complete(
            "Return only a JSON object with a candidates array containing exactly one item.",
            r#"Use this JSON structure: {"candidates":[{"hypothesis":"Higher daily returns may persist","expr_toml":"[steps]\noutput = 'ts_ret(close, 1)'","parent_refs":[]}]}"#,
        )
        .unwrap();
    let candidates = parse_candidates_response(&response.content).unwrap();
    assert_eq!(candidates.len(), 1);
    assert!(!candidates[0].hypothesis.trim().is_empty());
}

#[test]
#[ignore = "requires QSUITE_VOLCENGINE_APIKEY or ARK_API_KEY and network access"]
fn volcengine_coze_live_completion_probe() {
    let api_key = env::var("QSUITE_VOLCENGINE_APIKEY")
        .or_else(|_| env::var("ARK_API_KEY"))
        .expect("set QSUITE_VOLCENGINE_APIKEY or ARK_API_KEY for the live probe");
    let config = LlmConfig {
        endpoint: env::var("VOLCENGINE_BASE_URL")
            .unwrap_or_else(|_| "https://ark.cn-beijing.volces.com/api/v3".into()),
        model: env::var("VOLCENGINE_MODEL").unwrap_or_else(|_| "coze-2-2-turbo-261215".into()),
        temperature: None,
        supports_json_object: true,
        reasoning_effort: Some("low".into()),
        max_retries: 0,
        ..LlmConfig::default()
    };
    let client = OpenAiCompatClient::with_api_key(config, api_key).unwrap();
    let response = client
        .complete(
            "Return only a JSON object with a candidates array containing exactly one item.",
            r#"Use this JSON structure: {"candidates":[{"hypothesis":"Higher daily returns may persist","expr_toml":"[steps]\noutput = 'ts_ret(close, 1)'","parent_refs":[]}]}"#,
        )
        .unwrap();
    let candidates = parse_candidates_response(&response.content).unwrap();
    assert_eq!(candidates.len(), 1);
    assert!(!candidates[0].hypothesis.trim().is_empty());
}
