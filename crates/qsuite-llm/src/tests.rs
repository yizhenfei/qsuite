use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    io,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use super::*;
use qsuite_eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, QuantileBucketMetrics, QuantileSummary, YearlyMetrics,
};
use qsuite_factor::{AstComplexity, BuiltinField, ExprKind, FactorSpec, Op, check_factor};
use qsuite_factor_store::{FactorRecord, FactorSource, FactorStatus, FactorStore, MiningOutcome};
use qsuite_store::DataStore;
use serde_json::json;

const CONFIG: &str = r#"
[llm]
endpoint = "https://example.invalid/v1"
model = "test-model"
[eval]
start_date = "2018-01-01"
"#;

#[test]
fn config_defaults_and_conversion() {
    let cfg = MineConfig::parse_toml(CONFIG).unwrap();
    let eval = cfg.eval.to_eval_config().unwrap();
    assert_eq!(eval.start.to_string(), "2018-01-01");
    assert!(eval.end.is_none());
    assert_eq!(eval.universe.to_string(), "all-stock");
    assert_eq!(eval.neutralize, Some(NeutralizeMode::Sector));
    assert_eq!(eval.exec_price, ExecPriceMode::Open);
    assert!(eval.quantiles && eval.param_overrides.is_empty());
    assert_eq!(eval.ic_horizon, 1);
    assert_eq!(cfg.llm.api_key_env, "QSUITE_DEEPSEEK_APIKEY");
    assert_eq!(cfg.llm.max_tokens, Some(24_576));
    assert_eq!(cfg.llm.batch_size, 8);
    assert_eq!(cfg.budget.max_rounds, 100);
    assert_eq!(cfg.llm.rejected_avoid_limit, 36);
    assert_eq!(cfg.llm.crowded_library_limit, 12);
    assert_eq!(cfg.complexity_gate.max_ast_nodes, 64);
    let quality = cfg.quality_gate;
    assert_eq!(quality.min_ic_periods, 200);
    for (actual, expected) in [
        (quality.min_rank_ic_mean, 0.015_f64),
        (quality.min_rank_ic_ann_ir, 1.00),
        (quality.min_rank_ic_t_stat, 2.00),
        (quality.min_monotonicity_corr, 0.70),
        (quality.min_ir, 0.80),
        (quality.min_fitness, 0.25),
        (quality.min_margin_bps, 2.0),
        (quality.min_positive_year_ratio, 0.60),
        (quality.max_single_year_pnl_share, 0.60),
    ] {
        assert_eq!(actual.to_bits(), expected.to_bits());
    }
    assert_eq!(cfg.dedup_gate.sample_days, 60);
    assert_eq!(cfg.budget.max_total_tokens, None);
}

#[test]
fn config_hash_is_stable_across_toml_order_and_explicit_defaults() {
    let cfg = MineConfig::parse_toml(CONFIG).unwrap();
    let reordered = MineConfig::parse_toml(
        r#"
[eval]
start_date = "2018-01-01"
universe = "all-stock"
[quality_gate]
min_ic_periods = 200
[llm]
model = "test-model"
endpoint = "https://example.invalid/v1"
"#,
    )
    .unwrap();
    let round_trip = MineConfig::parse_toml(&toml::to_string(&cfg).unwrap()).unwrap();
    assert_eq!(cfg.config_hash(), round_trip.config_hash());
    assert_eq!(cfg.config_hash(), reordered.config_hash());
    assert_eq!(cfg.config_hash().len(), 64);

    let overridden = MineConfig::parse_toml(&format!(
        "{CONFIG}end_date = '2019-01-01'\nuniverse = 'all-etf'\nneutralize = 'market'\nexec_price = 'vwap'\n[budget]\nmax_rounds = 1",
    )).unwrap();
    let eval = overridden.eval.to_eval_config().unwrap();
    assert_eq!(eval.end.unwrap().to_string(), "2019-01-01");
    assert_eq!(eval.universe, qsuite_eval::UniverseSpec::AllEtf);
    assert_eq!(eval.neutralize, Some(NeutralizeMode::Market));
    assert_eq!(eval.exec_price, ExecPriceMode::Vwap);
    assert_eq!(overridden.budget.max_rounds, 1);
    assert_ne!(cfg.config_hash(), overridden.config_hash());
}

#[test]
fn config_rejects_malformed_and_out_of_range_settings() {
    for invalid in [
        "",
        "[llm]\nmodel = 'missing endpoint'\n[eval]\nstart_date = '2020-01-01'",
        "[llm]\nendpoint = 'example.invalid'\nmodel = 'm'\n[eval]",
        "[llm]\nendpoint = 'example.invalid'\nmodel = 'm'\ntemperature = nan\n[eval]\nstart_date = '2020-01-01'",
    ] {
        assert!(
            matches!(MineConfig::parse_toml(invalid), Err(LlmError::Config(_))),
            "{invalid}"
        );
    }
    for extra in [
        "end_date = '2017-01-01'",
        "end_date = '2018-02-30'",
        "universe = 'all-etf'",
        "min_list_days = -1",
        "truncation = 0.6",
        "decay = 61",
        "booksize = inf",
        "ic_horizon = 0",
        "unknown = 1",
        "[complexity_gate]\nmax_ast_depth = 0",
        "[quality_gate]\nmin_coverage_ratio = 1.01",
        "[quality_gate]\nmin_rank_ic_t_stat = nan",
        "[quality_gate]\nmax_two_sided_turnover = -0.01",
        "[dedup_gate]\ncoarse_margin = 0.9",
        "[dedup_gate]\nsample_days = 0",
        "[budget]\nmax_rounds = 0",
    ] {
        assert!(
            matches!(
                MineConfig::parse_toml(&format!("{CONFIG}{extra}")),
                Err(LlmError::Config(_))
            ),
            "{extra}"
        );
    }
    for extra in [
        "universe = 'invalid'",
        "neutralize = 'invalid'",
        "exec_price = 'invalid'",
    ] {
        assert!(
            matches!(
                MineConfig::parse_toml(&format!("{CONFIG}{extra}")),
                Err(LlmError::Eval(_))
            ),
            "{extra}"
        );
    }
}

const FORMULA: &str =
    "[params]\nw = 3\n[steps]\nprev = 'ts_delay(close, w)'\noutput = 'prev - open'";

#[test]
fn candidate_responses_accept_json_fences_and_prose() {
    let json = serde_json::json!({"candidates": [
        {"hypothesis": "Relative price", "expr_toml": FORMULA},
        {"name": "price_variant", "hypothesis": "Variant", "expr_toml": FORMULA, "parent_refs": ["F001"]},
    ]});
    for raw in [
        json.to_string(),
        format!("  ```json\n{json}\n``` \n"),
        format!("```\n{json}\n```"),
        format!("Here are the candidates:\n{json}\nThat is all."),
    ] {
        let candidates = parse_candidates_response(&raw).unwrap();
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0].hypothesis, "Relative price");
        assert_eq!(candidates[0].expr_toml, FORMULA);
        assert!(candidates[0].parent_refs.is_empty());
        assert_eq!(candidates[0].name, None);
        assert_eq!(candidates[1].name.as_deref(), Some("price_variant"));
        assert_eq!(candidates[1].parent_refs, ["F001"]);
        let serialized = serde_json::to_value(&candidates[0]).unwrap();
        assert!(serialized.get("name").is_none());
        assert!(serialized.get("parent_refs").is_none());
    }
    assert!(
        parse_candidates_response(r#"{"candidates":[]}"#)
            .unwrap()
            .is_empty()
    );
    for raw in [
        r#"{"candidates":[{"hypothesis":"empty","expr_toml":" \n "}]}"#,
        r#"{"candidates":[{"expr_toml":"missing hypothesis"}]}"#,
        r#"{"candidates": [}"#,
        "[[]]",
        "}{",
    ] {
        assert!(matches!(
            parse_candidates_response(raw),
            Err(LlmError::Parse(_))
        ));
    }
}

#[test]
fn truncated_candidate_response_salvages_complete_candidates() {
    let raw = r#"```json
{"candidates": [
    {"hypothesis":"First","expr_toml":"[steps]\noutput = 'close'"},
    {"hypothesis":"Second","expr_toml":"[steps]\noutput = 'open'","parent_refs":["F001"]},
    {"hypothesis":"Third","expr_toml":"[steps]\noutput = 'vo"#;

    let candidates = parse_candidates_response(raw).unwrap();
    assert_eq!(candidates.len(), 2);
    assert_eq!(candidates[0].hypothesis, "First");
    assert_eq!(candidates[0].expr_toml, "[steps]\noutput = 'close'");
    assert_eq!(candidates[1].hypothesis, "Second");
    assert_eq!(candidates[1].parent_refs, ["F001"]);
}

#[test]
fn malformed_candidate_response_reports_parse_error_with_tail() {
    let raw = r#"{"candidates": [unparseable"#;
    assert!(matches!(
        parse_candidates_response(raw),
        Err(LlmError::Parse(message)) if message.contains("response tail:") && message.ends_with("unparseable\"")
    ));
}

#[test]
fn normalize_expr_toml_repairs_unquoted_and_unclosed_step_strings() {
    let unquoted = "[params]\nwin = 20\n\n[steps]\nr1 = ts_ret(close, 1)\noutput = cs_rank(r1)";
    let repaired = normalize_expr_toml(unquoted).expect("unquoted steps repaired");
    let spec = FactorSpec::parse_toml(&repaired).unwrap();
    check_factor(&spec).unwrap();

    let unclosed_double =
        "[params]\nwin = 15\n\n[steps]\nprev = \"ts_delay(close, 1)\noutput = \"cs_rank(prev)\"";
    let repaired = normalize_expr_toml(unclosed_double).expect("unclosed double quote repaired");
    let spec = FactorSpec::parse_toml(&repaired).unwrap();
    check_factor(&spec).unwrap();

    let unclosed_single = "[steps]\nprev = 'ts_delay(close, 1)\noutput = 'cs_rank(prev)'";
    let repaired = normalize_expr_toml(unclosed_single).expect("unclosed single quote repaired");
    let spec = FactorSpec::parse_toml(&repaired).unwrap();
    check_factor(&spec).unwrap();

    assert_eq!(
        normalize_expr_toml("[params]\nwin = 5\n[steps]\noutput = 'cs_rank(close)'"),
        None
    );
    assert_eq!(normalize_expr_toml("["), None);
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
        MineConfig::parse_toml(&CONFIG.replace("[llm]", "[llm]\nreasoning_effort = ' '")).is_err()
    );
}

#[test]
fn client_rejects_missing_or_invalid_key_without_exposing_secret() {
    let secret = "test-only-secret";
    let cfg = LlmConfig {
        api_key_env: format!("QSUITE_LLM_MISSING_KEY_{secret}_{}", std::process::id()),
        ..MineConfig::parse_toml(CONFIG).unwrap().llm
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

fn factor_record(id: i64, status: FactorStatus) -> FactorRecord {
    FactorRecord {
        id,
        name: Some("csi1000_small_cap".into()),
        description: Some(
            "000300.SH 2018-01-01 /Volumes/TI600 沪深300 涨跌停 limit_up is_st".into(),
        ),
        kind: qsuite_factor_store::FactorKind::Expr,
        expr_toml: FORMULA.into(),
        expr_hash: "private-expression-hash".into(),
        canonical_hash: None,
        status,
        status_note: Some("private-status-note".into()),
        source: FactorSource::Manual,
        source_model: None,
        created_at: "2018-01-01".into(),
        updated_at: "2019-02-03".into(),
        parent_ids: vec![739_102],
    }
}

fn failed_quality_gate(coverage_ratio: f64, positive_period_ratio: f64) -> QualityVerdict {
    QualityVerdict {
        passed: false,
        coverage_ratio,
        positive_period_ratio,
        max_single_period_share: 0.7654321,
        failures: vec![QualityFailure::WeakRankIc],
    }
}

#[test]
fn library_coverage_counts_unique_accepted_factors_and_keeps_zeroes() {
    let first = FactorRecord {
        expr_toml: "[steps]\nfirst = 'abs(close - close)'\noutput = 'abs(first)'".into(),
        ..factor_record(42, FactorStatus::Accepted)
    };
    let second = FactorRecord {
        expr_toml: "[steps]\noutput = 'abs(open - limit_up)'".into(),
        ..factor_record(43, FactorStatus::Accepted)
    };
    let records = [
        first.clone(),
        first,
        second,
        factor_record(44, FactorStatus::Rejected),
    ];
    let filtered = LibraryCoverageStats::build(&records, true);
    assert_eq!(filtered.accepted_count, 2);
    assert_eq!(filtered.field_usage["close"], 1);
    assert_eq!(filtered.field_usage["open"], 1);
    assert_eq!(filtered.field_usage["volume"], 0);
    assert!(!filtered.field_usage.contains_key("limit_up"));
    assert_eq!(filtered.operator_usage["abs"], 2);
    assert_eq!(filtered.operator_usage["ts_delay"], 0);
    assert_eq!(filtered.operator_usage.len(), Op::ALL.len() - 1);
    assert!(!filtered.operator_usage.contains_key(Op::Pos.func_name()));

    let all = LibraryCoverageStats::build(&records, false);
    assert_eq!(all.field_usage["limit_up"], 1);
    assert_eq!(all.field_usage["is_st"], 0);
    assert_eq!(all.field_usage.len(), BuiltinField::ALL.len() - 1);
    assert_eq!(all.operator_usage, filtered.operator_usage);
}

#[test]
fn opening_prompt_includes_optional_guidance_and_coverage_without_factor_metadata() {
    let coverage = LibraryCoverageStats::build(&[factor_record(42, FactorStatus::Accepted)], true);
    let plain = build_opening_user_prompt(3, Some("   "), &coverage, &[], &[]);
    let guided =
        build_opening_user_prompt(3, Some("  Explore price trends.  "), &coverage, &[], &[]);
    let (opening, stats) = plain.split_once("\n\nLibrary coverage stats (accepted_count and number of accepted factors using each allowed field / operator):\n").unwrap();
    assert_eq!(
        opening,
        "Propose 3 diverse, novel candidate factors. Aim for signals orthogonal to the existing library and to each other. Avoid trivial single-field cross-sectional ranks/neutralizations or textbook two-field bare ratios, which have already been exhaustively tested; build multi-step signals combining economic interactions, time-series dynamics, or conditional regimes."
    );
    assert_eq!(
        serde_json::from_str::<LibraryCoverageStats>(stats).unwrap(),
        coverage
    );
    assert!(guided.contains("\n\nTask guidance:\nExplore price trends.\n\nLibrary coverage stats"));
    for private in [
        "csi1000_small_cap",
        "000300.SH",
        "private-expression-hash",
        "private-status-note",
        "2018-01-01",
        "limit_up",
        "is_st",
        "expr_toml",
    ] {
        assert!(!guided.contains(private), "leaked {private}");
    }
}

#[test]
fn llm_extra_prompt_is_optional_and_legacy_mining_fields_still_parse() {
    let legacy = CONFIG.replace(
        "[eval]",
        "library_sample_limit = 2\nfeedback_window_rounds = 1\nmax_repairs = 8\n[eval]",
    );
    let config = MineConfig::parse_toml(&legacy).unwrap();
    assert_eq!(config.llm.extra_prompt, None);
    assert_eq!(config.llm.library_sample_limit, 2);
    assert_eq!(config.llm.feedback_window_rounds, 1);
    assert_eq!(config.llm.max_repairs, 8);
    assert!(!toml::to_string(&config).unwrap().contains("extra_prompt"));

    let guided = legacy.replace("[eval]", "extra_prompt = 'Explore price trends.'\n[eval]");
    let guided = MineConfig::parse_toml(&guided).unwrap();
    assert_eq!(
        guided.llm.extra_prompt.as_deref(),
        Some("Explore price trends.")
    );
    assert_ne!(config.config_hash(), guided.config_hash());
}

#[test]
fn system_prompt_lists_supported_fields_functions_and_limits() {
    let mut llm = LlmConfig::default();
    let complexity_gate = ComplexityGateConfig {
        max_ast_nodes: 21,
        max_ast_depth: 7,
        max_params: 4,
    };
    let probe = WindowProbeConfig::default();
    let filtered = build_system_prompt(&llm, &complexity_gate, &probe, "all-stock");
    llm.exclude_market_specific_fields = false;
    let unfiltered = build_system_prompt(&llm, &complexity_gate, &probe, "all-stock");
    let market_specific = ["limit_up", "limit_down", "has_price_limit", "is_st"];
    let expected_fields = |exclude_market_specific: bool| {
        BuiltinField::ALL
            .iter()
            .filter(|f| **f != BuiltinField::EtfShare)
            .filter(|f| !exclude_market_specific || !market_specific.contains(&f.as_str()))
            .map(|field| {
                let ty = field.expr_type();
                format!(
                    "{}: {}<{}>",
                    field.as_str(),
                    ty.shape.as_str(),
                    ty.value_type.as_str()
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let field_line = |prompt: &str| {
        prompt
            .lines()
            .find_map(|line| line.strip_prefix("Allowed fields: "))
            .unwrap()
            .to_owned()
    };
    assert_eq!(field_line(&unfiltered), expected_fields(false));
    assert_eq!(field_line(&filtered), expected_fields(true));
    assert!(filtered.contains("close: Panel<AdjPrice>"));
    assert!(filtered.contains("cap: Panel<Amount>"));
    let (_, functions) = filtered
        .split_once("Allowed functions (name/arity):\n")
        .unwrap();
    let (functions, typing) = functions.split_once("\n\nTyping rules:\n").unwrap();
    let functions = functions.lines().collect::<Vec<_>>();
    assert_eq!(functions.len(), Op::ALL.len() - 1);
    for op in Op::ALL.iter().filter(|&&op| op != Op::Pos) {
        let expected = format!("{}/{}: {}", op.func_name(), op.arity(), op.type_rule());
        assert!(functions.contains(&expected.as_str()));
    }
    for rule in qsuite_factor::dsl_typing_rules() {
        assert!(typing.lines().any(|line| line == *rule), "{rule}");
    }
    assert!(filtered.contains("max_ast_nodes = 21, max_ast_depth = 7, max_params = 4"));
    assert!(filtered.contains("automatically probes multiple horizons ([5, 20, 60, 120, 250])"));
    assert!(filtered.contains("Do not farm conditional templates via lag/mask enumeration"));
    assert!(filtered.contains(
        r#"{"candidates": [{"name": "short_snake_case_name", "hypothesis": "...", "expr_toml": "..."}]}"#
    ));
    let no_probe = build_system_prompt(
        &llm,
        &complexity_gate,
        &WindowProbeConfig {
            enabled: false,
            ..WindowProbeConfig::default()
        },
        "all-stock",
    );
    assert!(!no_probe.contains("automatically probes multiple horizons"));
    assert!(no_probe.contains("smoothing, longer horizon, neutralization"));
}

#[test]
fn system_prompt_toml_example_parses_and_type_checks() {
    let complexity_gate = ComplexityGateConfig::default();
    let system = build_system_prompt(
        &LlmConfig::default(),
        &complexity_gate,
        &WindowProbeConfig::default(),
        "all-stock",
    );
    let (_, example) = system.split_once("```toml\n").unwrap();
    let (example, _) = example.split_once("\n```").unwrap();
    let spec = FactorSpec::parse_toml(example).unwrap();
    check_factor(&spec).unwrap();
    check_complexity_gate(&spec, &complexity_gate).unwrap();
}

#[test]
fn feedback_buckets_gate_outcomes_and_caps_unicode_previews() {
    let raw = "股".repeat(181);
    for (ratio, expected) in [
        (0.49, "low"),
        (0.65, "medium"),
        (0.95, "high"),
        (f64::NAN, "low"),
    ] {
        let quality = SanitizedOutcome::from_quality_verdict(&failed_quality_gate(ratio, ratio));
        assert_eq!(
            quality,
            SanitizedOutcome::QualityFailed {
                coverage: expected,
                stability: expected,
                failed_checks: vec![QualityFailure::WeakRankIc],
            }
        );
    }
    for (corr, expected) in [
        (f64::NAN, "moderate"),
        (f64::INFINITY, "moderate"),
        (0.71, "moderate"),
        (0.72, "high"),
        (0.849, "high"),
        (0.85, "very_high"),
    ] {
        let duplicate = RoundFeedbackItem {
            candidate_index: 2,
            name: None,
            outcome: SanitizedOutcome::from_correlated_conflict(raw.clone(), corr),
        };
        let mut wire = serde_json::to_value(duplicate).unwrap();
        assert_eq!(
            wire,
            json!({"candidate_index": 2, "outcome": {
                "kind": "too_correlated", "details": {
                    "conflict_expr_preview": "股".repeat(180), "correlation": expected,
                },
            }})
        );
        wire["outcome"]["details"]["conflict_expr_preview"] = json!(raw);
        let decoded: RoundFeedbackItem = serde_json::from_value(wire.clone()).unwrap();
        assert!(
            matches!(decoded.outcome, SanitizedOutcome::TooCorrelated { conflict_expr_preview, .. } if conflict_expr_preview.chars().count() == 180)
        );
        wire["abs_corr"] = json!(corr);
        assert!(serde_json::from_value::<RoundFeedbackItem>(wire).is_err());
    }
    for outcome in [
        r#"{"kind":"quality_failed","details":{"coverage":"0.8765","stability":"low","failed_checks":[]}}"#,
        r#"{"kind":"too_correlated","details":{"conflict_expr_preview":"x","correlation":"high","abs_corr":0.8765}}"#,
        r#"{"kind":"accepted","expr_hash":"private-hash"}"#,
    ] {
        assert!(
            serde_json::from_str::<SanitizedOutcome>(outcome).is_err(),
            "{outcome}"
        );
    }
}

#[test]
fn complexity_gate_accepts_limits_and_returns_all_exceeded_limits() {
    let spec = FactorSpec::parse_toml(FORMULA).unwrap();
    let mut config = ComplexityGateConfig {
        max_ast_nodes: 6,
        max_ast_depth: 2,
        max_params: 1,
    };
    assert_eq!(
        check_complexity_gate(&spec, &config),
        Ok(AstComplexity {
            nodes: 6,
            depth: 2,
            params: 1
        })
    );
    config.max_ast_nodes = 5;
    config.max_ast_depth = 1;
    config.max_params = 0;
    assert_eq!(
        check_complexity_gate(&spec, &config),
        Err(vec![
            ComplexityFailure::TooManyNodes { actual: 6, max: 5 },
            ComplexityFailure::TooDeep { actual: 2, max: 1 },
            ComplexityFailure::TooManyParams { actual: 1, max: 0 },
        ])
    );
}

fn boundary_report() -> FactorEvalReport {
    let date = "2018-01-01".parse().unwrap();
    let rank_ic = IcSummary {
        periods: 200,
        mean: Some(0.015),
        std: None,
        ir: None,
        annualized_ir: Some(1.0),
        t_stat: Some(2.0),
        win_rate: None,
    };
    let portfolio = PortfolioMetrics {
        excess_pnl: 4.5,
        total_excess_return: 0.0,
        ann_excess_return: 0.0,
        ann_raw_return: 0.0,
        ann_excess_vol: None,
        ir: Some(0.8),
        max_drawdown: 0.0,
        max_dd_days: 0,
        calmar: None,
        win_days_ratio: 0.0,
        avg_long_count: 0.0,
        avg_pool_count: 70.0,
        one_sided_turnover: None,
        two_sided_turnover: Some(1.2),
        margin_bps: Some(2.0),
        fitness: Some(0.25),
    };
    let yearly_breakdown = [3.0, 1.0, 1.0, -0.25, -0.25]
        .into_iter()
        .enumerate()
        .map(|(i, excess_pnl)| YearlyMetrics {
            year: 2018 + i as i32,
            trading_days: 200,
            metrics: PortfolioMetrics {
                excess_pnl,
                ..portfolio.clone()
            },
        })
        .collect();
    FactorEvalReport {
        expr_hash: String::new(),
        eval_config_hash: String::new(),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: date,
            end_date: date,
            data_latest_date: date,
            trading_days: 1000,
            warmup_days: 0,
            universe: "000905.SH".into(),
            benchmark: "000905.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
        },
        ic: rank_ic.clone(),
        rank_ic,
        portfolio,
        yearly_breakdown,
        constraints: ConstraintStats {
            limit_up_blocked_ratio: 0.05,
            ..ConstraintStats::default()
        },
        quantiles: Some(QuantileSummary {
            buckets: std::array::from_fn(|_| QuantileBucketMetrics {
                label: String::new(),
                ann_excess_return: 0.0,
                ir: None,
            }),
            top_bottom_spread_ann: 0.0,
            monotonicity_corr: Some(0.70),
        }),
        daily: vec![],
        ic_series: vec![],
    }
}

#[test]
fn quality_gate_includes_the_threshold_for_every_metric() {
    let verdict = evaluate_quality_gate(&boundary_report(), 100.0, &QualityGateConfig::default());
    assert!(verdict.passed);
    assert!(verdict.failures.is_empty());
    assert_eq!(verdict.coverage_ratio.to_bits(), 0.70_f64.to_bits());
    assert_eq!(verdict.positive_period_ratio.to_bits(), 0.60_f64.to_bits());
    assert_eq!(
        verdict.max_single_period_share.to_bits(),
        0.60_f64.to_bits()
    );
}

#[test]
fn signal_screen_matches_only_the_full_gates_necessary_conditions() {
    let cfg = QualityGateConfig::default();
    let base = boundary_report();
    for k in 0..11 {
        let mut report = base.clone();
        let mut universe = 100.;
        match k {
            0 => {}
            1 => report.portfolio.avg_pool_count = report.portfolio.avg_pool_count.next_down(),
            2 => report.rank_ic.periods -= 1,
            3 => report.rank_ic.mean = Some(cfg.min_rank_ic_mean.next_down()),
            4 => report.rank_ic.annualized_ir = Some(cfg.min_rank_ic_ann_ir.next_down()),
            5 => report.rank_ic.t_stat = Some(cfg.min_rank_ic_t_stat.next_down()),
            6 => universe = f64::NAN,
            7 => universe = 0.,
            8 => report.rank_ic.mean = None,
            9 => report.rank_ic.annualized_ir = Some(f64::INFINITY),
            _ => report.portfolio.fitness = None,
        }
        let screened = gate::passes_signal_gate(
            &report.rank_ic,
            report.portfolio.avg_pool_count,
            universe,
            &cfg,
        );
        let verdict = evaluate_quality_gate(&report, universe, &cfg);
        assert_eq!(screened, k == 0 || k == 10, "{k}");
        assert_eq!(verdict.passed, k == 0, "{k}");
    }
}

#[test]
fn quality_gate_reports_each_failed_threshold() {
    use QualityFailure::*;
    type Case = (QualityFailure, fn(&mut FactorEvalReport));
    let cases: [Case; 13] = [
        (LowCoverage, |r| r.portfolio.avg_pool_count = 69.99),
        (InsufficientPeriods, |r| r.rank_ic.periods = 199),
        (HighExecutionFriction, |r| {
            r.constraints.limit_up_blocked_ratio = 0.0501
        }),
        (WeakRankIc, |r| r.rank_ic.mean = Some(0.0149)),
        (LowRankIcIr, |r| r.rank_ic.annualized_ir = Some(0.999)),
        (LowRankIcTStat, |r| r.rank_ic.t_stat = Some(1.999)),
        (PoorMonotonicity, |r| {
            r.quantiles.as_mut().unwrap().monotonicity_corr = Some(0.699)
        }),
        (LowPortfolioIr, |r| r.portfolio.ir = Some(0.799)),
        (LowFitness, |r| r.portfolio.fitness = Some(0.249)),
        (LowTurnoverMargin, |r| r.portfolio.margin_bps = Some(1.999)),
        (HighTurnover, |r| {
            r.portfolio.two_sided_turnover = Some(1.201)
        }),
        (UnstablePeriods, |r| {
            r.yearly_breakdown[0].metrics.excess_pnl = 1.0;
            r.yearly_breakdown[2].metrics.excess_pnl = 0.0;
        }),
        (SinglePeriodConcentration, |r| {
            r.yearly_breakdown[0].metrics.excess_pnl = 3.001
        }),
    ];
    for (failure, change) in cases {
        let mut report = boundary_report();
        change(&mut report);
        let verdict = evaluate_quality_gate(&report, 100.0, &QualityGateConfig::default());
        assert!(!verdict.passed, "{failure:?}");
        assert_eq!(verdict.failures, [failure]);
    }
}

#[test]
fn quality_gate_handles_missing_and_nonfinite_data() {
    use QualityFailure::*;
    let mut report = boundary_report();
    report.rank_ic.mean = Some(f64::NAN);
    report.portfolio.fitness = Some(f64::INFINITY);
    report.portfolio.two_sided_turnover = None;
    report.quantiles = None;
    report.yearly_breakdown.clear();
    let mut cfg = QualityGateConfig::default();
    let verdict = evaluate_quality_gate(&report, 0.0, &cfg);
    assert_eq!(
        verdict.failures,
        [
            LowCoverage,
            WeakRankIc,
            PoorMonotonicity,
            LowFitness,
            HighTurnover,
            UnstablePeriods,
            SinglePeriodConcentration,
        ]
    );
    assert_eq!(verdict.coverage_ratio.to_bits(), 0.0_f64.to_bits());
    cfg.max_two_sided_turnover = None;
    let verdict = evaluate_quality_gate(&report, 100.0, &cfg);
    assert!(!verdict.failures.contains(&HighTurnover));
}

#[test]
fn flip_sign_requires_a_negative_ic_at_or_beyond_the_cutoff() {
    let mut report = boundary_report();
    let mut cfg = QualityGateConfig::default();
    for (mean, expected) in [
        (Some(-0.016), true),
        (Some(-0.015), true),
        (Some(-0.014), false),
        (Some(0.015), false),
        (None, false),
        (Some(f64::NEG_INFINITY), false),
    ] {
        report.rank_ic.mean = mean;
        assert_eq!(should_flip_sign(&report, &cfg), expected);
    }
    report.rank_ic.mean = Some(-0.015);
    cfg.auto_flip_sign = false;
    assert!(!should_flip_sign(&report, &cfg));
}

#[test]
fn negate_toml_keeps_params_and_ordered_steps() {
    let before = FactorSpec::parse_toml(FORMULA).unwrap();
    let after = FactorSpec::parse_toml(&negate_factor_toml(FORMULA).unwrap()).unwrap();
    assert_eq!(after.default_params, before.default_params);
    assert_eq!(after.effective_params, before.effective_params);
    assert_eq!(after.steps.len(), before.steps.len());
    assert_eq!(after.steps[0], before.steps[0]);
    assert_eq!(after.steps[1].name, "output");
    assert_eq!(after.steps[1].raw_expr, "-(prev - open)");
    assert!(matches!(
        after.steps[1].expr.kind,
        ExprKind::Call { op: Op::Neg, .. }
    ));
    for invalid in [
        "[steps]",
        "[steps]\noutput = 1",
        "[steps]\noutput = 'unknown'",
    ] {
        assert!(negate_factor_toml(invalid).is_err());
    }
}

#[test]
fn replacement_needs_opt_in_and_both_inclusive_thresholds() {
    let mut report = boundary_report();
    report.portfolio.fitness = Some(1.2);
    report.portfolio.two_sided_turnover = Some(1.1);
    let mut cfg = DedupGateConfig::default();
    assert!(!should_replace_existing(
        &report,
        Some(1.0),
        Some(1.0),
        &cfg
    ));
    cfg.allow_replace = true;
    assert!(should_replace_existing(&report, Some(1.0), Some(1.0), &cfg));
    for (fitness, turnover) in [
        (None, Some(1.0)),
        (Some(1.0), None),
        (Some(f64::NAN), Some(1.0)),
        (Some(0.0), Some(1.0)),
        (Some(-1.0), Some(1.0)),
        (Some(1.01), Some(1.0)),
        (Some(1.0), Some(0.99)),
    ] {
        assert!(!should_replace_existing(&report, fitness, turnover, &cfg));
    }
    report.portfolio.fitness = None;
    assert!(!should_replace_existing(
        &report,
        Some(1.0),
        Some(1.0),
        &cfg
    ));
    report.portfolio.fitness = Some(1.2);
    report.portfolio.two_sided_turnover = Some(f64::INFINITY);
    assert!(!should_replace_existing(
        &report,
        Some(1.0),
        Some(1.0),
        &cfg
    ));
}

#[test]
fn inline_keys_do_not_change_resume_hash_or_require_an_environment_variable() {
    let old = MineConfig::parse_toml(CONFIG).unwrap();
    let mut injected = old.clone();
    injected.llm.api_key = Some("offline-test-key".into());
    assert_eq!(injected.config_hash(), old.config_hash());
    let raw = CONFIG.replace("[llm]", "[llm]\napi_key = 'changed-key'");
    let inline = MineConfig::parse_toml(&raw).unwrap();
    assert_eq!(inline.config_hash(), old.config_hash());
    assert_eq!(inline.llm.api_key.as_deref(), Some("changed-key"));
    assert!(OpenAiCompatClient::from_config(inline.llm).is_ok());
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

struct MiningFixture {
    dir: PathBuf,
    data: DataStore,
    store: FactorStore,
}

impl MiningFixture {
    fn new() -> Self {
        use qsuite_core::*;

        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-llm-wave-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let data = DataStore::new(dir.join("data"));
        let store = FactorStore::new(dir.join("factors.db"));
        seed_study(&store, "default");
        let fixture = Self { dir, data, store };
        let start = "1990-12-19".parse().unwrap();
        let dates: Vec<TradeDate> = (1..=24)
            .map(|day| format!("2024-01-{day:02}").parse().unwrap())
            .collect();
        let calendar = std::iter::once(start)
            .chain(dates.iter().copied())
            .collect();
        fixture
            .data
            .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
            .unwrap();
        let index_id = "000300.SH".parse().unwrap();
        let mut securities =
            vec![SecurityInfo::index(index_id, "Mock index", start, None).unwrap()];
        let mut bars = Vec::new();
        let mut members = Vec::new();
        for stock in 0..10 {
            let code = format!("60000{stock}.SH");
            let security_id = code.parse().unwrap();
            securities.push(
                SecurityInfo::stock(
                    security_id,
                    infer_stock_board(security_id).unwrap(),
                    &code,
                    "2010-01-04".parse().unwrap(),
                    None,
                )
                .unwrap(),
            );
            members.push(IndexConstituent {
                index_id,
                security_id,
                in_date: dates[0],
                out_date: None,
            });
            let price = |day: usize| {
                let cents =
                    10_000 + 100 * stock + day * (3 + 6 * stock) + (day * (stock + 1) + stock) % 13;
                format!("{}.{:02}", cents / 100, cents % 100)
                    .parse::<Decimal>()
                    .unwrap()
            };
            for (day, &trade_date) in dates.iter().enumerate() {
                let close = price(day + 1);
                bars.push(DailyBar {
                    security_id,
                    trade_date,
                    open: close,
                    high: close,
                    low: close,
                    close,
                    pre_close: price(day),
                    volume: (10_000 + 100 * stock + (day * (stock + 2)) % 19) as i64,
                    amount: "1000000".parse().unwrap(),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        securities.sort_by_key(|security| security.security_id);
        fixture.data.publish_security_info(&securities).unwrap();
        let index_price = "3000".parse().unwrap();
        let index_bars: Vec<_> = dates
            .iter()
            .map(|&trade_date| IndexDailyBar {
                index_id,
                trade_date,
                open: index_price,
                high: index_price,
                low: index_price,
                close: index_price,
                pre_close: index_price,
                volume: 1000,
                amount: "3000000".parse().unwrap(),
            })
            .collect();
        fixture
            .data
            .publish_index_tables(&index_bars, &members)
            .unwrap();
        fixture
            .data
            .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
            .unwrap();
        fixture
    }
}

impl Drop for MiningFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn negated_signal_reuse_matches_factor_evaluation_bit_for_bit() {
    use qsuite_eval::{EvalConfig, EvalContext};

    let fixture = MiningFixture::new();
    let mut config = EvalConfig::new("2024-01-05".parse().unwrap());
    config.neutralize = Some(NeutralizeMode::Market);
    config.param_overrides = vec![("window".into(), "3".into())];
    config.quantiles = true;
    let mut engine = qsuite_data_engine::DataEngine::new(fixture.data.clone());
    let ctx = EvalContext::prepare(
        &mut engine,
        &config,
        3,
        [qsuite_factor::BuiltinField::AdjClose]
            .into_iter()
            .collect(),
    )
    .unwrap();
    let source = "[params]\nwindow = 2\n[steps]\noutput = 'ts_delta(close, window)'";
    let spec = FactorSpec::parse_toml(source).unwrap();
    let negated = FactorSpec::parse_toml(&negate_factor_toml(source).unwrap()).unwrap();
    let (original, mut signal) = ctx.evaluate_with_signal(&spec, &config).unwrap();
    for value in &mut signal {
        *value = f64::from_bits(value.to_bits() ^ (-0.0_f64).to_bits());
    }

    let reused = ctx
        .evaluate_signal_for_spec(&negated, &signal, &config)
        .unwrap();
    let reevaluated = ctx.evaluate(&negated, &config).unwrap();
    assert_ne!(reused.expr_hash, original.expr_hash);
    assert_eq!(reused.config.warmup_days, 3);
    assert_eq!(reused.param_overrides_json, r#"{"window":3}"#);
    assert!(!reused.daily.is_empty());
    assert!(!reused.ic_series.is_empty());
    assert_eq!(
        serde_json::to_vec(&reused).unwrap(),
        serde_json::to_vec(&reevaluated).unwrap(),
    );
}

const WAVE_CONFIG: &str = r#"
[llm]
model = "mock"
endpoint = "http://localhost"
library_sample_limit = 1
max_repairs = 0

[eval]
start_date = "2024-01-05"
universe = "all-stock"
neutralize = "none"
truncation = 0.25

[quality_gate]
auto_flip_sign = false
min_ic_periods = 3
min_rank_ic_mean = 0.1
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0

[dedup_gate]
max_abs_rank_corr = 0.8
"#;

fn mining_provider(cfg: &MineConfig, batches: &[&[&str]]) -> MockProvider {
    let mut provider = MockProvider::new(batches.iter().map(|expressions| {
        let candidates: Vec<_> = expressions
            .iter()
            .map(|expr_toml| json!({"expr_toml": expr_toml, "hypothesis": "mock", "parent_refs": []}))
            .collect();
        Ok(CompletionResponse {
            content: json!({"candidates": candidates}).to_string(),
            reasoning_content: None,
            usage: usage(12, 3),
        })
    }));
    provider.system_prompt = Some(build_system_prompt(
        &cfg.llm,
        &cfg.complexity_gate,
        &cfg.window_probe,
        &cfg.eval.universe,
    ));
    provider
}

#[test]
fn new_mining_run_uses_avoid_list_without_replaying_feedback() {
    let fixture = MiningFixture::new();
    let mut config = MineConfig::parse_toml(WAVE_CONFIG).unwrap();
    config.budget.max_rounds = 1;
    let rejected = "[steps]\noutput = '-to_raw_number(volume)'";
    let first_provider = mining_provider(&config, &[&[rejected]]);
    let second_provider = mining_provider(&config, &[&[rejected]]);
    let mut miner = MineOrchestrator::new(
        qsuite_data_engine::DataEngine::new(fixture.data.clone()),
        &fixture.store,
        config,
        WAVE_CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    );
    let first = miner.run(&first_provider, None, None).unwrap();
    let attempts = fixture.store.list_mining_attempts(first.run_id).unwrap();
    assert_eq!(attempts[0].outcome, MiningOutcome::QualityFailed);

    let (_, dry_run) = miner.build_dry_run_prompt().unwrap();
    assert!(dry_run.contains("Previously rejected or frequently duplicated expressions"));
    let second = miner.run(&second_provider, None, None).unwrap();
    assert_ne!(second.run_id, first.run_id);
    assert_eq!(second.rounds_completed, 1);
    let prompts = second_provider.prompts.borrow();
    let prompt = &prompts[0];
    let (opening, avoid) = prompt.split_once(
        "\n\nPreviously rejected or frequently duplicated expressions (do NOT repeat these or trivial parameter tweaks):\n",
    ).unwrap();
    assert!(opening.contains("Library coverage stats"));
    assert!(!prompt.contains("Round 1 evaluation results"));
    let avoid = serde_json::from_str::<Vec<SanitizedAvoidEntry>>(avoid).unwrap();
    assert_eq!(avoid.len(), 1);
    assert_eq!(avoid[0].reason, "quality_failed");
    assert!(avoid[0].expr_preview.contains("-to_raw_number(volume)"));
    assert_eq!(avoid[0].repeat_count, 0);
    for private in [
        "coverage_ratio",
        "rank_ic_mean",
        "2024-01-05",
        "000300.SH",
        "status_note",
    ] {
        assert!(!prompt.contains(private), "leaked {private}");
    }
}

#[test]
fn legacy_gate_aliases_serialize_and_hash_as_canonical_sections() {
    let legacy = MineConfig::parse_toml(&format!(
        "{CONFIG}[gate0_complexity]\nmax_ast_nodes = 33\n[gate1_quality]\nmin_ir = 2.5\n[gate2_dedup]\nsample_days = 45"
    ))
    .unwrap();
    let canonical = MineConfig::parse_toml(&format!(
        "{CONFIG}[complexity_gate]\nmax_ast_nodes = 33\n[quality_gate]\nmin_ir = 2.5\n[dedup_gate]\nsample_days = 45"
    ))
    .unwrap();
    let json = serde_json::to_value(&legacy).unwrap();
    assert_eq!(json["complexity_gate"]["max_ast_nodes"], 33);
    assert_eq!(json["quality_gate"]["min_ir"], 2.5);
    assert_eq!(json["dedup_gate"]["sample_days"], 45);
    assert_eq!(legacy.config_hash(), canonical.config_hash());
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
fn window_probe_config_validation_and_legacy_hash() {
    use sha2::{Digest, Sha256};
    let parse = |opts: &str| MineConfig::parse_toml(&format!("{CONFIG}\n[window_probe]\n{opts}"));
    let cfg = MineConfig::parse_toml(CONFIG).unwrap();
    let mut legacy = serde_json::to_value(&cfg).unwrap();
    legacy.as_object_mut().unwrap().remove("window_probe");
    let llm = legacy["llm"].as_object_mut().unwrap();
    llm.remove("api_key");
    llm.remove("rejected_avoid_limit");
    llm.remove("crowded_library_limit");
    legacy.sort_all_objects();
    assert_eq!(
        cfg.config_hash(),
        format!("{:x}", Sha256::digest(legacy.to_string()))
    );
    assert_eq!(
        parse("enabled=true\ngrid=[5,20,60,120,250]\nrequire_neighbor_support=true")
            .unwrap()
            .config_hash(),
        cfg.config_hash()
    );
    assert_ne!(
        parse("enabled=false\ngrid=[]").unwrap().config_hash(),
        cfg.config_hash()
    );
    for opts in [
        "grid=[]",
        "grid=[0]",
        "grid=[253]",
        "enabled=false\ngrid=[-1]",
        "enabled=false\ngrid=[253]",
    ] {
        assert!(parse(opts).is_err(), "{opts}");
    }
    assert_eq!(
        parse("grid=[252,5,1,5]")
            .unwrap()
            .window_probe
            .normalized_grid(),
        [1, 5, 252]
    );
}

#[test]
fn window_probe_identifies_only_exclusive_window_uses() {
    let find = |params: &str, steps: &str| {
        find_primary_window_param(
            &FactorSpec::parse_toml(&format!("[params]\n{params}\n[steps]\n{steps}")).unwrap(),
        )
    };
    let win = Some(PrimaryWindowParam {
        name: "win".into(),
        default_value: 5,
    });
    assert_eq!(
        find("win=5", "output='ts_mean(ts_ret(close,win),win)'"),
        win
    );
    assert_eq!(
        find(
            "short_win=5\nlong_win=20",
            "output='ts_mean(close,short_win) / ts_mean(close,long_win)'"
        ),
        None
    );
    assert_eq!(find("", "output='ts_ret(close,5)'"), None);
    assert_eq!(
        find("win=5", "ret='ts_ret(close,win)'\noutput='ret * win'"),
        None
    );
    assert_eq!(find("win=5\nm=2", "output='ts_sma(close,win,m)'"), win);
    assert_eq!(find("win=5", "output='ts_sma(close,win,win)'"), None);
}

#[test]
fn window_probe_rewrites_only_integer_span_before_negation() {
    let raw = "[params]\nwin  = 5 # days\nweight = 0.5\n[steps]\nz = 'ts_ret(close,win)'\na = 'z * weight'\noutput = 'a'\n";
    let updated = replace_int_param_toml(raw, "win", 20).unwrap();
    assert_eq!(updated, raw.replace("5 #", "20 #"));
    let negated = negate_factor_toml(&updated).unwrap();
    let spec = FactorSpec::parse_toml(&negated).unwrap();
    assert_eq!(
        spec.steps
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        ["z", "a", "output"]
    );
    assert_eq!(find_primary_window_param(&spec).unwrap().default_value, 20);
    assert!(replace_int_param_toml(raw, "weight", 1).is_err());
    assert!(replace_int_param_toml(raw, "missing", 1).is_err());
}

#[test]
fn window_probe_trigger_excludes_data_failures_and_weak_signals() {
    let cfg = QualityGateConfig::default();
    let probe = WindowProbeConfig::default();
    let mut report = boundary_report();
    let mut verdict = evaluate_quality_gate(&report, report.portfolio.avg_pool_count, &cfg);
    assert!(!should_trigger_window_probe(
        &verdict, &report, &cfg, &probe
    ));
    verdict.passed = false;
    report.rank_ic.mean = Some(-0.0075);
    verdict.failures = vec![QualityFailure::WeakRankIc];
    assert!(should_trigger_window_probe(&verdict, &report, &cfg, &probe));
    for reason in [
        QualityFailure::LowCoverage,
        QualityFailure::InsufficientPeriods,
        QualityFailure::HighExecutionFriction,
    ] {
        verdict.failures.push(reason);
        assert!(!should_trigger_window_probe(
            &verdict, &report, &cfg, &probe
        ));
        verdict.failures.pop();
    }
    report.rank_ic.mean = Some(0.0074);
    assert!(!should_trigger_window_probe(
        &verdict, &report, &cfg, &probe
    ));
}

#[test]
fn window_probe_requires_local_raw_sign_support_and_breaks_ties() {
    let sample = |window, raw_rank_ic_mean, passed, fitness, two_sided_turnover| ProbeSample {
        window,
        raw_rank_ic_mean,
        passed,
        fitness,
        two_sided_turnover,
    };
    let select = |samples: &[ProbeSample], require_neighbor_support| {
        select_best_probe_window(
            samples,
            5,
            &QualityGateConfig::default(),
            &WindowProbeConfig {
                require_neighbor_support,
                ..Default::default()
            },
        )
    };
    let mut samples = [
        sample(60, -0.03, true, 1.0, 0.3),
        sample(5, 0.02, false, 3.0, 0.1),
        sample(120, -0.001, false, 2.0, 0.2),
        sample(20, 0.04, false, 0.0, 0.0),
    ];
    assert_eq!(select(&samples, true), None);
    assert_eq!(select(&samples, false), Some(60));
    samples[2].raw_rank_ic_mean = -0.02;
    assert_eq!(select(&samples, true), Some(60));
    samples[2].passed = true;
    assert_eq!(select(&samples, true), Some(120));
    samples[0].fitness = 2.0;
    assert_eq!(select(&samples, true), Some(120));
    samples[0].two_sided_turnover = 0.2;
    assert_eq!(select(&samples, true), Some(60));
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

#[test]
fn legacy_correlation_labels_remain_readable() {
    for label in ["low", "medium"] {
        let outcome = json!({"kind":"too_correlated","details":{"conflict_expr_preview":"close","correlation":label}});
        let decoded: SanitizedOutcome = serde_json::from_value(outcome.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), outcome);
    }
}

#[test]
fn universe_controls_etf_share_and_sparse_note() {
    let mut record = factor_record(1, FactorStatus::Accepted);
    record.expr_toml = "[steps]\noutput = 'etf_share'".into();
    for (universe, etf) in [("all-stock", false), ("all-etf", true), (" All-ETF ", true)] {
        let system = build_system_prompt(
            &LlmConfig::default(),
            &ComplexityGateConfig::default(),
            &WindowProbeConfig::default(),
            universe,
        );
        assert_eq!(system.contains("etf_share"), etf);
        assert_eq!(system.contains("- Sparse cross-sections:"), !etf);
        assert_eq!(system.contains("- Periodic step-functions:"), !etf);
        assert!(system.contains("- Monotonicity traps (poor_monotonicity):"));
        assert!(system.contains("There is no ts_sum operator"));
        assert!(system.contains("low_portfolio_ir, low_fitness, low_turnover_margin"));
        assert!(!system.contains("WeakRankIc"));
        let stats =
            LibraryCoverageStats::build_for_universe(std::slice::from_ref(&record), true, universe);
        assert_eq!(
            stats.field_usage.get("etf_share").copied(),
            etf.then_some(1)
        );
    }
}

#[test]
fn opening_lists_use_one_json_line_per_preview() {
    let crowded = ["open", "close"].map(|expr| SanitizedCrowdedEntry {
        expr_preview: expr.into(),
        blocked_count: 3,
    });
    let avoid = ["high", "low"].map(|expr| SanitizedAvoidEntry {
        expr_preview: expr.into(),
        reason: "rejected".into(),
        repeat_count: 2,
    });
    let prompt = build_opening_user_prompt(
        2,
        None,
        &LibraryCoverageStats::build(&[], true),
        &crowded,
        &avoid,
    );
    let (_, lists) = prompt
        .split_once("steer clear of these signal mechanisms):\n")
        .unwrap();
    let (first,second)=lists.split_once("\n\nPreviously rejected or frequently duplicated expressions (do NOT repeat these or trivial parameter tweaks):\n").unwrap();
    assert_eq!(
        first,
        format!(
            "[\n{},\n{}\n]",
            serde_json::to_string(&crowded[0]).unwrap(),
            serde_json::to_string(&crowded[1]).unwrap()
        )
    );
    assert_eq!(
        second,
        format!(
            "[\n{},\n{}\n]",
            serde_json::to_string(&avoid[0]).unwrap(),
            serde_json::to_string(&avoid[1]).unwrap()
        )
    );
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

fn seed_study(store: &FactorStore, name: &str) -> qsuite_factor_store::StudyRecord {
    use qsuite_factor_store::*;
    store
        .create_study(CreateStudyInput {
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorMining,
                segment_seq: 1,
            }],
        })
        .unwrap()
}

#[test]
fn benchmark_changes_config_hash_and_rejects_invalid_ids() {
    let mut config = MineConfig::parse_toml(CONFIG).unwrap();
    let hash = config.config_hash();
    config.eval.benchmark = Some("000300.SH".into());
    assert_ne!(hash, config.config_hash());
    assert_eq!(
        config.eval.to_eval_config().unwrap().benchmark,
        Some("000300.SH".parse().unwrap())
    );
    config.eval.benchmark = Some("invalid".into());
    assert!(
        matches!(config.validate(), Err(LlmError::Config(msg)) if msg.starts_with("eval.benchmark:"))
    );
}
