use std::{
    cell::RefCell,
    collections::{BTreeMap, HashSet, VecDeque},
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
use qsuite_factor_store::{
    CreateFactorInput, FactorRecord, FactorSource, FactorStatus, FactorStore, MiningOutcome,
    UpdateStatusInput,
};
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
    assert_eq!(eval.universe.to_string(), "000500.SH");
    assert_eq!(eval.neutralize, Some(NeutralizeMode::Sector));
    assert_eq!(eval.exec_price, ExecPriceMode::Open);
    assert!(eval.quantiles && eval.param_overrides.is_empty());
    assert_eq!(eval.ic_horizon, 1);
    assert_eq!(cfg.llm.api_key_env, "QSUITE_DEEPSEEK_APIKEY");
    assert_eq!(cfg.llm.max_tokens, None);
    assert_eq!(cfg.llm.rejected_avoid_limit, 20);
    assert_eq!(cfg.gate0_complexity.max_ast_nodes, 64);
    let quality = cfg.gate1_quality;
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
    assert_eq!(cfg.gate2_dedup.sample_days, 60);
    assert_eq!(cfg.budget.max_total_tokens, 500_000);
}

#[test]
fn config_hash_is_stable_across_toml_order_and_explicit_defaults() {
    let cfg = MineConfig::parse_toml(CONFIG).unwrap();
    let reordered = MineConfig::parse_toml(
        r#"
[eval]
start_date = "2018-01-01"
universe = "000500.SH"
[gate1_quality]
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
        "[gate0_complexity]\nmax_ast_depth = 0",
        "[gate1_quality]\nmin_coverage_ratio = 1.01",
        "[gate1_quality]\nmin_rank_ic_t_stat = nan",
        "[gate1_quality]\nmax_two_sided_turnover = -0.01",
        "[gate2_dedup]\ncoarse_margin = 0.9",
        "[gate2_dedup]\nsample_days = 0",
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
        {"hypothesis": "Variant", "expr_toml": FORMULA, "parent_refs": ["F001"]},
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
        assert_eq!(candidates[1].parent_refs, ["F001"]);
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
fn repair_responses_require_nonempty_expr_toml() {
    let json = serde_json::json!({"expr_toml": FORMULA});
    for raw in [
        json.to_string(),
        format!("```json\n{json}\n```"),
        format!("Repaired formula: {json}\nEnd of response."),
    ] {
        assert_eq!(parse_repair_response(&raw).unwrap(), FORMULA);
    }
    for raw in [
        r#"{"expr_toml": "#,
        r#"{"expr_toml":7}"#,
        r#"{"expr_toml":" \t "}"#,
        r#"["not an object"]"#,
        "{}",
    ] {
        assert!(matches!(
            parse_repair_response(raw),
            Err(LlmError::Parse(_))
        ));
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
            .expect("unexpected repair call")
    }
}

const BROKEN_SYNTAX: &str = "[steps";
const BROKEN_TYPE: &str = "[steps]\noutput = 'ts_delay(close, open)'";

fn usage(prompt_tokens: u64, completion_tokens: u64) -> TokenUsage {
    TokenUsage {
        prompt_tokens,
        cached_tokens: 0,
        prompt_cache_miss_tokens: None,
        completion_tokens,
    }
}

fn repair_reply(expr_toml: &str, usage: TokenUsage) -> CompletionResponse {
    CompletionResponse {
        content: serde_json::json!({"expr_toml": expr_toml}).to_string(),
        usage,
    }
}

#[test]
fn valid_candidate_does_not_call_provider() {
    let provider = MockProvider::default();
    let result = check_with_auto_repair(&provider, "system prompt", FORMULA, 2).unwrap();
    assert_eq!(result.spec, FactorSpec::parse_toml(FORMULA).unwrap());
    assert_eq!(result.checked.spec, result.spec);
    assert_eq!(result.expr_toml, FORMULA);
    assert_eq!(result.repair_count, 0);
    assert_eq!(result.usage, TokenUsage::default());
}

#[test]
fn syntax_and_type_errors_can_be_repaired() {
    for broken in [BROKEN_SYNTAX, BROKEN_TYPE] {
        let provider = MockProvider::new([Ok(repair_reply(FORMULA, usage(7, 3)))]);
        let result = check_with_auto_repair(&provider, "system prompt", broken, 1).unwrap();
        assert_eq!(result.expr_toml, FORMULA);
        assert_eq!(result.repair_count, 1);
        assert_eq!(result.usage, usage(7, 3));
        assert_eq!(result.usage.total(), 10);
        let prompts = provider.prompts.borrow();
        let (_, input) = prompts[0].split_once('\n').unwrap();
        let input: serde_json::Value = serde_json::from_str(input).unwrap();
        assert_eq!(input["expr_toml"], broken);
        assert!(
            input["error"]
                .as_str()
                .is_some_and(|error| !error.is_empty())
        );
    }
}

#[test]
fn exhausted_repairs_report_final_error_and_total_usage() {
    let provider = MockProvider::new([
        Ok(repair_reply(BROKEN_SYNTAX, usage(7, 3))),
        Ok(repair_reply(BROKEN_TYPE, usage(11, 5))),
    ]);
    let result = check_with_auto_repair(&provider, "system prompt", BROKEN_TYPE, 2);
    let Err(CheckOrRepairFailure::TypeError {
        message,
        repair_count,
        usage: tokens,
    }) = result
    else {
        panic!("expected final type error, got {result:?}");
    };
    assert!(!message.is_empty());
    assert_eq!(repair_count, 2);
    assert_eq!(tokens, usage(18, 8));
    let prompts = provider.prompts.borrow();
    let (_, input) = prompts[1].split_once('\n').unwrap();
    let input: serde_json::Value = serde_json::from_str(input).unwrap();
    assert_eq!(input["expr_toml"], BROKEN_SYNTAX);

    let result =
        check_with_auto_repair(&MockProvider::default(), "system prompt", BROKEN_SYNTAX, 0);
    assert!(matches!(
        result,
        Err(CheckOrRepairFailure::ParseError {
            repair_count: 0,
            usage: TokenUsage {
                prompt_tokens: 0,
                completion_tokens: 0,
                cached_tokens: 0,
                prompt_cache_miss_tokens: None,
            },
            ..
        })
    ));
}

#[test]
fn unsuccessful_repair_keeps_previous_count_and_accounts_for_received_tokens() {
    let provider = MockProvider::new([
        Ok(repair_reply(BROKEN_TYPE, usage(7, 3))),
        Ok(CompletionResponse {
            content: "no JSON object".into(),
            usage: usage(11, 5),
        }),
    ]);
    let result = check_with_auto_repair(&provider, "system prompt", BROKEN_SYNTAX, 3);
    let Err(CheckOrRepairFailure::ParseError {
        repair_count,
        usage: tokens,
        ..
    }) = result
    else {
        panic!("expected repair response parse error, got {result:?}");
    };
    assert_eq!(repair_count, 1);
    assert_eq!(tokens, usage(18, 8));
    assert_eq!(provider.prompts.borrow().len(), 2);

    let provider = MockProvider::new([
        Ok(repair_reply(BROKEN_TYPE, usage(7, 3))),
        Err(LlmError::Http("unavailable".into())),
    ]);
    let result = check_with_auto_repair(&provider, "system prompt", BROKEN_SYNTAX, 3);
    let Err(CheckOrRepairFailure::TypeError {
        message,
        repair_count,
        usage: tokens,
    }) = result
    else {
        panic!("expected type error with repair request failure, got {result:?}");
    };
    assert!(message.contains("unavailable"));
    assert_eq!(repair_count, 1);
    assert_eq!(tokens, usage(7, 3));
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
        status,
        status_note: Some("private-status-note".into()),
        source: FactorSource::Manual,
        created_at: "2018-01-01".into(),
        updated_at: "2019-02-03".into(),
        parent_ids: vec![739_102],
    }
}

fn failed_gate1(coverage_ratio: f64, positive_period_ratio: f64) -> Gate1Verdict {
    Gate1Verdict {
        passed: false,
        coverage_ratio,
        positive_period_ratio,
        max_single_period_share: 0.7654321,
        failures: vec![Gate1Failure::WeakRankIc],
    }
}

#[test]
fn prompts_expose_only_anonymized_library_and_feedback() {
    let cfg = LlmConfig {
        endpoint: "/Volumes/TI600".into(),
        model: "csi1000_small_cap".into(),
        ..LlmConfig::default()
    };
    let library = AnonymizedLibrary::build(&[factor_record(864_209, FactorStatus::Accepted)], 1);
    let feedback = SanitizedFeedback {
        round: 1,
        items: vec![
            SanitizedAttemptFeedback::from_gate1(
                FORMULA.into(),
                &failed_gate1(0.9123456, 0.6123456),
            ),
            SanitizedAttemptFeedback::from_gate2_dup(
                FORMULA.into(),
                Some("F001".into()),
                0.8734567,
            ),
        ],
    };
    let prompts = PromptBundle {
        system: build_system_prompt(&cfg, &Gate0Config::default()),
        user: build_user_prompt(3, &library, std::slice::from_ref(&feedback)),
    };
    for prompt in [&prompts.system, &prompts.user] {
        for forbidden in [
            "csi1000_small_cap",
            "000300.SH",
            "2018-01-01",
            "/Volumes/TI600",
            "沪深300",
            "涨跌停",
            "limit_up",
            "limit_down",
            "has_price_limit",
            "is_st",
            "China",
            "A-share",
            "CSI300",
            "CSI500",
            "CSI1000",
            "中证",
            "申万",
            "ST",
            "2019-02-03",
            "864209",
            "739102",
            "private-expression-hash",
            "private-status-note",
            "0.9123456",
            "0.6123456",
            "0.7654321",
            "0.8734567",
        ] {
            assert!(!prompt.contains(forbidden), "leaked {forbidden:?}");
        }
    }
    let (library_json, feedback_json) = prompts
        .user
        .split_once("\n\nRecent feedback (JSON):\n")
        .unwrap();
    assert!(library_json.contains("Propose 3 diverse, novel candidate factors"));
    let (_, entries) = library_json.split_once(":\n").unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(entries).unwrap(),
        serde_json::json!([{"alias": "F001", "expr_toml": FORMULA}]),
    );
    assert_eq!(
        serde_json::from_str::<Vec<SanitizedFeedback>>(feedback_json).unwrap(),
        vec![feedback]
    );
    let empty_prompt = build_user_prompt(1, &AnonymizedLibrary::default(), &[]);
    assert!(empty_prompt.ends_with("\n[]"));
    assert!(!empty_prompt.contains("feedback"));
}

#[test]
fn aliases_resolve_in_both_directions_and_limit_counts_unique_accepted_records() {
    let first = factor_record(42, FactorStatus::Accepted);
    let records = [
        factor_record(1, FactorStatus::Rejected),
        first.clone(),
        first,
        factor_record(19, FactorStatus::Accepted),
        factor_record(83, FactorStatus::Accepted),
    ];
    let library = AnonymizedLibrary::build(&records, 2);
    assert_eq!(library.entries().len(), 2);
    for (index, (alias, id)) in [("F001", 42), ("F002", 19)].into_iter().enumerate() {
        assert_eq!(library.resolve_alias(alias), Some(id));
        assert_eq!(library.alias_for_id(id), Some(alias));
        assert_eq!(library.entries()[index].alias, alias);
    }
    assert_eq!(library.resolve_alias("F003"), None);
    assert_eq!(library.alias_for_id(1), None);
    assert_eq!(library.alias_for_id(83), None);
    assert!(AnonymizedLibrary::build(&records, 0).entries().is_empty());
}

#[test]
fn sampled_library_keeps_pins_and_recent_factors_and_rotates_the_rest() {
    let mut records: Vec<_> = (1..=30)
        .rev()
        .map(|id| factor_record(id, FactorStatus::Accepted))
        .collect();
    records.push(factor_record(2, FactorStatus::Accepted));
    records.push(factor_record(31, FactorStatus::Rejected));
    let sample = |seed| {
        let library = AnonymizedLibrary::build_sampled(&records, 8, &[2, 2, 31, 99], seed);
        library
            .entries()
            .iter()
            .map(|entry| library.resolve_alias(&entry.alias).unwrap())
            .collect::<Vec<_>>()
    };
    let first = sample(Some(17));
    assert_eq!(first.len(), 8);
    assert!(first.is_sorted());
    for id in [2, 29, 30] {
        assert!(first.contains(&id));
    }
    assert_eq!(first, sample(Some(17)));
    assert_ne!(first, sample(Some(18)));
    assert_eq!(sample(None), [2, 24, 25, 26, 27, 28, 29, 30]);
    let all = AnonymizedLibrary::build_sampled(&records, 30, &[2], Some(17));
    assert_eq!(all.resolve_alias("F001"), Some(30));
    assert_eq!(all.resolve_alias("F030"), Some(1));
}

#[test]
fn exploration_hints_rotate_and_reference_only_allowed_fields() {
    let cfg = LlmConfig {
        exclude_market_specific_fields: true,
        ..LlmConfig::default()
    };
    let mut hints = HashSet::new();
    for seed in 0..6 {
        let hint = build_exploration_hint(&cfg, seed).unwrap();
        for field in ["limit_up", "limit_down", "has_price_limit", "is_st"] {
            assert!(!hint.contains(field), "{hint}");
        }
        let (_, fields) = hint
            .strip_suffix('.')
            .unwrap()
            .split_once(" using ")
            .unwrap();
        for name in fields.split(", ") {
            let field = BuiltinField::from_ident(name).unwrap();
            assert!(firewall::allowed_fields(true).any(|allowed| allowed == field));
        }
        assert_eq!(
            build_exploration_hint(&cfg, seed + 6).as_deref(),
            Some(hint.as_str())
        );
        assert!(hints.insert(hint));
    }
}

#[test]
fn system_prompt_lists_supported_fields_functions_and_limits() {
    let mut llm = LlmConfig::default();
    let gate0 = Gate0Config {
        max_ast_nodes: 21,
        max_ast_depth: 7,
        max_params: 4,
    };
    let filtered = build_system_prompt(&llm, &gate0);
    llm.exclude_market_specific_fields = false;
    let unfiltered = build_system_prompt(&llm, &gate0);
    let market_specific = ["limit_up", "limit_down", "has_price_limit", "is_st"];
    let expected_fields = |exclude_market_specific: bool| {
        BuiltinField::ALL
            .iter()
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
    assert!(filtered.contains(
        r#"{"candidates": [{"hypothesis": "...", "expr_toml": "...", "parent_refs": ["F001"]}]}"#
    ));
}

#[test]
fn system_prompt_toml_example_parses_and_type_checks() {
    let gate0 = Gate0Config::default();
    let system = build_system_prompt(&LlmConfig::default(), &gate0);
    let (_, example) = system.split_once("```toml\n").unwrap();
    let (example, _) = example.split_once("\n```").unwrap();
    let spec = FactorSpec::parse_toml(example).unwrap();
    check_factor(&spec).unwrap();
    check_gate0(&spec, &gate0).unwrap();
}

#[test]
fn feedback_buckets_and_truncates_gate_outcomes() {
    let raw = "股".repeat(181);
    for (ratio, expected) in [
        (0.49, "low"),
        (0.65, "medium"),
        (0.95, "high"),
        (f64::NAN, "low"),
    ] {
        let quality =
            SanitizedAttemptFeedback::from_gate1(raw.clone(), &failed_gate1(ratio, ratio));
        assert_eq!(quality.expr_preview, "股".repeat(180));
        assert_eq!(
            quality.outcome,
            SanitizedOutcome::QualityFailed {
                coverage_bucket: expected,
                stability_bucket: expected,
                failures: vec![Gate1Failure::WeakRankIc],
            }
        );
    }
    for (corr, expected) in [(0.69, "low"), (0.70, "medium"), (0.85, "high")] {
        let duplicate = SanitizedAttemptFeedback::from_gate2_dup(raw.clone(), None, corr);
        assert_eq!(duplicate.expr_preview, "股".repeat(180));
        assert_eq!(
            duplicate.outcome,
            SanitizedOutcome::CorrelatedDuplicate {
                conflict_alias: None,
                corr_bucket: expected,
            }
        );
    }
}

#[test]
fn feedback_wire_format_limits_previews_and_rejects_raw_metric_fields() {
    let attempt = SanitizedAttemptFeedback {
        expr_preview: "x".repeat(181),
        outcome: SanitizedOutcome::DuplicateHash,
    };
    let mut json = serde_json::to_value(attempt).unwrap();
    assert_eq!(json["expr_preview"], "x".repeat(180));
    json["expr_preview"] = serde_json::json!("x".repeat(190));
    let decoded: SanitizedAttemptFeedback = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded.expr_preview.len(), 180);
    json["coverage_ratio"] = serde_json::json!(0.8765);
    assert!(serde_json::from_value::<SanitizedAttemptFeedback>(json).is_err());
    for outcome in [
        r#"{"kind":"quality_failed","details":{"coverage_bucket":"0.8765","stability_bucket":"low","failures":[]}}"#,
        r#"{"kind":"correlated_duplicate","details":{"corr_bucket":"high","abs_corr":0.8765}}"#,
        r#"{"kind":"duplicate_hash","expr_hash":"private-hash"}"#,
    ] {
        assert!(
            serde_json::from_str::<SanitizedOutcome>(outcome).is_err(),
            "{outcome}"
        );
    }
}

#[test]
fn repair_prompt_preserves_input_as_json_and_requests_one_formula() {
    let broken = "[steps]\noutput = \"bad(close)\"";
    let error = "unknown function 'bad'\nat byte 0";
    let prompt = build_repair_prompt(broken, error);
    let (instruction, payload) = prompt.split_once('\n').unwrap();
    assert!(instruction.contains(r#"Return only {"expr_toml": "..."}"#));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(payload).unwrap(),
        serde_json::json!({
            "expr_toml": broken,
            "error": error,
        })
    );
}

#[test]
fn gate0_accepts_limits_and_returns_all_exceeded_limits() {
    let spec = FactorSpec::parse_toml(FORMULA).unwrap();
    let mut config = Gate0Config {
        max_ast_nodes: 6,
        max_ast_depth: 2,
        max_params: 1,
    };
    assert_eq!(
        check_gate0(&spec, &config),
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
        check_gate0(&spec, &config),
        Err(vec![
            Gate0Failure::TooManyNodes { actual: 6, max: 5 },
            Gate0Failure::TooDeep { actual: 2, max: 1 },
            Gate0Failure::TooManyParams { actual: 1, max: 0 },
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
            universe: "000500.SH".into(),
            benchmark: "000500.SH".into(),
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
fn gate1_includes_the_threshold_for_every_metric() {
    let verdict = evaluate_gate1(&boundary_report(), 100.0, &Gate1Config::default());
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
fn gate1_reports_each_failed_threshold() {
    use Gate1Failure::*;
    type Case = (Gate1Failure, fn(&mut FactorEvalReport));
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
        let verdict = evaluate_gate1(&report, 100.0, &Gate1Config::default());
        assert!(!verdict.passed, "{failure:?}");
        assert_eq!(verdict.failures, [failure]);
    }
}

#[test]
fn gate1_handles_missing_and_nonfinite_data() {
    use Gate1Failure::*;
    let mut report = boundary_report();
    report.rank_ic.mean = Some(f64::NAN);
    report.portfolio.fitness = Some(f64::INFINITY);
    report.portfolio.two_sided_turnover = None;
    report.quantiles = None;
    report.yearly_breakdown.clear();
    let mut cfg = Gate1Config::default();
    let verdict = evaluate_gate1(&report, 0.0, &cfg);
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
    let verdict = evaluate_gate1(&report, 100.0, &cfg);
    assert!(!verdict.failures.contains(&HighTurnover));
}

#[test]
fn flip_sign_requires_a_negative_ic_at_or_beyond_the_cutoff() {
    let mut report = boundary_report();
    let mut cfg = Gate1Config::default();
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
    let mut cfg = Gate2Config::default();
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

    fn accept(&self, expr_toml: &str, eval: &qsuite_eval::EvalConfig) -> FactorRecord {
        let record = self
            .store
            .create_factor(CreateFactorInput {
                expr_toml,
                name: None,
                description: None,
                parents: &[],
                source: FactorSource::Manual,
            })
            .unwrap();
        let spec = FactorSpec::parse_toml(expr_toml).unwrap();
        let report = qsuite_eval::EvalContext::load(&self.data, eval, 0)
            .unwrap()
            .evaluate(&spec, eval)
            .unwrap();
        self.store
            .save_factor_eval(&record.id.to_string(), &report)
            .unwrap();
        self.store
            .update_factor_status(UpdateStatusInput {
                target: &record.id.to_string(),
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            })
            .unwrap()
    }
}

impl Drop for MiningFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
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

[gate1_quality]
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

[gate2_dedup]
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
            usage: usage(12, 3),
        })
    }));
    provider.system_prompt = Some(build_system_prompt(&cfg.llm, &cfg.gate0_complexity));
    provider
}

#[test]
fn mining_warm_starts_the_next_wave_with_sanitized_feedback_and_avoid_list() {
    let fixture = MiningFixture::new();
    let mut config = MineConfig::parse_toml(WAVE_CONFIG).unwrap();
    config.budget.max_rounds = 1;
    let rejected = "[steps]\noutput = '-to_raw_number(volume)'";
    let first_provider = mining_provider(&config, &[&[rejected]]);
    let second_provider = mining_provider(&config, &[&[rejected]]);
    let miner = MineOrchestrator::new(
        &fixture.data,
        &fixture.store,
        config,
        WAVE_CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    );
    let first = miner.run(&first_provider, None, None).unwrap();
    let attempts = fixture.store.list_mining_attempts(first.run_id).unwrap();
    assert_eq!(attempts[0].outcome, MiningOutcome::Gate1Failed);

    let dry_run = miner.build_dry_run_prompt().unwrap().user;
    assert!(dry_run.contains("Exploration focus for this wave:"));
    assert!(dry_run.contains("Previously rejected or frequently duplicated expressions"));
    let second = miner.run(&second_provider, None, None).unwrap();
    assert_ne!(second.run_id, first.run_id);
    assert_eq!(second.rounds_completed, 1);
    let prompts = second_provider.prompts.borrow();
    let prompt = &prompts[0];
    let (prefix, feedback) = prompt.split_once("\n\nRecent feedback (JSON):\n").unwrap();
    let (opening, avoid) = prefix
        .split_once("\n\nPreviously rejected or frequently duplicated expressions (do NOT repeat these or trivial parameter tweaks):\n")
        .unwrap();
    assert!(opening.contains("Anonymized factor library"));
    assert!(opening.contains("Exploration focus for this wave:"));
    let avoid = serde_json::from_str::<Vec<SanitizedAvoidEntry>>(avoid).unwrap();
    assert_eq!(avoid.len(), 1);
    assert_eq!(avoid[0].reason, "gate1_failed");
    assert!(avoid[0].expr_preview.contains("-to_raw_number(volume)"));
    assert_eq!(avoid[0].repeat_count, 0);
    let feedback = serde_json::from_str::<Vec<SanitizedFeedback>>(feedback).unwrap();
    assert_eq!(feedback.len(), 1);
    assert_eq!(feedback[0].round, 1);
    assert!(matches!(
        feedback[0].items[0].outcome,
        SanitizedOutcome::QualityFailed { .. }
    ));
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
fn mining_pins_an_unsampled_gate2_conflict_for_the_next_round() {
    let fixture = MiningFixture::new();
    let mut config = MineConfig::parse_toml(WAVE_CONFIG).unwrap();
    let eval = config.eval.to_eval_config().unwrap();
    let conflict = fixture.accept("[steps]\noutput = 'to_raw_number(volume)'", &eval);
    let newest = fixture.accept("[steps]\noutput = 'to_raw_number(amount)'", &eval);
    config.budget.max_rounds = 2;
    let candidate = "[steps]\noutput = 'to_raw_number(volume) * 2'";
    let provider = mining_provider(&config, &[&[candidate], &[candidate]]);
    let miner = MineOrchestrator::new(
        &fixture.data,
        &fixture.store,
        config,
        WAVE_CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    );
    let run = miner.run(&provider, None, None).unwrap();
    let attempts = fixture.store.list_mining_attempts(run.run_id).unwrap();
    assert_eq!(attempts[0].outcome, MiningOutcome::Gate2Dup);
    let diagnostic: serde_json::Value = serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
    assert_eq!(diagnostic["detail"]["conflict_id"], conflict.id);
    assert_eq!(attempts[1].outcome, MiningOutcome::HashDup);

    let prompts = provider.prompts.borrow();
    let library = |prompt: &str| {
        let (_, json) = prompt
            .split_once("Anonymized factor library (alias and expr_toml):\n")
            .unwrap();
        serde_json::from_str::<Vec<serde_json::Value>>(json.split("\n\n").next().unwrap()).unwrap()
    };
    assert_eq!(
        library(&prompts[0]),
        [json!({"alias": "F001", "expr_toml": newest.expr_toml})]
    );
    assert_eq!(
        library(&prompts[1]),
        [json!({"alias": "F001", "expr_toml": conflict.expr_toml})]
    );
    assert!(prompts[1].contains(r#""conflict_alias": "F001""#));
}
