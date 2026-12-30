use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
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
use qsuite_factor_service::{
    FactorRecord, FactorService, FactorSource, FactorStatus, MiningOutcome,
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
    assert_eq!(eval.universe.to_string(), "all-stock");
    assert_eq!(eval.neutralize, Some(NeutralizeMode::Sector));
    assert_eq!(eval.exec_price, ExecPriceMode::Open);
    assert!(eval.quantiles && eval.param_overrides.is_empty());
    assert_eq!(eval.ic_horizon, 1);
    assert_eq!(cfg.llm.api_key_env, "");
    assert_eq!(cfg.llm.max_tokens, Some(24_576));
    assert_eq!(cfg.llm.batch_size, 8);
    assert_eq!(cfg.budget.max_rounds, 100);
    assert_eq!(cfg.llm.rejected_avoid_limit, 36);
    assert_eq!(cfg.llm.crowded_library_limit, 12);
    assert_eq!(cfg.complexity_gate.max_ast_nodes, 64);
    let quality = cfg.quality_gate;
    assert_eq!(quality.min_ic_periods, Some(200));
    for (actual, expected) in [
        (quality.min_rank_ic_mean, 0.015_f64),
        (quality.min_rank_ic_ann_ir, 1.00),
        (quality.min_rank_ic_t_stat, 2.00),
        (quality.min_monotonicity_corr, 0.70),
        (quality.min_ir, 0.80),
        (quality.min_fitness, 0.25),
        (quality.min_margin_bps, 2.0),
        (quality.min_positive_year_ratio.unwrap(), 0.60),
        (quality.max_single_year_pnl_share.unwrap(), 0.60),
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

    let sized = MineConfig::parse_toml(&format!(
        "{CONFIG}neutralize = 'sector_size'\n[budget]\nmax_rounds = 1",
    ))
    .unwrap();
    assert_eq!(
        sized.eval.to_eval_config().unwrap().neutralize,
        Some(NeutralizeMode::SectorSize)
    );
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
            matches!(
                MineConfig::parse_toml(invalid),
                Err(qsuite_llm_client::LlmError::Config(_))
            ),
            "{invalid}"
        );
    }
    for extra in [
        "end_date = '2017-01-01'",
        "end_date = '2018-02-30'",
        "universe = 'all-etf'",
        "universe = 'all-etf'\nneutralize = 'market_size'",
        "universe = 'all-etf'\nneutralize = 'sector_size'",
        "universe = 'all-etf'\nneutralize = 'industry_size'",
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
                Err(qsuite_llm_client::LlmError::Config(_))
            ),
            "{extra}"
        );
    }
    for (extra, expected) in [
        ("universe = 'invalid'", "invalid universe invalid"),
        ("neutralize = 'invalid'", "invalid NeutralizeMode invalid"),
        ("exec_price = 'invalid'", "invalid ExecPriceMode invalid"),
    ] {
        let error = MineConfig::parse_toml(&format!("{CONFIG}{extra}")).unwrap_err();
        assert_eq!(error.to_string(), expected);
        let error = MiningError::from(error);
        assert!(matches!(error, MiningError::Eval(_)));
        assert_eq!(error.to_string(), expected);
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
    replies: RefCell<VecDeque<Result<CompletionResponse, qsuite_llm_client::LlmError>>>,
    prompts: RefCell<Vec<String>>,
    system_prompt: Option<String>,
}

impl MockProvider {
    fn new(
        replies: impl IntoIterator<Item = Result<CompletionResponse, qsuite_llm_client::LlmError>>,
    ) -> Self {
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
    ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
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

fn factor_record(id: i64, status: FactorStatus) -> FactorRecord {
    FactorRecord {
        id,
        name: Some("csi1000_small_cap".into()),
        description: Some(
            "000300.SH 2018-01-01 /Volumes/TI600 沪深300 涨跌停 limit_up is_st".into(),
        ),
        kind: qsuite_factor_service::FactorKind::Expr,
        expr_toml: Some(FORMULA.into()),
        expr_hash: "private-expression-hash".into(),
        canonical_hash: None,
        oriented_canonical_hash: None,
        field_groups: Vec::new(),
        status,
        status_note: Some("private-status-note".into()),
        source: FactorSource::Manual,
        source_model: None,
        discovery_end_date: None,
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
        positive_month_ratio: None,
        max_single_month_pnl_share: None,
        max_single_period_share: 0.7654321,
        failures: vec![QualityFailure::WeakRankIc],
    }
}

#[test]
fn library_coverage_counts_unique_accepted_factors_and_keeps_zeroes() {
    let first = FactorRecord {
        expr_toml: Some("[steps]\nfirst = 'abs(close - close)'\noutput = 'abs(first)'".into()),
        ..factor_record(42, FactorStatus::Accepted)
    };
    let second = FactorRecord {
        expr_toml: Some("[steps]\noutput = 'abs(open - limit_up)'".into()),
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
    let cna_non_etf_count = BuiltinField::ALL
        .iter()
        .filter(|f| {
            f.supported_markets()
                .supports(qsuite_core::MarketDomain::CnA)
                && **f != BuiltinField::EtfShare
        })
        .count();
    assert_eq!(all.field_usage.len(), cna_non_etf_count);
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
fn llm_extra_prompt_is_optional_and_legacy_mining_fields_are_rejected() {
    for (field, line) in [
        ("library_sample_limit", "library_sample_limit = 2\n"),
        ("max_repairs", "max_repairs = 8\n"),
    ] {
        let legacy = CONFIG.replace("[eval]", &format!("{line}[eval]"));
        let err = MineConfig::parse_toml(&legacy).unwrap_err();
        assert!(err.to_string().contains(field), "got: {err}");
    }
    let cfg_toml = CONFIG.replace("[eval]", "feedback_window_rounds = 1\n[eval]");
    let config = MineConfig::parse_toml(&cfg_toml).unwrap();
    assert_eq!(config.llm.extra_prompt, None);
    assert_eq!(config.llm.feedback_window_rounds, 1);
    assert!(!toml::to_string(&config).unwrap().contains("extra_prompt"));

    let guided = cfg_toml.replace("[eval]", "extra_prompt = 'Explore price trends.'\n[eval]");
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
            .filter(|f| {
                f.supported_markets()
                    .supports(qsuite_core::MarketDomain::CnA)
            })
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
                style_failures: vec![],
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
        scope_coverage: None,
        research: None,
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
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
        },
        ic: rank_ic.clone(),
        rank_ic,
        portfolio,
        monthly_breakdown: Vec::new(),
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
            monotonicity: Some(0.70),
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
            r.quantiles.as_mut().unwrap().monotonicity = Some(0.699)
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
fn quality_gate_enforces_min_rank_autocorr_1d_and_allows_window_probe() {
    use QualityFailure::LowRankAutocorr;
    let mut report = boundary_report();
    let mut cfg = QualityGateConfig::default();
    assert!(evaluate_quality_gate(&report, 100.0, &cfg).passed);

    cfg.min_rank_autocorr_1d = Some(0.50);
    cfg.validate().unwrap();
    // Missing research summary fails when min_rank_autocorr_1d is set.
    let v_missing = evaluate_quality_gate(&report, 100.0, &cfg);
    assert!(!v_missing.passed);
    assert_eq!(v_missing.failures, [LowRankAutocorr]);

    // Below threshold fails, and LowRankAutocorr does NOT block window_probe.
    report.research = Some(qsuite_factor_types::eval::ResearchMetrics {
        rank_autocorr_1d: Some(0.49),
        ..Default::default()
    });
    let v_low = evaluate_quality_gate(&report, 100.0, &cfg);
    assert!(!v_low.passed);
    assert_eq!(v_low.failures, [LowRankAutocorr]);
    assert!(crate::probe::should_trigger_window_probe(
        &v_low,
        &report,
        &cfg,
        &WindowProbeConfig::default(),
    ));

    // At threshold passes.
    report.research.as_mut().unwrap().rank_autocorr_1d = Some(0.50);
    assert!(evaluate_quality_gate(&report, 100.0, &cfg).passed);

    // Invalid bounds fail validation.
    cfg.min_rank_autocorr_1d = Some(1.1);
    assert_eq!(cfg.validate(), Err("quality_gate.min_rank_autocorr_1d"));
    cfg.min_rank_autocorr_1d = Some(-1.1);
    assert_eq!(cfg.validate(), Err("quality_gate.min_rank_autocorr_1d"));
    cfg.min_rank_autocorr_1d = Some(f64::NAN);
    assert_eq!(cfg.validate(), Err("quality_gate.min_rank_autocorr_1d"));

    // ArenaAdmissionGate evaluate_arena_admission_gate + tighten coverage.
    let mut g_report = boundary_report();
    g_report.portfolio.two_sided_turnover = Some(0.2836);
    g_report.portfolio.margin_bps = Some(195.09);
    g_report.research = Some(qsuite_factor_types::eval::ResearchMetrics {
        rank_autocorr_1d: Some(0.7213),
        ..Default::default()
    });
    let strict = qsuite_worker_proto::gate::ArenaAdmissionGate {
        max_two_sided_turnover: Some(0.10),
        min_margin_bps: Some(300.0),
        min_rank_autocorr_1d: Some(1.0),
        ..Default::default()
    };
    let fail = qsuite_worker_proto::gate::evaluate_arena_admission_gate(&g_report, 100.0, &strict);
    assert!(!fail.passed);
    assert_eq!(
        fail.failures,
        vec![
            QualityFailure::LowTurnoverMargin,
            QualityFailure::HighTurnover,
            QualityFailure::LowRankAutocorr,
        ]
    );
    let mut loose = qsuite_worker_proto::gate::ArenaAdmissionGate {
        max_two_sided_turnover: Some(0.50),
        min_margin_bps: Some(100.0),
        min_rank_autocorr_1d: Some(0.50),
        ..Default::default()
    };
    let pass = qsuite_worker_proto::gate::evaluate_arena_admission_gate(&g_report, 100.0, &loose);
    assert!(pass.passed);
    loose.tighten(strict);
    assert_eq!(loose, strict);
    let mut empty = qsuite_worker_proto::gate::ArenaAdmissionGate::default();
    assert!(empty.is_empty());
    empty.tighten(strict);
    assert_eq!(empty, strict);
    g_report.yearly_breakdown.clear();
    let zero_cov = qsuite_worker_proto::gate::evaluate_arena_admission_gate(&g_report, 0.0, &empty);
    assert_eq!(zero_cov.coverage_ratio, 0.0);
    assert_eq!(zero_cov.positive_period_ratio, 0.0);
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

struct MiningFixture {
    dir: PathBuf,
    data: DataStore,
    store: FactorService,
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
        let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
        seed_study(&store, "default");
        store
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "default_range",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "none",
                exec_price: "open",
                start_date: "2024-01-05",
                end_date: "2024-01-24",
                ..Default::default()
            })
            .unwrap();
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
    provider.system_prompt = Some(build_system_prompt_with_auto_flip(
        &cfg.llm,
        &cfg.complexity_gate,
        &cfg.window_probe,
        &cfg.eval.universe,
        cfg.quality_gate.auto_flip_sign,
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
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(fixture.data.clone()),
        &fixture.store,
        config,
        WAVE_CONFIG.into(),
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(1);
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
fn legacy_gate_aliases_are_rejected_and_upgrade_to_canonical_sections() {
    let legacy_raw = format!(
        "{CONFIG}[gate0_complexity]\nmax_ast_nodes = 33\n[gate1_quality]\nmin_ir = 2.5\n[gate2_dedup]\nsample_days = 45"
    );
    let err = MineConfig::parse_toml(&legacy_raw).unwrap_err();
    assert!(err.to_string().contains("complexity_gate"), "got: {err}");
    let upgraded = crate::config::upgrade_mining_toml(&legacy_raw).unwrap();
    assert!(upgraded.changed);
    let legacy = MineConfig::parse_toml(&upgraded.toml).unwrap();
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
    record.expr_toml = Some("[steps]\noutput = 'etf_share'".into());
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

fn seed_study(store: &FactorService, name: &str) -> qsuite_factor_service::StudyRecord {
    use qsuite_factor_service::*;
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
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
        matches!(config.validate(), Err(qsuite_llm_client::LlmError::Config(msg)) if msg.starts_with("eval.benchmark:"))
    );
}

#[test]
fn crypto_prompt_is_isolated_from_a_share_fields_and_cs_ops() {
    let llm = LlmConfig {
        model: "test".into(),
        ..LlmConfig::default()
    };
    let cg = ComplexityGateConfig::default();
    let wp = WindowProbeConfig::default();
    let crypto_prompt = build_system_prompt_for_market(
        &llm,
        &cg,
        &wp,
        qsuite_core::MarketDomain::Crypto,
        "BTCUSDT-PERP.BINANCE",
        Some(qsuite_core::BarInterval::H1),
    );
    for required in [
        "funding_rate",
        "open_interest",
        "perp_basis",
        "taker_buy_ratio",
        "ts_mean",
        "1 day = 24 bars",
        "1..=2880",
    ] {
        assert!(
            crypto_prompt.contains(required),
            "missing {required} in crypto prompt"
        );
    }
    for forbidden in [
        "cs_rank",
        "cs_ind_neutralize",
        "limit_up",
        "is_st",
        "pe_ttm",
    ] {
        assert!(
            !crypto_prompt.contains(forbidden),
            "unexpected {forbidden} in crypto prompt"
        );
    }
    let cna_prompt = build_system_prompt_for_market(
        &llm,
        &cg,
        &wp,
        qsuite_core::MarketDomain::CnA,
        "all-stock",
        None,
    );
    for forbidden in [
        "funding_rate",
        "open_interest",
        "perp_basis",
        "taker_buy_vol",
    ] {
        assert!(
            !cna_prompt.contains(forbidden),
            "unexpected crypto field {forbidden} in cn_a prompt"
        );
    }
}

#[test]
fn diversify_avoid_list_rotates_across_dataset_families() {
    use qsuite_factor_service::RejectedAvoidEntry;
    let exprs = [
        "cs_rank(evt_forecast_pchg) + cs_rank(margin_buy)",
        "margin_balance",
        "fin_roe",
        "mf_net_amount",
        "etf_share",
        "open",
        "high",
        "low",
    ];
    let counts = [0usize, 0, 1, 0, 0, 2, 2, 1];
    let mut entries: Vec<RejectedAvoidEntry> = exprs
        .into_iter()
        .zip(counts)
        .enumerate()
        .map(|(i, (expr, dup_count))| RejectedAvoidEntry {
            factor_id: (i as i64) + 1,
            expr_toml: format!("[steps]\noutput = \"{expr}\""),
            dup_count,
            reason: "rejected".into(),
        })
        .collect();
    entries.sort_by_key(|a| std::cmp::Reverse((a.dup_count, a.factor_id)));
    let ids: Vec<i64> = crate::prompt_memory::diversify_avoid_list(entries, 7)
        .into_iter()
        .map(|e| e.factor_id)
        .collect();
    assert_eq!(ids, vec![7, 3, 5, 4, 2, 1, 6]);
}

#[test]
fn lexical_scoping_in_precheck_firewall_and_prompt_memory() {
    use qsuite_core::MarketDomain;
    use qsuite_factor_service::RejectedAvoidEntry;

    let gate = ComplexityGateConfig::default();
    // 1. precheck rejects current-market builtin shadowing and allows cross-market names.
    let cna_shadow = crate::orchestrator::precheck_candidate_for_market(
        MarketDomain::CnA,
        "[steps]\nid_vol = 'close'\noutput = 'id_vol'",
        &gate,
    )
    .unwrap();
    assert!(matches!(
        cna_shadow,
        crate::orchestrator::Precheck::Rejected(r) if r.outcome == MiningOutcome::ParseError
    ));
    let cna_fr = crate::orchestrator::precheck_candidate_for_market(
        MarketDomain::CnA,
        "[steps]\nfunding_rate = 'close'\noutput = 'funding_rate'",
        &gate,
    )
    .unwrap();
    assert!(matches!(cna_fr, crate::orchestrator::Precheck::Ready(_)));
    let crypto_fr = crate::orchestrator::precheck_candidate_for_market(
        MarketDomain::Crypto,
        "[steps]\nfunding_rate = 'close'\noutput = 'funding_rate'",
        &gate,
    )
    .unwrap();
    assert!(matches!(
        crypto_fr,
        crate::orchestrator::Precheck::Rejected(r) if r.outcome == MiningOutcome::ParseError
    ));

    // 2. LibraryCoverageStats counts only real built-in references, not shadowed local steps.
    let mut stats = LibraryCoverageStats::empty_for_market(MarketDomain::CnA, false, "all-stock");
    stats.record_expr_toml("[steps]\nid_vol = 'close'\noutput = 'cs_rank(id_vol)'");
    assert_eq!(stats.field_usage["close"], 1);
    assert_eq!(stats.field_usage["id_vol"], 0);
    stats.record_expr_toml("[steps]\nbase = 'ps'\nps = 'base * 2.0'\noutput = 'cs_rank(ps)'");
    assert_eq!(stats.field_usage["ps"], 1);

    // 3. prompt_memory classifies local `id_vol = 'close'` as OHLCV (6), not IntradayAgg (1).
    let entries = vec![
        RejectedAvoidEntry {
            factor_id: 1,
            expr_toml: "[steps]\nid_vol = 'close'\noutput = 'id_vol'".into(),
            dup_count: 10,
            reason: "dup".into(),
        },
        RejectedAvoidEntry {
            factor_id: 2,
            expr_toml: "[steps]\noutput = 'open'".into(),
            dup_count: 9,
            reason: "dup".into(),
        },
        RejectedAvoidEntry {
            factor_id: 3,
            expr_toml: "[steps]\noutput = 'id_vol'".into(),
            dup_count: 1,
            reason: "dup".into(),
        },
    ];
    let picked: Vec<i64> = crate::prompt_memory::diversify_avoid_list(entries, 2)
        .into_iter()
        .map(|e| e.factor_id)
        .collect();
    // Both #1 (shadowed id_vol -> bucket 6) and #2 (open -> bucket 6) share bucket 6,
    assert_eq!(picked, vec![1, 3]);
}

#[test]
fn targeted_research_brief_field_groups_and_max_candidates_budget() {
    let all_groups: Vec<String> = crate::canonical_field_groups()
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert_eq!(all_groups.len(), qsuite_factor::FieldGroup::ALL.len());
    let normalized = crate::normalize_preferred_field_groups(&[
        " fundamental ".into(),
        "event".into(),
        "fundamental".into(),
        "intraday".into(),
        "flow_margin".into(),
    ])
    .unwrap();
    assert_eq!(
        normalized,
        vec!["fundamental", "event", "intraday", "flow_margin"]
    );
    assert!(crate::normalize_preferred_field_groups(&["   ".into()]).is_err());
    assert!(crate::normalize_preferred_field_groups(&["nonexistent_group".into()]).is_err());

    let brief = crate::format_targeted_research_brief(
        "低换手盈利成长与业绩超预期",
        &normalized,
        Some("优先结合季度财报同比增速与公告后漂移"),
        Some(0.65),
        Some(32),
        Some(6),
    );
    assert!(brief.contains("Targeted Research Brief"));
    assert!(brief.contains("Topic: 低换手盈利成长与业绩超预期"));
    assert!(brief.contains("fundamental, event, intraday, flow_margin"));
    assert!(brief.contains("Additional guidance: 优先结合季度财报同比增速与公告后漂移"));
    assert!(brief.contains("two-sided turnover <= 0.650"));
    assert!(brief.contains("AST nodes <= 32"));
    assert!(brief.contains("AST depth <= 6"));

    let crypto_brief = crate::format_targeted_research_brief_for_market(
        qsuite_core::MarketDomain::Crypto,
        "永续资金费率与成交量失衡",
        &["crypto_perp".into(), "crypto_orderflow".into()],
        None,
        None,
        None,
        None,
    );
    assert!(crypto_brief.contains("funding_rate"));
    assert!(!crypto_brief.contains("cap/industry"));
    assert!(!crypto_brief.contains("pe_ttm"));

    let crypto_coverage = LibraryCoverageStats::empty_for_market(
        qsuite_core::MarketDomain::Crypto,
        false,
        "BTCUSDT-PERP.BINANCE",
    );
    let crypto_opening = crate::build_opening_user_prompt_for_market(
        qsuite_core::MarketDomain::Crypto,
        8,
        Some(&crypto_brief),
        &crypto_coverage,
        &[],
        &[],
    );
    assert!(crypto_opening.contains("funding_rate"));
    assert!(!crypto_opening.contains("\"cap\""));
    assert!(!crypto_opening.contains("pe_ttm"));
    assert!(!crypto_opening.contains("cs_rank"));
    assert!(!crypto_opening.contains("cross-sectional"));

    let minimal =
        crate::format_targeted_research_brief("简单主题", &[], Some("  "), None, None, None);
    assert_eq!(minimal, "Targeted Research Brief\n- Topic: 简单主题");

    let coverage = LibraryCoverageStats::empty_for_universe(true, "all-stock");
    let opening = crate::build_opening_user_prompt(8, Some(&brief), &coverage, &[], &[]);
    assert!(opening.contains("Task guidance:\nTargeted Research Brief"));

    let base_toml = "[llm]\nendpoint = 'https://example.test/v1'\nmodel = 'test-model'\n[eval]\nstart_date = '2020-01-01'\n";
    let base_cfg = MineConfig::parse_toml(base_toml).unwrap();
    assert_eq!(base_cfg.budget.max_candidates, None);

    let capped_toml = format!("{base_toml}[budget]\nmax_candidates = 48\n");
    let capped_cfg = MineConfig::parse_toml(&capped_toml).unwrap();
    assert_eq!(capped_cfg.budget.max_candidates, Some(48));
    assert_ne!(base_cfg.config_hash(), capped_cfg.config_hash());

    let zero_toml = format!("{base_toml}[budget]\nmax_candidates = 0\n");
    assert!(MineConfig::parse_toml(&zero_toml).is_err());

    let crypto_toml = r#"
[llm]
endpoint = "https://example.test/v1"
model = "test-model"
[eval]
start_date = "2023-01-01"
end_date = "2023-12-31"
universe = "BTCUSDT-PERP.BINANCE"
benchmark = "BTCUSDT.BINANCE"
min_list_days = 0
neutralize = "none"
exec_price = "open"
"#;
    let crypto_cfg = MineConfig::deserialize_toml(crypto_toml).unwrap();
    assert!(
        crypto_cfg
            .validate_for_market(qsuite_core::MarketDomain::Crypto)
            .is_ok()
    );
    assert!(crypto_cfg.validate().is_err());
    let mut bad_crypto = crypto_cfg.clone();
    bad_crypto.eval.end_date = Some("2022-12-31".into());
    assert!(
        bad_crypto
            .validate_for_market(qsuite_core::MarketDomain::Crypto)
            .is_err()
    );
    let mut bad_crypto = crypto_cfg.clone();
    bad_crypto.eval.benchmark = Some("NOT_CRYPTO".into());
    assert!(
        bad_crypto
            .validate_for_market(qsuite_core::MarketDomain::Crypto)
            .is_err()
    );
    let mut bad_crypto = crypto_cfg.clone();
    bad_crypto.eval.min_list_days = 10;
    assert!(
        bad_crypto
            .validate_for_market(qsuite_core::MarketDomain::Crypto)
            .is_err()
    );
    let mut bad_crypto = crypto_cfg;
    bad_crypto.eval.neutralize = Some("sector".into());
    assert!(
        bad_crypto
            .validate_for_market(qsuite_core::MarketDomain::Crypto)
            .is_err()
    );
}
