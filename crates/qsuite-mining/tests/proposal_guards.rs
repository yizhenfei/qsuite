#[path = "proposal_guards/period_limits.rs"]
mod period_limits;
#[path = "proposal_guards/style_limits.rs"]
mod style_limits;

use qsuite_core::*;
use qsuite_factor_service::*;
use qsuite_mining::*;
use qsuite_store::DataStore;
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "mining-guards-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct MockProvider {
    responses: RefCell<VecDeque<String>>,
    prompts: RefCell<Vec<Vec<ChatMessage>>>,
}

impl MockProvider {
    fn new(responses: Vec<String>) -> Self {
        Self {
            responses: RefCell::new(responses.into()),
            prompts: RefCell::new(Vec::new()),
        }
    }
}

impl LlmProvider for MockProvider {
    fn complete(
        &self,
        _: &str,
        _: &str,
    ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
        panic!("mining should send chat messages")
    }

    fn complete_messages(
        &self,
        messages: &[ChatMessage],
    ) -> Result<CompletionResponse, qsuite_llm_client::LlmError> {
        self.prompts.borrow_mut().push(messages.to_vec());
        Ok(CompletionResponse {
            content: self
                .responses
                .borrow_mut()
                .pop_front()
                .expect("unexpected provider call"),
            reasoning_content: None,
            usage: TokenUsage {
                prompt_tokens: 10,
                cached_tokens: 0,
                prompt_cache_miss_tokens: None,
                completion_tokens: 5,
                reported_cost: None,
            },
        })
    }
}

fn fixture(path: &Path) -> DataStore {
    let store = DataStore::new(path);
    let cal_start: TradeDate = "1990-12-19".parse().unwrap();
    let dates = (1..=24)
        .map(|day| format!("2024-01-{day:02}").parse::<TradeDate>().unwrap())
        .collect::<Vec<_>>();
    let mut calendar = vec![cal_start];
    calendar.extend_from_slice(&dates);
    store
        .publish_trading_calendar(&TradingCalendar::new(calendar).unwrap())
        .unwrap();
    let index_id: SecurityId = "000300.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 300", cal_start, None).unwrap()];
    let mut bars = Vec::new();
    for stock in 0..10 {
        let code = format!("60000{stock}.SH");
        let security_id: SecurityId = code.parse().unwrap();
        info.push(
            SecurityInfo::stock(
                security_id,
                infer_stock_board(security_id).unwrap(),
                &code,
                "2010-01-04".parse().unwrap(),
                None,
            )
            .unwrap(),
        );
        let price = |day: usize| {
            let base = 10_000 + 100 * stock + day * (3 + 6 * stock);
            let noise = (day * (stock + 1) + stock) % 13;
            format!("{}.{:02}", (base + noise) / 100, (base + noise) % 100)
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
                volume: (10000 + 100 * stock + (day * (stock + 2)) % 19) as i64,
                amount: "1000000".parse().unwrap(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    info.sort_by_key(|s| s.security_id);
    store.publish_security_info(&info).unwrap();
    let index_price: Decimal = "3000".parse().unwrap();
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
    let members: Vec<_> = info
        .iter()
        .filter(|s| s.security_id != index_id)
        .map(|s| IndexConstituent {
            index_id,
            security_id: s.security_id,
            in_date: dates[0],
            out_date: None,
        })
        .collect();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store
        .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
        .unwrap();
    store
}

fn seed_arena(store: &FactorService) -> i64 {
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "guards_arena",
            description: "arena for guard tests",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date: "2024-01-24",
            ..Default::default()
        })
        .unwrap()
        .id
}

const BASE_TOML: &str = r#"
[llm]
model = "mock"
endpoint = "http://localhost"
feedback_window_rounds = 1

[eval]
start_date = "2024-01-05"
end_date = "2024-01-24"
universe = "all-stock"
neutralize = "none"
truncation = 0.25

[complexity_gate]
max_ast_depth = 6

[quality_gate]
auto_flip_sign = true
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

[window_probe]
enabled = false

[dedup_gate]
max_abs_rank_corr = 0.8

[budget]
max_rounds = 1
"#;

#[test]
fn config_validation_and_hash_invariance_for_exclude_groups_and_style_gate() {
    let base = MineConfig::parse_toml(BASE_TOML).unwrap();
    assert!(base.llm.exclude_field_groups.is_empty());
    assert!(base.style_gate.is_empty());

    // Empty style_gate and empty exclude_field_groups preserve config_hash exactly.
    let explicit_empty = MineConfig::parse_toml(&format!("{BASE_TOML}\n[style_gate]\n")).unwrap();
    assert_eq!(base.config_hash(), explicit_empty.config_hash());

    // Setting exclude_field_groups or style_gate changes config_hash.
    let mut with_exclude = base.clone();
    with_exclude.llm.exclude_field_groups = vec!["fundamental".into()];
    assert!(with_exclude.validate().is_ok());
    assert_ne!(base.config_hash(), with_exclude.config_hash());

    let mut with_style = base.clone();
    with_style.style_gate = StyleGateConfig {
        min_corr_vol: Some(-0.2),
        min_corr_size: Some(-0.3),
        ..Default::default()
    };
    assert!(with_style.validate().is_ok());
    assert_ne!(base.config_hash(), with_style.config_hash());

    // Invalid exclude_field_groups rejected.
    let mut bad_blank = base.clone();
    bad_blank.llm.exclude_field_groups = vec!["  ".into()];
    assert!(bad_blank.validate().is_err());

    let mut bad_unknown = base.clone();
    bad_unknown.llm.exclude_field_groups = vec!["nonexistent_group".into()];
    assert!(bad_unknown.validate().is_err());

    // Out-of-range / NaN style_gate rejected.
    for bad in [
        StyleGateConfig {
            min_corr_vol: Some(1.1),
            min_corr_size: None,
            ..Default::default()
        },
        StyleGateConfig {
            min_corr_vol: Some(f64::NAN),
            min_corr_size: None,
            ..Default::default()
        },
        StyleGateConfig {
            min_corr_vol: None,
            min_corr_size: Some(-1.01),
            ..Default::default()
        },
        StyleGateConfig {
            min_corr_vol: None,
            min_corr_size: Some(f64::INFINITY),
            ..Default::default()
        },
    ] {
        assert!(bad.validate().is_err());
    }

    // Cross-market & ETF validation.
    let mut crypto_cfg = base.clone();
    crypto_cfg.eval.universe = "BTCUSDT.BINANCE".into();
    crypto_cfg.eval.min_list_days = 0;
    crypto_cfg.eval.neutralize = Some("none".into());
    crypto_cfg.style_gate.min_corr_vol = Some(-0.1);
    assert!(
        crypto_cfg
            .validate_for_market(MarketDomain::Crypto)
            .is_err()
    );

    let mut etf_cfg = base.clone();
    etf_cfg.eval.universe = "all-etf".into();
    etf_cfg.style_gate.min_corr_vol = Some(-0.1);
    assert!(etf_cfg.validate().is_ok());
    etf_cfg.style_gate.min_corr_size = Some(-0.1);
    assert!(etf_cfg.validate().is_err());
}

#[test]
fn prompt_and_coverage_respect_exclude_groups_and_no_auto_flip() {
    assert_eq!(
        normalize_excluded_field_groups(&[
            " fundamental ".into(),
            "fundamental".into(),
            "industry".into()
        ])
        .unwrap(),
        vec!["fundamental", "industry"]
    );
    assert!(normalize_excluded_field_groups(&["".into()]).is_err());
    assert!(normalize_excluded_field_groups(&["bad".into()]).is_err());

    let brief = format_targeted_research_brief_full(&TargetedResearchBrief {
        market: MarketDomain::CnA,
        topic: "纯价量动量",
        preferred_field_groups: &["ohlcv".into()],
        excluded_field_groups: &["fundamental".into(), "industry".into()],
        guidance_notes: Some("避免高波动"),
        max_two_sided_turnover: Some(0.5),
        max_ast_nodes: Some(24),
        max_ast_depth: Some(5),
        auto_flip_sign: Some(false),
        style_gate: StyleGateConfig {
            min_corr_vol: Some(-0.15),
            min_corr_size: Some(-0.25),
            ..Default::default()
        },
    });
    assert!(brief.contains("Excluded field groups (hard ban"));
    assert!(brief.contains("fundamental, industry"));
    assert!(brief.contains("auto_flip_sign = false"));
    assert!(brief.contains("corr_vol >= -0.15"));
    assert!(brief.contains("corr_size >= -0.25"));

    let llm = LlmConfig {
        exclude_field_groups: vec![
            "fundamental".into(),
            "industry".into(),
            "cap_valuation".into(),
        ],
        ..Default::default()
    };
    let cna_no_flip = build_system_prompt_for_market_with_auto_flip(
        &llm,
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        MarketDomain::CnA,
        "all-stock",
        None,
        false,
    );
    assert!(cna_no_flip.contains("Automatic sign flipping is DISABLED"));
    assert!(!cna_no_flip.contains("cs_ind_neutralize_sector"));
    assert!(!cna_no_flip.contains("cs_ind_neutralize_industry"));
    assert!(!cna_no_flip.contains("cs_ind_neutralize_subindustry"));
    assert!(!cna_no_flip.contains("fin_roe:"));
    assert!(!cna_no_flip.contains("pe_ttm:"));
    assert!(cna_no_flip.contains("close:"));

    let cna_no_probe_no_flip = build_system_prompt_with_auto_flip(
        &llm,
        &ComplexityGateConfig::default(),
        &WindowProbeConfig {
            enabled: false,
            ..Default::default()
        },
        "all-stock",
        false,
    );
    assert!(cna_no_probe_no_flip.contains("Automatic sign flipping is DISABLED"));

    let crypto_llm = LlmConfig {
        exclude_field_groups: vec!["crypto_sentiment".into()],
        ..Default::default()
    };
    let crypto_prompt = build_system_prompt_for_market_with_auto_flip(
        &crypto_llm,
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        MarketDomain::Crypto,
        "BTCUSDT.BINANCE",
        Some(BarInterval::H1),
        false,
    );
    assert!(crypto_prompt.contains("Automatic sign flipping is DISABLED"));
    assert!(!crypto_prompt.contains("open_interest:"));
    assert!(crypto_prompt.contains("funding_rate:"));

    let cov = LibraryCoverageStats::empty_for_market_with_exclusions(
        MarketDomain::CnA,
        true,
        "all-stock",
        &llm.exclude_field_groups,
    );
    assert!(!cov.operator_usage.contains_key("cs_ind_neutralize_sector"));
    assert!(!cov.field_usage.contains_key("pe_ttm"));
    assert!(cov.field_usage.contains_key("close"));
}

#[test]
fn prompt_examples_baseline_and_style_precision_follow_effective_config() {
    // 1. CnA excluding cap_valuation + industry: brief baseline, typing rules, pitfalls,
    //    refine advice, and opening prompt MUST NOT mention excluded cap/industry/dv_ttm/neutralize.
    let brief_cna = format_targeted_research_brief_full(&TargetedResearchBrief {
        market: MarketDomain::CnA,
        topic: "纯量价精确风格护栏",
        preferred_field_groups: &["ohlcv".into()],
        excluded_field_groups: &["cap_valuation".into(), "industry".into()],
        guidance_notes: None,
        max_two_sided_turnover: None,
        max_ast_nodes: None,
        max_ast_depth: None,
        auto_flip_sign: Some(false),
        style_gate: StyleGateConfig {
            min_corr_vol: Some(0.1234),
            min_corr_size: Some(-0.0567),
            ..Default::default()
        },
    });
    assert!(
        brief_cna.contains("baseline price/volume fields"),
        "{brief_cna}"
    );
    assert!(
        !brief_cna.contains("cap/industry") && !brief_cna.contains("/cap"),
        "brief must not claim cap/industry allowed: {brief_cna}"
    );
    assert!(
        brief_cna.contains("corr_vol >= 0.1234"),
        "min_corr_vol must keep exact precision: {brief_cna}"
    );
    assert!(
        brief_cna.contains("corr_size >= -0.0567"),
        "min_corr_size must keep exact precision: {brief_cna}"
    );

    let llm_cna = LlmConfig {
        exclude_field_groups: vec![
            "cap_valuation".into(),
            "industry".into(),
            "fundamental".into(),
            "flow_margin".into(),
            "event".into(),
        ],
        ..Default::default()
    };
    let sys_cna = build_system_prompt_with_auto_flip(
        &llm_cna,
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        "all-stock",
        false,
    );
    for forbidden in [
        "cs_ind_neutralize",
        "dv_ttm",
        "fin_*",
        "margin_*",
        "evt_*",
        "neutralization",
    ] {
        assert!(
            !sys_cna.contains(forbidden),
            "CnA system prompt leaked excluded reference {forbidden:?}"
        );
    }

    // Excluding ohlcv on CnA replaces the `close` TOML example with an allowed Panel field
    // and removes the AdjPrice/RawPrice close-specific typing rule.
    let llm_no_ohlcv = LlmConfig {
        exclude_field_groups: vec!["ohlcv".into(), "cap_valuation".into(), "industry".into()],
        ..Default::default()
    };
    let sys_no_ohlcv = build_system_prompt_with_auto_flip(
        &llm_no_ohlcv,
        &ComplexityGateConfig::default(),
        &WindowProbeConfig {
            enabled: false,
            ..Default::default()
        },
        "all-stock",
        true,
    );
    assert!(!sys_no_ohlcv.contains("ts_ret(close, lookback)"));
    assert!(!sys_no_ohlcv.contains("ts_delay(close, 1)"));

    let opening_cna = build_opening_user_prompt_for_market_with_exclusions(
        MarketDomain::CnA,
        8,
        Some(&brief_cna),
        &LibraryCoverageStats::empty_for_market_with_exclusions(
            MarketDomain::CnA,
            true,
            "all-stock",
            &["cap_valuation".into(), "industry".into()],
        ),
        &[],
        &[],
        &["cap_valuation".into(), "industry".into()],
    );
    assert!(!opening_cna.contains("neutralizations"));

    // 2. Crypto excluding crypto_perp + crypto_sentiment: example, rules, brief, and opening prompt
    //    MUST NOT reference funding_rate, perpetual basis, or open_interest/top_ls_*.
    let crypto_excluded = vec!["crypto_perp".into(), "crypto_sentiment".into()];
    let brief_crypto = format_targeted_research_brief_full(&TargetedResearchBrief {
        market: MarketDomain::Crypto,
        topic: "纯现货量价与订单流",
        preferred_field_groups: &["crypto_orderflow".into()],
        excluded_field_groups: &crypto_excluded,
        guidance_notes: None,
        max_two_sided_turnover: None,
        max_ast_nodes: None,
        max_ast_depth: None,
        auto_flip_sign: None,
        style_gate: StyleGateConfig {
            min_corr_vol: None,
            min_corr_size: None,
            ..Default::default()
        },
    });
    assert!(
        brief_crypto.contains("baseline OHLCV, orderflow fields"),
        "{brief_crypto}"
    );
    assert!(!brief_crypto.contains("funding_rate"));

    let sys_crypto = build_system_prompt_for_market_with_auto_flip(
        &LlmConfig {
            exclude_field_groups: crypto_excluded.clone(),
            ..Default::default()
        },
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        MarketDomain::Crypto,
        "BTCUSDT.BINANCE",
        Some(BarInterval::H1),
        true,
    );
    assert!(
        !sys_crypto.contains("funding_rate"),
        "crypto system prompt example must not reference excluded funding_rate"
    );
    assert!(
        !sys_crypto.contains("open_interest"),
        "crypto system prompt must not reference excluded crypto_sentiment"
    );
    assert!(sys_crypto.contains("ts_mean(close, fast)"));

    let opening_crypto = build_opening_user_prompt_for_market_with_exclusions(
        MarketDomain::Crypto,
        8,
        Some(&brief_crypto),
        &LibraryCoverageStats::empty_for_market_with_exclusions(
            MarketDomain::Crypto,
            false,
            "BTCUSDT.BINANCE",
            &crypto_excluded,
        ),
        &[],
        &[],
        &crypto_excluded,
    );
    assert!(!opening_crypto.contains("funding_rate"));
    assert!(!opening_crypto.contains("perpetual basis"));
    assert!(opening_crypto.contains("orderflow"));

    // Crypto excluding ohlcv + crypto_perp falls back to crypto_orderflow example.
    let sys_crypto_of = build_system_prompt_for_market_with_auto_flip(
        &LlmConfig {
            exclude_field_groups: vec!["ohlcv".into(), "crypto_perp".into()],
            ..Default::default()
        },
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        MarketDomain::Crypto,
        "BTCUSDT.BINANCE",
        Some(BarInterval::H1),
        true,
    );
    assert!(!sys_crypto_of.contains("ts_mean(close"));
    assert!(!sys_crypto_of.contains("funding_rate"));
    assert!(sys_crypto_of.contains("taker_buy_ratio"));

    // Crypto excluding ohlcv + crypto_perp + crypto_orderflow falls back to crypto_sentiment example.
    let sys_crypto_sent = build_system_prompt_for_market_with_auto_flip(
        &LlmConfig {
            exclude_field_groups: vec![
                "ohlcv".into(),
                "crypto_perp".into(),
                "crypto_orderflow".into(),
            ],
            ..Default::default()
        },
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        MarketDomain::Crypto,
        "BTCUSDT.BINANCE",
        Some(BarInterval::H1),
        true,
    );
    assert!(sys_crypto_sent.contains("fill_nan(open_interest, 0)"));

    // Crypto excluding only ohlcv uses crypto_perp example.
    let sys_crypto_perp = build_system_prompt_for_market_with_auto_flip(
        &LlmConfig {
            exclude_field_groups: vec!["ohlcv".into()],
            ..Default::default()
        },
        &ComplexityGateConfig::default(),
        &WindowProbeConfig::default(),
        MarketDomain::Crypto,
        "BTCUSDT.BINANCE",
        Some(BarInterval::H1),
        true,
    );
    assert!(!sys_crypto_perp.contains("ts_mean(close"));
    assert!(sys_crypto_perp.contains("fill_nan(funding_rate, 0)"));
}

#[test]
fn window_probe_trigger_respects_auto_flip_sign() {
    let mut cfg = QualityGateConfig {
        min_rank_ic_mean: 0.02,
        ..Default::default()
    };
    let probe = WindowProbeConfig::default();
    let verdict = QualityVerdict {
        passed: false,
        coverage_ratio: 0.9,
        positive_period_ratio: 0.5,
        positive_month_ratio: None,
        max_single_month_pnl_share: None,
        max_single_period_share: 0.5,
        failures: vec![QualityFailure::WeakRankIc],
    };
    let mut report = qsuite_eval::FactorEvalReport {
        scope_coverage: None,
        research: None,
        expr_hash: "h".into(),
        eval_config_hash: "eh".into(),
        param_overrides_json: "[]".into(),
        config: qsuite_factor_types::eval::EvalSummaryConfig {
            start_date: "2024-01-01".parse().unwrap(),
            end_date: "2024-01-24".parse().unwrap(),
            data_latest_date: "2024-01-24".parse().unwrap(),
            trading_days: 200,
            warmup_days: 1,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: qsuite_factor_types::eval::NeutralizeMode::None,
            exec_price: qsuite_factor_types::eval::ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.1,
            decay: 0,
            booksize: 1_000_000.0,
            ic_horizon: 1,
            quantiles: false,
        },
        rank_ic: qsuite_eval::IcSummary {
            periods: 200,
            mean: Some(-0.025),
            std: Some(0.05),
            ir: Some(-0.5),
            annualized_ir: Some(-7.9),
            t_stat: Some(-3.0),
            win_rate: Some(0.4),
        },
        ic: qsuite_eval::IcSummary {
            periods: 200,
            mean: Some(-0.025),
            std: Some(0.05),
            ir: Some(-0.5),
            annualized_ir: Some(-7.9),
            t_stat: Some(-3.0),
            win_rate: Some(0.4),
        },
        portfolio: qsuite_eval::PortfolioMetrics {
            excess_pnl: 0.0,
            total_excess_return: 0.0,
            ann_excess_return: 0.0,
            ann_raw_return: 0.0,
            ann_excess_vol: Some(0.1),
            ir: Some(0.0),
            max_drawdown: 0.0,
            max_dd_days: 0,
            calmar: None,
            win_days_ratio: 0.5,
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(0.25),
            two_sided_turnover: Some(0.5),
            margin_bps: Some(1.0),
            fitness: Some(0.0),
        },
        constraints: qsuite_eval::ConstraintStats {
            limit_up_blocked_count: 0,
            limit_down_blocked_count: 0,
            suspended_blocked_count: 0,
            blocked_buy_amt: 0.0,
            intended_buy_amt: 1.0,
            limit_up_blocked_ratio: 0.0,
        },
        monthly_breakdown: Vec::new(),
        yearly_breakdown: vec![],
        quantiles: None,
        daily: vec![],
        ic_series: vec![],
    };

    cfg.auto_flip_sign = true;
    assert!(should_trigger_window_probe(&verdict, &report, &cfg, &probe));

    cfg.auto_flip_sign = false;
    assert!(
        !should_trigger_window_probe(&verdict, &report, &cfg, &probe),
        "negative IC must not trigger window probe when auto_flip_sign=false"
    );

    report.rank_ic.mean = Some(0.015);
    assert!(
        should_trigger_window_probe(&verdict, &report, &cfg, &probe),
        "positive IC >= 0.5*min_rank_ic_mean should still trigger window probe"
    );

    // Also unit-test evaluate_style_gate across missing/NaN/pass/fail states.
    let style_cfg = StyleGateConfig {
        min_corr_vol: Some(-0.2),
        min_corr_size: Some(-0.3),
        ..Default::default()
    };
    assert_eq!(
        evaluate_style_gate(&report, &style_cfg),
        vec![StyleFailure::LowCorrVol, StyleFailure::LowCorrSize],
        "missing research metrics must fail closed"
    );
    let research = qsuite_factor_types::eval::ResearchMetrics {
        corr_vol: Some(-0.25),
        corr_size: Some(-0.10),
        ..Default::default()
    };
    report.research = Some(research);
    assert_eq!(
        evaluate_style_gate(&report, &style_cfg),
        vec![StyleFailure::LowCorrVol]
    );
    report.research.as_mut().unwrap().corr_vol = Some(-0.20);
    report.research.as_mut().unwrap().corr_size = Some(-0.30);
    assert!(evaluate_style_gate(&report, &style_cfg).is_empty());
    report.research.as_mut().unwrap().corr_size = Some(f64::NAN);
    assert_eq!(
        evaluate_style_gate(&report, &style_cfg),
        vec![StyleFailure::LowCorrSize]
    );
}

#[test]
fn orchestrator_enforces_exclude_groups_no_auto_flip_and_style_gate_without_tightening_watermark() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = seed_arena(&store);

    // Seed a manual factor with NULL discovery_end_date to prove rejected/blocked candidates
    // never tighten the global watermark (PR #256 invariant).
    let raw_expr = "[steps]\noutput = 'cs_rank(close)'";
    let compiled = qsuite_factor::compile_expr(MarketDomain::CnA, raw_expr).unwrap();
    let manual = match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("manual_seed"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &compiled,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    };
    assert_eq!(manual.discovery_end_date, None);

    // Configure all 3 guards simultaneously:
    // 1) exclude_field_groups = ["cap_valuation", "industry"]
    // 2) auto_flip_sign = false
    // 3) style_gate: min_corr_vol = 0.5, min_corr_size = 0.5 (10-stock fixture has corr_* = None -> fails closed!)
    let mut cfg = MineConfig::parse_toml(BASE_TOML).unwrap();
    cfg.llm.exclude_field_groups = vec!["cap_valuation".into(), "industry".into()];
    cfg.quality_gate.auto_flip_sign = false;
    cfg.style_gate = StyleGateConfig {
        min_corr_vol: Some(0.5),
        min_corr_size: Some(0.5),
        ..Default::default()
    };
    let cfg_toml = toml::to_string(&cfg).unwrap();

    // Round 1 candidates:
    // #0 uses excluded cap_valuation (`pe_ttm`) -> rejected at precheck with disallowed field group(s)
    // #1 uses excluded industry (`cs_ind_neutralize_sector`) -> rejected at precheck
    // #2 valid ohlcv expression with negative IC (`-(cs_rank(ts_ret(close, 1)))`) -> rejected QualityFailed (not flipped)
    // #3 valid ohlcv expression (`cs_rank(ts_ret(close, 1))`) that would pass quality_gate on this fixture,
    //    but fails style_gate post-eval -> rejected QualityFailed with style_failures, never Accepted, never reserve!
    let response = json!({
        "candidates": [
            {
                "name": "banned_cap",
                "hypothesis": "uses excluded cap_valuation",
                "expr_toml": "[steps]\noutput = 'cs_rank(pe_ttm)'"
            },
            {
                "name": "banned_ind",
                "hypothesis": "uses excluded industry op",
                "expr_toml": "[steps]\noutput = 'cs_ind_neutralize_sector(close)'"
            },
            {
                "name": "neg_ic_no_flip",
                "hypothesis": "negative direction should not flip",
                "expr_toml": "[steps]\noutput = 'neg(cs_rank(ts_ret(close, 1)))'"
            },
            {
                "name": "style_blocked",
                "hypothesis": "passes ic but fails style_gate",
                "expr_toml": "[steps]\noutput = 'cs_rank(ts_ret(close, 1))'"
            }
        ]
    })
    .to_string();

    let provider = MockProvider::new(vec![response]);
    let stop = Arc::new(AtomicBool::new(false));
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        cfg,
        cfg_toml,
        stop,
    )
    .with_mining_arena_id(arena_id);

    let summary = miner.run(&provider, None, None).unwrap();
    assert_eq!(summary.total_generated, 4);
    assert_eq!(
        summary.total_accepted, 0,
        "none of the guarded candidates may be accepted"
    );

    // Check attempts & sanitized feedback sent to LLM.
    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts.len(), 4);

    // #0 and #1: precheck rejected with TypeError & clear disallowed field group message
    for (idx, expected_group) in [(0usize, "cap_valuation"), (1usize, "industry")] {
        let a = &attempts[idx];
        assert_eq!(a.outcome, MiningOutcome::TypeError);
        assert_eq!(a.factor_id, None);
        let diag: Value = serde_json::from_str(&a.diagnostic_json).unwrap();
        let err = diag["feedback"]["outcome"]["details"]["error"]
            .as_str()
            .unwrap();
        assert!(
            err.contains("disallowed field group(s)") && err.contains(expected_group),
            "attempt {idx} expected disallowed group {expected_group}, got: {err}"
        );
    }

    // #2: negative IC was NOT flipped to positive and NOT accepted.
    assert_eq!(attempts[2].outcome, MiningOutcome::QualityFailed);
    assert_eq!(attempts[2].factor_id, None);

    // #3: blocked by post-eval style_gate; no factor persisted to factors table, style_failures recorded.
    assert_eq!(attempts[3].outcome, MiningOutcome::QualityFailed);
    assert_eq!(attempts[3].factor_id, None);
    let diag3: Value = serde_json::from_str(&attempts[3].diagnostic_json).unwrap();
    let style_failures = diag3["feedback"]["outcome"]["details"]["style_failures"]
        .as_array()
        .expect("style_failures must be present in feedback");
    assert!(style_failures.contains(&json!("low_corr_vol")));
    assert!(style_failures.contains(&json!("low_corr_size")));

    // Only the initial manual factor exists in factors table (no accepted or reserve factors written).
    assert!(
        store
            .list_accepted_expressions_in_arena(arena_id)
            .unwrap()
            .is_empty()
    );
    let reloaded = store.get_global_factor(&manual.id.to_string()).unwrap();
    assert_eq!(
        reloaded.discovery_end_date, None,
        "guard rejections must never tighten global discovery watermark"
    );
}
