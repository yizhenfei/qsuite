use qsuite_core::TradeDate;
use qsuite_factor_service::{CreateMiningArenaInput, FactorService};
use qsuite_factor_types::{
    eval::{
        ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary,
        NeutralizeMode, PortfolioMetrics, QuantileBucketMetrics, QuantileSummary, ResearchMetrics,
        YearlyMetrics,
    },
    gate::QualityGateConfig,
};
use qsuite_worker_proto::gate::{
    QualityFailure, evaluate_arena_admission_gate, evaluate_quality_gate, passes_signal_gate,
};
use tempfile::tempdir;

fn make_report(
    ic_horizon: usize,
    periods: usize,
    rank_ic_mean: f64,
    rank_ic_ann_ir: f64,
    margin_bps: f64,
    two_sided_turnover: f64,
    rank_autocorr_1d: f64,
) -> FactorEvalReport {
    let start_date: TradeDate = "2019-01-02".parse().unwrap();
    let end_date: TradeDate = "2021-12-31".parse().unwrap();
    let base_portfolio = PortfolioMetrics {
        excess_pnl: 250_000.0,
        total_excess_return: 0.25,
        ann_excess_return: 0.08,
        ann_raw_return: 0.12,
        ann_excess_vol: Some(0.06),
        ir: Some(1.30),
        max_drawdown: 0.06,
        max_dd_days: 25,
        calmar: Some(1.30),
        win_days_ratio: 0.56,
        avg_long_count: 200.0,
        avg_pool_count: 80.0,
        one_sided_turnover: Some(0.10),
        two_sided_turnover: Some(two_sided_turnover),
        margin_bps: Some(margin_bps),
        fitness: Some(0.55),
    };
    FactorEvalReport {
        scope_coverage: None,
        research: Some(ResearchMetrics {
            rank_ic_1d: Some(0.008),
            rank_ic_5d: Some(rank_ic_mean),
            rank_ic_ir_ann_5d: Some(rank_ic_ann_ir),
            rank_autocorr_1d: Some(rank_autocorr_1d),
            ..Default::default()
        }),
        expr_hash: "h".into(),
        eval_config_hash: "c".into(),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date,
            end_date,
            data_latest_date: end_date,
            trading_days: 750,
            warmup_days: 20,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            fee_bps: 15.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon,
            quantiles: true,
        },
        ic: IcSummary {
            periods,
            mean: Some(rank_ic_mean),
            std: Some(0.04),
            ir: Some(0.22),
            annualized_ir: Some(rank_ic_ann_ir),
            t_stat: Some(2.70),
            win_rate: Some(0.60),
        },
        rank_ic: IcSummary {
            periods,
            mean: Some(rank_ic_mean),
            std: Some(0.04),
            ir: Some(0.22),
            annualized_ir: Some(rank_ic_ann_ir),
            t_stat: Some(2.70),
            win_rate: Some(0.60),
        },
        portfolio: base_portfolio.clone(),
        constraints: ConstraintStats::default(),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: vec![
            YearlyMetrics {
                year: 2019,
                trading_days: 250,
                metrics: base_portfolio.clone(),
            },
            YearlyMetrics {
                year: 2020,
                trading_days: 250,
                metrics: base_portfolio.clone(),
            },
            YearlyMetrics {
                year: 2021,
                trading_days: 250,
                metrics: base_portfolio,
            },
        ],
        quantiles: Some(QuantileSummary {
            buckets: std::array::from_fn(|i| QuantileBucketMetrics {
                label: format!("Q{}", i + 1),
                ann_excess_return: [0.0, 0.02, 0.04, 0.06, 0.08][i],
                ir: Some(0.5),
            }),
            top_bottom_spread_ann: 0.08,
            monotonicity: Some(0.90),
        }),
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

#[test]
fn weak_1d_strong_5d_factor_rejected_in_1d_arena_and_accepted_in_5d_arena() {
    let dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(dir.path().join("factor.db")).unwrap();

    let arena_1d = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_1d",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2021-12-31",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();
    let arena_5d = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_5d",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2021-12-31",
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap();

    let mut gate_1d = QualityGateConfig::default();
    arena_1d.tighten_quality_gate(&mut gate_1d);
    let mut gate_5d = QualityGateConfig::default();
    arena_5d.tighten_quality_gate(&mut gate_5d);
    assert_eq!(gate_1d.min_ic_periods, Some(200));
    assert_eq!(gate_5d.min_ic_periods, Some(40));

    // Same economic signal: weak 1d (0.008 < 0.015), strong 5d (0.025, 150 non-overlapping 5d periods).
    let report_1d = make_report(1, 750, 0.008, 0.90, 18.0, 0.20, 0.85);
    let report_5d = make_report(5, 150, 0.025, 1.80, 18.0, 0.20, 0.85);

    assert!(!passes_signal_gate(
        &report_1d.rank_ic,
        report_1d.portfolio.avg_pool_count,
        100.0,
        &gate_1d,
    ));
    let v_1d = evaluate_quality_gate(&report_1d, 100.0, &gate_1d);
    assert!(!v_1d.passed);
    assert!(v_1d.failures.contains(&QualityFailure::WeakRankIc));

    assert!(passes_signal_gate(
        &report_5d.rank_ic,
        report_5d.portfolio.avg_pool_count,
        100.0,
        &gate_5d,
    ));
    let v_5d = evaluate_quality_gate(&report_5d, 100.0, &gate_5d);
    assert!(v_5d.passed, "expected 5d pass, got {:?}", v_5d.failures);
}

#[test]
fn arena5_calibrated_four_way_and_gate_allows_0010_and_enforces_margin_ir_ic() {
    let dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(dir.path().join("factor.db")).unwrap();

    // Linxi Arena 5 empirical recommendation package.
    let arena5 = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena5_linxi",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2021-12-31",
            ic_horizon: Some(5),
            max_two_sided_turnover: Some(0.25),
            min_margin_bps: Some(15.0),
            min_rank_autocorr_1d: Some(0.80),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(1.531),
            ..Default::default()
        })
        .unwrap();

    let mut qg = QualityGateConfig::default();
    arena5.tighten_quality_gate(&mut qg);
    assert_eq!(qg.min_ic_periods, Some(40));
    assert_eq!(qg.min_rank_ic_mean, 0.009);
    assert_eq!(qg.min_rank_ic_ann_ir, 1.531);
    assert_eq!(qg.min_margin_bps, 15.0);
    assert_eq!(qg.max_two_sided_turnover, Some(0.25));
    assert_eq!(qg.min_rank_autocorr_1d, Some(0.80));

    let admission_gate = arena5.admission_gate().expect("admission gate");

    // 1. rank_ic_5d = 0.010 (< old default 0.015!), ann_ir = 1.60 (>= 1.531), margin = 16.0 (>= 15.0),
    //    turnover = 0.22 (<= 0.25), autocorr = 0.85 (>= 0.80), periods = 150 (>= 40) -> PASSES!
    let pass_report = make_report(5, 150, 0.010, 1.60, 16.0, 0.22, 0.85);
    assert!(passes_signal_gate(
        &pass_report.rank_ic,
        pass_report.portfolio.avg_pool_count,
        100.0,
        &qg,
    ));
    assert!(evaluate_quality_gate(&pass_report, 100.0, &qg).passed);
    assert!(evaluate_arena_admission_gate(&pass_report, 100.0, &admission_gate).passed);

    // 2. margin_bps = 14.9 < 15.0 -> STRICTLY REJECTED under four-way AND (even though IC/IR pass).
    let low_margin = make_report(5, 150, 0.010, 1.60, 14.9, 0.22, 0.85);
    let v_margin = evaluate_quality_gate(&low_margin, 100.0, &qg);
    assert!(!v_margin.passed);
    assert_eq!(v_margin.failures, vec![QualityFailure::LowTurnoverMargin]);
    let v_gru_margin = evaluate_arena_admission_gate(&low_margin, 100.0, &admission_gate);
    assert!(!v_gru_margin.passed);
    assert_eq!(
        v_gru_margin.failures,
        vec![QualityFailure::LowTurnoverMargin]
    );

    // 3. ann_ir = 1.50 < 1.531 -> STRICTLY REJECTED.
    let low_ir = make_report(5, 150, 0.010, 1.50, 16.0, 0.22, 0.85);
    let v_ir = evaluate_quality_gate(&low_ir, 100.0, &qg);
    assert!(!v_ir.passed);
    assert_eq!(v_ir.failures, vec![QualityFailure::LowRankIcIr]);
    let v_gru_ir = evaluate_arena_admission_gate(&low_ir, 100.0, &admission_gate);
    assert!(!v_gru_ir.passed);
    assert_eq!(v_gru_ir.failures, vec![QualityFailure::LowRankIcIr]);

    // 4. rank_ic_5d = 0.008 < 0.009 -> STRICTLY REJECTED.
    let low_ic = make_report(5, 150, 0.008, 1.60, 16.0, 0.22, 0.85);
    let v_ic = evaluate_quality_gate(&low_ic, 100.0, &qg);
    assert!(!v_ic.passed);
    assert_eq!(v_ic.failures, vec![QualityFailure::WeakRankIc]);
    let v_gru_ic = evaluate_arena_admission_gate(&low_ic, 100.0, &admission_gate);
    assert!(!v_gru_ic.passed);
    assert_eq!(v_gru_ic.failures, vec![QualityFailure::WeakRankIc]);
}

#[test]
fn explicit_default_quality_gate_fields_reject_strictly_and_never_tighten_watermark() {
    use qsuite_core::MarketDomain;
    use qsuite_factor::compile_expr;
    use qsuite_factor_service::{
        CreateFactorCmd, DuplicatePolicy, EvalReportPayload, FactorCreateOrigin, FactorDefinition,
        MinedFactorSource, MiningArenaFactorStatus, SaveMinedFactorCmd,
    };
    use qsuite_factor_types::gate::QualityGateExplicit;

    let dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(dir.path().join("factor.db")).unwrap();

    // Arena A: 5d / min_rank_ic = 0.009 / min_rank_ic_ann_ir = 1.531 / min_margin_bps = 15.0
    let arena_a = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_5d_strict_explicit",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2021-12-31",
            ic_horizon: Some(5),
            min_margin_bps: Some(15.0),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(1.531),
            ..Default::default()
        })
        .unwrap();

    // Arena B: 5d / min_rank_ic = 0.009 / min_rank_ic_ann_ir = 0.75 (looser than default 1.00)
    let arena_b = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_5d_loose_ir",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2021-12-31",
            ic_horizon: Some(5),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(0.75),
            ..Default::default()
        })
        .unwrap();

    // Candidate factor: 150 periods, rank_ic_5d = 0.012, ann_ir = 1.60, margin = 16.0.
    let rep_a = make_report(5, 150, 0.012, 1.60, 16.0, 0.20, 0.85);

    // 1. min_ic_periods: omitted (40) PASSES; explicit 199 AND explicit 200 BOTH REJECT even after execution-time floor check!
    let mut g_omit = QualityGateConfig::default();
    arena_a.tighten_quality_gate_with_explicit(&mut g_omit, QualityGateExplicit::default());
    arena_a.enforce_quality_gate_floors(&mut g_omit);
    assert_eq!(g_omit.min_ic_periods, Some(40));
    assert!(evaluate_quality_gate(&rep_a, 100.0, &g_omit).passed);

    for explicit_periods in [199_usize, 200_usize] {
        let mut g = QualityGateConfig {
            min_ic_periods: Some(explicit_periods),
            ..QualityGateConfig::default()
        };
        arena_a.tighten_quality_gate_with_explicit(
            &mut g,
            QualityGateExplicit {
                min_ic_periods: true,
                ..Default::default()
            },
        );
        arena_a.enforce_quality_gate_floors(&mut g);
        assert_eq!(g.min_ic_periods, Some(explicit_periods));
        let verdict = evaluate_quality_gate(&rep_a, 100.0, &g);
        assert!(
            !verdict.passed,
            "explicit min_ic_periods={explicit_periods} must reject 150-period report"
        );
        assert!(
            verdict
                .failures
                .contains(&QualityFailure::InsufficientPeriods)
        );
    }

    // 2. min_rank_ic_mean: omitted (0.009) PASSES; explicit 0.0149 AND explicit 0.015 BOTH REJECT!
    for explicit_ic in [0.0149_f64, 0.015_f64] {
        let mut g = QualityGateConfig {
            min_rank_ic_mean: explicit_ic,
            ..QualityGateConfig::default()
        };
        arena_a.tighten_quality_gate_with_explicit(
            &mut g,
            QualityGateExplicit {
                min_rank_ic_mean: true,
                ..Default::default()
            },
        );
        arena_a.enforce_quality_gate_floors(&mut g);
        assert_eq!(g.min_rank_ic_mean, explicit_ic);
        let verdict = evaluate_quality_gate(&rep_a, 100.0, &g);
        assert!(
            !verdict.passed,
            "explicit min_rank_ic_mean={explicit_ic} must reject 0.012 report"
        );
        assert!(verdict.failures.contains(&QualityFailure::WeakRankIc));
    }

    // 3. min_rank_ic_ann_ir: on arena_b (0.75), candidate with ann_ir=0.90 PASSES when omitted,
    //    and REJECTS when caller explicitly sets min_rank_ic_ann_ir = 1.00!
    let rep_b = make_report(5, 150, 0.012, 0.90, 16.0, 0.20, 0.85);
    let mut g_b_omit = QualityGateConfig::default();
    arena_b.tighten_quality_gate_with_explicit(&mut g_b_omit, QualityGateExplicit::default());
    arena_b.enforce_quality_gate_floors(&mut g_b_omit);
    assert_eq!(g_b_omit.min_rank_ic_ann_ir, 0.75);
    assert!(evaluate_quality_gate(&rep_b, 100.0, &g_b_omit).passed);

    let mut g_b_explicit = QualityGateConfig {
        min_rank_ic_ann_ir: 1.00,
        ..QualityGateConfig::default()
    };
    arena_b.tighten_quality_gate_with_explicit(
        &mut g_b_explicit,
        QualityGateExplicit {
            min_rank_ic_ann_ir: true,
            ..Default::default()
        },
    );
    arena_b.enforce_quality_gate_floors(&mut g_b_explicit);
    assert_eq!(g_b_explicit.min_rank_ic_ann_ir, 1.00);
    let v_b = evaluate_quality_gate(&rep_b, 100.0, &g_b_explicit);
    assert!(!v_b.passed);
    assert!(v_b.failures.contains(&QualityFailure::LowRankIcIr));

    // 4. Watermark protection: rejecting this factor in earlier arena_a (2021-12-31) MUST NOT
    //    tighten an existing factor's global discovery_end_date (2025-12-31).
    let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
    let created = svc
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("wm_guard_vol"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some("2025-12-31".parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let fid = match created {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let mut rej_report = rep_a.clone();
    rej_report.expr_hash = checked.expr_hash.clone();
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: arena_a.id,
        job_id: None,
        factor: CreateFactorCmd {
            market: MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                arena_id: arena_a.id,
                source: MinedFactorSource::Llm,
                source_model: Some("m"),
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        },
        eval: EvalReportPayload::CrossSectional(&rej_report),
        fingerprint: None,
        status: MiningArenaFactorStatus::Rejected,
        status_note: Some("rejected by explicit min_ic_periods=200"),
    })
    .unwrap();
    let persisted = svc.get_global_factor(&fid.to_string()).unwrap();
    assert_eq!(persisted.discovery_end_date.as_deref(), Some("2025-12-31"));
}
