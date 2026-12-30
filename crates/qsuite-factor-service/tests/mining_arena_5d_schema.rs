use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    ArenaRejectReason, ArenaRejectionOrigin, ArenaRejectionQuery, CreateFactorCmd,
    CreateGruFactorInput, CreateGruMiningAttemptInput, CreateGruMiningRunInput,
    CreateMiningArenaInput, DuplicatePolicy, EvalReportPayload, FactorCreateOrigin,
    FactorDefinition, FactorService, FactorServiceError, FactorSource, FactorStatus,
    GruMiningOutcome, GruMiningRunStatus, LineageVisibility, MinedFactorSource,
    MiningArenaFactorStatus, PreparedRawFingerprint, SaveArenaRejectionCmd, SaveMinedFactorCmd,
    UpdateGruMiningRunInput, UpdateMiningArenaInput, migrate_factor_schema,
};
use qsuite_factor_types::{
    eval::{
        ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary,
        NeutralizeMode, PortfolioMetrics, ResearchMetrics,
    },
    gate::{QualityGateConfig, QualityGateExplicit},
    gp::GpMineConfig,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-arena-5d-{prefix}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sample_report(
    expr_hash: &str,
    start: &str,
    end: &str,
    ic_horizon: usize,
    rank_ic_mean: f64,
    rank_ic_ann_ir: f64,
) -> FactorEvalReport {
    let start_date: TradeDate = start.parse().unwrap();
    let end_date: TradeDate = end.parse().unwrap();
    FactorEvalReport {
        scope_coverage: None,
        research: Some(ResearchMetrics {
            rank_ic_1d: Some(0.008),
            rank_ic_5d: Some(rank_ic_mean),
            rank_ic_ir_ann_5d: Some(rank_ic_ann_ir),
            rank_autocorr_1d: Some(0.85),
            ..Default::default()
        }),
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: format!("eval-hash-{ic_horizon}-{start}-{end}"),
        param_overrides_json: "{}".to_owned(),
        config: EvalSummaryConfig {
            start_date,
            end_date,
            data_latest_date: end_date,
            trading_days: 750,
            warmup_days: 20,
            universe: "all-stock".to_owned(),
            benchmark: "000300.SH".to_owned(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon,
            quantiles: true,
        },
        ic: IcSummary {
            periods: 150,
            mean: Some(rank_ic_mean),
            std: Some(0.05),
            ir: Some(0.22),
            annualized_ir: Some(rank_ic_ann_ir),
            t_stat: Some(2.7),
            win_rate: Some(0.62),
        },
        rank_ic: IcSummary {
            periods: 150,
            mean: Some(rank_ic_mean),
            std: Some(0.045),
            ir: Some(0.22),
            annualized_ir: Some(rank_ic_ann_ir),
            t_stat: Some(2.7),
            win_rate: Some(0.62),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 500_000.0,
            total_excess_return: 0.25,
            ann_excess_return: 0.08,
            ann_raw_return: 0.12,
            ann_excess_vol: Some(0.05),
            ir: Some(1.6),
            max_drawdown: 0.05,
            max_dd_days: 20,
            calmar: Some(1.6),
            win_days_ratio: 0.55,
            avg_long_count: 200.0,
            avg_pool_count: 1000.0,
            one_sided_turnover: Some(0.10),
            two_sided_turnover: Some(0.20),
            margin_bps: Some(16.0),
            fitness: Some(0.6),
        },
        constraints: ConstraintStats::default(),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

#[test]
fn v37_to_v38_upgrade_preserves_existing_arenas_as_1d_defaults() {
    let dir = TempDir::new("v37-upgrade");
    let db_path = dir.0.join("factor.db");

    // Create a genuine v37 database and insert a legacy arena row.
    let mut conn = FactorService::open_at_version(&db_path, 37).unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, max_two_sided_turnover, min_margin_bps, min_rank_autocorr_1d,
            status, created_at, updated_at
        ) VALUES(
            'cn_a', '1d', 10.0, 'legacy_arena_1', 'pre-v38 arena',
            'all-stock', '000300.SH', 60, 'sector', 'open',
            '2018-01-02', '2022-12-30', 0.80, 10.0, 0.70,
            'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
        )",
        [],
    )
    .unwrap();

    // Upgrade to v38 via formal migrator.
    migrate_factor_schema(&mut conn).unwrap();
    drop(conn);

    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let detail = svc.get_mining_arena("legacy_arena_1").unwrap();
    assert_eq!(detail.arena.ic_horizon, 1);
    assert_eq!(detail.arena.min_rank_ic, None);
    assert_eq!(detail.arena.min_rank_ic_ann_ir, None);
    assert_eq!(detail.arena.max_two_sided_turnover, Some(0.80));
    assert_eq!(detail.arena.min_margin_bps, Some(10.0));
    assert_eq!(detail.arena.min_rank_autocorr_1d, Some(0.70));

    // Legacy 1d arena leaves QualityGateConfig::default() min_ic_periods & RankIC untouched.
    let mut qg = QualityGateConfig::default();
    detail.arena.tighten_quality_gate(&mut qg);
    assert_eq!(qg.min_ic_periods, Some(200));
    assert_eq!(qg.min_rank_ic_mean, 0.015);
    assert_eq!(qg.min_rank_ic_ann_ir, 1.00);
    assert_eq!(qg.max_two_sided_turnover, Some(0.80));
    assert_eq!(qg.min_margin_bps, 10.0);
    assert_eq!(qg.min_rank_autocorr_1d, Some(0.70));
}

#[test]
fn arena_5d_validation_crypto_rejection_and_lock_enforcement() {
    let dir = TempDir::new("validation");
    let svc = FactorService::open_pool_default(dir.0.join("factor.db")).unwrap();

    // Linxi Arena 5 calibrated parameters including small 0.009 min_rank_ic.
    let arena5 = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_5d_lowfreq",
            description: "5d mid-low freq arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2022-12-30",
            ic_horizon: Some(5),
            max_two_sided_turnover: Some(0.25),
            min_margin_bps: Some(15.0),
            min_rank_autocorr_1d: Some(0.80),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(1.531),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(arena5.ic_horizon, 5);
    assert_eq!(arena5.min_rank_ic, Some(0.009));
    assert_eq!(arena5.min_rank_ic_ann_ir, Some(1.531));

    // Invalid cn_a ic_horizon / min_rank_ic / min_rank_ic_ann_ir rejected with InvalidInput.
    for bad_horizon in [0_u32, 2, 10, 20] {
        let err = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name: &format!("bad_h_{bad_horizon}"),
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2019-01-02",
                end_date: "2022-12-30",
                ic_horizon: Some(bad_horizon),
                ..Default::default()
            })
            .unwrap_err();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(_)),
            "{err:?}"
        );
    }
    for bad_ic in [0.0, -0.005, 1.0001, f64::NAN, f64::INFINITY] {
        let err = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name: "bad_ic",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2019-01-02",
                end_date: "2022-12-30",
                ic_horizon: Some(5),
                min_rank_ic: Some(bad_ic),
                ..Default::default()
            })
            .unwrap_err();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(_)),
            "{err:?}"
        );
    }
    for bad_ir in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let err = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name: "bad_ir",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2019-01-02",
                end_date: "2022-12-30",
                ic_horizon: Some(5),
                min_rank_ic_ann_ir: Some(bad_ir),
                ..Default::default()
            })
            .unwrap_err();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(_)),
            "{err:?}"
        );
    }

    // Crypto strictly rejects ic_horizon=5, min_rank_ic, min_rank_ic_ann_ir.
    let crypto_bad_h = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_bad_h",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2024-12-31",
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        matches!(crypto_bad_h, FactorServiceError::InvalidInput(ref m) if m.contains("ic_horizon")),
        "{crypto_bad_h:?}"
    );
    let crypto_bad_ic = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_bad_ic",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2024-12-31",
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(1.531),
            ..Default::default()
        })
        .unwrap_err();
    assert!(
        matches!(
            crypto_bad_ic,
            FactorServiceError::InvalidInput(ref m)
                if m.contains("min_rank_ic") && m.contains("min_rank_ic_ann_ir")
        ),
        "{crypto_bad_ic:?}"
    );

    // Contract check rejects eval with mismatched ic_horizon (1d eval saved into 5d arena).
    let checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(close, 20)'").unwrap();
    let mut bad_1d_report = sample_report(
        &checked.expr_hash,
        "2019-01-02",
        "2022-12-30",
        1,
        0.025,
        1.8,
    );
    bad_1d_report.config.fee_bps = 15.0;
    let mismatch = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena5.id,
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
                    arena_id: arena5.id,
                    source: MinedFactorSource::Llm,
                    source_model: Some("test-model"),
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&bad_1d_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap_err();
    assert!(
        matches!(mismatch, FactorServiceError::InvalidInput(ref m) if m.contains("ic_horizon")),
        "{mismatch:?}"
    );

    // Saving a valid 5d eval locks the arena; subsequent ic_horizon / min_rank_ic* edits return 409 Conflict.
    let mut ok_5d_report = sample_report(
        &checked.expr_hash,
        "2019-01-02",
        "2022-12-30",
        5,
        0.025,
        1.8,
    );
    ok_5d_report.config.fee_bps = 15.0;
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: arena5.id,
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
                arena_id: arena5.id,
                source: MinedFactorSource::Llm,
                source_model: Some("test-model"),
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        },
        eval: EvalReportPayload::CrossSectional(&ok_5d_report),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: None,
    })
    .unwrap();

    for update in [
        UpdateMiningArenaInput {
            ic_horizon: Some(1),
            ..Default::default()
        },
        UpdateMiningArenaInput {
            min_rank_ic: Some(Some(0.012)),
            ..Default::default()
        },
        UpdateMiningArenaInput {
            min_rank_ic_ann_ir: Some(None),
            ..Default::default()
        },
    ] {
        let err = svc
            .update_mining_arena(&arena5.id.to_string(), update)
            .unwrap_err();
        assert!(matches!(err, FactorServiceError::Conflict(_)), "{err:?}");
    }
}

#[test]
fn tighten_quality_gate_and_gp_config_scale_5d_periods_and_baseline_merge() {
    let dir = TempDir::new("tighten");
    let svc = FactorService::open_pool_default(dir.0.join("factor.db")).unwrap();
    let arena5 = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena5_tighten",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2022-12-30",
            ic_horizon: Some(5),
            max_two_sided_turnover: Some(0.25),
            min_margin_bps: Some(15.0),
            min_rank_autocorr_1d: Some(0.80),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(1.531),
            ..Default::default()
        })
        .unwrap();

    // 1. Default job config gets 5d scaled periods (200->40), arena baseline 0.009 (<0.015), and 1.531.
    let mut qg = QualityGateConfig::default();
    arena5.tighten_quality_gate(&mut qg);
    assert_eq!(qg.min_ic_periods, Some(40));
    assert_eq!(qg.min_rank_ic_mean, 0.009);
    assert_eq!(qg.min_rank_ic_ann_ir, 1.531);
    assert_eq!(qg.max_two_sided_turnover, Some(0.25));
    assert_eq!(qg.min_margin_bps, 15.0);
    assert_eq!(qg.min_rank_autocorr_1d, Some(0.80));

    // Idempotent on second execution-time tighten.
    let snap = qg.clone();
    arena5.tighten_quality_gate(&mut qg);
    assert_eq!(qg, snap);

    // 2. Caller cannot relax past arena baseline (0.005 -> 0.009; 1.0 -> 1.531).
    let mut relaxed = QualityGateConfig {
        min_rank_ic_mean: 0.005,
        min_rank_ic_ann_ir: 1.10,
        min_ic_periods: Some(80),
        ..QualityGateConfig::default()
    };
    arena5.tighten_quality_gate_with_explicit(
        &mut relaxed,
        QualityGateExplicit {
            min_rank_ic_mean: true,
            min_rank_ic_ann_ir: true,
            min_ic_periods: true,
            ..Default::default()
        },
    );
    assert_eq!(relaxed.min_rank_ic_mean, 0.009);
    assert_eq!(relaxed.min_rank_ic_ann_ir, 1.531);
    assert_eq!(relaxed.min_ic_periods, Some(80));

    // 3. Explicit tighter caller setting (even when equal to old default 0.015) is preserved.
    let mut tighter = QualityGateConfig::default();
    arena5.tighten_quality_gate_with_explicit(
        &mut tighter,
        QualityGateExplicit {
            min_rank_ic_mean: true,
            min_rank_ic_ann_ir: false,
            min_ic_periods: true,
            ..Default::default()
        },
    );
    assert_eq!(tighter.min_rank_ic_mean, 0.015);
    assert_eq!(tighter.min_rank_ic_ann_ir, 1.531);
    assert_eq!(tighter.min_ic_periods, Some(200));

    // 4. GP config scales both quality_gate.min_ic_periods (200->40) and fitness.min_ic_periods (120->24).
    let mut gp = GpMineConfig::default();
    arena5.tighten_gp_config(&mut gp);
    assert_eq!(gp.quality_gate.min_ic_periods, Some(40));
    assert_eq!(gp.quality_gate.min_rank_ic_mean, 0.009);
    assert_eq!(gp.quality_gate.min_rank_ic_ann_ir, 1.531);
    assert_eq!(gp.fitness.min_ic_periods, 24);
    assert_eq!(gp.fitness.min_rank_autocorr, 0.80);
}

#[test]
fn pr256_watermark_invariant_preserved_on_5d_arena() {
    let dir = TempDir::new("watermark");
    let svc = FactorService::open_pool_default(dir.0.join("factor.db")).unwrap();

    let late_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "late_5d",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2024-12-31",
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap();
    let early_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "early_5d",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2018-01-02",
            end_date: "2021-12-31",
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap();

    let checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(volume, 10)'").unwrap();
    let late_report = sample_report(&checked.expr_hash, "2020-01-02", "2024-12-31", 5, 0.02, 1.6);
    let saved = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: late_arena.id,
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
                    arena_id: late_arena.id,
                    source: MinedFactorSource::Llm,
                    source_model: Some("m"),
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&late_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert_eq!(
        saved.factor.discovery_end_date.as_deref(),
        Some("2024-12-31")
    );

    // Rejected in earlier 5d arena MUST NOT tighten global discovery_end_date.
    let early_report = sample_report(
        &checked.expr_hash,
        "2018-01-02",
        "2021-12-31",
        5,
        0.008,
        0.7,
    );
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: early_arena.id,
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
                arena_id: early_arena.id,
                source: MinedFactorSource::Llm,
                source_model: Some("m"),
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        },
        eval: EvalReportPayload::CrossSectional(&early_report),
        fingerprint: None,
        status: MiningArenaFactorStatus::Rejected,
        status_note: Some("weak 5d ic"),
    })
    .unwrap();
    let after_reject = svc
        .get_factor_in_arena(late_arena.id, &saved.factor.id.to_string())
        .unwrap();
    assert_eq!(
        after_reject.discovery_end_date.as_deref(),
        Some("2024-12-31")
    );

    // Accepted in earlier 5d arena DOES tighten global discovery_end_date to 2021-12-31.
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: early_arena.id,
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
                arena_id: early_arena.id,
                source: MinedFactorSource::Llm,
                source_model: Some("m"),
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        },
        eval: EvalReportPayload::CrossSectional(&early_report),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: None,
    })
    .unwrap();
    let after_accept = svc
        .get_factor_in_arena(late_arena.id, &saved.factor.id.to_string())
        .unwrap();
    assert_eq!(
        after_accept.discovery_end_date.as_deref(),
        Some("2021-12-31")
    );
}

#[test]
fn v37_to_v38_legacy_5d_recovery_and_cross_horizon_dedup_isolation() {
    let dir = TempDir::new("v37-5d-recovery");
    let db_path = dir.0.join("factor.db");

    // 1. Build a genuine v37 database containing a default arena + a legacy 5d factor evaluation
    //    bound in mining_arena_factors.
    let mut conn = FactorService::open_at_version(&db_path, 37).unwrap();
    let checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(close, 15)'").unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
        ) VALUES(
            7, 'cn_a', '1d', 0.0, 'pre_v38_arena', '',
            'all-stock', '000300.SH', 60, 'sector', 'open',
            '2019-01-02', '2022-12-30', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
        )",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO factors(
            id, market, kind, name, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
            source, discovery_end_date, created_at, updated_at
        ) VALUES(
            70, 'cn_a', 'expr', 'legacy_5d_factor', ?1, ?2, ?3, ?4,
            'llm', '2022-12-30', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
        )",
        rusqlite::params![
            checked.expr_toml,
            checked.expr_hash,
            checked.canonical_hash,
            checked.oriented_canonical_hash,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO factor_evals(
            id, factor_id, eval_config_hash, market, bar_interval, fee_bps,
            data_latest_date, start_date, end_date, trading_days,
            universe, benchmark, min_list_days, neutralize, exec_price,
            truncation, decay, booksize, ic_horizon, param_overrides_json,
            ic_periods, excess_pnl, total_excess_return, ann_excess_return, ann_raw_return,
            max_drawdown, max_dd_days, win_days_ratio, avg_long_count, avg_pool_count,
            limit_up_blocked_count, limit_up_blocked_ratio, limit_down_blocked_count,
            suspended_blocked_count, detail_json, evaluated_at
        ) VALUES(
            700, 70, 'legacy-5d-hash', 'cn_a', '1d', 0.0,
            '2022-12-30', '2019-01-02', '2022-12-30', 750,
            'all-stock', '000300.SH', 60, 'sector', 'open',
            0.08, 0, 10000000.0, 5, '{}',
            150, 1000.0, 0.1, 0.05, 0.08,
            0.05, 10, 0.55, 100.0, 1000.0,
            0, 0.0, 0, 0, '{}', '2026-01-01T00:00:00Z'
        )",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mining_arena_factors(
            arena_id, factor_id, eval_id, status, origin, added_at, updated_at
        ) VALUES(7, 70, 700, 'accepted', 'llm', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();

    // 2. Upgrade to v38; legacy arena defaults to ic_horizon = 1.
    migrate_factor_schema(&mut conn).unwrap();
    drop(conn);

    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let arena = svc.get_mining_arena("7").unwrap().arena;
    assert_eq!(arena.ic_horizon, 1);

    // 3. Cross-horizon dedup isolation: 1d arena MUST NOT falsely match legacy 5d evaluation!
    assert_eq!(
        svc.check_candidates(7, &[&checked], true).unwrap(),
        vec![None],
        "1d arena must not hit legacy 5d member during pre-compute dedup"
    );
    assert!(
        svc.check_candidates_for_horizon(7, &[&checked], true, Some(5))
            .unwrap()[0]
            .is_some(),
        "explicit 5d horizon lookup matches legacy 5d member"
    );
    assert!(
        svc.list_arena_factor_hashes(7, None, 100)
            .unwrap()
            .is_empty(),
        "GP 1d preloaded hashes must not include legacy 5d member"
    );
    assert!(
        svc.list_accepted_expr_seeds_in_arena(7, None)
            .unwrap()
            .is_empty()
    );
    assert!(svc.accepted_factor_ids_in_arena(7).unwrap().is_empty());
    assert!(
        svc.lookup_factor_hashes_in_arena(7, &[checked.expr_hash.as_str()])
            .unwrap()
            .is_empty(),
        "GRU/arena hash lookup must not hit legacy 5d member on a 1d arena"
    );
    assert!(
        svc.list_accepted_expressions_in_arena(7)
            .unwrap()
            .is_empty(),
        "accepted expressions in 1d arena must exclude legacy 5d member"
    );

    // 4. Pre-v38 in-flight 5d single-factor eval recovery succeeds via legacy path,
    //    while strict save_factor_eval_in_arena_in still rejects mismatched ic_horizon.
    let rep_5d = sample_report(&checked.expr_hash, "2019-01-02", "2022-12-30", 5, 0.02, 1.6);
    let strict_err = svc
        .write_tx(|tx| FactorService::save_factor_eval_in_arena_in(tx, 7, "70", &rep_5d))
        .unwrap_err();
    assert!(matches!(strict_err, FactorServiceError::InvalidInput(_)));
    let (_, legacy_eval_id) = svc
        .write_tx(|tx| FactorService::save_legacy_factor_eval_in_arena_in(tx, 7, "70", &rep_5d))
        .unwrap();
    assert!(legacy_eval_id > 0);

    // 5. Resumed pre-v38 5d LLM run can save via save_mined_factor_with_horizon_check_in(..., false),
    //    and a subsequent 1d run re-binds the factor to 1d so 1d dedup then matches.
    let rep_1d = sample_report(&checked.expr_hash, "2019-01-02", "2022-12-30", 1, 0.02, 1.6);
    svc.write_tx(|tx| {
        FactorService::save_mined_factor_with_horizon_check_in(
            tx,
            SaveMinedFactorCmd {
                arena_id: 7,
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
                        arena_id: 7,
                        source: MinedFactorSource::Llm,
                        source_model: Some("m"),
                    },
                    on_duplicate: DuplicatePolicy::ReuseOriented,
                },
                eval: EvalReportPayload::CrossSectional(&rep_5d),
                fingerprint: None,
                status: MiningArenaFactorStatus::Accepted,
                status_note: None,
            },
            false,
        )
    })
    .unwrap();
    assert_eq!(
        svc.check_candidates(7, &[&checked], true).unwrap(),
        vec![None]
    );

    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: 7,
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
                arena_id: 7,
                source: MinedFactorSource::Llm,
                source_model: Some("m"),
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        },
        eval: EvalReportPayload::CrossSectional(&rep_1d),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: None,
    })
    .unwrap();
    assert!(
        svc.check_candidates(7, &[&checked], true).unwrap()[0].is_some(),
        "once evaluated on 1d, 1d dedup matches cleanly"
    );
    assert!(
        svc.lookup_factor_hashes_in_arena(7, &[checked.expr_hash.as_str()])
            .unwrap()
            .contains_key(&checked.expr_hash),
        "once evaluated on 1d, arena hash lookup matches"
    );
    assert_eq!(
        svc.list_accepted_expressions_in_arena(7).unwrap().len(),
        1,
        "once evaluated on 1d, accepted expressions includes the factor"
    );
}

#[test]
fn enforce_floors_never_relaxes_explicit_defaults() {
    let dir = TempDir::new("enforce-floors");
    let svc = FactorService::open_pool_default(dir.0.join("factor.db")).unwrap();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_loose_ir",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2022-12-30",
            ic_horizon: Some(5),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(0.75),
            ..Default::default()
        })
        .unwrap();

    // Execution-time floor enforcement MUST keep explicit default values intact.
    let mut qg = QualityGateConfig::default();
    assert_eq!(qg.min_ic_periods, Some(200));
    assert_eq!(qg.min_rank_ic_mean, 0.015);
    assert_eq!(qg.min_rank_ic_ann_ir, 1.00);
    arena.enforce_quality_gate_floors(&mut qg);
    assert_eq!(qg.min_ic_periods, Some(200));
    assert_eq!(qg.min_rank_ic_mean, 0.015);
    assert_eq!(qg.min_rank_ic_ann_ir, 1.00);

    let mut gp = GpMineConfig::default();
    assert_eq!(gp.fitness.min_ic_periods, 120);
    arena.enforce_gp_floors(&mut gp);
    assert_eq!(gp.quality_gate.min_ic_periods, Some(200));
    assert_eq!(gp.quality_gate.min_rank_ic_mean, 0.015);
    assert_eq!(gp.quality_gate.min_rank_ic_ann_ir, 1.00);
    assert_eq!(gp.fitness.min_ic_periods, 120);
}

#[test]
fn run_ic_horizon_isolates_terminal_hash_dup_rejections_and_resumed_fingerprints() {
    let dir = TempDir::new("run-horizon-isolation");
    let db_path = dir.0.join("factor.db");

    // 1. Build a real v37 DB containing:
    //    - Arena 7 (upgraded to default ic_horizon = 1)
    //    - Legacy 5d accepted factor #70 with a stored fingerprint
    //    - Legacy v37 rejection record in mining_arena_rejections (no ic_horizon column in v37!)
    let mut conn = FactorService::open_at_version(&db_path, 37).unwrap();
    let f5_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(close, 5)'").unwrap();
    let f1_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(close, 10)'").unwrap();
    let legacy_rej_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(volume, 5)'").unwrap();
    let v38_5d_rej_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(volume, 10)'").unwrap();

    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
        ) VALUES (7, 'cn_a', '1d', 15.0, 'legacy_arena_7', '',
                  'all-stock', '000300.SH', 60, 'sector', 'open',
                  '2019-01-02', '2022-12-30', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO factors(
            id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
            source, created_at, updated_at
        ) VALUES (70, 'cn_a', 'legacy_5d_acc', 'expr', ?1, ?2, ?3, ?4, 'llm',
                  '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        rusqlite::params![
            f5_checked.expr_toml,
            f5_checked.expr_hash,
            f5_checked.canonical_hash,
            f5_checked.oriented_canonical_hash,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO factor_evals(
            id, factor_id, eval_config_hash, market, bar_interval, fee_bps,
            data_latest_date, start_date, end_date, trading_days,
            universe, benchmark, min_list_days, neutralize, exec_price,
            truncation, decay, booksize, ic_horizon, param_overrides_json,
            ic_periods, excess_pnl, total_excess_return, ann_excess_return, ann_raw_return,
            max_drawdown, max_dd_days, win_days_ratio, avg_long_count, avg_pool_count,
            limit_up_blocked_count, limit_up_blocked_ratio, limit_down_blocked_count,
            suspended_blocked_count, detail_json, evaluated_at
        ) VALUES (700, 70, 'legacy_5d_hash', 'cn_a', '1d', 15.0,
                  '2022-12-30', '2019-01-02', '2022-12-30', 750,
                  'all-stock', '000300.SH', 60, 'sector', 'open',
                  0.08, 0, 10000000.0, 5, '{}',
                  150, 100.0, 0.2, 0.1, 0.12,
                  0.05, 10, 0.55, 200.0, 1000.0,
                  0, 0.0, 0, 0, '{}', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mining_arena_factors(
            arena_id, factor_id, eval_id, status, origin, added_at, updated_at
        ) VALUES (7, 70, 700, 'accepted', 'llm', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO expr_candidates(
            id, market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
            source, created_at
        ) VALUES (801, 'cn_a', ?1, ?2, ?3, ?4, 'llm', '2026-01-01T00:00:00Z')",
        rusqlite::params![
            legacy_rej_checked.expr_toml,
            legacy_rej_checked.expr_hash,
            legacy_rej_checked.canonical_hash,
            legacy_rej_checked.oriented_canonical_hash,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mining_arena_rejections(
            arena_id, candidate_id, origin, reason, summary_json, created_at
        ) VALUES (7, 801, 'llm', 'quality_failed', '{}', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();

    // 2. Upgrade v37 -> v38.
    migrate_factor_schema(&mut conn).unwrap();
    drop(conn);
    let svc = FactorService::open_pool_default(&db_path).unwrap();

    // Attach fingerprint to legacy 5d factor #70 and add a fresh 1d accepted factor with fingerprint.
    let fp_hash = "fp_cfg_shared";
    let fp_5d = PreparedRawFingerprint {
        factor_id: 70,
        fp_config_hash: fp_hash,
        data_latest_date: "2022-12-30",
        start_date: "2019-01-02",
        end_date: "2022-12-30",
        universe: "all-stock",
        neutralize: "sector",
        sample_days: 60,
        security_count: 100,
        coverage_ratio: 0.9,
        blob_sha256: "sha_5d_70",
    };
    svc.write_tx(|tx| FactorService::write_raw_fingerprints_in(tx, &[fp_5d]))
        .unwrap();

    let mut rep_1d = sample_report(
        &f1_checked.expr_hash,
        "2019-01-02",
        "2022-12-30",
        1,
        0.02,
        1.5,
    );
    rep_1d.config.fee_bps = 15.0;
    let fp_1d = PreparedRawFingerprint {
        factor_id: 0,
        fp_config_hash: fp_hash,
        data_latest_date: "2022-12-30",
        start_date: "2019-01-02",
        end_date: "2022-12-30",
        universe: "all-stock",
        neutralize: "sector",
        sample_days: 60,
        security_count: 100,
        coverage_ratio: 0.9,
        blob_sha256: "sha_1d_new",
    };
    let saved_1d = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: 7,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("fresh_1d_acc"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &f1_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    arena_id: 7,
                    source: MinedFactorSource::Llm,
                    source_model: Some("m"),
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&rep_1d),
            fingerprint: Some(&fp_1d),
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let f1_id = saved_1d.factor.id;

    // Also record a v38 explicit 5d rejection (e.g., from a resumed pre-v38 5d run).
    svc.write_tx(|tx| {
        FactorService::save_rejected_candidate_for_horizon_in(
            tx,
            SaveArenaRejectionCmd {
                arena_id: 7,
                job_id: None,
                checked: &v38_5d_rej_checked,
                origin: ArenaRejectionOrigin::Llm,
                source_model: Some("m"),
                hypothesis: None,
                reason: ArenaRejectReason::QualityFailed,
                summary_json: "{}",
            },
            Some(5),
        )
    })
    .unwrap();

    // Counterexample 1: LLM write-tx terminal hash_dup & acceptance checks respect run_ic_horizon.
    svc.write_tx(|tx| {
        assert!(
            FactorService::get_factor_in_arena_for_horizon_in(tx, 7, 70, Some(1))?.is_none(),
            "legacy 5d accepted factor must NOT trigger 1d terminal hash_dup"
        );
        assert!(
            FactorService::get_factor_in_arena_for_horizon_in(tx, 7, 70, Some(5))?.is_some(),
            "5d run MUST see legacy 5d accepted factor"
        );
        assert!(!FactorService::is_factor_accepted_in_arena_for_horizon(
            tx,
            7,
            70,
            Some(1)
        )?);
        assert!(FactorService::is_factor_accepted_in_arena_for_horizon(
            tx,
            7,
            70,
            Some(5)
        )?);
        Ok(())
    })
    .unwrap();

    // Counterexample 2: Legacy (NULL horizon) and 5d rejections MUST NOT mask 1d LLM or GP candidates.
    assert_eq!(
        svc.check_candidates_for_horizon(
            7,
            &[&legacy_rej_checked, &v38_5d_rej_checked],
            true,
            Some(1)
        )
        .unwrap(),
        vec![None, None],
        "1d LLM dedup must not be masked by legacy NULL-horizon or 5d rejections"
    );
    assert!(
        svc.list_arena_rejection_hashes_for_horizon(7, None, 100, Some(1))
            .unwrap()
            .is_empty(),
        "1d GP preloaded rejection hashes must not include legacy NULL-horizon or 5d rejections"
    );
    // While a 5d run DOES match the explicit 5d rejection (and still ignores NULL-horizon v37 rows).
    let hits_5d = svc
        .check_candidates_for_horizon(
            7,
            &[&legacy_rej_checked, &v38_5d_rej_checked],
            true,
            Some(5),
        )
        .unwrap();
    assert!(hits_5d[0].is_none());
    assert!(hits_5d[1].is_some());
    assert_eq!(
        svc.list_arena_rejection_hashes_for_horizon(7, None, 100, Some(5))
            .unwrap()
            .len(),
        1
    );
    assert!(
        svc.list_rejected_avoid_candidates_in_arena(7, 50)
            .unwrap()
            .is_empty(),
        "1d arena avoid-candidates must exclude legacy NULL and 5d rejections"
    );

    // Counterexample 3: Resumed 5d run loads ONLY 5d fingerprint pool (#70), while 1d run loads ONLY 1d (#f1_id).
    let fp_pool_5d = svc
        .list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
            7,
            fp_hash,
            (100, 60),
            i64::MIN,
            100,
            Some(5),
        )
        .unwrap();
    let fp_ids_5d: Vec<i64> = fp_pool_5d.iter().map(|r| r.factor_id).collect();
    assert_eq!(
        fp_ids_5d,
        vec![70],
        "resumed 5d LLM run must load 5d fingerprint pool, not 1d"
    );

    let fp_pool_1d = svc
        .list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
            7,
            fp_hash,
            (100, 60),
            i64::MIN,
            100,
            Some(1),
        )
        .unwrap();
    let fp_ids_1d: Vec<i64> = fp_pool_1d.iter().map(|r| r.factor_id).collect();
    assert_eq!(fp_ids_1d, vec![f1_id]);

    let gru_fp_5d = svc
        .list_accepted_fingerprint_meta_page_in_arena_for_horizon(
            7,
            fp_hash,
            (100, 60),
            i64::MIN,
            100,
            Some(5),
        )
        .unwrap();
    assert_eq!(
        gru_fp_5d.iter().map(|r| r.factor_id).collect::<Vec<_>>(),
        vec![70]
    );
}

#[test]
fn v37_to_v38_to_v39_sequential_upgrade_preserves_job_id_and_ic_horizon_columns_constraints_and_indexes()
 {
    let dir = TempDir::new("v37-v38-v39-seq");
    let db_path = dir.0.join("factor.db");

    // 1. Seed a real v37 DB with an arena and a rejection row.
    let conn = FactorService::open_at_version(&db_path, 37).unwrap();
    let rej_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(low, 5)'").unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
        ) VALUES (9, 'cn_a', '1d', 15.0, 'seq_upgrade_arena', '',
                  'all-stock', '000300.SH', 60, 'sector', 'open',
                  '2019-01-02', '2022-12-30', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO expr_candidates(
            id, market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
            source, created_at
        ) VALUES (901, 'cn_a', ?1, ?2, ?3, ?4, 'llm', '2026-01-01T00:00:00Z')",
        rusqlite::params![
            rej_checked.expr_toml,
            rej_checked.expr_hash,
            rej_checked.canonical_hash,
            rej_checked.oriented_canonical_hash,
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO mining_arena_rejections(
            arena_id, candidate_id, origin, reason, summary_json, created_at
        ) VALUES (9, 901, 'llm', 'quality_failed', '{}', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    drop(conn);

    // 2. Step to v38 (PR #275 mining_lineage_attribution) and stamp a v38 job_id on the rejection.
    let conn38 = FactorService::open_at_version(&db_path, 38).unwrap();
    conn38
        .execute(
            "UPDATE mining_arena_rejections SET job_id = 42 WHERE arena_id = 9 AND candidate_id = 901",
            [],
        )
        .unwrap();

    // 3. Step to v39 (PR #271 mining_arena_ic_horizon_and_rank_ic_gates).
    drop(conn38);
    let mut conn39 = FactorService::open_at_version(&db_path, 39).unwrap();
    let ver: i32 = conn39
        .query_row(
            "SELECT MAX(version) FROM schema_migrations WHERE namespace = 'factor'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(ver, 39);

    // Both PR #275 v38 partial job_id indexes remain intact after v39.
    for idx in [
        "idx_mining_arena_factors_arena_job",
        "idx_mining_arena_rejections_arena_job",
    ] {
        let exists: i64 = conn39
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                [idx],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(exists, 1, "v38 index {idx} must survive v39 upgrade");
    }

    // Legacy rejection keeps its v38 job_id = 42 AND has v39 ic_horizon = NULL.
    let (legacy_job_id, legacy_horizon): (Option<i64>, Option<i64>) = conn39
        .query_row(
            "SELECT job_id, ic_horizon FROM mining_arena_rejections WHERE arena_id = 9 AND candidate_id = 901",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(legacy_job_id, Some(42));
    assert_eq!(legacy_horizon, None);

    // CHECK constraints reject invalid ic_horizon values on both mining_arenas and mining_arena_rejections.
    assert!(
        conn39
            .execute("UPDATE mining_arenas SET ic_horizon = 3 WHERE id = 9", [])
            .is_err()
    );
    assert!(
        conn39
            .execute(
                "UPDATE mining_arena_rejections SET ic_horizon = 3 WHERE arena_id = 9 AND candidate_id = 901",
                [],
            )
            .is_err()
    );
    migrate_factor_schema(&mut conn39).unwrap();
    assert_eq!(
        qsuite_storage::sqlite::validate_migrations(
            &mut conn39,
            "factor",
            qsuite_factor_service::FACTOR_MIGRATIONS
        )
        .unwrap(),
        i64::from(qsuite_factor_service::CURRENT_DB_VERSION)
    );
    drop(conn39);

    // 4. Cross-horizon rejection rewrite on v39 MUST preserve existing non-null job_id (42)
    //    while updating ic_horizon to 1, so filtering list_arena_rejections by original job_id=42 still hits!
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let cid = svc
        .write_tx(|tx| {
            FactorService::save_rejected_candidate_for_horizon_in(
                tx,
                SaveArenaRejectionCmd {
                    arena_id: 9,
                    job_id: Some(77),
                    checked: &rej_checked,
                    origin: ArenaRejectionOrigin::Llm,
                    source_model: Some("m"),
                    hypothesis: None,
                    reason: ArenaRejectReason::QualityFailed,
                    summary_json: "{}",
                },
                Some(1),
            )
        })
        .unwrap();
    assert_eq!(cid, 901);

    // Second same-horizon rejection with a different job_id (88) must also preserve job_id=42 & original reason.
    svc.write_tx(|tx| {
        FactorService::save_rejected_candidate_for_horizon_in(
            tx,
            SaveArenaRejectionCmd {
                arena_id: 9,
                job_id: Some(88),
                checked: &rej_checked,
                origin: ArenaRejectionOrigin::Llm,
                source_model: Some("m"),
                hypothesis: None,
                reason: ArenaRejectReason::TooCorrelated,
                summary_json: "{}",
            },
            Some(1),
        )
    })
    .unwrap();

    let check_conn = rusqlite::Connection::open(&db_path).unwrap();
    let (stored_job_id, stored_horizon, stored_reason): (Option<i64>, Option<i64>, String) =
        check_conn
            .query_row(
                "SELECT job_id, ic_horizon, reason FROM mining_arena_rejections WHERE arena_id = 9 AND candidate_id = 901",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
    assert_eq!(
        stored_job_id,
        Some(42),
        "existing non-null job_id on NULL-horizon rejection must not be overwritten by 1d rewrite"
    );
    assert_eq!(stored_horizon, Some(1));
    assert_eq!(stored_reason, "quality_failed");

    let by_orig_job = svc
        .list_arena_rejections(
            "9",
            &ArenaRejectionQuery {
                job_id: Some(42),
                lineage_visibility: LineageVisibility::All,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(by_orig_job.total, 1);
    assert_eq!(by_orig_job.items[0].candidate_id, 901);
    assert_eq!(by_orig_job.items[0].job_id, Some(42));

    // Also test 5d rejection with non-null job_id=55 rewritten by 1d rejection with job_id=66.
    let rej_5d_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(high, 5)'").unwrap();
    let cid_5d = svc
        .write_tx(|tx| {
            FactorService::save_rejected_candidate_for_horizon_in(
                tx,
                SaveArenaRejectionCmd {
                    arena_id: 9,
                    job_id: Some(55),
                    checked: &rej_5d_checked,
                    origin: ArenaRejectionOrigin::Llm,
                    source_model: Some("m"),
                    hypothesis: None,
                    reason: ArenaRejectReason::QualityFailed,
                    summary_json: "{}",
                },
                Some(5),
            )
        })
        .unwrap();
    svc.write_tx(|tx| {
        FactorService::save_rejected_candidate_for_horizon_in(
            tx,
            SaveArenaRejectionCmd {
                arena_id: 9,
                job_id: Some(66),
                checked: &rej_5d_checked,
                origin: ArenaRejectionOrigin::Llm,
                source_model: Some("m"),
                hypothesis: None,
                reason: ArenaRejectReason::TooCorrelated,
                summary_json: "{}",
            },
            Some(1),
        )
    })
    .unwrap();
    let by_5d_job = svc
        .list_arena_rejections(
            "9",
            &ArenaRejectionQuery {
                job_id: Some(55),
                lineage_visibility: LineageVisibility::All,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(by_5d_job.total, 1);
    assert_eq!(by_5d_job.items[0].candidate_id, cid_5d);
    assert_eq!(by_5d_job.items[0].job_id, Some(55));
}

#[test]
fn late_5d_member_write_never_overwrites_primary_1d_member_and_gru_cross_horizon_reeval_succeeds() {
    let dir = TempDir::new("late-5d-and-gru-reeval");
    let db_path = dir.0.join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "primary_1d_arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2019-01-02",
            end_date: "2022-12-30",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    // Part A (Blocker 2): 1d Accepted member MUST NOT be re-bound to 5d or flipped to Rejected by late 5d write.
    let f_acc = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'ts_mean(close, 12)'").unwrap();
    let mut rep_1d = sample_report(&f_acc.expr_hash, "2019-01-02", "2022-12-30", 1, 0.025, 1.8);
    rep_1d.config.fee_bps = 15.0;
    let saved_1d = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: Some(101),
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("f_primary_1d"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &f_acc,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    arena_id: arena.id,
                    source: MinedFactorSource::Llm,
                    source_model: Some("m"),
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&rep_1d),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: Some("accepted on 1d"),
        })
        .unwrap();

    let mut rep_5d = sample_report(&f_acc.expr_hash, "2019-01-02", "2022-12-30", 5, 0.005, 0.3);
    rep_5d.config.fee_bps = 15.0;
    let late_5d = svc
        .write_tx(|tx| {
            FactorService::save_mined_factor_with_horizon_check_in(
                tx,
                SaveMinedFactorCmd {
                    arena_id: arena.id,
                    job_id: Some(202),
                    factor: CreateFactorCmd {
                        market: MarketDomain::CnA,
                        name: None,
                        description: None,
                        definition: FactorDefinition::Expr {
                            checked: &f_acc,
                            parents: &[],
                        },
                        origin: FactorCreateOrigin::Mined {
                            arena_id: arena.id,
                            source: MinedFactorSource::Llm,
                            source_model: Some("m"),
                        },
                        on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
                    },
                    eval: EvalReportPayload::CrossSectional(&rep_5d),
                    fingerprint: None,
                    status: MiningArenaFactorStatus::Rejected,
                    status_note: Some("late 5d rejected"),
                },
                false,
            )
        })
        .unwrap();
    assert_ne!(
        late_5d.eval_id, saved_1d.eval_id,
        "5d eval is still archived"
    );

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let (bound_eval_id, bound_status, bound_job_id): (i64, String, Option<i64>) = conn
        .query_row(
            "SELECT eval_id, status, job_id FROM mining_arena_factors WHERE arena_id = ?1 AND factor_id = ?2",
            rusqlite::params![arena.id, saved_1d.factor.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(bound_eval_id, saved_1d.eval_id, "must keep 1d eval_id");
    assert_eq!(bound_status, "accepted", "must keep 1d accepted status");
    assert_eq!(bound_job_id, Some(101), "must keep 1d job_id");

    // Part B (Blocker 3): GRU cross-horizon re-eval at 1d over legacy 5d factor with same spec_hash succeeds!
    let spec_hash = "gru_cross_horizon_spec_hash_001";
    let model_sha = "a".repeat(64);
    let gru_cfg = qsuite_factor_types::gru::GruTrainConfig::default();
    let make_gru_run = |tag: &str, horizon: usize| -> i64 {
        let id = svc
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: tag,
                config_toml: &format!("[eval]\nic_horizon = {horizon}\n"),
            })
            .unwrap()
            .id;
        svc.update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: id,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
        id
    };
    let run_g5 = make_gru_run("gru_legacy_5d_run", 5);
    let mut gru_rep_5d = sample_report(spec_hash, "2019-01-02", "2022-12-30", 5, 0.02, 1.5);
    gru_rep_5d.config.fee_bps = 15.0;
    let (gru_f5, _) = svc
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: Some("gru_legacy_5d"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena.id),
                    job_id: Some(run_g5),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &model_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 100,
                    report: &gru_rep_5d,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_g5,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap();
    let gru_e5: i64 = conn
        .query_row(
            "SELECT eval_id FROM mining_arena_factors WHERE arena_id = ?1 AND factor_id = ?2",
            rusqlite::params![arena.id, gru_f5.id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        svc.lookup_factor_hashes_in_arena_for_horizon(arena.id, &[spec_hash], Some(1))
            .unwrap()
            .is_empty()
    );
    assert!(
        svc.lookup_factor_hashes_in_arena_for_horizon(arena.id, &[spec_hash], Some(5))
            .unwrap()
            .contains_key(spec_hash)
    );
    let run_g1 = make_gru_run("gru_new_1d_run", 1);
    let mut gru_rep_1d = sample_report(spec_hash, "2019-01-02", "2022-12-30", 1, 0.03, 2.0);
    gru_rep_1d.config.fee_bps = 15.0;
    let (gru_f1, _) = svc
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: Some("gru_new_1d"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena.id),
                    job_id: Some(run_g1),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &model_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 100,
                    report: &gru_rep_1d,
                    fingerprint: None,
                },
                true,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_g1,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap();
    assert_eq!(gru_f1.id, gru_f5.id);
    let bound_gru_eval: i64 = conn
        .query_row(
            "SELECT eval_id FROM mining_arena_factors WHERE arena_id = ?1 AND factor_id = ?2",
            rusqlite::params![arena.id, gru_f1.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_ne!(
        bound_gru_eval, gru_e5,
        "1d re-eval promotes membership to 1d"
    );

    let run_g1_dup = make_gru_run("gru_dup_1d_run", 1);
    let dup_err = svc
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: Some("gru_dup_1d"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena.id),
                    job_id: Some(run_g1_dup),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &model_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 100,
                    report: &gru_rep_1d,
                    fingerprint: None,
                },
                true,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_g1_dup,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(
        dup_err,
        FactorServiceError::DuplicateExprHash { .. }
    ));
}
