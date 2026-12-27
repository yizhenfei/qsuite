use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    ArenaRejectReason, ArenaRejectionOrigin, CreateFactorCmd, CreateGruFactorInput,
    CreateGruMiningAttemptInput, CreateGruMiningRunInput, CreateMiningArenaInput, DuplicatePolicy,
    EvalReportPayload, FactorCreateOrigin, FactorDefinition, FactorService, FactorServiceError,
    FactorSource, FactorStatus, GruMiningOutcome, GruMiningRunStatus, MinedFactorSource,
    MiningArenaFactorStatus, MiningArenaRecord, PreparedRawFingerprint, SaveArenaRejectionCmd,
    SaveMinedFactorCmd, UpdateGruMiningRunInput,
};
use qsuite_factor_types::{
    eval::{
        ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary,
        NeutralizeMode, PortfolioMetrics, ResearchMetrics,
    },
    gru::GruTrainConfig,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-arena-5d-cov-{prefix}-{}-{id}",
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

fn sample_report(expr_hash: &str, ic_horizon: usize) -> FactorEvalReport {
    let start_date: TradeDate = "2020-01-02".parse().unwrap();
    let end_date: TradeDate = "2023-12-29".parse().unwrap();
    FactorEvalReport {
        research: Some(ResearchMetrics {
            rank_ic_1d: Some(0.02),
            rank_ic_5d: Some(0.03),
            rank_ic_ir_ann_5d: Some(1.6),
            rank_autocorr_1d: Some(0.85),
            ..Default::default()
        }),
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: format!("cov-eval-{ic_horizon}"),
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
            mean: Some(0.025),
            std: Some(0.05),
            ir: Some(0.22),
            annualized_ir: Some(1.6),
            t_stat: Some(2.7),
            win_rate: Some(0.62),
        },
        rank_ic: IcSummary {
            periods: 150,
            mean: Some(0.025),
            std: Some(0.045),
            ir: Some(0.22),
            annualized_ir: Some(1.6),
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
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

#[test]
fn default_horizon_wrappers_invalid_rejection_horizon_and_serde_default_ic_horizon() {
    let tmp = TempDir::new("wrappers");
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cov_arena_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-12-29",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    // 1. Verify MiningArenaRecord JSON without ic_horizon defaults to 1 via default_arena_ic_horizon().
    let mut arena_val = serde_json::to_value(&arena).unwrap();
    arena_val.as_object_mut().unwrap().remove("ic_horizon");
    let decoded: MiningArenaRecord = serde_json::from_value(arena_val).unwrap();
    assert_eq!(decoded.ic_horizon, 1);

    // 2. Save an accepted expr factor with a fingerprint, then cover default-horizon wrappers:
    //    - list_accepted_expr_fingerprint_meta_page_in_arena
    //    - accepted_factor_ids_match_in_arena
    let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close'").unwrap();
    let report = sample_report(&checked.expr_hash, 1);
    let fp_sha = "b".repeat(64);
    let fp = PreparedRawFingerprint {
        factor_id: 0,
        fp_config_hash: "fp-hash-cov",
        data_latest_date: "2023-12-29",
        start_date: "2020-01-02",
        end_date: "2023-12-29",
        universe: "all-stock",
        neutralize: "sector",
        sample_days: 5,
        security_count: 10,
        coverage_ratio: 0.9,
        blob_sha256: &fp_sha,
    };
    let saved = store
        .write_tx(|tx| {
            FactorService::save_mined_factor_in(
                tx,
                SaveMinedFactorCmd {
                    arena_id: arena.id,
                    job_id: None,
                    factor: CreateFactorCmd {
                        market: MarketDomain::CnA,
                        name: Some("cov_expr_1d"),
                        description: None,
                        definition: FactorDefinition::Expr {
                            checked: &checked,
                            parents: &[],
                        },
                        origin: FactorCreateOrigin::Mined {
                            source: MinedFactorSource::Llm,
                            source_model: Some("mock"),
                            arena_id: arena.id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: EvalReportPayload::CrossSectional(&report),
                    fingerprint: Some(&fp),
                    status: MiningArenaFactorStatus::Accepted,
                    status_note: None,
                },
            )
        })
        .unwrap();

    let page = store
        .list_accepted_expr_fingerprint_meta_page_in_arena(
            arena.id,
            "fp-hash-cov",
            (10, 5),
            i64::MIN,
            16,
        )
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].factor_id, saved.factor.id);

    let matches = store
        .write_tx(|tx| {
            let exact = FactorService::accepted_factor_ids_match_in_arena(
                tx,
                arena.id,
                &[saved.factor.id],
            )?;
            let mismatch = FactorService::accepted_factor_ids_match_in_arena(tx, arena.id, &[])?;
            Ok((exact, mismatch))
        })
        .unwrap();
    assert_eq!(matches, (true, false));

    // 3. Invalid rejection ic_horizon returns InvalidInput.
    let bad_checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'open'").unwrap();
    let err = store
        .write_tx(|tx| {
            FactorService::save_rejected_candidate_for_horizon_in(
                tx,
                SaveArenaRejectionCmd {
                    arena_id: arena.id,
                    job_id: None,
                    checked: &bad_checked,
                    origin: ArenaRejectionOrigin::Llm,
                    source_model: Some("mock"),
                    hypothesis: Some("invalid horizon"),
                    reason: ArenaRejectReason::QualityFailed,
                    summary_json: "{}",
                },
                Some(3),
            )
        })
        .unwrap_err();
    match err {
        FactorServiceError::InvalidInput(msg) => {
            assert!(
                msg.contains("invalid rejection ic_horizon 3"),
                "unexpected message: {msg}"
            );
        }
        other => panic!("expected InvalidInput for invalid rejection horizon, got {other:?}"),
    }
}

#[test]
fn suppressed_late_5d_llm_and_gru_writes_preserve_primary_1d_member_and_global_watermark() {
    let tmp = TempDir::new("late-wm");
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_early = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "early_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-11-20",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();
    let arena_late = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "late_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2025-12-31",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    // 1. Seed expr factor with watermark 2025-12-31, then reject it at 1d in early arena.
    let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
    let mut rep_late = sample_report(&checked.expr_hash, 1);
    rep_late.config.end_date = "2025-12-31".parse().unwrap();
    rep_late.config.data_latest_date = rep_late.config.end_date;
    let late_saved = store
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_late.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("vol_late"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("mock"),
                    arena_id: arena_late.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&rep_late),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let fid = late_saved.factor.id;
    assert_eq!(
        store
            .get_global_factor_detail(&fid.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );

    let mut rep_1d = sample_report(&checked.expr_hash, 1);
    rep_1d.config.end_date = "2023-11-20".parse().unwrap();
    rep_1d.config.data_latest_date = rep_1d.config.end_date;
    store
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_early.id,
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
                    source: MinedFactorSource::Llm,
                    source_model: Some("mock"),
                    arena_id: arena_early.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&rep_1d),
            fingerprint: None,
            status: MiningArenaFactorStatus::Rejected,
            status_note: Some("cost failed"),
        })
        .unwrap();
    assert_eq!(
        store
            .get_global_factor_detail(&fid.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );

    // 2. Late legacy 5d LLM pass arrives with ReuseOriented + Accepted:
    //    member stays Rejected at 1d AND watermark stays 2025-12-31!
    let mut rep_5d = sample_report(&checked.expr_hash, 5);
    rep_5d.config.end_date = "2023-11-20".parse().unwrap();
    rep_5d.config.data_latest_date = rep_5d.config.end_date;
    store
        .write_tx(|tx| {
            FactorService::save_mined_factor_with_horizon_check_in(
                tx,
                SaveMinedFactorCmd {
                    arena_id: arena_early.id,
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
                            source: MinedFactorSource::Llm,
                            source_model: Some("mock"),
                            arena_id: arena_early.id,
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
    let early_member = store
        .get_factor_in_arena(arena_early.id, &fid.to_string())
        .unwrap();
    assert_eq!(early_member.status, FactorStatus::Rejected);
    assert_eq!(
        store
            .get_global_factor_detail(&fid.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );

    // 3. Same watermark protection for suppressed late 5d GRU write over an existing 1d GRU member.
    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "a".repeat(64);
    let mut gru_late_rep = sample_report("gru_late_hash", 1);
    gru_late_rep.config.end_date = "2025-12-31".parse().unwrap();
    gru_late_rep.config.data_latest_date = gru_late_rep.config.end_date;
    let (gru_f, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_wm"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena_late.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &gru_late_rep,
            fingerprint: None,
        })
        .unwrap();
    assert_eq!(
        store
            .get_global_factor_detail(&gru_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );
    // Attach gru_f to early_1d as 1d Rejected member, then attempt late 5d GRU write.
    let mut gru_1d_rep = sample_report("gru_late_hash", 1);
    gru_1d_rep.config.end_date = "2023-11-20".parse().unwrap();
    gru_1d_rep.config.data_latest_date = gru_1d_rep.config.end_date;
    let (_, gru_1d_eval_id) = store
        .save_factor_eval_in_arena(arena_early.id, &gru_f.id.to_string(), &gru_1d_rep)
        .unwrap();
    store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO mining_arena_factors(arena_id, factor_id, eval_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, ?3, 'rejected', 'gru', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
                rusqlite::params![arena_early.id, gru_f.id, gru_1d_eval_id],
            )?;
            Ok(())
        })
        .unwrap();
    let gru_late_run_id = store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(arena_early.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "gru_late_5d_suppressed",
            config_toml: "[eval]\nic_horizon = 5\n",
        })
        .unwrap()
        .id;
    store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: gru_late_run_id,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    let mut gru_5d_rep = sample_report("gru_late_hash", 5);
    gru_5d_rep.config.end_date = "2023-11-20".parse().unwrap();
    gru_5d_rep.config.data_latest_date = gru_5d_rep.config.end_date;
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_early.id),
                    job_id: Some(gru_late_run_id),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &gru_5d_rep,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: gru_late_run_id,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: "gru_late_hash",
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .get_factor_in_arena(arena_early.id, &gru_f.id.to_string())
            .unwrap()
            .status,
        FactorStatus::Rejected
    );
    assert_eq!(
        store
            .get_global_factor_detail(&gru_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31"),
        "suppressed late 5d GRU write must preserve global discovery_end_date watermark"
    );
}

#[test]
fn legacy_5d_first_member_admission_without_existing_1d_member_tightens_watermark_and_writes_fingerprint()
 {
    let tmp = TempDir::new("q4-first-member");
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_early = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "q4_early_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-11-20",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();
    let arena_late = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "q4_late_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2025-12-31",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    // 1. Seed expr factor globally with discovery_end_date = 2025-12-31.
    let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
    let mut rep_late = sample_report(&checked.expr_hash, 1);
    rep_late.config.end_date = "2025-12-31".parse().unwrap();
    rep_late.config.data_latest_date = rep_late.config.end_date;
    let fid = store
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_late.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("q4_vol"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("mock"),
                    arena_id: arena_late.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&rep_late),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap()
        .factor
        .id;

    // 2. Earlier 1d rejection in early arena only recorded a rejection row (NO mining_arena_factors row).
    store
        .write_tx(|tx| {
            FactorService::save_rejected_candidate_for_horizon_in(
                tx,
                SaveArenaRejectionCmd {
                    arena_id: arena_early.id,
                    job_id: None,
                    checked: &checked,
                    origin: ArenaRejectionOrigin::Llm,
                    source_model: Some("mock"),
                    hypothesis: Some("1d cost reject without member"),
                    reason: ArenaRejectReason::QualityFailed,
                    summary_json: "{}",
                },
                Some(1),
            )
        })
        .unwrap();
    let pre_member_count: i64 = store
        .write_tx(|tx| {
            Ok(tx.query_row(
                "SELECT COUNT(*) FROM mining_arena_factors WHERE arena_id = ?1 AND factor_id = ?2",
                rusqlite::params![arena_early.id, fid],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(pre_member_count, 0);

    // 3. Resumed legacy 5d LLM pass genuinely creates the FIRST mining_arena_factors member
    //    (member_updated == true): MUST tighten watermark to 2023-11-20 AND write fingerprint!
    let mut rep_5d = sample_report(&checked.expr_hash, 5);
    rep_5d.config.end_date = "2023-11-20".parse().unwrap();
    rep_5d.config.data_latest_date = rep_5d.config.end_date;
    let fp_sha = "c".repeat(64);
    let fp = PreparedRawFingerprint {
        factor_id: 0,
        fp_config_hash: "fp-q4-llm",
        data_latest_date: "2023-11-20",
        start_date: "2020-01-02",
        end_date: "2023-11-20",
        universe: "all-stock",
        neutralize: "sector",
        sample_days: 5,
        security_count: 10,
        coverage_ratio: 0.9,
        blob_sha256: &fp_sha,
    };
    store
        .write_tx(|tx| {
            FactorService::save_mined_factor_with_horizon_check_in(
                tx,
                SaveMinedFactorCmd {
                    arena_id: arena_early.id,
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
                            source: MinedFactorSource::Llm,
                            source_model: Some("mock"),
                            arena_id: arena_early.id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: EvalReportPayload::CrossSectional(&rep_5d),
                    fingerprint: Some(&fp),
                    status: MiningArenaFactorStatus::Accepted,
                    status_note: None,
                },
                false,
            )
        })
        .unwrap();

    assert_eq!(
        store
            .get_factor_in_arena(arena_early.id, &fid.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );
    assert_eq!(
        store
            .get_global_factor_detail(&fid.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2023-11-20"),
        "first-time accepted 5d member admission (member_updated=true) must tighten watermark per PR #256"
    );
    let fp_page = store
        .list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
            arena_early.id,
            "fp-q4-llm",
            (10, 5),
            i64::MIN,
            16,
            Some(5),
        )
        .unwrap();
    assert_eq!(fp_page.len(), 1);
    assert_eq!(fp_page[0].factor_id, fid);

    // 4. Same Q4 ruling for GRU when no prior mining_arena_factors member exists in early arena.
    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "d".repeat(64);
    let mut gru_late_rep = sample_report("gru_q4_hash", 1);
    gru_late_rep.config.end_date = "2025-12-31".parse().unwrap();
    gru_late_rep.config.data_latest_date = gru_late_rep.config.end_date;
    let (gru_f, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_q4"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena_late.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &gru_late_rep,
            fingerprint: None,
        })
        .unwrap();
    let gru_q4_run_id = store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(arena_early.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "gru_q4_5d_first",
            config_toml: "[eval]\nic_horizon = 5\n",
        })
        .unwrap()
        .id;
    store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: gru_q4_run_id,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    let mut gru_5d_rep = sample_report("gru_q4_hash", 5);
    gru_5d_rep.config.end_date = "2023-11-20".parse().unwrap();
    gru_5d_rep.config.data_latest_date = gru_5d_rep.config.end_date;
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_early.id),
                    job_id: Some(gru_q4_run_id),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &gru_5d_rep,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: gru_q4_run_id,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: "gru_q4_hash",
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .get_factor_in_arena(arena_early.id, &gru_f.id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );
    assert_eq!(
        store
            .get_global_factor_detail(&gru_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2023-11-20")
    );
}

#[test]
fn gru_atomic_trial_persist_enforces_rollback_and_blocks_cross_arena_or_direct_bypass() {
    let tmp = TempDir::new("gru-atomic-trial");
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();

    // Arena A and Arena B share the EXACT same contract (window/universe/benchmark/fee/etc.)
    // so only same-transaction atomic binding distinguishes their archive-only evals.
    let arena_a = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena_a_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-11-20",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();
    let arena_b = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena_b_identical_contract_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-11-20",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    // 1. Same GRU model passes on Arena A (1d) and Arena B (1d); set Arena A member to Rejected,
    //    watermark to 2025-12-31, and seed an existing 5d eval row with rank_ic_mean = 0.15.
    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "e".repeat(64);
    let fp_sha = "f".repeat(64);
    let spec_hash = "gru_atomic_spec_001";
    let dummy_fp = qsuite_factor_types::eval::CompressedFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp_cfg_hash_001").unwrap(),
        data_latest_date: "2023-11-20".parse().unwrap(),
        start_date: "2020-01-02".parse().unwrap(),
        end_date: "2023-11-20".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: 10,
        security_count: 10,
        coverage_ratio: 0.9,
        expanded_len: 100,
        blob_sha256: qsuite_factor_types::BlobSha256::new(fp_sha.clone()).unwrap(),
        blob_bytes: vec![1, 2, 3, 4],
    };

    let mut rep_1d = sample_report(spec_hash, 1);
    rep_1d.config.end_date = "2023-11-20".parse().unwrap();
    rep_1d.config.data_latest_date = rep_1d.config.end_date;
    let (gru_f, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_atomic"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena_a.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &rep_1d,
            fingerprint: None,
        })
        .unwrap();
    let _ = store
        .create_gru_factor(CreateGruFactorInput {
            name: None,
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena_b.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &rep_1d,
            fingerprint: None,
        })
        .unwrap();
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET discovery_end_date = '2025-12-31' WHERE id = ?1",
                [gru_f.id],
            )?;
            tx.execute(
                "UPDATE mining_arena_factors SET status = 'rejected' WHERE arena_id = ?1 AND factor_id = ?2",
                [arena_a.id, gru_f.id],
            )?;
            tx.execute(
                "UPDATE mining_arena_factors SET status = 'rejected' WHERE arena_id = ?1 AND factor_id = ?2",
                [arena_b.id, gru_f.id],
            )?;
            Ok(())
        })
        .unwrap();

    let make_5d_report = |eval_hash: &str, rank_ic_mean: f64| {
        let mut r = sample_report(spec_hash, 5);
        r.eval_config_hash = eval_hash.to_owned();
        r.rank_ic.mean = Some(rank_ic_mean);
        r.config.end_date = "2023-11-20".parse().unwrap();
        r.config.data_latest_date = r.config.end_date;
        r
    };

    let make_running_run = |arena_id: i64, tag: &str, config_toml: &str| -> i64 {
        let id = store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena_id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: tag,
                config_toml,
            })
            .unwrap()
            .id;
        store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: id,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        id
    };

    // Seed existing 5d eval rows (rank_ic_mean = 0.15) via the public atomic entry for same-ID
    // overwrite rollback regressions.
    let seed_a_5d = make_running_run(arena_a.id, "seed_a_5d", "[eval]\nic_horizon = 5\n");
    let rep_a_015 = make_5d_report("eval-5d-same-id-a", 0.15);
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(seed_a_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_015,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: seed_a_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    let eval_a_id: i64 = store
        .write_tx(|tx| {
            Ok(tx.query_row(
                "SELECT id FROM factor_evals WHERE factor_id = ?1 AND eval_config_hash = 'eval-5d-same-id-a'",
                [gru_f.id],
                |r| r.get(0),
            )?)
        })
        .unwrap();

    let seed_b_5d = make_running_run(arena_b.id, "seed_b_5d", "[eval]\nic_horizon = 5\n");
    let rep_b_015 = make_5d_report("eval-5d-same-id-b", 0.15);
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_b.id),
                    job_id: Some(seed_b_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_b_015,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: seed_b_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    let eval_b_id: i64 = store
        .write_tx(|tx| {
            Ok(tx.query_row(
                "SELECT id FROM factor_evals WHERE factor_id = ?1 AND eval_config_hash = 'eval-5d-same-id-b'",
                [gru_f.id],
                |r| r.get(0),
            )?)
        })
        .unwrap();

    let read_eval_ic = |eval_id: i64| -> f64 {
        store
            .write_tx(|tx| {
                Ok(tx.query_row(
                    "SELECT rank_ic_mean FROM factor_evals WHERE id = ?1",
                    [eval_id],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    };
    let fp_count = |factor_id: i64| -> i64 {
        store
            .write_tx(|tx| {
                Ok(tx.query_row(
                    "SELECT COUNT(*) FROM factor_fingerprints WHERE factor_id = ?1",
                    [factor_id],
                    |r| r.get(0),
                )?)
            })
            .unwrap()
    };
    let assert_run_untouched = |run_id: i64| {
        let run = store.get_gru_mining_run(run_id).unwrap();
        assert_eq!(run.total_accepted, 0);
        assert_eq!(run.trials_completed, 0);
        assert!(store.list_gru_mining_attempts(run_id).unwrap().is_empty());
    };

    let run_a_1d = make_running_run(arena_a.id, "run_a_1d", "[eval]\nic_horizon = 1\n");
    let run_a_target_5d =
        make_running_run(arena_a.id, "run_a_target_5d", "[eval]\nic_horizon = 5\n");
    let run_b_5d = make_running_run(arena_b.id, "run_b_5d", "[eval]\nic_horizon = 5\n");
    let run_bad_cfg = make_running_run(arena_a.id, "run_bad_cfg", "not = [valid toml");

    let rep_a_037 = make_5d_report("eval-5d-same-id-a", 0.37);
    let rep_b_037 = make_5d_report("eval-5d-same-id-b", 0.37);

    // 2. Fault Rollback 1 (Same-arena late-archived same-ID 0.15 -> 0.37 + SQLite NOT NULL fault):
    //    Whole transaction rolls back (eval restored to 0.15, run counts 0/0/0), and direct
    //    record_gru_mining_attempt_in in a subsequent transaction rejects (0/0/0).
    let not_null_a = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(run_a_target_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_037,
                    fingerprint: None,
                },
                false,
                Some((&dummy_fp, &fp_sha)),
                CreateGruMiningAttemptInput {
                    run_id: run_a_target_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            let in_tx_ic: f64 = tx.query_row(
                "SELECT rank_ic_mean FROM factor_evals WHERE id = ?1",
                [eval_a_id],
                |r| r.get(0),
            )?;
            assert!((in_tx_ic - 0.37).abs() < 1e-9);
            // Trigger real SQLite NOT NULL constraint violation to abort transaction.
            tx.execute(
                "INSERT INTO gru_mining_attempts(run_id, trial_index, spec_hash, candidate_json, outcome, diagnostic_json, elapsed_ms, created_at)
                 VALUES(NULL, 0, 'x', '{}', 'accepted', '{}', 1, '2026-01-01T00:00:00Z')",
                [],
            )?;
            Ok(())
        })
        .unwrap_err();
    assert!(
        not_null_a.to_string().contains("NOT NULL"),
        "expected SQLite NOT NULL failure, got {not_null_a:?}"
    );
    assert!(
        (read_eval_ic(eval_a_id) - 0.15).abs() < 1e-9,
        "NOT NULL rollback must restore eval_a_id from 0.37 back to 0.15"
    );
    assert_run_untouched(run_a_target_5d);
    assert_eq!(fp_count(gru_f.id), 0);

    // 3. Fault Rollback 2 (Cross-arena same-sec Arena B 0.15 -> 0.37 + SQLite NOT NULL fault):
    //    Arena B eval restored to 0.15, both run_b_5d and run_a_target_5d remain 0/0/0.
    let not_null_b = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_b.id),
                    job_id: Some(run_b_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_b_037,
                    fingerprint: None,
                },
                false,
                Some((&dummy_fp, &fp_sha)),
                CreateGruMiningAttemptInput {
                    run_id: run_b_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            tx.execute(
                "INSERT INTO gru_mining_attempts(run_id, trial_index, spec_hash, candidate_json, outcome, diagnostic_json, elapsed_ms, created_at)
                 VALUES(NULL, 0, 'x', '{}', 'accepted', '{}', 1, '2026-01-01T00:00:00Z')",
                [],
            )?;
            Ok(())
        })
        .unwrap_err();
    assert!(not_null_b.to_string().contains("NOT NULL"));
    assert!(
        (read_eval_ic(eval_b_id) - 0.15).abs() < 1e-9,
        "NOT NULL rollback must restore Arena B eval from 0.37 back to 0.15"
    );
    assert_run_untouched(run_b_5d);
    assert_run_untouched(run_a_target_5d);

    // 4. Same-ID overwrite (0.15 -> 0.37) + explicit outer Err rollback:
    //    Restores 0.15, counts remain 0/0/0, and no public cross-tx replay API exists.
    let outer_err = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(run_a_target_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_037,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_a_target_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Err::<(), _>(FactorServiceError::InvalidInput(
                "simulated outer rollback".into(),
            ))
        })
        .unwrap_err();
    assert!(outer_err.to_string().contains("simulated outer rollback"));
    assert!((read_eval_ic(eval_a_id) - 0.15).abs() < 1e-9);
    assert_run_untouched(run_a_target_5d);

    // 5. Cross-arena Arena B eval passed against Arena A run_a_target_5d inside an outer tx
    //    that swallows the Err: SAVEPOINT must reject AND restore Arena B eval back to 0.15!
    store
        .write_tx(|tx| {
            let err = FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_b.id),
                    job_id: Some(run_a_target_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_b_037,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_a_target_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
            .unwrap_err();
            assert!(matches!(
                err,
                FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")
            ));
            Ok(())
        })
        .unwrap();
    assert!((read_eval_ic(eval_b_id) - 0.15).abs() < 1e-9);
    assert_run_untouched(run_a_target_5d);

    // 6. Direct record_gru_mining_attempt_in (cross-arena, old same-arena, missing eval) -> REJECTED!
    for rid in [run_a_1d, run_a_target_5d, run_b_5d] {
        let err = store
            .write_tx(|tx| {
                FactorService::record_gru_mining_attempt_in(
                    tx,
                    CreateGruMiningAttemptInput {
                        run_id: rid,
                        trial_index: 0,
                        factor_id: Some(gru_f.id),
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
            err,
            FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")
        ));
        assert_run_untouched(rid);
    }

    // 7. Guard rejections + SAVEPOINT rollback on attempt failure (wrong outcome, factor_id
    //    mismatch, wrong run horizon, malformed config_toml, out-of-bounds trial_index):
    let err_outcome = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(run_a_target_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_037,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_a_target_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::QualityFailed,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(err_outcome, FactorServiceError::InvalidInput(_)));

    for (rid, trial_idx, forced_fid, expect_conflict) in [
        (run_a_target_5d, 0, Some(gru_f.id + 999), false),
        (run_a_1d, 0, None, false),
        (run_bad_cfg, 0, None, false),
        (run_a_target_5d, 1, None, true),
    ] {
        let err = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(arena_a.id),
                        job_id: Some(rid),
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_a_037,
                        fingerprint: None,
                    },
                    false,
                    Some((&dummy_fp, &fp_sha)),
                    CreateGruMiningAttemptInput {
                        run_id: rid,
                        trial_index: trial_idx,
                        factor_id: forced_fid,
                        spec_hash,
                        candidate_json: "{}",
                        outcome: GruMiningOutcome::Accepted,
                        diagnostic_json: "{}",
                        elapsed_ms: 1,
                    },
                )
            })
            .unwrap_err();
        if expect_conflict {
            assert!(matches!(err, FactorServiceError::Conflict(_)));
        } else {
            assert!(matches!(err, FactorServiceError::InvalidInput(_)));
        }
        assert!((read_eval_ic(eval_a_id) - 0.15).abs() < 1e-9);
        assert_run_untouched(rid);
    }

    // Also verify primary-horizon member_updated=true + fingerprint write rolls back atomically
    // when attempt recording fails (trial_index = 1 out of bounds):
    let fresh_spec = "gru_atomic_fresh_rollback_001";
    let mut fresh_rep_1d = sample_report(fresh_spec, 1);
    fresh_rep_1d.config.end_date = "2023-11-20".parse().unwrap();
    fresh_rep_1d.config.data_latest_date = fresh_rep_1d.config.end_date;
    let err_fp_rb = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: Some("gru_fresh_rb"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(run_a_1d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &fresh_rep_1d,
                    fingerprint: None,
                },
                true,
                Some((&dummy_fp, &fp_sha)),
                CreateGruMiningAttemptInput {
                    run_id: run_a_1d,
                    trial_index: 1,
                    factor_id: None,
                    spec_hash: fresh_spec,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(err_fp_rb, FactorServiceError::Conflict(_)));
    assert_run_untouched(run_a_1d);
    let fresh_exists: i64 = store
        .write_tx(|tx| {
            Ok(tx.query_row(
                "SELECT COUNT(*) FROM factors WHERE expr_hash = ?1",
                [fresh_spec],
                |r| r.get(0),
            )?)
        })
        .unwrap();
    assert_eq!(
        fresh_exists, 0,
        "failed attempt must roll back factor + eval + fp atomically"
    );

    // 8. Positive control A: Legitimate same-tx 5d archive-only recovery over 1d REJECTED member
    //    commits atomically, updates eval to 0.37, keeps member Rejected, watermark 2025-12-31,
    //    and writes ZERO fingerprints!
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(run_a_target_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_037,
                    fingerprint: None,
                },
                false,
                Some((&dummy_fp, &fp_sha)),
                CreateGruMiningAttemptInput {
                    run_id: run_a_target_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    let run_done = store.get_gru_mining_run(run_a_target_5d).unwrap();
    assert_eq!(run_done.total_accepted, 1);
    assert_eq!(run_done.trials_completed, 1);
    assert!((read_eval_ic(eval_a_id) - 0.37).abs() < 1e-9);
    assert_eq!(
        store
            .get_factor_in_arena(arena_a.id, &gru_f.id.to_string())
            .unwrap()
            .status,
        FactorStatus::Rejected
    );
    assert_eq!(
        store
            .get_global_factor_detail(&gru_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );
    assert_eq!(fp_count(gru_f.id), 0);

    // 9. Positive control B: Legitimate same-tx 5d archive-only recovery over 1d ACCEPTED member
    //    commits atomically, keeps member Accepted, watermark 2025-12-31, and writes ZERO fingerprints!
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE mining_arena_factors SET status = 'accepted' WHERE arena_id = ?1 AND factor_id = ?2",
                [arena_a.id, gru_f.id],
            )?;
            Ok(())
        })
        .unwrap();
    let run_a_5d_over_acc =
        make_running_run(arena_a.id, "run_a_5d_over_acc", "[eval]\nic_horizon = 5\n");
    let rep_a_042 = make_5d_report("eval-5d-same-id-a", 0.42);
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_a.id),
                    job_id: Some(run_a_5d_over_acc),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_042,
                    fingerprint: None,
                },
                false,
                Some((&dummy_fp, &fp_sha)),
                CreateGruMiningAttemptInput {
                    run_id: run_a_5d_over_acc,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    let run_done_acc = store.get_gru_mining_run(run_a_5d_over_acc).unwrap();
    assert_eq!(run_done_acc.total_accepted, 1);
    assert_eq!(run_done_acc.trials_completed, 1);
    assert!((read_eval_ic(eval_a_id) - 0.42).abs() < 1e-9);
    assert_eq!(
        store
            .get_factor_in_arena(arena_a.id, &gru_f.id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );
    assert_eq!(
        store
            .get_global_factor_detail(&gru_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );
    assert_eq!(fp_count(gru_f.id), 0);
}

#[test]
fn v38_to_v39_gru_standard_attempt_entries_enforce_member_eval_horizon_match() {
    let tmp = TempDir::new("gru-std-horizon");
    let db_path = tmp.0.join("v38_gru_std.db");

    // 1. Seed a real v38 DB with Arena 1 and migrate v38 -> v39 (Arena 1 defaults to ic_horizon = 1).
    let mut conn = FactorService::open_at_version(&db_path, 38).unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
        ) VALUES (1, 'cn_a', '1d', 0.0, 'v38_arena_1d', '',
                  'all-stock', '000300.SH', 60, 'sector', 'open',
                  '2020-01-02', '2023-11-20', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    qsuite_factor_service::migrate_factor_schema(&mut conn).unwrap();
    drop(conn);

    let store = FactorService::open_pool_default(&db_path).unwrap();
    assert_eq!(store.get_mining_arena("1").unwrap().arena.ic_horizon, 1);

    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "d".repeat(64);
    let spec_1d = "gru_std_1d_member_001";
    let mut rep_1d = sample_report(spec_1d, 1);
    rep_1d.config.end_date = "2023-11-20".parse().unwrap();
    rep_1d.config.data_latest_date = rep_1d.config.end_date;

    let (gru_1d_f, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_std_1d"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(1),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &rep_1d,
            fingerprint: None,
        })
        .unwrap();
    assert_eq!(
        store
            .get_factor_in_arena(1, &gru_1d_f.id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );

    let make_running_run = |arena_id: i64, tag: &str, config_toml: &str| -> i64 {
        let id = store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena_id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: tag,
                config_toml,
            })
            .unwrap()
            .id;
        store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: id,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        id
    };
    let assert_run_counts = |run_id: i64, acc: usize, done: usize, attempts: usize| {
        let r = store.get_gru_mining_run(run_id).unwrap();
        assert_eq!(r.total_accepted, acc);
        assert_eq!(r.trials_completed, done);
        assert_eq!(
            store.list_gru_mining_attempts(run_id).unwrap().len(),
            attempts
        );
    };

    // 2. Legacy 5d runs with NO 5d eval yet against Arena 1 (which has a 1d ACCEPTED member):
    //    BOTH record_gru_mining_attempt AND record_gru_mining_attempt_in must reject (0/0/0)!
    let run_5d_top = make_running_run(1, "legacy_5d_top", "[eval]\nic_horizon = 5\n");
    let run_5d_in = make_running_run(1, "legacy_5d_in", "[eval]\nic_horizon = 5\n");

    let err_top = store
        .record_gru_mining_attempt(CreateGruMiningAttemptInput {
            run_id: run_5d_top,
            trial_index: 0,
            factor_id: Some(gru_1d_f.id),
            spec_hash: spec_1d,
            candidate_json: "{}",
            outcome: GruMiningOutcome::Accepted,
            diagnostic_json: "{}",
            elapsed_ms: 1,
        })
        .unwrap_err();
    assert!(matches!(
        err_top,
        FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")
    ));
    assert_run_counts(run_5d_top, 0, 0, 0);

    let err_in = store
        .write_tx(|tx| {
            FactorService::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: run_5d_in,
                    trial_index: 0,
                    factor_id: Some(gru_1d_f.id),
                    spec_hash: spec_1d,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(
        err_in,
        FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")
    ));
    assert_run_counts(run_5d_in, 0, 0, 0);

    // 3. Same-horizon 1d runs on Arena 1 (explicit ic_horizon=1 AND omitted/default 1d) succeed
    //    on BOTH record_gru_mining_attempt and record_gru_mining_attempt_in!
    let run_1d_top = make_running_run(1, "same_1d_top", "[eval]\nic_horizon = 1\n");
    let run_1d_in = make_running_run(1, "same_1d_in", "");
    store
        .record_gru_mining_attempt(CreateGruMiningAttemptInput {
            run_id: run_1d_top,
            trial_index: 0,
            factor_id: Some(gru_1d_f.id),
            spec_hash: spec_1d,
            candidate_json: "{}",
            outcome: GruMiningOutcome::Accepted,
            diagnostic_json: "{}",
            elapsed_ms: 1,
        })
        .unwrap();
    assert_run_counts(run_1d_top, 1, 1, 1);

    store
        .write_tx(|tx| {
            FactorService::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: run_1d_in,
                    trial_index: 0,
                    factor_id: Some(gru_1d_f.id),
                    spec_hash: spec_1d,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap();
    assert_run_counts(run_1d_in, 1, 1, 1);

    // 4. Same-horizon 5d runs on a 5d arena (with 5d ACCEPTED member) succeed on BOTH entries!
    let arena_5d = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena_5d_std",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-11-20",
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap();
    let spec_5d = "gru_std_5d_member_001";
    let mut rep_5d = sample_report(spec_5d, 5);
    rep_5d.config.end_date = "2023-11-20".parse().unwrap();
    rep_5d.config.data_latest_date = rep_5d.config.end_date;
    let (gru_5d_f, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_std_5d"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena_5d.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &rep_5d,
            fingerprint: None,
        })
        .unwrap();

    let run_5d_ok_top = make_running_run(arena_5d.id, "ok_5d_top", "[eval]\nic_horizon = 5\n");
    let run_5d_ok_in = make_running_run(arena_5d.id, "ok_5d_in", "[eval]\nic_horizon = 5\n");
    store
        .record_gru_mining_attempt(CreateGruMiningAttemptInput {
            run_id: run_5d_ok_top,
            trial_index: 0,
            factor_id: Some(gru_5d_f.id),
            spec_hash: spec_5d,
            candidate_json: "{}",
            outcome: GruMiningOutcome::Accepted,
            diagnostic_json: "{}",
            elapsed_ms: 1,
        })
        .unwrap();
    assert_run_counts(run_5d_ok_top, 1, 1, 1);

    store
        .write_tx(|tx| {
            FactorService::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: run_5d_ok_in,
                    trial_index: 0,
                    factor_id: Some(gru_5d_f.id),
                    spec_hash: spec_5d,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap();
    assert_run_counts(run_5d_ok_in, 1, 1, 1);

    // 5. Cross-arena atomic persist regression (R9 blocker 2):
    //    Arena A (1) has 1d ACCEPTED member with watermark 2025-12-31; Arena B_empty is an EMPTY
    //    5d arena with earlier end_date 2024-12-31. Calling persist_accepted_gru_mining_trial_in
    //    with factor_input pointing to empty 5d Arena B_empty + attempt.run_id belonging to Arena A
    //    must fail BEFORE any write: 0 members in Arena B_empty, Arena A untouched (0/0/0), global
    //    watermark stays 2025-12-31! Also verify unknown run_id, job_id mismatch, spec_hash mismatch.
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET discovery_end_date = '2025-12-31' WHERE id = ?1",
                [gru_1d_f.id],
            )?;
            Ok(())
        })
        .unwrap();
    let arena_b_empty_5d = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena_b_empty_5d",
            description: "",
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
    let mut rep_5d_for_b = sample_report(spec_1d, 5);
    rep_5d_for_b.eval_config_hash = "eval-cross-arena-b-5d".into();
    rep_5d_for_b.config.end_date = "2024-12-31".parse().unwrap();
    rep_5d_for_b.config.data_latest_date = rep_5d_for_b.config.end_date;

    // 5a. Cross-arena: factor_input -> empty 5d Arena B, attempt.run_id -> Arena A's 5d run!
    let err_cross = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_b_empty_5d.id),
                    job_id: Some(run_5d_top),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_5d_for_b,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_5d_top,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: spec_1d,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(
        err_cross,
        FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")
    ));
    assert_run_counts(run_5d_top, 0, 0, 0);
    assert!(
        store
            .accepted_factor_ids_in_arena(arena_b_empty_5d.id)
            .unwrap()
            .is_empty(),
        "empty 5d Arena B must remain completely empty after cross-arena rejection"
    );
    assert_eq!(
        store
            .get_factor_in_arena(1, &gru_1d_f.id.to_string())
            .unwrap()
            .status,
        FactorStatus::Accepted
    );
    assert_eq!(
        store
            .get_global_factor_detail(&gru_1d_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31"),
        "global watermark must remain 2025-12-31 (never tightened to Arena B's 2024-12-31)"
    );

    // 5b. Unknown run_id, wrong job_id, wrong spec_hash -> all rejected with 0 writes!
    for (bad_run_id, bad_job_id, bad_spec) in [
        (999_999, Some(999_999), spec_1d),
        (run_5d_top, None, spec_1d),
        (run_5d_top, Some(run_5d_top), "wrong_spec_hash"),
    ] {
        let mut rep_a = sample_report(spec_1d, 5);
        rep_a.eval_config_hash = "eval-bad-precheck".into();
        rep_a.config.end_date = "2023-11-20".parse().unwrap();
        rep_a.config.data_latest_date = rep_a.config.end_date;
        let err = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(1),
                        job_id: bad_job_id,
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_a,
                        fingerprint: None,
                    },
                    false,
                    None,
                    CreateGruMiningAttemptInput {
                        run_id: bad_run_id,
                        trial_index: 0,
                        factor_id: None,
                        spec_hash: bad_spec,
                        candidate_json: "{}",
                        outcome: GruMiningOutcome::Accepted,
                        diagnostic_json: "{}",
                        elapsed_ms: 1,
                    },
                )
            })
            .unwrap_err();
        assert!(matches!(
            err,
            FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")
        ));
    }
    assert_run_counts(run_5d_top, 0, 0, 0);

    // 5c. Positive control: Same-arena fully aligned legacy 5d run on Arena A commits atomically
    //     over 1d ACCEPTED member, keeping 1d member & global watermark 2025-12-31 untouched!
    let mut rep_a_ok = sample_report(spec_1d, 5);
    rep_a_ok.eval_config_hash = "eval-a-aligned-5d-ok".into();
    rep_a_ok.config.end_date = "2023-11-20".parse().unwrap();
    rep_a_ok.config.data_latest_date = rep_a_ok.config.end_date;
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(1),
                    job_id: Some(run_5d_top),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_a_ok,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_5d_top,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: spec_1d,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    assert_run_counts(run_5d_top, 1, 1, 1);
    assert_eq!(
        store
            .get_global_factor_detail(&gru_1d_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );

    // 6. Empty-arena same-arena wrong-horizon regression (R9 follow-up):
    //    Empty 1d Arena C has legacy 5d run_empty_5d; passing a 1d report for a pre-existing
    //    factor (watermark 2025-12-31) under BOTH enforce=true and enforce=false must reject
    //    BEFORE any write (0 members in Arena C, 0/0/0 counts, watermark stays 2025-12-31).
    //    Switching to a matching 5d report admits cleanly for the first time!
    let arena_empty_c = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena_empty_c_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-11-20",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();
    let run_empty_5d = make_running_run(arena_empty_c.id, "empty_c_5d", "[eval]\nic_horizon = 5\n");
    let mut rep_1d_wrong = sample_report(spec_1d, 1);
    rep_1d_wrong.eval_config_hash = "eval-empty-c-wrong-1d".into();
    rep_1d_wrong.config.end_date = "2023-11-20".parse().unwrap();
    rep_1d_wrong.config.data_latest_date = rep_1d_wrong.config.end_date;

    for enforce in [true, false] {
        let err = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(arena_empty_c.id),
                        job_id: Some(run_empty_5d),
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_1d_wrong,
                        fingerprint: None,
                    },
                    enforce,
                    None,
                    CreateGruMiningAttemptInput {
                        run_id: run_empty_5d,
                        trial_index: 0,
                        factor_id: None,
                        spec_hash: spec_1d,
                        candidate_json: "{}",
                        outcome: GruMiningOutcome::Accepted,
                        diagnostic_json: "{}",
                        elapsed_ms: 1,
                    },
                )
            })
            .unwrap_err();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")),
            "empty arena 5d run with 1d report (enforce={enforce}) must reject before write: {err:?}"
        );
        assert_run_counts(run_empty_5d, 0, 0, 0);
        assert!(
            store
                .accepted_factor_ids_in_arena(arena_empty_c.id)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .get_global_factor_detail(&gru_1d_f.id.to_string())
                .unwrap()
                .factor
                .discovery_end_date
                .as_deref(),
            Some("2025-12-31"),
            "rejected wrong-horizon call (enforce={enforce}) must not tighten watermark"
        );
    }

    let mut rep_5d_match = sample_report(spec_1d, 5);
    rep_5d_match.eval_config_hash = "eval-empty-c-match-5d".into();
    rep_5d_match.config.end_date = "2023-11-20".parse().unwrap();
    rep_5d_match.config.data_latest_date = rep_5d_match.config.end_date;
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_empty_c.id),
                    job_id: Some(run_empty_5d),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_5d_match,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_empty_5d,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: spec_1d,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )?;
            Ok(())
        })
        .unwrap();
    assert_run_counts(run_empty_5d, 1, 1, 1);
    assert_eq!(
        store
            .accepted_factor_ids_in_arena_for_horizon(arena_empty_c.id, Some(5))
            .unwrap(),
        vec![gru_1d_f.id]
    );
    assert_eq!(
        store
            .get_global_factor_detail(&gru_1d_f.id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2023-11-20")
    );
}

#[test]
fn v39_gru_public_write_boundaries_reject_and_persist_zero_writes_across_db_reopen() {
    let tmp = TempDir::new("gru-reopen-zero-write");
    let db_path = tmp.0.join("factors_v39.db");

    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "c".repeat(64);
    let spec_hash = "gru_reopen_spec_001";

    let (
        arena_a_id,
        arena_b_empty_5d_id,
        arena_empty_a2_id,
        gru_f_id,
        run_a_5d_top,
        run_a_5d_in,
        run_a2_5d,
        baseline_eval_count,
    ) = {
        let store = FactorService::open_pool_default(&db_path).unwrap();
        let arena_a = store
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "reopen_arena_a_1d",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2020-01-02",
                end_date: "2023-11-20",
                ic_horizon: Some(1),
                ..Default::default()
            })
            .unwrap();
        let arena_b_empty_5d = store
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "reopen_arena_b_empty_5d",
                description: "",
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
        let arena_empty_a2 = store
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "reopen_arena_empty_a2_1d",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2020-01-02",
                end_date: "2023-11-20",
                ic_horizon: Some(1),
                ..Default::default()
            })
            .unwrap();

        let mut rep_1d = sample_report(spec_hash, 1);
        rep_1d.config.end_date = "2023-11-20".parse().unwrap();
        rep_1d.config.data_latest_date = rep_1d.config.end_date;
        let (gru_f, _) = store
            .create_gru_factor(CreateGruFactorInput {
                name: Some("gru_reopen_1d"),
                description: None,
                status: FactorStatus::Accepted,
                source: FactorSource::Gru,
                mining_arena_id: Some(arena_a.id),
                job_id: None,
                study_id: None,
                segment_seq: None,
                model_blob_sha256: &blob_sha,
                factor_set_id: None,
                gru_config: &gru_cfg,
                extra_factors: &[],
                folds: &[],
                oos_predicted_cells: 10,
                report: &rep_1d,
                fingerprint: None,
            })
            .unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factors SET discovery_end_date = '2025-12-31' WHERE id = ?1",
                    [gru_f.id],
                )?;
                Ok(())
            })
            .unwrap();

        let make_run = |arena_id: i64, tag: &str| -> i64 {
            let id = store
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: Some(arena_id),
                    study_id: None,
                    segment_seq: None,
                    trials_total: 1,
                    config_hash: tag,
                    config_toml: "[eval]\nic_horizon = 5\n",
                })
                .unwrap()
                .id;
            store
                .update_gru_mining_run(UpdateGruMiningRunInput {
                    run_id: id,
                    status: GruMiningRunStatus::Running,
                    error_message: None,
                })
                .unwrap();
            id
        };

        let run_a_5d_top = make_run(arena_a.id, "reopen_a_5d_top");
        let run_a_5d_in = make_run(arena_a.id, "reopen_a_5d_in");
        let run_a2_5d = make_run(arena_empty_a2.id, "reopen_a2_5d");

        let baseline_eval_count: i64 = store
            .write_tx(|tx| Ok(tx.query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))?))
            .unwrap();
        assert_eq!(baseline_eval_count, 1);

        // Group 1: Cross-arena atomic persist (empty 5d Arena B factor_input + Arena A run_id).
        let mut rep_b_5d = sample_report(spec_hash, 5);
        rep_b_5d.eval_config_hash = "reopen-cross-b-5d".into();
        rep_b_5d.config.end_date = "2024-12-31".parse().unwrap();
        rep_b_5d.config.data_latest_date = rep_b_5d.config.end_date;
        let err1 = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(arena_b_empty_5d.id),
                        job_id: Some(run_a_5d_top),
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_b_5d,
                        fingerprint: None,
                    },
                    false,
                    None,
                    CreateGruMiningAttemptInput {
                        run_id: run_a_5d_top,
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
        assert!(matches!(err1, FactorServiceError::InvalidInput(_)));

        // Group 2: Empty Arena A2 5d run given 1d report under BOTH enforce=true and enforce=false,
        //          plus contract-mismatched universe on 5d report.
        let mut rep_a2_1d = sample_report(spec_hash, 1);
        rep_a2_1d.eval_config_hash = "reopen-a2-wrong-1d".into();
        rep_a2_1d.config.end_date = "2023-11-20".parse().unwrap();
        rep_a2_1d.config.data_latest_date = rep_a2_1d.config.end_date;
        for enforce in [true, false] {
            let err2 = store
                .write_tx(|tx| {
                    FactorService::persist_accepted_gru_mining_trial_in(
                        tx,
                        CreateGruFactorInput {
                            name: None,
                            description: None,
                            status: FactorStatus::Accepted,
                            source: FactorSource::Gru,
                            mining_arena_id: Some(arena_empty_a2.id),
                            job_id: Some(run_a2_5d),
                            study_id: None,
                            segment_seq: None,
                            model_blob_sha256: &blob_sha,
                            factor_set_id: None,
                            gru_config: &gru_cfg,
                            extra_factors: &[],
                            folds: &[],
                            oos_predicted_cells: 10,
                            report: &rep_a2_1d,
                            fingerprint: None,
                        },
                        enforce,
                        None,
                        CreateGruMiningAttemptInput {
                            run_id: run_a2_5d,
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
            assert!(matches!(err2, FactorServiceError::InvalidInput(_)));
        }
        let mut rep_a2_bad_contract = sample_report(spec_hash, 5);
        rep_a2_bad_contract.eval_config_hash = "reopen-a2-bad-contract".into();
        rep_a2_bad_contract.config.universe = "000300.SH".into();
        rep_a2_bad_contract.config.end_date = "2023-11-20".parse().unwrap();
        rep_a2_bad_contract.config.data_latest_date = rep_a2_bad_contract.config.end_date;
        let err_contract = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(arena_empty_a2.id),
                        job_id: Some(run_a2_5d),
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_a2_bad_contract,
                        fingerprint: None,
                    },
                    false,
                    None,
                    CreateGruMiningAttemptInput {
                        run_id: run_a2_5d,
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
        assert!(matches!(err_contract, FactorServiceError::InvalidInput(_)));

        // Group 3: Standard record_gru_mining_attempt & record_gru_mining_attempt_in on Arena A
        //          (1d accepted member, 5d runs with zero 5d evals).
        let err3a = store
            .record_gru_mining_attempt(CreateGruMiningAttemptInput {
                run_id: run_a_5d_top,
                trial_index: 0,
                factor_id: Some(gru_f.id),
                spec_hash,
                candidate_json: "{}",
                outcome: GruMiningOutcome::Accepted,
                diagnostic_json: "{}",
                elapsed_ms: 1,
            })
            .unwrap_err();
        assert!(matches!(err3a, FactorServiceError::InvalidInput(_)));
        let err3b = store
            .write_tx(|tx| {
                FactorService::record_gru_mining_attempt_in(
                    tx,
                    CreateGruMiningAttemptInput {
                        run_id: run_a_5d_in,
                        trial_index: 0,
                        factor_id: Some(gru_f.id),
                        spec_hash,
                        candidate_json: "{}",
                        outcome: GruMiningOutcome::Accepted,
                        diagnostic_json: "{}",
                        elapsed_ms: 1,
                    },
                )
            })
            .unwrap_err();
        assert!(matches!(err3b, FactorServiceError::InvalidInput(_)));

        (
            arena_a.id,
            arena_b_empty_5d.id,
            arena_empty_a2.id,
            gru_f.id,
            run_a_5d_top,
            run_a_5d_in,
            run_a2_5d,
            baseline_eval_count,
        )
    }; // Drop SQLite pool completely!

    // Reopen fresh SQLite connection and assert ZERO persisted writes across all 3 rejection groups!
    let reopened = FactorService::open_pool_default(&db_path).unwrap();
    for rid in [run_a_5d_top, run_a_5d_in, run_a2_5d] {
        let r = reopened.get_gru_mining_run(rid).unwrap();
        assert_eq!(r.total_accepted, 0);
        assert_eq!(r.trials_completed, 0);
        assert!(reopened.list_gru_mining_attempts(rid).unwrap().is_empty());
    }
    assert_eq!(
        reopened.accepted_factor_ids_in_arena(arena_a_id).unwrap(),
        vec![gru_f_id]
    );
    assert!(
        reopened
            .accepted_factor_ids_in_arena(arena_b_empty_5d_id)
            .unwrap()
            .is_empty()
    );
    assert!(
        reopened
            .accepted_factor_ids_in_arena(arena_empty_a2_id)
            .unwrap()
            .is_empty()
    );
    let (total_evals, evals_5d): (i64, i64) = reopened
        .write_tx(|tx| {
            Ok((
                tx.query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))?,
                tx.query_row(
                    "SELECT COUNT(*) FROM factor_evals WHERE ic_horizon = 5",
                    [],
                    |r| r.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(total_evals, baseline_eval_count);
    assert_eq!(evals_5d, 0);
    assert_eq!(
        reopened
            .get_global_factor_detail(&gru_f_id.to_string())
            .unwrap()
            .factor
            .discovery_end_date
            .as_deref(),
        Some("2025-12-31")
    );
}
