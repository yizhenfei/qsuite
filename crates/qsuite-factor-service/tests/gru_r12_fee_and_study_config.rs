use qsuite_core::MarketDomain;
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateGruFactorInput, CreateGruMiningAttemptInput,
    CreateGruMiningRunInput, CreateMiningArenaInput, CreateStudyFactorSetInput, CreateStudyInput,
    DuplicatePolicy, FactorCreateOrigin, FactorDefinition, FactorService, FactorServiceError,
    FactorSetSourceKind, FactorSource, FactorStatus, GruMiningOutcome, GruMiningRunStatus,
    HoldoutCombinePolicy, PhaseKind, StudyFactorOrigin, StudyPhaseBinding, StudySegmentInput,
    UpdateGruMiningRunInput, migrate_factor_schema,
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
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("qsuite-{prefix}-{}-{n}", std::process::id()));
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

fn sample_report(expr_hash: &str, ic_horizon: usize, fee_bps: f64) -> FactorEvalReport {
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: expr_hash.into(),
        eval_config_hash: format!("eval-{expr_hash}-h{ic_horizon}-f{}", fee_bps.to_bits()),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: "2020-01-02".parse().unwrap(),
            end_date: "2023-11-20".parse().unwrap(),
            data_latest_date: "2023-11-20".parse().unwrap(),
            trading_days: 500,
            warmup_days: 60,
            universe: "all-stock".into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Sector,
            exec_price: ExecPriceMode::Open,
            fee_bps,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon,
            quantiles: true,
        },
        ic: IcSummary {
            periods: 100,
            mean: Some(0.02),
            std: Some(0.05),
            ir: Some(0.4),
            annualized_ir: Some(2.0),
            t_stat: Some(3.0),
            win_rate: Some(0.6),
        },
        rank_ic: IcSummary {
            periods: 100,
            mean: Some(0.025),
            std: Some(0.05),
            ir: Some(0.5),
            annualized_ir: Some(2.2),
            t_stat: Some(3.2),
            win_rate: Some(0.62),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 100.0,
            total_excess_return: 0.2,
            ann_excess_return: 0.1,
            ann_raw_return: 0.12,
            ann_excess_vol: Some(0.05),
            ir: Some(2.0),
            max_drawdown: 0.05,
            max_dd_days: 10,
            win_days_ratio: 0.55,
            calmar: Some(2.0),
            fitness: Some(1.5),
            avg_long_count: 100.0,
            avg_pool_count: 500.0,
            one_sided_turnover: Some(0.1),
            two_sided_turnover: Some(0.2),
            margin_bps: Some(25.0),
        },
        constraints: ConstraintStats::default(),
        quantiles: None,
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        daily: Vec::new(),
        ic_series: Vec::new(),
        research: Some(ResearchMetrics::default()),
    }
}

fn make_running_arena_run(
    store: &FactorService,
    arena_id: i64,
    tag: &str,
    config_toml: &str,
) -> i64 {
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
}

#[test]
fn v38_to_v39_fee_bps_exact_match_blocks_all_tolerance_drift_and_preserves_hash_dup() {
    let tmp = TempDir::new("gru-r12-fee-v38");
    let db_path = tmp.0.join("v38_fee.db");

    // 1. Seed real v38 DB with 0 bps Arena 1 and 15 bps Arena 2, then migrate v38 -> v39.
    let mut conn = FactorService::open_at_version(&db_path, 38).unwrap();
    for (id, fee, name) in [
        (1_i64, 0.0_f64, "v38_arena_0"),
        (2_i64, 15.0_f64, "v38_arena_15"),
    ] {
        conn.execute(
            "INSERT INTO mining_arenas(
                id, market, bar_interval, fee_bps, name, description,
                universe, benchmark, min_list_days, neutralize, exec_price,
                start_date, end_date, status, created_at, updated_at
            ) VALUES (?1, 'cn_a', '1d', ?2, ?3, '',
                      'all-stock', '000300.SH', 60, 'sector', 'open',
                      '2020-01-02', '2023-11-20', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            rusqlite::params![id, fee, name],
        )
        .unwrap();
    }
    migrate_factor_schema(&mut conn).unwrap();
    drop(conn);

    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "a".repeat(64);
    let spec_0 = "gru_r12_v38_fee0";
    let spec_15 = "gru_r12_v38_fee15";

    let (f0_id, e0_id, f15_id, e15_id, run_0_top, run_0_in, run_15_top, run_15_in, run_hash_dup) = {
        let store = FactorService::open_pool_default(&db_path).unwrap();
        let rep0 = sample_report(spec_0, 1, 0.0);
        let (f0, e0) = store
            .create_gru_factor(CreateGruFactorInput {
                name: Some("gru_v38_f0"),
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
                report: &rep0,
                fingerprint: None,
            })
            .unwrap();
        let rep15 = sample_report(spec_15, 1, 15.0);
        let (f15, e15) = store
            .create_gru_factor(CreateGruFactorInput {
                name: Some("gru_v38_f15"),
                description: None,
                status: FactorStatus::Accepted,
                source: FactorSource::Gru,
                mining_arena_id: Some(2),
                job_id: None,
                study_id: None,
                segment_seq: None,
                model_blob_sha256: &blob_sha,
                factor_set_id: None,
                gru_config: &gru_cfg,
                extra_factors: &[],
                folds: &[],
                oos_predicted_cells: 10,
                report: &rep15,
                fingerprint: None,
            })
            .unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factors SET discovery_end_date = '2025-12-31' WHERE id IN (?1, ?2)",
                    [f0.id, f15.id],
                )?;
                Ok(())
            })
            .unwrap();

        let run_0_top = make_running_arena_run(&store, 1, "r12_0_top", "[eval]\nic_horizon = 1\n");
        let run_0_in = make_running_arena_run(&store, 1, "r12_0_in", "[eval]\nic_horizon = 1\n");
        let run_15_top =
            make_running_arena_run(&store, 2, "r12_15_top", "[eval]\nic_horizon = 1\n");
        let run_15_in = make_running_arena_run(&store, 2, "r12_15_in", "[eval]\nic_horizon = 1\n");
        let run_hash_dup =
            make_running_arena_run(&store, 1, "r12_hash_dup", "[eval]\nic_horizon = 1\n");

        // 2. Corrupted historical fee_bps on 0 bps Arena 1:
        //    ±1e-10, 1e-9 neighbors & exact 1e-9 threshold, negative, +Inf, -Inf, non-numeric text.
        let bad_sql_vals_for_0: [(&str, &str); 9] = [
            ("neg_1e_10", "-1e-10"),
            ("pos_1e_10", "1e-10"),
            ("below_1e_9", "0.000000000999999"),
            ("exact_1e_9", "1e-9"),
            ("above_1e_9", "0.000000001000001"),
            ("neg_one", "-1.0"),
            ("pos_inf", "1e999"),
            ("neg_inf", "-1e999"),
            ("text_nan", "'NaN'"),
        ];
        for (label, sql_expr) in bad_sql_vals_for_0 {
            store
                .write_tx(|tx| {
                    tx.execute(
                        &format!("UPDATE factor_evals SET fee_bps = {sql_expr} WHERE id = ?1"),
                        [e0],
                    )?;
                    Ok(())
                })
                .unwrap();

            let err_top = store
                .record_gru_mining_attempt(CreateGruMiningAttemptInput {
                    run_id: run_0_top,
                    trial_index: 0,
                    factor_id: Some(f0.id),
                    spec_hash: spec_0,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                })
                .unwrap_err();
            assert!(
                matches!(err_top, FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")),
                "record_gru_mining_attempt must reject {label}: {err_top:?}"
            );

            let err_in = store
                .write_tx(|tx| {
                    FactorService::record_gru_mining_attempt_in(
                        tx,
                        CreateGruMiningAttemptInput {
                            run_id: run_0_in,
                            trial_index: 0,
                            factor_id: Some(f0.id),
                            spec_hash: spec_0,
                            candidate_json: "{}",
                            outcome: GruMiningOutcome::Accepted,
                            diagnostic_json: "{}",
                            elapsed_ms: 1,
                        },
                    )
                })
                .unwrap_err();
            assert!(
                matches!(err_in, FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")),
                "record_gru_mining_attempt_in must reject {label}: {err_in:?}"
            );
        }

        // Leave eval e0 at -1e-10 (exact R10 QA evidence!) and verify HashDup still works (1/1/0)!
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factor_evals SET fee_bps = -1e-10 WHERE id = ?1",
                    [e0],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .record_gru_mining_attempt(CreateGruMiningAttemptInput {
                run_id: run_hash_dup,
                trial_index: 0,
                factor_id: None,
                spec_hash: spec_0,
                candidate_json: "{}",
                outcome: GruMiningOutcome::HashDup,
                diagnostic_json: "{}",
                elapsed_ms: 1,
            })
            .unwrap();

        // 3. Corrupted 1-ULP drift on 15 bps Arena 2: 15.0 vs 15.000000000000002 -> REJECTED!
        let ulp_15 = 15.000000000000002_f64;
        assert_ne!(ulp_15.to_bits(), 15.0_f64.to_bits());
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factor_evals SET fee_bps = ?2 WHERE id = ?1",
                    rusqlite::params![e15, ulp_15],
                )?;
                Ok(())
            })
            .unwrap();
        for use_in in [false, true] {
            let rid = if use_in { run_15_in } else { run_15_top };
            let input = CreateGruMiningAttemptInput {
                run_id: rid,
                trial_index: 0,
                factor_id: Some(f15.id),
                spec_hash: spec_15,
                candidate_json: "{}",
                outcome: GruMiningOutcome::Accepted,
                diagnostic_json: "{}",
                elapsed_ms: 1,
            };
            let err = if use_in {
                store
                    .write_tx(|tx| FactorService::record_gru_mining_attempt_in(tx, input))
                    .unwrap_err()
            } else {
                store.record_gru_mining_attempt(input).unwrap_err()
            };
            assert!(
                matches!(err, FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")),
                "1-ULP 15.000000000000002 drift must be rejected (use_in={use_in}): {err:?}"
            );
        }

        (
            f0.id,
            e0,
            f15.id,
            e15,
            run_0_top,
            run_0_in,
            run_15_top,
            run_15_in,
            run_hash_dup,
        )
    }; // Drop SQLite pool completely!

    // 4. Reopen SQLite and verify exact persisted state:
    //    - Rejected runs stay 0/0/0;
    //    - Normal HashDup run is 1/1/0;
    //    - Members, evals (still exact seeded -1e-10 / 15.000000000000002, zero silent DB repair),
    //      fingerprints (0), and global watermarks (2025-12-31) are untouched!
    let reopened = FactorService::open_pool_default(&db_path).unwrap();
    for rid in [run_0_top, run_0_in, run_15_top, run_15_in] {
        let r = reopened.get_gru_mining_run(rid).unwrap();
        assert_eq!((r.trials_completed, r.total_accepted), (0, 0));
        assert!(reopened.list_gru_mining_attempts(rid).unwrap().is_empty());
    }
    let hd = reopened.get_gru_mining_run(run_hash_dup).unwrap();
    assert_eq!((hd.trials_completed, hd.total_accepted), (1, 0));
    assert_eq!(
        reopened
            .list_gru_mining_attempts(run_hash_dup)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        reopened.accepted_factor_ids_in_arena(1).unwrap(),
        vec![f0_id]
    );
    assert_eq!(
        reopened.accepted_factor_ids_in_arena(2).unwrap(),
        vec![f15_id]
    );
    let (eval_count, fp_count, e0_fee, e15_fee): (i64, i64, f64, f64) = reopened
        .write_tx(|tx| {
            Ok((
                tx.query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))?,
                tx.query_row("SELECT COUNT(*) FROM factor_fingerprints", [], |r| r.get(0))?,
                tx.query_row(
                    "SELECT fee_bps FROM factor_evals WHERE id = ?1",
                    [e0_id],
                    |r| r.get(0),
                )?,
                tx.query_row(
                    "SELECT fee_bps FROM factor_evals WHERE id = ?1",
                    [e15_id],
                    |r| r.get(0),
                )?,
            ))
        })
        .unwrap();
    assert_eq!(eval_count, 2);
    assert_eq!(fp_count, 0);
    assert_eq!(e0_fee.to_bits(), (-1e-10_f64).to_bits());
    assert_eq!(e15_fee.to_bits(), 15.000000000000002_f64.to_bits());
    for fid in [f0_id, f15_id] {
        assert_eq!(
            reopened
                .get_global_factor_detail(&fid.to_string())
                .unwrap()
                .factor
                .discovery_end_date
                .as_deref(),
            Some("2025-12-31")
        );
    }

    // 5. Positive controls on exact match: +0.0 / -0.0 normalized equality and exact 15.0 pass!
    reopened
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_evals SET fee_bps = ?2 WHERE id = ?1",
                rusqlite::params![e0_id, -0.0_f64],
            )?;
            tx.execute(
                "UPDATE factor_evals SET fee_bps = 15.0 WHERE id = ?1",
                [e15_id],
            )?;
            Ok(())
        })
        .unwrap();
    reopened
        .record_gru_mining_attempt(CreateGruMiningAttemptInput {
            run_id: run_0_top,
            trial_index: 0,
            factor_id: Some(f0_id),
            spec_hash: spec_0,
            candidate_json: "{}",
            outcome: GruMiningOutcome::Accepted,
            diagnostic_json: "{}",
            elapsed_ms: 1,
        })
        .unwrap();
    reopened
        .write_tx(|tx| {
            FactorService::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: run_15_in,
                    trial_index: 0,
                    factor_id: Some(f15_id),
                    spec_hash: spec_15,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap();
    assert_eq!(
        (
            reopened
                .get_gru_mining_run(run_0_top)
                .unwrap()
                .total_accepted,
            reopened
                .get_gru_mining_run(run_15_in)
                .unwrap()
                .total_accepted,
        ),
        (1, 1)
    );
}

#[test]
fn fresh_v39_fee_bps_boundaries_across_create_atomic_archive_and_eval_paths() {
    let tmp = TempDir::new("gru-r12-fee-fresh");
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();

    let arena_0 = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "fresh_arena_0",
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
    let arena_15 = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "fresh_arena_15",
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

    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "b".repeat(64);

    // 1. +0.0 and -0.0 normalize to equal on 0 bps arena across create_gru_factor & archive-only 5d.
    let spec_zero = "gru_r12_neg_zero";
    let rep_neg_zero = sample_report(spec_zero, 1, -0.0);
    let (f_zero, _) = store
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_neg_zero"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(arena_0.id),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &blob_sha,
            factor_set_id: None,
            gru_config: &gru_cfg,
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 10,
            report: &rep_neg_zero,
            fingerprint: None,
        })
        .unwrap();

    // Archive-only 5d with -0.0 passes cleanly!
    let run_arch_0 = make_running_arena_run(
        &store,
        arena_0.id,
        "arch_neg_zero",
        "[eval]\nic_horizon = 5\n",
    );
    let rep_arch_neg_zero = sample_report(spec_zero, 5, -0.0);
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_0.id),
                    job_id: Some(run_arch_0),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_arch_neg_zero,
                    fingerprint: None,
                },
                false,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_arch_0,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: spec_zero,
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
        store.get_gru_mining_run(run_arch_0).unwrap().total_accepted,
        1
    );

    // 2. Reject all boundary fee drifts across create_gru_factor, save_factor_eval_in_arena,
    //    and persist_accepted_gru_mining_trial_in (both first admission and archive-only)!
    let run_first_0 = make_running_arena_run(
        &store,
        arena_0.id,
        "first_bad_fee0",
        "[eval]\nic_horizon = 1\n",
    );
    let run_arch_bad_0 = make_running_arena_run(
        &store,
        arena_0.id,
        "arch_bad_fee0",
        "[eval]\nic_horizon = 5\n",
    );
    for bad_fee in [
        -1e-10,
        1e-10,
        1e-9 - 1e-15,
        1e-9,
        1e-9 + 1e-15,
        -1.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        let rep_bad_1d = sample_report("gru_r12_bad_first", 1, bad_fee);
        let err_create = store
            .create_gru_factor(CreateGruFactorInput {
                name: None,
                description: None,
                status: FactorStatus::Accepted,
                source: FactorSource::Gru,
                mining_arena_id: Some(arena_0.id),
                job_id: None,
                study_id: None,
                segment_seq: None,
                model_blob_sha256: &blob_sha,
                factor_set_id: None,
                gru_config: &gru_cfg,
                extra_factors: &[],
                folds: &[],
                oos_predicted_cells: 10,
                report: &rep_bad_1d,
                fingerprint: None,
            })
            .unwrap_err();
        assert!(
            matches!(err_create, FactorServiceError::InvalidInput(ref m) if m.contains("fee_bps"))
        );

        let err_eval = store
            .save_factor_eval_in_arena(
                arena_0.id,
                &f_zero.id.to_string(),
                &sample_report(spec_zero, 1, bad_fee),
            )
            .unwrap_err();
        assert!(
            matches!(err_eval, FactorServiceError::InvalidInput(ref m) if m.contains("fee_bps"))
        );

        let err_first = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(arena_0.id),
                        job_id: Some(run_first_0),
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_bad_1d,
                        fingerprint: None,
                    },
                    true,
                    None,
                    CreateGruMiningAttemptInput {
                        run_id: run_first_0,
                        trial_index: 0,
                        factor_id: None,
                        spec_hash: "gru_r12_bad_first",
                        candidate_json: "{}",
                        outcome: GruMiningOutcome::Accepted,
                        diagnostic_json: "{}",
                        elapsed_ms: 1,
                    },
                )
            })
            .unwrap_err();
        assert!(
            matches!(err_first, FactorServiceError::InvalidInput(ref m) if m.contains("fee_bps"))
        );

        let rep_bad_5d = sample_report(spec_zero, 5, bad_fee);
        let err_arch = store
            .write_tx(|tx| {
                FactorService::persist_accepted_gru_mining_trial_in(
                    tx,
                    CreateGruFactorInput {
                        name: None,
                        description: None,
                        status: FactorStatus::Accepted,
                        source: FactorSource::Gru,
                        mining_arena_id: Some(arena_0.id),
                        job_id: Some(run_arch_bad_0),
                        study_id: None,
                        segment_seq: None,
                        model_blob_sha256: &blob_sha,
                        factor_set_id: None,
                        gru_config: &gru_cfg,
                        extra_factors: &[],
                        folds: &[],
                        oos_predicted_cells: 10,
                        report: &rep_bad_5d,
                        fingerprint: None,
                    },
                    false,
                    None,
                    CreateGruMiningAttemptInput {
                        run_id: run_arch_bad_0,
                        trial_index: 0,
                        factor_id: None,
                        spec_hash: spec_zero,
                        candidate_json: "{}",
                        outcome: GruMiningOutcome::Accepted,
                        diagnostic_json: "{}",
                        elapsed_ms: 1,
                    },
                )
            })
            .unwrap_err();
        assert!(
            matches!(err_arch, FactorServiceError::InvalidInput(ref m) if m.contains("fee_bps"))
        );
    }

    // 3. 15.0 vs 15.000000000000002 (1 ULP) rejected on arena_15, exact 15.0 passes!
    let run_15_ok = make_running_arena_run(
        &store,
        arena_15.id,
        "first_15_ok",
        "[eval]\nic_horizon = 1\n",
    );
    let rep_15_ulp = sample_report("gru_r12_15_spec", 1, 15.000000000000002);
    let err_ulp = store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: None,
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_15.id),
                    job_id: Some(run_15_ok),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_15_ulp,
                    fingerprint: None,
                },
                true,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_15_ok,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: "gru_r12_15_spec",
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                },
            )
        })
        .unwrap_err();
    assert!(matches!(err_ulp, FactorServiceError::InvalidInput(ref m) if m.contains("fee_bps")));

    let rep_15_exact = sample_report("gru_r12_15_spec", 1, 15.0);
    store
        .write_tx(|tx| {
            FactorService::persist_accepted_gru_mining_trial_in(
                tx,
                CreateGruFactorInput {
                    name: Some("gru_15_exact"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: Some(arena_15.id),
                    job_id: Some(run_15_ok),
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &blob_sha,
                    factor_set_id: None,
                    gru_config: &gru_cfg,
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 10,
                    report: &rep_15_exact,
                    fingerprint: None,
                },
                true,
                None,
                CreateGruMiningAttemptInput {
                    run_id: run_15_ok,
                    trial_index: 0,
                    factor_id: None,
                    spec_hash: "gru_r12_15_spec",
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
        store.get_gru_mining_run(run_15_ok).unwrap().total_accepted,
        1
    );
}

#[test]
fn study_and_arena_legacy_invalid_eval_configs_reject_6x2_across_both_attempt_entries_and_reopen() {
    let tmp = TempDir::new("gru-r12-study-config");
    let db_path = tmp.0.join("study_legacy.db");

    let six_invalid_configs: [(&str, &str); 6] = [
        ("eval_number", "eval = 5\n"),
        ("eval_string", "eval = \"broken\"\n"),
        ("eval_array", "[[eval]]\nic_horizon = 5\n"),
        ("horizon_zero", "[eval]\nic_horizon = 0\n"),
        ("horizon_61", "[eval]\nic_horizon = 61\n"),
        ("horizon_string", "[eval]\nic_horizon = \"broken\"\n"),
    ];

    let gru_cfg = GruTrainConfig::default();
    let blob_sha = "c".repeat(64);
    let study_spec = "gru_r12_study_spec_001";
    let arena_spec = "gru_r12_arena_spec_001";

    let (
        study_id,
        seed_expr_id,
        study_f_id,
        arena_id,
        arena_f_id,
        bad_study_runs,
        bad_arena_runs,
        study_hash_dup_run,
        baseline_evals,
        baseline_study_factors,
    ) = {
        let store = FactorService::open_pool_default(&db_path).unwrap();
        let study = store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "r12_legacy_study",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "Combine".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2023-11-20".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::default(),
                set_default: true,
            })
            .unwrap();
        let study_id = study.id;
        let study_seq = study.current_segment_seq;

        let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'close'").unwrap();
        let seed_expr = match store
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("r12_seed_expr"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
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
        store
            .attach_factor_to_study(study_id, seed_expr.id, StudyFactorOrigin::Manual)
            .unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE study_factors SET status = 'accepted' WHERE study_id = ?1 AND factor_id = ?2",
                    [study_id, seed_expr.id],
                )?;
                Ok(())
            })
            .unwrap();

        let fset = store
            .create_study_factor_set(
                Some(&study_id.to_string()),
                &CreateStudyFactorSetInput {
                    name: "r12_study_set".into(),
                    description: None,
                    tags: Vec::new(),
                    source_kind: FactorSetSourceKind::Manual,
                    source_model_id: None,
                    spec: Default::default(),
                    factor_ids: Some(vec![seed_expr.id]),
                },
            )
            .unwrap();

        let seg_start = study.segments[0].start_date.clone();
        let seg_end = study.segments[0]
            .end_date
            .clone()
            .unwrap_or_else(|| "2023-11-20".into());
        let mut rep_study = sample_report(study_spec, 1, study.fee_bps);
        rep_study.config.start_date = seg_start.parse().unwrap();
        rep_study.config.end_date = seg_end.parse().unwrap();
        rep_study.config.data_latest_date = rep_study.config.end_date;
        rep_study.config.universe = study.universe.clone();
        rep_study.config.benchmark = study.benchmark.clone();
        rep_study.config.min_list_days = study.min_list_days;
        rep_study.config.neutralize = study.neutralize.parse().unwrap();
        rep_study.config.exec_price = study.exec_price.parse().unwrap();

        let (study_f, _) = store
            .create_gru_factor(CreateGruFactorInput {
                name: Some("r12_study_gru"),
                description: None,
                status: FactorStatus::Accepted,
                source: FactorSource::Combine,
                mining_arena_id: None,
                job_id: None,
                study_id: Some(study_id),
                segment_seq: Some(study_seq),
                model_blob_sha256: &blob_sha,
                factor_set_id: Some(fset.set.id),
                gru_config: &gru_cfg,
                extra_factors: &[],
                folds: &[],
                oos_predicted_cells: 10,
                report: &rep_study,
                fingerprint: None,
            })
            .unwrap();

        // Also seed an active 1d arena + accepted GRU factor for parallel legacy arena regression.
        let arena = store
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "r12_legacy_cfg_arena",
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
        let rep_arena = sample_report(arena_spec, 1, 0.0);
        let (arena_f, _) = store
            .create_gru_factor(CreateGruFactorInput {
                name: Some("r12_arena_gru"),
                description: None,
                status: FactorStatus::Accepted,
                source: FactorSource::Gru,
                mining_arena_id: Some(arena.id),
                job_id: None,
                study_id: None,
                segment_seq: None,
                model_blob_sha256: &blob_sha,
                factor_set_id: None,
                gru_config: &gru_cfg,
                extra_factors: &[],
                folds: &[],
                oos_predicted_cells: 10,
                report: &rep_arena,
                fingerprint: None,
            })
            .unwrap();

        let make_study_run = |tag: &str, cfg: &str| -> i64 {
            let id = store
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study_id),
                    segment_seq: Some(study_seq),
                    trials_total: 1,
                    config_hash: tag,
                    config_toml: cfg,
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

        let mut bad_study_runs = Vec::new();
        let mut bad_arena_runs = Vec::new();

        for (label, bad_toml) in six_invalid_configs {
            // Write-side: create_gru_mining_run rejects all 6 on BOTH study and arena!
            let err_create_s = store
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study_id),
                    segment_seq: Some(study_seq),
                    trials_total: 1,
                    config_hash: &format!("bad_create_s_{label}"),
                    config_toml: bad_toml,
                })
                .unwrap_err();
            assert!(
                matches!(err_create_s, FactorServiceError::InvalidInput(_)),
                "study create_gru_mining_run must reject {label}: {err_create_s:?}"
            );
            let err_create_a = store
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: Some(arena.id),
                    study_id: None,
                    segment_seq: None,
                    trials_total: 1,
                    config_hash: &format!("bad_create_a_{label}"),
                    config_toml: bad_toml,
                })
                .unwrap_err();
            assert!(
                matches!(err_create_a, FactorServiceError::InvalidInput(_)),
                "arena create_gru_mining_run must reject {label}: {err_create_a:?}"
            );

            // Seed legacy pre-R11 study runs (top + _in) and overwrite config_toml in SQLite.
            let rs_top = make_study_run(&format!("legacy_s_top_{label}"), "");
            let rs_in = make_study_run(&format!("legacy_s_in_{label}"), "");
            let ra_top =
                make_running_arena_run(&store, arena.id, &format!("legacy_a_top_{label}"), "");
            let ra_in =
                make_running_arena_run(&store, arena.id, &format!("legacy_a_in_{label}"), "");
            store
                .write_tx(|tx| {
                    for rid in [rs_top, rs_in, ra_top, ra_in] {
                        tx.execute(
                            "UPDATE gru_mining_runs SET config_toml = ?2 WHERE task_id = ?1",
                            rusqlite::params![rid, bad_toml],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();

            // 6 x 2 study rejections (record_gru_mining_attempt & record_gru_mining_attempt_in)
            let err_s_top = store
                .record_gru_mining_attempt(CreateGruMiningAttemptInput {
                    run_id: rs_top,
                    trial_index: 0,
                    factor_id: Some(study_f.id),
                    spec_hash: study_spec,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                })
                .unwrap_err();
            assert!(
                matches!(err_s_top, FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")),
                "study record_gru_mining_attempt must reject {label}: {err_s_top:?}"
            );
            let err_s_in = store
                .write_tx(|tx| {
                    FactorService::record_gru_mining_attempt_in(
                        tx,
                        CreateGruMiningAttemptInput {
                            run_id: rs_in,
                            trial_index: 0,
                            factor_id: Some(study_f.id),
                            spec_hash: study_spec,
                            candidate_json: "{}",
                            outcome: GruMiningOutcome::Accepted,
                            diagnostic_json: "{}",
                            elapsed_ms: 1,
                        },
                    )
                })
                .unwrap_err();
            assert!(
                matches!(err_s_in, FactorServiceError::InvalidInput(ref m) if m.contains("invalid accepted GRU trial")),
                "study record_gru_mining_attempt_in must reject {label}: {err_s_in:?}"
            );

            // 6 x 2 legacy arena rejections
            let err_a_top = store
                .record_gru_mining_attempt(CreateGruMiningAttemptInput {
                    run_id: ra_top,
                    trial_index: 0,
                    factor_id: Some(arena_f.id),
                    spec_hash: arena_spec,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 1,
                })
                .unwrap_err();
            assert!(matches!(err_a_top, FactorServiceError::InvalidInput(_)));
            let err_a_in = store
                .write_tx(|tx| {
                    FactorService::record_gru_mining_attempt_in(
                        tx,
                        CreateGruMiningAttemptInput {
                            run_id: ra_in,
                            trial_index: 0,
                            factor_id: Some(arena_f.id),
                            spec_hash: arena_spec,
                            candidate_json: "{}",
                            outcome: GruMiningOutcome::Accepted,
                            diagnostic_json: "{}",
                            elapsed_ms: 1,
                        },
                    )
                })
                .unwrap_err();
            assert!(matches!(err_a_in, FactorServiceError::InvalidInput(_)));

            bad_study_runs.push(rs_top);
            bad_study_runs.push(rs_in);
            bad_arena_runs.push(ra_top);
            bad_arena_runs.push(ra_in);
        }

        // Non-Accepted HashDup on a legacy study run with invalid config_toml stays unchanged (1/1/0).
        let study_hash_dup_run = make_study_run("legacy_s_hash_dup", "");
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE gru_mining_runs SET config_toml = 'eval = 5\n' WHERE task_id = ?1",
                    [study_hash_dup_run],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .record_gru_mining_attempt(CreateGruMiningAttemptInput {
                run_id: study_hash_dup_run,
                trial_index: 0,
                factor_id: None,
                spec_hash: study_spec,
                candidate_json: "{}",
                outcome: GruMiningOutcome::HashDup,
                diagnostic_json: "{}",
                elapsed_ms: 1,
            })
            .unwrap();

        let (baseline_evals, baseline_study_factors): (i64, i64) = store
            .write_tx(|tx| {
                Ok((
                    tx.query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))?,
                    tx.query_row("SELECT COUNT(*) FROM study_factors", [], |r| r.get(0))?,
                ))
            })
            .unwrap();

        (
            study_id,
            seed_expr.id,
            study_f.id,
            arena.id,
            arena_f.id,
            bad_study_runs,
            bad_arena_runs,
            study_hash_dup_run,
            baseline_evals,
            baseline_study_factors,
        )
    }; // Drop SQLite pool completely!

    // Reopen SQLite and verify ALL 12 study + 12 arena rejected runs remain 0/0/0,
    // HashDup run is 1/1/0, and original study/arena rows are untouched!
    let reopened = FactorService::open_pool_default(&db_path).unwrap();
    for rid in bad_study_runs.iter().chain(bad_arena_runs.iter()) {
        let r = reopened.get_gru_mining_run(*rid).unwrap();
        assert_eq!((r.trials_completed, r.total_accepted), (0, 0));
        assert!(reopened.list_gru_mining_attempts(*rid).unwrap().is_empty());
    }
    let hd = reopened.get_gru_mining_run(study_hash_dup_run).unwrap();
    assert_eq!((hd.trials_completed, hd.total_accepted), (1, 0));
    let (evals_now, sf_now): (i64, i64) = reopened
        .write_tx(|tx| {
            Ok((
                tx.query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))?,
                tx.query_row("SELECT COUNT(*) FROM study_factors", [], |r| r.get(0))?,
            ))
        })
        .unwrap();
    assert_eq!(evals_now, baseline_evals);
    assert_eq!(sf_now, baseline_study_factors);
    assert_eq!(
        reopened.accepted_factor_ids_in_study(study_id).unwrap(),
        vec![seed_expr_id, study_f_id]
    );
    assert_eq!(
        reopened.accepted_factor_ids_in_arena(arena_id).unwrap(),
        vec![arena_f_id]
    );

    // Positive controls on BOTH record_gru_mining_attempt and record_gru_mining_attempt_in:
    // omitted eval (""), omitted ic_horizon ("[eval]\n"), and valid explicit horizons (1 and 5)
    // all pass for valid study runs without imposing arena-only constraints!
    let study_seq = reopened
        .resolve_study(Some(&study_id.to_string()))
        .unwrap()
        .current_segment_seq;
    for (idx, valid_toml) in [
        "",
        "[eval]\n",
        "[eval]\nic_horizon = 1\n",
        "[eval]\nic_horizon = 5\n",
    ]
    .into_iter()
    .enumerate()
    {
        for use_in in [false, true] {
            let rid = reopened
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study_id),
                    segment_seq: Some(study_seq),
                    trials_total: 1,
                    config_hash: &format!("valid_study_{idx}_{use_in}"),
                    config_toml: valid_toml,
                })
                .unwrap()
                .id;
            reopened
                .update_gru_mining_run(UpdateGruMiningRunInput {
                    run_id: rid,
                    status: GruMiningRunStatus::Running,
                    error_message: None,
                })
                .unwrap();
            let input = CreateGruMiningAttemptInput {
                run_id: rid,
                trial_index: 0,
                factor_id: Some(study_f_id),
                spec_hash: study_spec,
                candidate_json: "{}",
                outcome: GruMiningOutcome::Accepted,
                diagnostic_json: "{}",
                elapsed_ms: 1,
            };
            if use_in {
                reopened
                    .write_tx(|tx| FactorService::record_gru_mining_attempt_in(tx, input))
                    .unwrap();
            } else {
                reopened.record_gru_mining_attempt(input).unwrap();
            }
            let done = reopened.get_gru_mining_run(rid).unwrap();
            assert_eq!((done.trials_completed, done.total_accepted), (1, 1));
        }
    }
}
