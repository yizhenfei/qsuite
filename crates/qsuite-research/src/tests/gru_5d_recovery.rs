use super::*;
use crate::gru::{RunConfig, execute};
use qsuite_factor_types::gru::*;
use qsuite_worker_proto::*;
use std::sync::atomic::AtomicBool;

struct SpyBackend<'a> {
    inner: &'a mut dyn KernelBackend,
    seen_ic_horizons: Vec<usize>,
    override_periods: Option<usize>,
    force_pass_metrics: bool,
}

impl KernelBackend for SpyBackend<'_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::RunGruTrain(train) = &req {
            self.seen_ic_horizons.push(train.eval.ic_horizon);
        }
        let mut resp = self.inner.execute_request(req, stop)?;
        if let ComputeResponse::RunGruTrain(out) = &mut resp {
            let r = &mut out.report;
            if let Some(p) = self.override_periods {
                r.rank_ic.periods = p;
            }
            if self.force_pass_metrics {
                r.portfolio.avg_pool_count = 40.0;
                r.portfolio.ir = Some(2.0);
                r.portfolio.fitness = Some(2.0);
                r.portfolio.margin_bps = Some(10.0);
                r.portfolio.two_sided_turnover = Some(0.5);
                if self.override_periods.is_none() {
                    r.rank_ic.periods = 300;
                }
                r.rank_ic.mean = Some(0.2);
                r.rank_ic.annualized_ir = Some(3.0);
                r.rank_ic.t_stat = Some(3.0);
                if let Some(q) = r.quantiles.as_mut() {
                    q.monotonicity = Some(0.9);
                }
                if let Some(y) = r.yearly_breakdown.first_mut() {
                    y.metrics.excess_pnl = 10.0;
                }
            }
        }
        Ok(resp)
    }
}

fn gru_mine_config(ic_horizon: usize, min_ic_periods: usize) -> RunConfig {
    let mut eval = EvalConfig::new("2024-01-17".parse().unwrap());
    eval.end = None;
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.ic_horizon = ic_horizon;
    let mine = GruMineConfig {
        eval: GruMineEvalConfig {
            start_date: "2024-01-17".into(),
            end_date: "2024-01-25".into(),
            universe: "all-stock".into(),
            benchmark: Some("000300.SH".into()),
            min_list_days: 60,
            neutralize: Some(NeutralizeMode::Market),
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: eval.truncation,
            decay: eval.decay,
            booksize: eval.booksize,
            ic_horizon,
            quantiles: Some(true),
        },
        walk_forward: GruWalkForwardConfig {
            feature_neutralize: None,
            scope_universe: None,
            predict_scope: None,
            window_mode: qsuite_factor_types::combine::WindowMode::Rolling,
            train_window: 5,
            valid_window: 2,
            retrain_every: 5,
            embargo_days: None,
            label_mode: qsuite_factor_types::combine::LabelMode::ExcessReturn,
            preprocess: qsuite_factor_types::combine::FeaturePreprocess::CsRank,
        },
        search: GruSearchConfig {
            strategy: GruSearchStrategy::Grid,
            max_trials: 1,
            max_accepted: 1,
            search_seed: 10,
            device: DevicePreference::Cpu,
            feature_sets: vec![BuiltinFeatureSet::OhlcvBasic],
            seq_lens: vec![2],
            min_valid_steps_ratio: 0.8,
            hidden_sizes: vec![4],
            num_layers: vec![1],
            dropouts: vec![0.0],
            losses: vec![GruLoss::IcLoss],
            label_horizons: vec![1],
            learning_rates: vec![0.001],
            weight_decay: 0.0,
            grad_clip: 1.0,
            epochs: 1,
            early_stopping_patience: 1,
            days_per_batch: 4,
            seeds_groups: vec![vec![10]],
            extra_factors: vec![],
        },
        quality_gate: qsuite_factor_types::gate::QualityGateConfig {
            min_ic_periods: Some(min_ic_periods),
            min_coverage_ratio: 0.0,
            max_limit_up_blocked_ratio: 1.0,
            max_single_year_pnl_share: Some(1.0),
            min_positive_year_ratio: Some(0.0),
            ..Default::default()
        },
        dedup_gate: Default::default(),
    };
    RunConfig {
        eval,
        train: None,
        mine: Some(mine),
        arena_admission_gate: None,
        factor_set_id: None,
        device: DevicePreference::Cpu,
        extra_factors: vec![],
        name: Some("gru_5d_recover".into()),
        description: None,
    }
}

#[test]
fn v38_to_v39_in_flight_5d_gru_mine_recovery_preserves_5d_horizon_and_rejects_short_periods() {
    let f = Fixture::empty();
    let db_path = f.dir.join("v38_gru_recover.db");
    let blobs = f.dir.join("blobs");

    // 1. Seed a real v38 DB with Arena 1 and an in-flight 5d GRU mine run (min_ic_periods = 200).
    let mut conn = FactorService::open_at_version(&db_path, 38).unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
        ) VALUES (1, 'cn_a', '1d', 0.0, 'dev_v38_arena', '',
                  'all-stock', '000300.SH', 60, 'market', 'open',
                  '2024-01-01', '2024-01-25', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    let cfg_5d = gru_mine_config(5, 200);
    let cfg_toml = toml::to_string(&cfg_5d).unwrap();
    conn.execute(
        "INSERT INTO tasks(task_id, kind, title, status, priority, state_version, progress_total, enqueued_at, created_at, updated_at)
         VALUES (501, 'gru', 'gru-5d-recover', 'running', 2, 1, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO gru_mining_runs(task_id, mining_arena_id, config_hash, config_toml, trials_total, total_accepted)
         VALUES (501, 1, 'v38_5d_hash', ?1, 1, 0)",
        [&cfg_toml],
    )
    .unwrap();

    // 2. Upgrade v38 -> v39 (Arena 1 defaults to ic_horizon = 1).
    migrate_factor_schema(&mut conn).unwrap();
    drop(conn);
    let store = FactorService::open_pool_default(&db_path).unwrap();
    assert_eq!(store.get_mining_arena("1").unwrap().arena.ic_horizon, 1);

    // 3. Resume the in-flight 5d GRU run: worker must receive ic_horizon = 5 (NOT 1),
    //    and 61 non-overlapping periods must be rejected under explicit min_ic_periods = 200!
    let stop = AtomicBool::new(false);
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut spy = SpyBackend {
            inner: kernel,
            seen_ic_horizons: Vec::new(),
            override_periods: Some(61),
            force_pass_metrics: true,
        };
        let run_rec = execute(&store, 501, &mut spy, &blobs, &stop).unwrap();
        assert_eq!(run_rec.status, GruMiningRunStatus::Completed);
        assert_eq!(
            spy.seen_ic_horizons,
            vec![5],
            "resumed in-flight GRU run must preserve persisted eval.ic_horizon = 5"
        );
    });

    let attempts = store.list_gru_mining_attempts(501).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        attempts[0].outcome,
        GruMiningOutcome::QualityFailed,
        "61 periods on 5d must reject under explicit min_ic_periods=200 (never falsely accept on 1d)"
    );
    assert_eq!(attempts[0].factor_id, None);
    assert!(store.accepted_factor_ids_in_arena(1).unwrap().is_empty());
}

#[test]
fn gru_cross_horizon_reeval_succeeds_end_to_end_without_hash_dup() {
    let f = Fixture::empty();
    let blobs = f.dir.join("blobs");
    let arena = f
        .store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gru_cross_horizon_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-25",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    // 1. Complete a legacy in-flight 5d GRU run on this 1d arena with passing metrics.
    let cfg_5d = gru_mine_config(5, 10);
    let run_5d = f
        .store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(arena.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "legacy_5d",
            config_toml: &toml::to_string(&cfg_5d).unwrap(),
        })
        .unwrap()
        .id;
    f.store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: run_5d,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();

    let stop = AtomicBool::new(false);
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut spy_5d = SpyBackend {
            inner: kernel,
            seen_ic_horizons: Vec::new(),
            override_periods: None,
            force_pass_metrics: true,
        };
        let st = execute(&f.store, run_5d, &mut spy_5d, &blobs, &stop).unwrap();
        assert_eq!(st.status, GruMiningRunStatus::Completed);
        assert_eq!(spy_5d.seen_ic_horizons, vec![5]);
        let a5 = f.store.list_gru_mining_attempts(run_5d).unwrap();
        assert_eq!(a5[0].outcome, GruMiningOutcome::Accepted);
        assert!(a5[0].factor_id.is_some());

        // 2. Now re-evaluate the EXACT same training config on 1d: must NOT fail with HashDup!
        let cfg_1d = gru_mine_config(1, 10);
        let run_1d = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: "fresh_1d",
                config_toml: &toml::to_string(&cfg_1d).unwrap(),
            })
            .unwrap()
            .id;
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: run_1d,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let mut spy_1d = SpyBackend {
            inner: kernel,
            seen_ic_horizons: Vec::new(),
            override_periods: None,
            force_pass_metrics: true,
        };
        let st1 = execute(&f.store, run_1d, &mut spy_1d, &blobs, &stop).unwrap();
        assert_eq!(st1.status, GruMiningRunStatus::Completed);
        assert_eq!(spy_1d.seen_ic_horizons, vec![1]);
        let a1 = f.store.list_gru_mining_attempts(run_1d).unwrap();
        assert_eq!(
            a1[0].outcome,
            GruMiningOutcome::Accepted,
            "cross-horizon GRU re-eval must accept cleanly without write-tx HashDup"
        );
        assert!(a1[0].factor_id.is_some());
    });
}

#[test]
fn gru_rejects_invalid_eval_ic_horizon_and_runs_train_in_arena_and_study() {
    let f = Fixture::new();
    let blobs = f.dir.join("blobs");
    let arena = f
        .store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gru_cov_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-25",
            ic_horizon: Some(5),
            min_rank_ic: Some(0.009),
            min_rank_ic_ann_ir: Some(0.5),
            ..Default::default()
        })
        .unwrap();

    // 1. Invalid eval.ic_horizon = 0 is rejected at create_gru_mining_run AND on persisted DB read.
    let mut bad_cfg = gru_mine_config(5, 10);
    bad_cfg.eval.ic_horizon = 0;
    let bad_toml = toml::to_string(&bad_cfg).unwrap();
    let create_err = f
        .store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(arena.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "bad_horizon",
            config_toml: &bad_toml,
        })
        .unwrap_err();
    assert!(matches!(create_err, FactorServiceError::InvalidInput(_)));
    let ok_cfg = gru_mine_config(5, 10);
    let bad_run = f
        .store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(arena.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "bad_horizon_persisted",
            config_toml: &toml::to_string(&ok_cfg).unwrap(),
        })
        .unwrap()
        .id;
    f.store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE gru_mining_runs SET config_toml = ?2 WHERE task_id = ?1",
                rusqlite::params![bad_run, bad_toml],
            )?;
            Ok(())
        })
        .unwrap();
    f.store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: bad_run,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();

    let stop = AtomicBool::new(false);
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut spy = SpyBackend {
            inner: kernel,
            seen_ic_horizons: Vec::new(),
            override_periods: None,
            force_pass_metrics: true,
        };
        let err = execute(&f.store, bad_run, &mut spy, &blobs, &stop).unwrap_err();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(ref m) if m.contains("invalid eval.ic_horizon 0")),
            "expected InvalidInput for ic_horizon=0, got {err:?}"
        );

        // 2. Train-only mode (`mine: None, train: Some(...)`) in arena covers FactorStatus::Evaluated.
        let mut train_cfg = gru_mine_config(5, 10);
        let tc = train_cfg.mine.take().unwrap().train_config([0; 9]);
        train_cfg.train = Some(tc.clone());
        let train_run = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: "arena_train_only",
                config_toml: &toml::to_string(&train_cfg).unwrap(),
            })
            .unwrap()
            .id;
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: train_run,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let st_train = execute(&f.store, train_run, &mut spy, &blobs, &stop).unwrap();
        assert_eq!(st_train.status, GruMiningRunStatus::Completed);

        // 3. Study-scoped GRU combine train run covers GruScope::Study + accepted_ids Study branch.
        let study_id = f.store.resolve_study(None).unwrap().id;
        let expr_id = expression(&f.store, "close", FactorSource::Manual);
        f.store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                    [study_id, expr_id],
                )?;
                Ok(())
            })
            .unwrap();
        let fset = f
            .store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: "gru_study_cov_set".into(),
                    description: None,
                    tags: Vec::new(),
                    source_kind: FactorSetSourceKind::Manual,
                    source_model_id: None,
                    spec: Default::default(),
                    factor_ids: Some(vec![expr_id]),
                },
            )
            .unwrap();
        let mut study_cfg = gru_mine_config(1, 10);
        study_cfg.mine.as_mut().unwrap().search.seeds_groups = vec![vec![99]];
        study_cfg.factor_set_id = Some(fset.set.id);
        study_cfg.name = Some("gru_study_mine_cov".into());
        let study_run = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: None,
                study_id: Some(study_id),
                segment_seq: Some(1),
                trials_total: 1,
                config_hash: "study_train_only",
                config_toml: &toml::to_string(&study_cfg).unwrap(),
            })
            .unwrap()
            .id;
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: study_run,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let st_study = execute(&f.store, study_run, &mut spy, &blobs, &stop).unwrap();
        assert_eq!(st_study.status, GruMiningRunStatus::Completed);
    });
}

#[test]
fn v38_to_v39_gru_archive_only_over_rejected_and_accepted_1d_member_commits_without_rollback_watermark_or_fp_write()
 {
    let f = Fixture::empty();
    let blobs = f.dir.join("blobs");
    let arena = f
        .store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gru_archive_only_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-25",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    let stop = AtomicBool::new(false);
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut spy = SpyBackend {
            inner: kernel,
            seen_ic_horizons: Vec::new(),
            override_periods: Some(61),
            force_pass_metrics: true,
        };

        // 1. Complete same GRU model on 1d so factor #1 is bound to 1d.
        let cfg_1d = gru_mine_config(1, 10);
        let run_1d = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: "gru_1d_first",
                config_toml: &toml::to_string(&cfg_1d).unwrap(),
            })
            .unwrap()
            .id;
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: run_1d,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let st1 = execute(&f.store, run_1d, &mut spy, &blobs, &stop).unwrap();
        assert_eq!(st1.status, GruMiningRunStatus::Completed);
        let fid = f.store.list_gru_mining_attempts(run_1d).unwrap()[0]
            .factor_id
            .unwrap();

        // Set global watermark to 2025-12-31, delete existing fingerprints so any unintended
        // archive-only fingerprint write is immediately detected, and set 1d member to Rejected.
        f.store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factors SET discovery_end_date = '2025-12-31' WHERE id = ?1",
                    [fid],
                )?;
                tx.execute("DELETE FROM factor_fingerprints WHERE factor_id = ?1", [fid])?;
                tx.execute(
                    "UPDATE mining_arena_factors SET status = 'rejected' WHERE arena_id = ?1 AND factor_id = ?2",
                    [arena.id, fid],
                )?;
                Ok(())
            })
            .unwrap();

        // 2. Blocker 1: Recovered 5d GRU mine run over protected 1d REJECTED member must commit
        //    cleanly (no `invalid accepted GRU trial` rollback), keep 1d Rejected member, keep
        //    watermark 2025-12-31, and write ZERO fingerprints!
        let cfg_5d = gru_mine_config(5, 40);
        let run_5d_rej = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: "gru_5d_over_rejected",
                config_toml: &toml::to_string(&cfg_5d).unwrap(),
            })
            .unwrap()
            .id;
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: run_5d_rej,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let st5_rej = execute(&f.store, run_5d_rej, &mut spy, &blobs, &stop).unwrap();
        assert_eq!(
            st5_rej.status,
            GruMiningRunStatus::Completed,
            "archive-only 5d GRU trial over rejected 1d member must complete without rollback"
        );
        let a5_rej = f.store.list_gru_mining_attempts(run_5d_rej).unwrap();
        assert_eq!(a5_rej[0].outcome, GruMiningOutcome::Accepted);
        assert_eq!(
            f.store
                .get_factor_in_arena(arena.id, &fid.to_string())
                .unwrap()
                .status,
            FactorStatus::Rejected
        );
        assert_eq!(
            f.store
                .get_global_factor_detail(&fid.to_string())
                .unwrap()
                .factor
                .discovery_end_date
                .as_deref(),
            Some("2025-12-31")
        );
        let fp_count_after_rej: i64 = f
            .store
            .write_tx(|tx| {
                Ok(tx.query_row(
                    "SELECT COUNT(*) FROM factor_fingerprints WHERE factor_id = ?1",
                    [fid],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(
            fp_count_after_rej, 0,
            "archive-only 5d GRU trial must NOT write dedup fingerprints"
        );

        // 3. Blocker 2: Switch 1d member to Accepted (still 0 fingerprints & watermark 2025-12-31),
        //    delete the earlier 5d eval so a fresh 5d run archives cleanly, and verify ZERO
        //    fingerprints written and watermark untouched!
        f.store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE mining_arena_factors SET status = 'accepted' WHERE arena_id = ?1 AND factor_id = ?2",
                    [arena.id, fid],
                )?;
                tx.execute(
                    "DELETE FROM factor_evals WHERE factor_id = ?1 AND ic_horizon = 5",
                    [fid],
                )?;
                Ok(())
            })
            .unwrap();
        let run_5d_acc = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena.id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: "gru_5d_over_accepted",
                config_toml: &toml::to_string(&cfg_5d).unwrap(),
            })
            .unwrap()
            .id;
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: run_5d_acc,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let st5_acc = execute(&f.store, run_5d_acc, &mut spy, &blobs, &stop).unwrap();
        assert_eq!(st5_acc.status, GruMiningRunStatus::Completed);
        assert_eq!(
            f.store
                .get_global_factor_detail(&fid.to_string())
                .unwrap()
                .factor
                .discovery_end_date
                .as_deref(),
            Some("2025-12-31")
        );
        let fp_count_after_acc: i64 = f
            .store
            .write_tx(|tx| {
                Ok(tx.query_row(
                    "SELECT COUNT(*) FROM factor_fingerprints WHERE factor_id = ?1",
                    [fid],
                    |r| r.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(
            fp_count_after_acc, 0,
            "archive-only 5d GRU trial over accepted 1d member must NOT write dedup fingerprints"
        );
        let evals = f
            .store
            .get_global_factor_detail(&fid.to_string())
            .unwrap()
            .evals;
        assert!(
            evals.iter().any(|e| e.ic_horizon == 1) && evals.iter().any(|e| e.ic_horizon == 5),
            "both 1d primary eval and archived 5d eval must exist"
        );
    });
}
