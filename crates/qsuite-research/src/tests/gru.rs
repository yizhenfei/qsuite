mod arena_snapshot;
mod style_gate;
use super::*;
use crate::gru::{RunConfig, execute};
use qsuite_factor_types::gru::*;
use qsuite_storage::blobs::read_blob;
use qsuite_worker_proto::*;
use std::sync::atomic::AtomicBool;

fn config() -> RunConfig {
    let mut eval = EvalConfig::new("2024-01-17".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    let train = GruTrainConfig {
        train_window: 5,
        valid_window: 2,
        label_horizon: 1,
        retrain_every: 5,
        seq_len: 2,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        gru: GruHyperParams {
            hidden_size: 4,
            epochs: 1,
            seeds: vec![42],
            ..Default::default()
        },
        ..Default::default()
    };
    RunConfig {
        eval,
        train: Some(train),
        mine: None,
        arena_admission_gate: None,
        factor_set_id: None,
        device: DevicePreference::Cpu,
        extra_factors: vec![],
        name: Some("gru_test".into()),
        description: None,
    }
}

fn queue(f: &Fixture, cfg: &RunConfig) -> i64 {
    let range = f
        .store
        .list_mining_arenas(&Default::default())
        .unwrap()
        .items
        .into_iter()
        .next()
        .map(|i| i.arena)
        .unwrap_or_else(|| {
            f.store
                .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                    market: "cn_a",
                    bar_interval: "1d",
                    fee_bps: 0.0,
                    name: "gru_test_range",
                    description: "",
                    universe: "all-stock",
                    benchmark: "000300.SH",
                    min_list_days: 60,
                    neutralize: "market",
                    exec_price: "open",
                    start_date: "2024-01-01",
                    end_date: "2024-12-31",
                    ..Default::default()
                })
                .unwrap()
        });
    f.store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(range.id),
            study_id: None,
            segment_seq: None,
            trials_total: cfg
                .mine
                .as_ref()
                .map_or(1, |m| crate::gru::expand_gru_candidates(m).unwrap().len()),
            config_hash: "test",
            config_toml: &toml::to_string(cfg).unwrap(),
        })
        .unwrap()
        .id
}

struct Framed<'a> {
    inner: &'a mut dyn KernelBackend,
    trained: usize,
    forecast: (usize, usize),
    pass: bool,
    exact: usize,
}
impl KernelBackend for Framed<'_> {
    fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
        if kind == ComputeKind::RunGruTrain {
            self.forecast = (units, parallelism);
        }
    }
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::RunGruTrain(train) = &req {
            assert!(!train.diagnose_cne5, "arena training and mining skip CNE5");
            let units = req.estimated_units();
            assert!(units >= train.gru_config.gru.seeds.len());
            assert!(self.forecast.0 >= units && self.forecast.1 > 0);
            self.forecast.0 -= units;
            self.forecast.1 -= 1;
            if self.forecast.1 == 0 {
                assert_eq!(self.forecast.0, 0);
            }
        }
        let frame = MasterToWorker::Request {
            req_id: 1,
            manifest_id: None,
            estimated_core_secs: None,
            payload: req,
        }
        .encode()?;
        let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&frame)? else {
            unreachable!()
        };
        let mut result = self.inner.execute_request(payload, stop)?;
        if let ComputeResponse::RunGruTrain(out) = &mut result {
            self.trained += 1;
            if self.pass {
                let r = &mut out.report;
                r.portfolio.avg_pool_count = 40.;
                r.portfolio.ir = Some(2.);
                r.portfolio.fitness = Some(2.);
                r.portfolio.margin_bps = Some(10.);
                r.portfolio.two_sided_turnover = Some(0.5);
                r.rank_ic.periods = 300;
                r.rank_ic.mean = Some(0.2);
                r.rank_ic.annualized_ir = Some(3.);
                r.rank_ic.t_stat = Some(3.);
                r.quantiles.as_mut().unwrap().monotonicity = Some(0.9);
                r.yearly_breakdown[0].metrics.excess_pnl = 10.;
            }
        }
        if let ComputeResponse::EvalGru(out) = &result
            && let EvalGruResponse::Exact(rows) = out.as_ref()
        {
            self.exact += rows.len();
        }
        let frame = WorkerToMaster::Response {
            req_id: 1,
            result: Ok(result),
            telemetry: Default::default(),
            stats: Default::default(),
        }
        .encode()?;
        let WorkerToMaster::Response {
            result: Ok(out), ..
        } = WorkerToMaster::decode(&frame)?
        else {
            unreachable!()
        };
        Ok(out)
    }
}

#[test]
fn gru_train_archive_replay_and_cancel() {
    let f = Fixture::new();
    let blobs = f.dir.join("blobs");
    let mut cfg = config();
    cfg.train.as_mut().unwrap().gru.seeds.push(43);
    let run_id = queue(&f, &cfg);
    let stop = AtomicBool::new(false);
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut backend = Framed {
            inner: kernel,
            trained: 0,
            forecast: (0, 0),
            pass: false,
            exact: 0,
        };
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let interrupted = AtomicBool::new(true);
        let saved = crate::gru::execute_with_shutdown(
            &f.store,
            run_id,
            &mut backend,
            &blobs,
            &interrupted,
            Some(&interrupted),
        )
        .unwrap();
        assert_eq!(saved.status, GruMiningRunStatus::Running);
        assert_eq!(saved.trials_completed, 0);
        let run = execute(&f.store, run_id, &mut backend, &blobs, &stop).unwrap();
        assert_eq!(run.status, GruMiningRunStatus::Completed);
        assert_eq!((run.total_accepted, run.trials_completed), (1, 1));
        let detail = f.store.get_global_factor_detail("gru_test").unwrap();
        assert_eq!(detail.arena_memberships.len(), 1);
        assert_eq!(
            detail.arena_memberships[0].status,
            qsuite_factor_service::MiningArenaFactorStatus::Accepted
        );
        let spec = detail.gru_spec.unwrap();
        let bytes = read_blob(&blobs, &spec.model_blob_sha256).unwrap();
        let source = WireFactorSource::Gru {
            spec_hash: detail.factor.expr_hash.clone(),
            train_universe: cfg.eval.universe.clone(),
            train_benchmark: cfg.eval.resolved_benchmark(),
            train_min_list_days: cfg.eval.min_list_days,
            gru_config: spec.gru_config,
            extra_factors: vec![],
            model_sha256: spec.model_blob_sha256.clone(),
            model_blob: BlobRef {
                offset: 0,
                len: bytes.len() as u32,
            },
        };
        let req = ComputeRequest::EvalGru(EvalGruRequest {
            eval: cfg.eval.clone(),
            fp: Default::default(),
            task: GruEvalTask::Evaluate(Box::new(source)),
            blobs: bytes,
        });
        let ComputeResponse::EvalGru(out) = backend.execute_request(req, &stop).unwrap() else {
            panic!()
        };
        let EvalGruResponse::Evaluated(report) = *out else {
            panic!()
        };
        assert_eq!(report.expr_hash, detail.factor.expr_hash);
        let day = cfg.eval.start;
        let request = ComputeRequest::EvalCombine(EvalCombineRequest {
            diagnose_cne5: false,
            scope_parent: None,
            segment_start: day,
            segment_end: Some(day),
            eval_template: cfg.eval.clone(),
            factor_expr_hash: String::new(),
            model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
            preprocess: qsuite_factor_types::combine::FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            inputs: vec![],
            extra_inputs: vec![],
            leg_sources: vec![],
            fold_count: Some(3),
            model_sha256: "0".repeat(64),
            model_blob: BlobRef { offset: 0, len: 0 },
            blobs: vec![],
        });
        let result = ComputeResponse::CombineEvaluated(Box::new(EvalCombineOutput {
            cne5: None,
            cne5_warning: None,
            blobs: vec![],
            panel_scope: String::new(),
            report: *report,
        }));
        assert_eq!(result.completed_units(request.estimated_units()), 3);
        let filtered_sampling = qsuite_factor_types::combine::Sampling {
            scope_universe: None,
            filter: Box::new(qsuite_factor_types::combine::SampleFilter {
                exclude_st: true,
                exclude_entry_limit_up: true,
                ..Default::default()
            }),
            rank_within_filtered: true,
            predict_scope: qsuite_factor_types::combine::PredictScope::Filtered,
        };
        let ComputeRequest::EvalCombine(mut filtered_req) = request.clone() else {
            panic!()
        };
        filtered_req.sampling = Some(filtered_sampling.clone());
        let roundtrip: EvalCombineRequest =
            serde_json::from_str(&serde_json::to_string(&filtered_req).unwrap()).unwrap();
        assert_eq!(roundtrip.sampling, Some(filtered_sampling));
        assert_eq!(
            result.completed_units(ComputeRequest::EvalCombine(roundtrip).estimated_units()),
            3
        );
        let duplicate = queue(&f, &cfg);
        execute(&f.store, duplicate, &mut backend, &blobs, &stop).unwrap();
        assert_eq!(
            f.store.list_gru_mining_attempts(duplicate).unwrap()[0].outcome,
            GruMiningOutcome::HashDup
        );
        stop.store(true, Ordering::Release);
        let cancelled = execute(&f.store, queue(&f, &cfg), &mut backend, &blobs, &stop).unwrap();
        assert_eq!(cancelled.status, GruMiningRunStatus::Cancelled);
        assert_eq!(backend.trained, 1);
    });
}

fn mine_config() -> RunConfig {
    let mine: GruMineConfig = toml::from_str(
        r#"
[eval]
start_date="2020-01-01"
end_date="2020-01-02"
universe="000300.SH"
min_list_days=60
exec_price="open"
truncation=0.05
decay=1
booksize=10000000.0
ic_horizon=5
[walk_forward]
window_mode="rolling"
train_window=5
valid_window=2
retrain_every=5
label_mode="cs_rank"
preprocess="cs_zscore"
[search]
strategy="grid"
max_trials=3
max_accepted=3
search_seed=1
device="cpu"
feature_sets=["ohlcv_basic"]
seq_lens=[2]
hidden_sizes=[4]
num_layers=[1]
dropouts=[0.0]
losses=["ic_loss"]
label_horizons=[1]
learning_rates=[0.001]
epochs=1
early_stopping_patience=1
days_per_batch=2
seeds_groups=[[42],[42],[43]]
[quality_gate]
max_single_year_pnl_share=1.0
[dedup_gate]
max_abs_rank_corr=0.0
"#,
    )
    .unwrap();
    RunConfig {
        mine: Some(mine),
        train: None,
        ..config()
    }
}

#[test]
fn gru_mining_rejects_before_cas_and_deduplicates_in_order() {
    let f = Fixture::new();
    let blobs = f.dir.join("blobs");
    let cfg = mine_config();
    let stop = AtomicBool::new(false);
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut backend = Framed {
            inner: kernel,
            trained: 0,
            forecast: (0, 0),
            pass: false,
            exact: 0,
        };
        let run = execute(&f.store, queue(&f, &cfg), &mut backend, &blobs, &stop).unwrap();
        assert_eq!(run.total_accepted, 0);
        assert_eq!(backend.trained, 2);
        assert!(!blobs.exists());
        assert_eq!(
            f.store.list_gru_mining_attempts(run.id).unwrap()[0].outcome,
            GruMiningOutcome::QualityFailed
        );
        backend.pass = true;
        let id = queue(&f, &cfg);
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: id,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let run = execute(&f.store, id, &mut backend, &blobs, &stop).unwrap();
        assert_eq!((run.total_accepted, run.trials_completed), (1, 3));
        let attempts = f.store.list_gru_mining_attempts(id).unwrap();
        assert_eq!(
            attempts.iter().map(|a| a.outcome).collect::<Vec<_>>(),
            [
                GruMiningOutcome::Accepted,
                GruMiningOutcome::HashDup,
                GruMiningOutcome::TooCorrelated
            ]
        );
        assert_eq!(backend.exact, 1);
        assert_eq!(f.store.active_model_blob_hashes().unwrap().len(), 1);
    });
}

#[test]
fn gru_gate_two_recomputes_missing_expression_and_lgbm_fingerprints() {
    let f = Fixture::empty();
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
    ];
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-17".into(),
        end_date: None,
    }];
    let mut contract = study_input("mixed", &segments, &phases);
    contract.neutralize = "market";
    f.store.create_study(contract).unwrap();
    let mut market = curation_market(&f);
    let blobs = f.dir.join("blobs");
    let mut ids = vec![];
    for (name, expr) in [("a", "open / close"), ("b", "low / close")] {
        let checked = qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            &format!("[steps]\noutput = '{expr}'"),
        )
        .unwrap();
        let outcome = f
            .store
            .create_factor(CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: Some(name),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap();
        let id = match outcome {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
        };
        let study_id = f.store.resolve_study(None).unwrap().id;
        f.store
            .attach_factor_to_study(study_id, id, StudyFactorOrigin::Manual)
            .unwrap();
        ids.push(id);
    }
    let accept = || {
        f.store
            .write_tx(|tx| {
                tx.execute("UPDATE study_factors SET status='accepted'", [])?;
                Ok(())
            })
            .unwrap()
    };
    accept();
    let mut input = CreateStudyCombineRunInput {
        input_factor_ids: Some(ids.clone()),
        combine_config: qsuite_combine::CombineConfig {
            train_window: 4,
            valid_window: 0,
            label_horizon: 1,
            retrain_every: 3,
            ..Default::default()
        },
        ..Default::default()
    };
    input.combine_config.lgbm.num_boost_round = 2;
    let combine = f.store.create_study_combine_run(None, &input).unwrap();
    let mut cfg = mine_config();
    cfg.mine.as_mut().unwrap().search.max_trials = 1;
    let stop = AtomicBool::new(false);
    KernelSession::with_local_cache(&mut market, &ComputePool::new(2), |kernel| {
        let run = f
            .store
            .execute_study_combine_run_with_backend(combine.id, kernel, &blobs, None)
            .unwrap();
        assert_eq!(run.status, StudyCombineRunStatus::Completed);
        accept();
        let mut backend = Framed {
            inner: kernel,
            trained: 0,
            forecast: (0, 0),
            pass: true,
            exact: 0,
        };
        let study_id = f.store.resolve_study(None).unwrap().id;
        let fset = f
            .store
            .create_study_factor_set(
                None,
                &CreateStudyFactorSetInput {
                    name: "gru_combine_set".into(),
                    description: None,
                    tags: Vec::new(),
                    source_kind: FactorSetSourceKind::Manual,
                    source_model_id: None,
                    spec: Default::default(),
                    factor_ids: Some(ids.clone()),
                },
            )
            .unwrap();
        cfg.factor_set_id = Some(fset.set.id);
        let run_id = f
            .store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: None,
                study_id: Some(study_id),
                segment_seq: Some(1),
                trials_total: cfg
                    .mine
                    .as_ref()
                    .map_or(1, |m| crate::gru::expand_gru_candidates(m).unwrap().len()),
                config_hash: "test",
                config_toml: &toml::to_string(&cfg).unwrap(),
            })
            .unwrap()
            .id;
        let run = execute(&f.store, run_id, &mut backend, &blobs, &stop).unwrap();
        assert_eq!(backend.exact, 3);
        assert_eq!(run.total_accepted, 0);
        assert_eq!(
            f.store.list_gru_mining_attempts(run.id).unwrap()[0].outcome,
            GruMiningOutcome::TooCorrelated
        );
        assert_eq!(f.store.active_model_blob_hashes().unwrap().len(), 1);
    });
}

#[test]
fn gru_blob_failure_rolls_back_the_trial() {
    let f = Fixture::new();
    let blobs = f.dir.join("blobs");
    std::fs::write(&blobs, b"not a directory").unwrap();
    let run_id = queue(&f, &config());
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(1), |kernel| {
        assert!(execute(&f.store, run_id, kernel, &blobs, &AtomicBool::new(false)).is_err());
    });
    let run = f.store.get_gru_mining_run(run_id).unwrap();
    assert_eq!(run.status, GruMiningRunStatus::Failed);
    assert_eq!((run.trials_completed, run.total_accepted), (0, 0));
    assert!(f.store.list_gru_mining_attempts(run_id).unwrap().is_empty());
    assert!(
        f.store
            .list_factors(&ListFactorsQuery::default())
            .unwrap()
            .is_empty()
    );
}

#[test]
fn gru_gate_two_logical_shard_stream_reuses_cached_history_across_trials() {
    use std::sync::{Arc, Mutex};
    struct SpyBackend<'a> {
        inner: &'a mut dyn KernelBackend,
        screen_added_reps: Arc<Mutex<Vec<usize>>>,
    }
    impl KernelBackend for SpyBackend<'_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            if let ComputeRequest::CurateScreen(ref batch) = req {
                self.screen_added_reps
                    .lock()
                    .unwrap()
                    .push(batch.added_reps.len());
            }
            self.inner.execute_request(req, stop)
        }
    }

    let f = Fixture::empty();
    let phases = [binding(PhaseKind::FactorScreening, 1)];
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: "2024-01-17".into(),
        end_date: None,
    }];
    let mut contract = study_input("gru-shard", &segments, &phases);
    contract.neutralize = "market";
    f.store.create_study(contract).unwrap();
    let mut data = curation_market(&f);
    let blobs = f.dir.join("blobs");
    let mut cfg = mine_config();
    cfg.mine.as_mut().unwrap().search.max_trials = 2;
    cfg.mine.as_mut().unwrap().search.seeds_groups = vec![vec![42], vec![43]];
    cfg.mine.as_mut().unwrap().dedup_gate.max_abs_rank_corr = 0.0;
    let stop = AtomicBool::new(false);
    let screen_added_reps = Arc::new(Mutex::new(Vec::new()));
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut framed = Framed {
            inner: kernel,
            trained: 0,
            forecast: (0, 0),
            pass: true,
            exact: 0,
        };
        let run1 = execute(&f.store, queue(&f, &cfg), &mut framed, &blobs, &stop).unwrap();
        assert_eq!(run1.total_accepted, 1);

        let id2 = queue(&f, &cfg);
        f.store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: id2,
                status: GruMiningRunStatus::Running,
                error_message: None,
            })
            .unwrap();
        let mut spy = SpyBackend {
            inner: kernel,
            screen_added_reps: Arc::clone(&screen_added_reps),
        };
        let _ = execute(&f.store, id2, &mut spy, &blobs, &stop).unwrap();
    });
    let added = screen_added_reps.lock().unwrap();
    assert!(
        added.contains(&0) || added.is_empty(),
        "expected warm shard screen reuse (0 added_reps), got {added:?}"
    );
}

#[test]
fn plan_gru_shards_partitions_evenly_and_respects_threshold() {
    use crate::gru::plan_gru_shards;
    assert_eq!(plan_gru_shards(7, 1, 12), vec![0..7]);
    assert_eq!(plan_gru_shards(7, 4, 24), vec![0..7]);

    let s8 = plan_gru_shards(8, 1, 12);
    assert_eq!(s8, vec![0..4, 4..8]);

    let s11 = plan_gru_shards(11, 1, 12);
    assert_eq!(s11, vec![0..6, 6..11]);

    let s16_2s = plan_gru_shards(16, 2, 12);
    assert_eq!(s16_2s.len(), 4);
    assert_eq!(s16_2s.first().unwrap().start, 0);
    assert_eq!(s16_2s.last().unwrap().end, 16);
    for w in s16_2s.windows(2) {
        assert_eq!(w[0].end, w[1].start);
    }
    let min_len = s16_2s.iter().map(|r| r.len()).min().unwrap();
    let max_len = s16_2s.iter().map(|r| r.len()).max().unwrap();
    assert!(max_len - min_len <= 1);
}

#[test]
fn plan_gru_continuation_shards_and_prepare_gate() {
    use crate::gru::{plan_gru_continuation_shards, should_prepare_gru_continuation};
    assert!(should_prepare_gru_continuation(true, 1, 2, 15));
    assert!(should_prepare_gru_continuation(false, 4, 2, 15));
    assert!(should_prepare_gru_continuation(false, 8, 1, 1));
    assert!(!should_prepare_gru_continuation(false, 2, 1, 1));
    assert!(!should_prepare_gru_continuation(false, 1, 2, 15));

    assert_eq!(plan_gru_continuation_shards(1, 2, 15), vec![0..1]);
    assert_eq!(plan_gru_continuation_shards(2, 1, 1), vec![0..2]);
    assert_eq!(
        plan_gru_continuation_shards(4, 2, 15),
        vec![0..1, 1..2, 2..3, 3..4]
    );
    assert_eq!(
        plan_gru_continuation_shards(5, 2, 15),
        vec![0..1, 1..2, 2..3, 3..4, 4..5]
    );
    assert_eq!(plan_gru_continuation_shards(4, 1, 20), vec![0..2, 2..4]);
    assert_eq!(plan_gru_continuation_shards(8, 1, 12), vec![0..4, 4..8]);
}

#[test]
fn expand_gru_candidates_grid_and_random_prefix() {
    use crate::gru::expand_gru_candidates;
    let mut cfg = mine_config().mine.unwrap();
    cfg.search.feature_sets = vec![
        BuiltinFeatureSet::OhlcvBasic,
        BuiltinFeatureSet::PriceVolumeStd,
    ];
    cfg.search.seq_lens = vec![5, 10];
    cfg.search.hidden_sizes = vec![16, 32];
    cfg.search.label_horizons = vec![5, 10];
    cfg.search.seeds_groups = vec![vec![42], vec![43]];
    cfg.search.max_trials = 3;
    cfg.search.strategy = GruSearchStrategy::Grid;

    let grid = expand_gru_candidates(&cfg).unwrap();
    assert_eq!(grid.len(), 3);
    assert_eq!(
        grid.iter().map(|c| c.trial_index).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(
        serde_json::to_vec(&grid).unwrap(),
        serde_json::to_vec(&expand_gru_candidates(&cfg).unwrap()).unwrap()
    );

    cfg.search.strategy = GruSearchStrategy::Random;
    let hash = cfg.config_hash().unwrap();
    let prefix = expand_gru_candidates(&cfg).unwrap();
    cfg.search.max_trials = 100;
    cfg.search.max_accepted = 100;
    cfg.search.device = DevicePreference::Auto;
    assert_eq!(cfg.config_hash().unwrap(), hash);
    let all = expand_gru_candidates(&cfg).unwrap();
    assert_eq!(all.len(), cfg.space_size().unwrap());
    for (p, e) in prefix.iter().zip(&all) {
        assert_eq!(p.train_config.seq_len, e.train_config.seq_len);
        assert_eq!(p.train_config.feature_set, e.train_config.feature_set);
        assert_eq!(p.train_config.label_horizon, e.train_config.label_horizon);
        assert_eq!(p.train_config.gru.seeds, e.train_config.gru.seeds);
    }
    let distinct: std::collections::HashSet<_> = all
        .iter()
        .map(|c| serde_json::to_string(&c.train_config).unwrap())
        .collect();
    assert_eq!(distinct.len(), all.len());
    cfg.search.search_seed += 1;
    assert_ne!(cfg.config_hash().unwrap(), hash);
    assert_ne!(
        serde_json::to_vec(&all).unwrap(),
        serde_json::to_vec(&expand_gru_candidates(&cfg).unwrap()).unwrap()
    );
}

#[test]
fn gru_train_and_mine_enforce_arena_admission_gates_consistently() {
    struct MetricOverride<'a> {
        inner: &'a mut dyn KernelBackend,
        turnover: f64,
        margin_bps: f64,
        rank_autocorr_1d: f64,
    }
    impl KernelBackend for MetricOverride<'_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            let mut result = self.inner.execute_request(req, stop)?;
            if let ComputeResponse::RunGruTrain(out) = &mut result {
                let r = &mut out.report;
                r.portfolio.avg_pool_count = 40.0;
                r.portfolio.ir = Some(2.0);
                r.portfolio.fitness = Some(2.0);
                r.portfolio.margin_bps = Some(self.margin_bps);
                r.portfolio.two_sided_turnover = Some(self.turnover);
                r.rank_ic.periods = 300;
                r.rank_ic.mean = Some(0.2);
                r.rank_ic.annualized_ir = Some(3.0);
                r.rank_ic.t_stat = Some(3.0);
                r.quantiles.as_mut().unwrap().monotonicity = Some(0.9);
                r.yearly_breakdown[0].metrics.excess_pnl = 10.0;
                r.research = Some(qsuite_factor_types::eval::ResearchMetrics {
                    rank_autocorr_1d: Some(self.rank_autocorr_1d),
                    ..Default::default()
                });
            }
            Ok(result)
        }
    }

    let f = Fixture::new();
    let blobs = f.dir.join("blobs");
    let stop = AtomicBool::new(false);

    // 1. Strict arena where the candidate fails all 3 admission gates
    //    (candidate: turnover=0.2836, margin=195.09, autocorr=0.7213).
    let strict_arena = f
        .store
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "strict_gru_gate_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            max_two_sided_turnover: Some(0.10),
            min_margin_bps: Some(300.0),
            min_rank_autocorr_1d: Some(1.0),
            ..Default::default()
        })
        .unwrap();

    // Build equivalent train and 1-trial mine configs sharing the same GRU candidate parameters.
    let mut train_cfg = config();
    train_cfg.name = Some("gru_train_gated".into());
    let mut mine_cfg = mine_config();
    let mine = mine_cfg.mine.as_mut().unwrap();
    mine.search.max_trials = 1;
    mine.search.max_accepted = 1;
    mine.search.seeds_groups = vec![vec![42]];
    mine.quality_gate.max_two_sided_turnover = Some(1.20);
    mine.quality_gate.min_margin_bps = 2.0;
    mine.quality_gate.min_rank_autocorr_1d = None;

    let queue_in = |arena_id: i64, cfg: &RunConfig, hash: &str| {
        f.store
            .create_gru_mining_run(CreateGruMiningRunInput {
                mining_arena_id: Some(arena_id),
                study_id: None,
                segment_seq: None,
                trials_total: 1,
                config_hash: hash,
                config_toml: &toml::to_string(cfg).unwrap(),
            })
            .unwrap()
            .id
    };

    let train_run_id = queue_in(strict_arena.id, &train_cfg, "strict-train");
    let mine_run_id = queue_in(strict_arena.id, &mine_cfg, "strict-mine");

    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut backend = MetricOverride {
            inner: kernel,
            turnover: 0.2836,
            margin_bps: 195.09,
            rank_autocorr_1d: 0.7213,
        };

        // Both train and mine MUST reject with QualityFailed and admit 0 factors.
        for (label, run_id) in [("train", train_run_id), ("mine", mine_run_id)] {
            let run = execute(&f.store, run_id, &mut backend, &blobs, &stop).unwrap();
            assert_eq!(run.status, GruMiningRunStatus::Completed, "{label}");
            assert_eq!(run.total_accepted, 0, "{label} must not admit factor");
            assert_eq!(run.trials_completed, 1, "{label}");
            let attempts = f.store.list_gru_mining_attempts(run_id).unwrap();
            assert_eq!(attempts.len(), 1, "{label}");
            assert_eq!(
                attempts[0].outcome,
                GruMiningOutcome::QualityFailed,
                "{label}"
            );
            assert!(attempts[0].factor_id.is_none(), "{label}");
            let diag: serde_json::Value =
                serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
            assert_eq!(diag["quality_gate"]["passed"], false, "{label}: {diag}");
            let failures = diag["quality_gate"]["failures"].as_array().unwrap();
            for expected in ["low_turnover_margin", "high_turnover", "low_rank_autocorr"] {
                assert!(
                    failures.iter().any(|v| v == expected),
                    "{label} missing {expected}: {failures:?}"
                );
            }
        }
        assert!(
            !blobs.exists(),
            "rejected GRU train/mine must not persist model blobs"
        );
        let arena_factors = f
            .store
            .list_mining_arena_factors(&strict_arena.id.to_string(), &Default::default())
            .unwrap();
        assert_eq!(arena_factors.accepted_count, 0);

        // 2. Runtime mine validation rejects out-of-range raw quality_gate BEFORE tightening.
        let mut bad_mine_cfg = mine_cfg.clone();
        bad_mine_cfg
            .mine
            .as_mut()
            .unwrap()
            .quality_gate
            .min_rank_autocorr_1d = Some(-1.5);
        let bad_run_id = queue_in(strict_arena.id, &bad_mine_cfg, "strict-bad-raw-gate");
        let err = execute(&f.store, bad_run_id, &mut backend, &blobs, &stop).unwrap_err();
        assert!(matches!(err, FactorServiceError::InvalidInput(_)), "{err}");
        assert!(err.to_string().contains("min_rank_autocorr_1d"), "{err}");

        // 2b. Runtime train validation rejects invalid persisted arena_admission_gate snapshots BEFORE tightening.
        for (idx, (bad_gate, expected_field)) in [
            (
                qsuite_factor_types::gate::ArenaAdmissionGate {
                    min_rank_autocorr_1d: Some(-1.1),
                    ..Default::default()
                },
                "arena_admission_gate.min_rank_autocorr_1d",
            ),
            (
                qsuite_factor_types::gate::ArenaAdmissionGate {
                    max_two_sided_turnover: Some(2.1),
                    ..Default::default()
                },
                "arena_admission_gate.max_two_sided_turnover",
            ),
            (
                qsuite_factor_types::gate::ArenaAdmissionGate {
                    min_margin_bps: Some(-1.0),
                    ..Default::default()
                },
                "arena_admission_gate.min_margin_bps",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut bad_train = train_cfg.clone();
            bad_train.arena_admission_gate = Some(bad_gate);
            let bad_train_id = queue_in(
                strict_arena.id,
                &bad_train,
                &format!("strict-bad-train-gate-{idx}"),
            );
            let train_err =
                execute(&f.store, bad_train_id, &mut backend, &blobs, &stop).unwrap_err();
            assert!(
                matches!(train_err, FactorServiceError::InvalidInput(_)),
                "{train_err}"
            );
            assert!(
                train_err.to_string().contains(expected_field),
                "expected {expected_field}, got {train_err}"
            );
        }

        // 3. Positive control: when candidate satisfies all 3 arena admission gates, train admits.
        let pass_arena = f
            .store
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "pass_gru_gate_arena",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "market",
                exec_price: "open",
                start_date: "2024-01-01",
                end_date: "2024-12-31",
                max_two_sided_turnover: Some(0.50),
                min_margin_bps: Some(100.0),
                min_rank_autocorr_1d: Some(0.50),
                ..Default::default()
            })
            .unwrap();
        let mut pass_train = train_cfg.clone();
        pass_train.arena_admission_gate = Some(qsuite_factor_types::gate::ArenaAdmissionGate {
            max_two_sided_turnover: Some(0.80),
            min_margin_bps: Some(50.0),
            min_rank_autocorr_1d: Some(0.20),
            ..Default::default()
        });
        let pass_run_id = queue_in(pass_arena.id, &pass_train, "pass-train");
        let pass_run = execute(&f.store, pass_run_id, &mut backend, &blobs, &stop).unwrap();
        assert_eq!(pass_run.status, GruMiningRunStatus::Completed);
        assert_eq!(pass_run.total_accepted, 1);
        let pass_attempts = f.store.list_gru_mining_attempts(pass_run_id).unwrap();
        assert_eq!(pass_attempts[0].outcome, GruMiningOutcome::Accepted);
        let pass_diag: serde_json::Value =
            serde_json::from_str(&pass_attempts[0].diagnostic_json).unwrap();
        assert_eq!(pass_diag["quality_gate"]["passed"], true);
    });
}
