use super::*;
use crate::observe::Probe;
use qsuite_eval::{NeutralizeMode, UniverseSpec};

fn make_hello() -> WorkerHello {
    WorkerHello {
        worker_id: "obs-test".into(),
        session_id: "secret-obs-session".into(),
        memory_limit_mb: 512,
        capabilities: WorkerCapabilities::new(false),
        name: "obs-test".into(),
        kind: WorkerKind::Local,
        build_id: "test".into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: 2,
        compute_threads: 2,
        total_memory_mb: 1024,
        field_cache_limit_mb: 16,
        dedup_cache_limit_mb: 16,
        cas_disk_limit_mb: 0,
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
    }
}

fn kernel_from_store(store: &qsuite_store::DataStore) -> ComputeKernel {
    let engine = SharedDataEngine::with_field_cache_bytes(store.clone(), 16 * 1024 * 1024);
    ComputeKernel::new(
        Arc::new(engine),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(16 * 1024 * 1024)),
    )
}

fn run_matrix(
    kernel: &ComputeKernel,
    eval: &EvalConfig,
    queries: Vec<(i64, WireFactorSource)>,
    targets: Vec<(i64, WireFactorSource)>,
    stop: Arc<AtomicBool>,
    observe: bool,
) -> (
    Result<Vec<SignedCorrPair>, ProtoError>,
    ChunkExecStats,
    Option<crate::observe::RankCorrObservation>,
) {
    let req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix { queries, targets },
        blobs: Vec::new(),
    });
    let mut probe = observe.then(|| Probe {
        rank_corr: crate::observe::RankCorrObservation::for_request(&req),
        ..Default::default()
    });
    let mut stats = ChunkExecStats::default();
    let guard = kernel.memory_guard(&make_hello());
    let res = kernel.execute_chunk_observed(
        req,
        ChunkContext {
            req_id: 1,
            stop,
            drain: Arc::default(),
            manifest: None,
            guard,
        },
        None,
        &mut stats,
        probe.as_mut(),
    );
    let pairs = res.map(|out| match out {
        ComputeResponse::EvalGru(inner) => match *inner {
            EvalGruResponse::CorrPairs(pairs) => pairs,
            _ => panic!("expected CorrPairs"),
        },
        _ => panic!("expected EvalGru"),
    });
    (pairs, stats, probe.and_then(|p| p.rank_corr))
}

fn run_spill(
    kernel: &ComputeKernel,
    eval: &EvalConfig,
    left: (i64, String),
    right: (i64, String),
    stop: Arc<AtomicBool>,
) -> (
    Result<Vec<SignedCorrPair>, ProtoError>,
    ChunkExecStats,
    crate::observe::RankCorrObservation,
) {
    let req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrPairSpill { left, right },
        blobs: Vec::new(),
    });
    let mut probe = Probe {
        rank_corr: crate::observe::RankCorrObservation::for_request(&req),
        ..Default::default()
    };
    let mut stats = ChunkExecStats::default();
    let guard = kernel.memory_guard(&make_hello());
    let res = kernel.execute_chunk_observed(
        req,
        ChunkContext {
            req_id: 2,
            stop,
            drain: Arc::default(),
            manifest: None,
            guard,
        },
        None,
        &mut stats,
        Some(&mut probe),
    );
    let pairs = res.map(|out| match out {
        ComputeResponse::EvalGru(inner) => match *inner {
            EvalGruResponse::CorrPairs(pairs) => pairs,
            _ => panic!("expected CorrPairs"),
        },
        _ => panic!("expected EvalGru"),
    });
    (pairs, stats, probe.rank_corr.unwrap())
}

fn expr_src(formula: &str) -> WireFactorSource {
    WireFactorSource::Expr {
        expr_toml: format!("[steps]\noutput = '{formula}'"),
    }
}

#[test]
fn corr_matrix_and_spill_observations_preserve_results_and_report_cache_and_failure_phases() {
    let (dir, _data) = super::super::curation::seed_market();
    let store = qsuite_store::DataStore::new(dir.path());
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;

    let queries = vec![
        (1, expr_src("close")),
        (2, expr_src("ts_ret(close, 2)")),
        (
            3,
            expr_src("to_raw_number(close)/(to_raw_number(close)-to_raw_number(close))"),
        ),
    ];

    // Cold run with observation OFF vs ON on identical fresh kernels.
    let k_off = kernel_from_store(&store);
    let (off_pairs, off_stats, off_obs) = run_matrix(
        &k_off,
        &eval,
        queries.clone(),
        vec![],
        Arc::default(),
        false,
    );
    assert!(off_obs.is_none());
    let off_pairs = off_pairs.unwrap();

    let k_on = kernel_from_store(&store);
    let (cold_pairs, cold_stats, cold_obs) =
        run_matrix(&k_on, &eval, queries.clone(), vec![], Arc::default(), true);
    let cold_pairs = cold_pairs.unwrap();
    let cold_obs = cold_obs.unwrap();

    // Bit-exact matrix (including None missing factor #3 and exact 1.0 diagonal).
    assert_eq!(off_pairs.len(), cold_pairs.len());
    for (a, b) in off_pairs.iter().zip(&cold_pairs) {
        assert_eq!(
            (a.left_id, a.right_id, a.overlap_days),
            (b.left_id, b.right_id, b.overlap_days)
        );
        assert_eq!(
            a.mean_rank_corr.map(f64::to_bits),
            b.mean_rank_corr.map(f64::to_bits)
        );
    }
    assert!(
        cold_pairs
            .iter()
            .any(|p| p.left_id == 3 && p.mean_rank_corr.is_none() && p.overlap_days == 0)
    );
    assert_eq!(cold_stats.completed_units, off_stats.completed_units);

    let prep = cold_obs.prepare.as_ref().unwrap();
    assert_eq!(cold_obs.mode, "corr_matrix");
    assert_eq!(cold_obs.pool_threads, 2);
    assert_eq!(prep.unique_sources, 3);
    assert_eq!(prep.panel_cache_hits, 0);
    assert_eq!(prep.panel_cache_misses, 3);
    assert_eq!(prep.pool_miss_sources, 3);
    assert_eq!(prep.gru_miss_sources, 0);
    assert!(!prep.skipped_projection);
    assert!(cold_obs.gru_project.is_none());
    let pool_proj = cold_obs.pool_project.as_ref().unwrap();
    assert!(pool_proj.pool.executed);
    assert_eq!(pool_proj.completed_sources, 3);
    assert!(pool_proj.waves >= 1);
    assert!(cold_obs.total_field_cache_requests > 0);
    let pw = cold_obs.pairwise.as_ref().unwrap();
    assert!(pw.pool.executed);
    assert_eq!(pw.pairs_planned, 6);
    assert_eq!(pw.pairs_completed, 6);
    assert!(cold_obs.failed_phase.is_none());
    assert!(cold_obs.error_kind.is_none());

    // Warm run on same kernel hits panel_cache and skips projection completely.
    let (warm_pairs, _, warm_obs) = run_matrix(&k_on, &eval, queries, vec![], Arc::default(), true);
    let warm_pairs = warm_pairs.unwrap();
    let warm_obs = warm_obs.unwrap();
    for (a, b) in cold_pairs.iter().zip(&warm_pairs) {
        assert_eq!(
            a.mean_rank_corr.map(f64::to_bits),
            b.mean_rank_corr.map(f64::to_bits)
        );
    }
    let wprep = warm_obs.prepare.as_ref().unwrap();
    assert_eq!(wprep.unique_sources, 3);
    assert_eq!(wprep.panel_cache_hits, 3);
    assert_eq!(wprep.panel_cache_misses, 0);
    assert!(wprep.skipped_projection);
    assert!(!warm_obs.pool_project.as_ref().unwrap().pool.executed);
    assert_eq!(warm_obs.pool_project.as_ref().unwrap().completed_sources, 0);
    assert!(warm_obs.pairwise.as_ref().unwrap().pool.executed);
    assert_eq!(warm_obs.pairwise.as_ref().unwrap().pairs_completed, 6);

    // Empty matrix reports honest zeros.
    let (empty_pairs, _, empty_obs) =
        run_matrix(&k_on, &eval, vec![], vec![], Arc::default(), true);
    assert!(empty_pairs.unwrap().is_empty());
    let empty_obs = empty_obs.unwrap();
    assert_eq!(empty_obs.prepare.as_ref().unwrap().unique_sources, 0);
    assert!(empty_obs.prepare.as_ref().unwrap().skipped_projection);
    assert_eq!(empty_obs.pairwise.as_ref().unwrap().pairs_planned, 0);
    assert!(!empty_obs.pairwise.as_ref().unwrap().pool.executed);

    // Distinct-factor and same-factor CorrPairSpill.
    let (spill_diff, _, spill_diff_obs) = run_spill(
        &k_on,
        &eval,
        (1, "[steps]\noutput = 'close'".into()),
        (2, "[steps]\noutput = 'ts_ret(close, 2)'".into()),
        Arc::default(),
    );
    let spill_diff = spill_diff.unwrap();
    assert_eq!(spill_diff.len(), 1);
    let sd = spill_diff_obs.spill.as_ref().unwrap();
    assert!(!sd.same_factor);
    assert!(sd.scratch_bytes_written > 0);
    assert_eq!(sd.pairs_planned, 1);
    assert_eq!(sd.pairs_completed, 1);
    assert!(sd.pool.executed);
    assert_eq!(spill_diff_obs.mode, "corr_pair_spill");
    let matrix_12 = cold_pairs
        .iter()
        .find(|p| p.left_id == 1 && p.right_id == 2)
        .unwrap();
    assert_eq!(spill_diff[0].overlap_days, matrix_12.overlap_days);
    assert_eq!(
        spill_diff[0].mean_rank_corr.map(f64::to_bits),
        matrix_12.mean_rank_corr.map(f64::to_bits)
    );

    let (spill_same, _, spill_same_obs) = run_spill(
        &k_on,
        &eval,
        (1, "[steps]\noutput = 'close'".into()),
        (1, "[steps]\noutput = 'close'".into()),
        Arc::default(),
    );
    assert_eq!(spill_same.unwrap()[0].mean_rank_corr, Some(1.0));
    let ss = spill_same_obs.spill.as_ref().unwrap();
    assert!(ss.same_factor);
    assert_eq!(ss.scratch_bytes_written, 0);
    assert_eq!(ss.sync_wall_us, 0);
    assert_eq!(ss.right_visit_wall_us, 0);

    // Pre-cancelled request records structured failed_phase + error_kind without leaking formulas.
    let stop = Arc::new(AtomicBool::new(true));
    let (cancel_res, _, cancel_obs) = run_matrix(
        &k_on,
        &eval,
        vec![(99, expr_src("secret_expr_close"))],
        vec![],
        stop,
        true,
    );
    assert!(matches!(cancel_res, Err(ProtoError::Cancelled)));
    let cancel_obs = cancel_obs.unwrap();
    assert_eq!(cancel_obs.failed_phase, Some("pre_kernel"));
    assert_eq!(cancel_obs.error_kind, Some(ErrorKind::Cancelled));
    let json = serde_json::to_string(&cancel_obs).unwrap();
    assert!(!json.contains("secret_expr_close"));

    // Invalid formula during entry_reserve or pool_project records structured error_kind without leaking formula.
    let (bad_res, _, bad_obs) = run_matrix(
        &k_on,
        &eval,
        vec![(101, expr_src("nonexistent_secret_op(close)"))],
        vec![],
        Arc::default(),
        true,
    );
    assert!(bad_res.is_err());
    let bad_obs = bad_obs.unwrap();
    assert!(bad_obs.failed_phase.is_some());
    assert!(bad_obs.error_kind.is_some());
    let bad_json = serde_json::to_string(&bad_obs).unwrap();
    assert!(!bad_json.contains("nonexistent_secret_op"));

    // Malformed GRU source in prepare fails before projection.
    let (prep_err, _, prep_obs) = run_matrix(
        &k_on,
        &eval,
        vec![(
            102,
            WireFactorSource::Gru {
                spec_hash: "h".into(),
                train_universe: eval.universe.clone(),
                train_benchmark: eval.resolved_benchmark(),
                train_min_list_days: 0,
                gru_config: Default::default(),
                extra_factors: vec![],
                model_sha256: "bad_secret_sha".into(),
                model_blob: BlobRef { offset: 0, len: 99 },
            },
        )],
        vec![],
        Arc::default(),
        true,
    );
    assert!(prep_err.is_err());
    let prep_obs = prep_obs.unwrap();
    assert_eq!(prep_obs.failed_phase, Some("prepare"));
    assert!(prep_obs.error_kind.is_some());
    assert!(prep_obs.prepare.is_some());
    let prep_json = serde_json::to_string(&prep_obs).unwrap();
    assert!(!prep_json.contains("bad_secret_sha"));
}
