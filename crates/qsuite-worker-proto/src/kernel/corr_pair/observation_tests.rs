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
    assert_eq!(cold_obs.pool_threads, Some(2));
    assert_eq!(prep.unique_sources, 3);
    assert_eq!(prep.panel_cache_hits, 0);
    assert_eq!(prep.panel_cache_misses, 3);
    assert_eq!(prep.pool_miss_sources, 3);
    assert_eq!(prep.gru_miss_sources, 0);
    assert_eq!(prep.skipped_projection, Some(false));
    assert!(cold_obs.gru_project.is_none());
    let pool_proj = cold_obs.pool_project.as_ref().unwrap();
    assert!(pool_proj.pool.executed);
    assert!(pool_proj.pool.wall_us.is_some());
    assert_eq!(pool_proj.completed_sources, 3);
    assert!(pool_proj.waves >= 1);
    assert!(cold_obs.total_field_cache_requests.unwrap() > 0);
    let pw = cold_obs.pairwise.as_ref().unwrap();
    assert!(pw.pool.executed);
    assert!(pw.pool.wall_us.is_some());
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
    assert_eq!(wprep.skipped_projection, Some(true));
    let wp = warm_obs.pool_project.as_ref().unwrap();
    assert!(!wp.pool.executed);
    assert!(wp.pool.wall_us.is_none());
    assert!(wp.pool.pool_wall_us.is_none());
    assert!(wp.pool.pool_busy_us.is_none());
    assert!(wp.pool.pool_queue_us.is_none());
    assert!(wp.pool.pool_queue_max_ms.is_none());
    assert!(wp.pool.pool_tail_idle_ms.is_none());
    assert!(wp.pool.pool_active_workers_max.is_none());
    assert_eq!(wp.completed_sources, 0);
    assert!(warm_obs.pairwise.as_ref().unwrap().pool.executed);
    assert_eq!(warm_obs.pairwise.as_ref().unwrap().pairs_completed, 6);

    // Empty matrix reports honest zeros and explicit None for skipped phases.
    let (empty_pairs, _, empty_obs) =
        run_matrix(&k_on, &eval, vec![], vec![], Arc::default(), true);
    assert!(empty_pairs.unwrap().is_empty());
    let empty_obs = empty_obs.unwrap();
    assert_eq!(empty_obs.prepare.as_ref().unwrap().unique_sources, 0);
    assert_eq!(
        empty_obs.prepare.as_ref().unwrap().skipped_projection,
        Some(true)
    );
    assert_eq!(empty_obs.pairwise.as_ref().unwrap().pairs_planned, 0);
    assert!(!empty_obs.pairwise.as_ref().unwrap().pool.executed);
    assert!(empty_obs.pairwise.as_ref().unwrap().pool.wall_us.is_none());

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
    assert!(sd.base_prepare_wall_us.is_some());
    assert!(sd.left_visit_wall_us.is_some());
    assert!(sd.sync_wall_us.is_some());
    assert!(sd.right_visit_wall_us.is_some());
    assert!(sd.scratch_bytes_written.unwrap() > 0);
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
    assert!(ss.base_prepare_wall_us.is_some());
    assert!(ss.left_visit_wall_us.is_some());
    assert!(ss.scratch_bytes_written.is_none());
    assert!(ss.sync_wall_us.is_none());
    assert!(ss.right_visit_wall_us.is_none());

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
    assert!(cancel_obs.pool_threads.is_none());
    assert!(cancel_obs.total_field_cache_requests.is_none());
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
    let failed_prep = prep_obs.prepare.as_ref().unwrap();
    assert!(failed_prep.skipped_projection.is_none());
    let prep_json = serde_json::to_string(&prep_obs).unwrap();
    assert!(!prep_json.contains("bad_secret_sha"));
}

#[test]
fn rank_corr_error_paths_cover_spill_entry_reserve_and_gru_project() {
    let (dir, _data) = super::super::curation::seed_market();
    let store = qsuite_store::DataStore::new(dir.path());
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;
    let kernel = kernel_from_store(&store);

    // 1. CorrPairSpill with unexpected blobs -> failed_phase = "prepare".
    let blobs_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrPairSpill {
            left: (1, "[steps]\noutput = 'close'".into()),
            right: (1, "[steps]\noutput = 'close'".into()),
        },
        blobs: vec![1, 2, 3],
    });
    let mut probe = Probe {
        rank_corr: crate::observe::RankCorrObservation::for_request(&blobs_req),
        ..Default::default()
    };
    let mut stats = ChunkExecStats::default();
    let res = kernel.execute_chunk_observed(
        blobs_req,
        ChunkContext {
            req_id: 10,
            stop: Arc::default(),
            drain: Arc::default(),
            manifest: None,
            guard: kernel.memory_guard(&make_hello()),
        },
        None,
        &mut stats,
        Some(&mut probe),
    );
    assert!(res.is_err());
    let obs = probe.rank_corr.unwrap();
    assert_eq!(obs.failed_phase, Some("prepare"));
    assert_eq!(obs.error_kind, Some(ErrorKind::DeterministicInput));

    // 2. CorrPairSpill with invalid expr in left fails during estimate_private_bytes_for_limit -> failed_phase = "entry_reserve".
    let (bad_spill, _, bad_spill_obs) = run_spill(
        &kernel,
        &eval,
        (1, "[steps]\noutput = 'no_such_secret_op(close)'".into()),
        (1, "[steps]\noutput = 'close'".into()),
        Arc::default(),
    );
    assert!(bad_spill.is_err());
    assert_eq!(bad_spill_obs.failed_phase, Some("entry_reserve"));
    assert!(bad_spill_obs.spill.is_none());
    assert!(bad_spill_obs.entry_reserve_wall_us.is_some());
    assert!(bad_spill_obs.entry_memory_wait_us.is_some());
    assert!(
        !serde_json::to_string(&bad_spill_obs)
            .unwrap()
            .contains("no_such_secret_op")
    );

    // 3. CorrMatrix failing admission reserve_entry with tiny memory_limit_mb = 1.
    let mut tiny_hello = make_hello();
    tiny_hello.memory_limit_mb = 1;
    tiny_hello.total_memory_mb = 1;
    tiny_hello.field_cache_limit_mb = 0;
    tiny_hello.dedup_cache_limit_mb = 0;
    let tiny_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(1, expr_src("close")), (2, expr_src("volume"))],
            targets: vec![],
        },
        blobs: Vec::new(),
    });
    let mut tiny_probe = Probe {
        rank_corr: crate::observe::RankCorrObservation::for_request(&tiny_req),
        ..Default::default()
    };
    let mut tiny_stats = ChunkExecStats::default();
    let tiny_res = kernel.execute_chunk_observed(
        tiny_req,
        ChunkContext {
            req_id: 11,
            stop: Arc::default(),
            drain: Arc::default(),
            manifest: None,
            guard: kernel.memory_guard(&tiny_hello),
        },
        None,
        &mut tiny_stats,
        Some(&mut tiny_probe),
    );
    assert!(matches!(tiny_res, Err(ProtoError::InsufficientMemory(_))));
    let tiny_obs = tiny_probe.rank_corr.unwrap();
    assert_eq!(tiny_obs.failed_phase, Some("entry_reserve"));
    assert_eq!(tiny_obs.error_kind, Some(ErrorKind::InsufficientMemory));
    assert!(tiny_obs.entry_reserve_wall_us.is_some());
    assert!(tiny_obs.entry_memory_wait_us.is_some());
    assert!(tiny_obs.total_field_cache_requests.is_some());

    // 4. WireFactorSource::Gru with valid-offset corrupt blob enters gru_project and records lease/ext meter.
    let payload = b"corrupt-gru-model-bytes".to_vec();
    let sha = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(&payload))
    };
    let train_benchmark = eval.resolved_benchmark();
    let gru_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(
                201,
                WireFactorSource::Gru {
                    spec_hash: "h-gru".into(),
                    train_universe: UniverseSpec::AllStock,
                    train_benchmark,
                    train_min_list_days: 0,
                    gru_config: Default::default(),
                    extra_factors: vec![],
                    model_sha256: sha,
                    model_blob: BlobRef {
                        offset: 0,
                        len: payload.len() as u32,
                    },
                },
            )],
            targets: vec![],
        },
        blobs: payload,
    });
    let mut gru_probe = Probe {
        rank_corr: crate::observe::RankCorrObservation::for_request(&gru_req),
        ..Default::default()
    };
    let mut gru_stats = ChunkExecStats::default();
    let gru_res = kernel.execute_chunk_observed(
        gru_req,
        ChunkContext {
            req_id: 12,
            stop: Arc::default(),
            drain: Arc::default(),
            manifest: None,
            guard: kernel.memory_guard(&make_hello()),
        },
        None,
        &mut gru_stats,
        Some(&mut gru_probe),
    );
    assert!(gru_res.is_err());
    let gru_obs = gru_probe.rank_corr.unwrap();
    assert_eq!(gru_obs.failed_phase, Some("gru_project"));
    assert!(gru_obs.error_kind.is_some());
    let gs = gru_obs.gru_project.as_ref().unwrap();
    assert!(gs.executed);
    assert!(gs.lease_wait_us.is_some());
    assert!(gs.wall_us.is_some());
    assert!(gs.ext_wall_us.is_some());
    assert!(gs.ext_busy_us.is_some());
    assert!(gs.ext_queue_us.is_some());
    assert_eq!(gs.completed_sources, 0);

    // 5. Post-entry_reserve spill failure: valid 2-factor CorrPairSpill fails during scratch.reserve()
    // -> failed_phase = "spill", error_kind = InsufficientTemporaryDisk, base_prepare_wall_us recorded, sync_wall_us = None.
    let spill_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrPairSpill {
            left: (1, "[steps]\noutput = 'close'".into()),
            right: (2, "[steps]\noutput = 'volume'".into()),
        },
        blobs: Vec::new(),
    });
    let mut spill_probe = Probe {
        rank_corr: crate::observe::RankCorrObservation::for_request(&spill_req),
        ..Default::default()
    };
    let mut spill_stats = ChunkExecStats::default();
    let tiny_scratch = Arc::new(crate::memory::ScratchDiskGuard::with_probe(Some(0), |_| {
        Some(qsuite_combine::ScratchVolumeStats {
            volume_id: "vol-full".into(),
            total_bytes: 100,
            available_bytes: 0,
        })
    }));
    let spill_guard = Arc::new(
        IncrementalMemoryGuard::new(&make_hello(), || {}).with_scratch_for_test(tiny_scratch),
    );
    let spill_res = kernel.execute_chunk_observed(
        spill_req,
        ChunkContext {
            req_id: 13,
            stop: Arc::default(),
            drain: Arc::default(),
            manifest: None,
            guard: spill_guard,
        },
        None,
        &mut spill_stats,
        Some(&mut spill_probe),
    );
    assert!(matches!(
        spill_res,
        Err(ProtoError::InsufficientTemporaryDisk(_))
    ));
    let spill_obs = spill_probe.rank_corr.unwrap();
    assert_eq!(spill_obs.failed_phase, Some("spill"));
    assert_eq!(
        spill_obs.error_kind,
        Some(ErrorKind::InsufficientTemporaryDisk)
    );
    let sp = spill_obs
        .spill
        .as_ref()
        .expect("spill stats attached on error");
    assert!(!sp.same_factor);
    assert!(sp.base_prepare_wall_us.is_some());
    assert!(sp.sync_wall_us.is_none());
    assert_eq!(sp.pairs_completed, 0);
}
