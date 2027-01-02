use super::*;
mod model_fingerprints;
use qsuite_eval::{NeutralizeMode, UniverseSpec};
use qsuite_factor_types::combine::{
    CombineModelKind, FeaturePreprocess, FoldModelSnapshot, LinearFoldModel,
    encode_fold_models_blob,
};

fn expr_src(expr: &str) -> WireFactorSource {
    WireFactorSource::Expr {
        expr_toml: format!("[steps]\noutput='{expr}'"),
    }
}

fn make_linear_combine(
    eval: &EvalConfig,
    weights: Vec<f64>,
    blobs: &mut Vec<u8>,
) -> WireFactorSource {
    let folds = vec![FoldModelSnapshot {
        fold_index: 0,
        pred_start: eval.start,
        pred_end: "2024-12-31".parse().unwrap(),
        best_iteration: 1,
        model_str: String::new(),
        members: vec![],
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights,
            feature_means: vec![0.0, 0.0],
            feature_scales: vec![1.0, 1.0],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.5,
            missing_policy: Default::default(),
        }),
        active_input_indices: None,
    }];
    let model_bytes = encode_fold_models_blob(&folds).unwrap();
    let model_sha256 = sha256_hex(&model_bytes);
    let offset = blobs.len() as u32;
    let len = model_bytes.len() as u32;
    blobs.extend_from_slice(&model_bytes);
    WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsRank,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: None,
        train_universe: eval.universe.clone(),
        train_benchmark: eval.resolved_benchmark(),
        train_min_list_days: 0,
        input_exprs: vec![
            "[steps]\noutput='open'".into(),
            "[steps]\noutput='close'".into(),
        ],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![],
        model_sha256,
        model_blob: BlobRef { offset, len },
    }
}

#[test]
fn heterogeneous_15x15_matrix_matches_pairwise_bit_exact_and_reuses_model_cache() {
    let (_dir, mut data) = super::super::curation::seed_market();
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;

    let mut blobs = Vec::new();
    let exprs = [
        "close",
        "open",
        "volume",
        "-close",
        "close + open",
        "close - open",
        "ts_mean(close, 3)",
        "ts_mean(volume, 3)",
        "cs_rank(close)",
        "cs_rank(volume)",
        "close", // intentional duplicate expression under a distinct factor id
        "high - low",
    ];
    let mut queries: Vec<(i64, WireFactorSource)> = exprs
        .iter()
        .enumerate()
        .map(|(i, e)| ((i as i64) + 1, expr_src(e)))
        .collect();
    queries.push((13, make_linear_combine(&eval, vec![0.7, 0.3], &mut blobs)));
    queries.push((14, make_linear_combine(&eval, vec![0.2, -0.8], &mut blobs)));
    queries.push((15, make_linear_combine(&eval, vec![-0.5, 0.5], &mut blobs)));
    assert_eq!(queries.len(), 15);

    // 1. Compute full 15x15 matrix (exceeds MAX_CORR_PROJECTION_CONCURRENCY = 8 -> multi-wave).
    let full_pairs = KernelSession::with_local_cache(&mut data, &ComputePool::new(4), |session| {
        let stop = AtomicBool::new(false);
        let req = EvalGruRequest {
            eval: eval.clone(),
            fp: FingerprintConfig::default(),
            task: GruEvalTask::CorrMatrix {
                queries: queries.clone(),
                targets: Vec::new(),
            },
            blobs: blobs.clone(),
        };
        let EvalGruResponse::CorrPairs(cold) = session.eval_gru(req.clone(), &stop).unwrap() else {
            panic!("expected CorrPairs");
        };
        assert_eq!(cold.len(), 15 * 16 / 2);
        // All 15 factors (12 Expr + 3 Combine) are now cached in panel_cache.
        assert_eq!(session.panel_cache.len(), 15);

        // Warm re-run must be 100% bit-exact and keep cache size unchanged.
        let EvalGruResponse::CorrPairs(warm) = session.eval_gru(req.clone(), &stop).unwrap() else {
            panic!("expected CorrPairs");
        };
        assert_eq!(session.panel_cache.len(), 15);
        for (a, b) in cold.iter().zip(&warm) {
            assert_eq!(
                (a.left_id, a.right_id, a.overlap_days),
                (b.left_id, b.right_id, b.overlap_days)
            );
            assert_eq!(
                a.mean_rank_corr.map(f64::to_bits),
                b.mean_rank_corr.map(f64::to_bits)
            );
        }

        // Tampered model blob MUST still fail SHA-256 verification even when panel_cache is warm.
        let mut tampered = req;
        tampered.blobs[0] ^= 0xFF;
        assert!(session.eval_gru(tampered, &stop).is_err());
        cold
    });

    // Also verify GRU source cache key generation and blob verification.
    let gru_bytes = b"gru-model-weights".to_vec();
    let gru_src = WireFactorSource::Gru {
        spec_hash: "spec-1".into(),
        train_universe: eval.universe.clone(),
        train_benchmark: eval.resolved_benchmark(),
        train_min_list_days: 0,
        gru_config: Default::default(),
        extra_factors: Vec::new(),
        model_sha256: sha256_hex(&gru_bytes),
        model_blob: BlobRef {
            offset: 0,
            len: gru_bytes.len() as u32,
        },
    };
    let k1 = super::super::gru::corr_panel_cache_key(&gru_src, &gru_bytes).unwrap();
    assert!(k1.starts_with("gru_v1:"));
    let mut bad_gru = gru_bytes.clone();
    bad_gru[0] ^= 1;
    assert!(super::super::gru::corr_panel_cache_key(&gru_src, &bad_gru).is_err());

    // 2. Compare every pair against an isolated cold 1-pair evaluation -> 100% bit-exact.
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let stop = AtomicBool::new(false);
        let mut idx = 0usize;
        for (i, left) in queries.iter().enumerate() {
            for right in &queries[i..] {
                session.panel_cache.set_resident_target(0);
                let task = if left.0 == right.0 {
                    GruEvalTask::CorrMatrix {
                        queries: vec![left.clone()],
                        targets: Vec::new(),
                    }
                } else {
                    GruEvalTask::CorrMatrix {
                        queries: vec![left.clone()],
                        targets: vec![right.clone()],
                    }
                };
                let EvalGruResponse::CorrPairs(single) = session
                    .eval_gru(
                        EvalGruRequest {
                            eval: eval.clone(),
                            fp: FingerprintConfig::default(),
                            task,
                            blobs: blobs.clone(),
                        },
                        &stop,
                    )
                    .unwrap()
                else {
                    panic!("expected CorrPairs");
                };
                assert_eq!(single.len(), 1);
                let expected = &single[0];
                let actual = &full_pairs[idx];
                assert_eq!(
                    (actual.left_id, actual.right_id, actual.overlap_days),
                    (expected.left_id, expected.right_id, expected.overlap_days),
                    "pair ({}, {})",
                    left.0,
                    right.0
                );
                assert_eq!(
                    actual.mean_rank_corr.map(f64::to_bits),
                    expected.mean_rank_corr.map(f64::to_bits),
                    "bit-exact mismatch on pair ({}, {})",
                    left.0,
                    right.0
                );
                idx += 1;
            }
        }
        assert_eq!(idx, full_pairs.len());
    });
}

#[test]
fn memory_estimate_bounds_large_matrix_and_pair_workspace() {
    let mut eval = EvalConfig::new("2018-01-02".parse().unwrap());
    eval.end = Some("2024-12-31".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;

    let heavy_expr = "ts_mean(ts_sma(cs_rank(close), 20, 1), 7)";
    let make_matrix = |n: i64| EvalGruRequest {
        eval: eval.clone(),
        fp: Default::default(),
        blobs: Vec::new(),
        task: GruEvalTask::CorrMatrix {
            queries: (1..=n).map(|id| (id, expr_src(heavy_expr))).collect(),
            targets: Vec::new(),
        },
    };

    let (days, sec) = (1820u64, 7463u64);
    let gib = 1024 * 1024 * 1024u64;

    // 4-factor diagonal block (factor_corr block size) over 7 years on a 64-core worker.
    let block4 = estimate_eval_gru_private_bytes(&make_matrix(4), days, sec, 64).unwrap();
    // 15-factor matrix on 8 threads vs 64 threads: projection concurrency is capped at 8,
    // and pair workspace is O(securities) rather than O(days * securities * threads).
    let m15_8 = estimate_eval_gru_private_bytes(&make_matrix(15), days, sec, 8).unwrap();
    let m15_64 = estimate_eval_gru_private_bytes(&make_matrix(15), days, sec, 64).unwrap();
    let m30_64 = estimate_eval_gru_private_bytes(&make_matrix(30), days, sec, 64).unwrap();

    // 4-factor block over 7 years stays well under 2.5 GiB (vs 8.82 GB incident).
    assert!(
        block4 < 25 * gib / 10,
        "4-factor 7y block too large: {block4}"
    );
    // Scaling from 8 to 64 threads must NOT multiply memory by 8x!
    assert_eq!(
        m15_64, m15_8,
        "15x15 memory estimate must not inflate across 64 threads"
    );
    // 15x15 and 30x30 stay bounded because projection concurrency is capped at 8.
    assert!(m15_64 < 5 * gib, "15x15 7y estimate too large: {m15_64}");
    assert!(m30_64 < 6 * gib, "30x30 7y estimate too large: {m30_64}");
}

fn make_real_gru_source(eval: &EvalConfig, seed: u64, blobs: &mut Vec<u8>) -> WireFactorSource {
    let mut gru_config = qsuite_gru::GruTrainConfig {
        feature_set: qsuite_gru::BuiltinFeatureSet::None,
        seq_len: 2,
        ..Default::default()
    };
    gru_config.gru.hidden_size = 4;
    gru_config.gru.num_layers = 1;
    gru_config.gru.seeds = vec![seed];
    gru_config.gru.device = qsuite_gru::DevicePreference::Cpu;
    let cpu_dev = qsuite_gru::resolve_device(qsuite_gru::DevicePreference::Cpu).unwrap();
    let model = qsuite_gru::GruModel::new(1, &gru_config.gru, seed, &cpu_dev).unwrap();
    let safetensors_bytes = model.to_bytes().unwrap();
    let model_bytes = qsuite_gru::encode_gru_models_blob(&[qsuite_gru::GruModelEntry {
        fold_index: 0,
        seed,
        pred_start: eval.start,
        pred_end: "2024-12-31".parse().unwrap(),
        best_epoch: 1,
        active_extra_indices: None,
        safetensors_bytes,
    }])
    .unwrap();
    let model_sha256 = sha256_hex(&model_bytes);
    let offset = blobs.len() as u32;
    let len = model_bytes.len() as u32;
    blobs.extend_from_slice(&model_bytes);
    WireFactorSource::Gru {
        spec_hash: format!("gru-seed-{seed}"),
        train_universe: eval.universe.clone(),
        train_benchmark: eval.resolved_benchmark(),
        train_min_list_days: 0,
        gru_config,
        extra_factors: vec![WireCombineInputFactor {
            id: Some(1),
            name: "close".into(),
            expr_toml: "[steps]\noutput='close'".into(),
        }],
        model_sha256,
        model_blob: BlobRef { offset, len },
    }
}

fn gru_test_kernel(threads: usize) -> (tempfile::TempDir, Arc<ComputeKernel>, EvalConfig) {
    let (dir, data) = super::super::curation::seed_market();
    let mut eval = EvalConfig::new("2024-01-05".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.min_list_days = 0;
    let kernel = Arc::new(ComputeKernel::new(
        Arc::new(qsuite_data_engine::SharedDataEngine::new(
            qsuite_store::DataStore::new(dir.path()),
        )),
        Arc::new(ComputePool::new(threads)),
        Arc::new(qsuite_eval::DedupPanelCache::new(64 * 1024 * 1024)),
    ));
    drop(data);
    kernel.broker.set_effective_threads(threads);
    (dir, kernel, eval)
}

fn assert_pool_idle(pool: &ComputePool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while pool.busy_threads() != 0 && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    assert_eq!(
        pool.busy_threads(),
        0,
        "pool busy_threads did not drain to 0 within 2s"
    );
}

#[test]
fn cold_gru_corr_matrix_exact_and_screen_complete_on_single_effective_core_and_release_lease() {
    let (_dir, kernel, eval) = gru_test_kernel(1);
    let mut blobs = Vec::new();
    let gru_src = make_real_gru_source(&eval, 101, &mut blobs);
    let stop = AtomicBool::new(false);

    // 1. Cold GRU CorrMatrix on 1 effective core must NOT self-deadlock.
    let (tx, rx) = std::sync::mpsc::channel();
    let k = kernel.clone();
    let req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(1, gru_src.clone()), (2, expr_src("close"))],
            targets: Vec::new(),
        },
        blobs: blobs.clone(),
    });
    std::thread::spawn(move || {
        let _ = tx.send(k.execute_with_progress(req, &AtomicBool::new(false), None));
    });
    let out = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("1-core cold GRU CorrMatrix deadlocked")
        .unwrap();
    assert!(matches!(
        out,
        ComputeResponse::EvalGru(inner)
            if matches!(inner.as_ref(), EvalGruResponse::CorrPairs(pairs) if pairs.len() == 3)
    ));
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);

    // 2. Cold GRU Exact on 1 effective core must NOT self-deadlock.
    let exact_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::Exact {
            candidate: Box::new(gru_src.clone()),
            history: vec![(10, gru_src.clone()), (11, expr_src("close"))],
        },
        blobs: blobs.clone(),
    });
    let (tx2, rx2) = std::sync::mpsc::channel();
    let k2 = kernel.clone();
    std::thread::spawn(move || {
        let _ = tx2.send(k2.execute_with_progress(exact_req, &AtomicBool::new(false), None));
    });
    let exact_out = rx2
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("1-core cold GRU Exact deadlocked")
        .unwrap();
    assert!(matches!(
        exact_out,
        ComputeResponse::EvalGru(inner)
            if matches!(inner.as_ref(), EvalGruResponse::Exact(rows) if rows.len() == 2 && rows[0].0 == 10 && rows[1].0 == 11)
    ));
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);

    // 3. Cold GRU Screen on 1 effective core must NOT self-deadlock.
    let fp_cfg = FingerprintConfig::default();
    let ComputeResponse::FingerprintsComputed(fp_out) = kernel
        .execute_with_progress(
            ComputeRequest::ComputeFingerprints(ComputeFingerprintsBatch {
                eval: eval.clone(),
                fp: fp_cfg.clone(),
                warmup_days: 0,
                items: vec![(99, "[steps]\noutput='close'".into())],
            }),
            &stop,
            None,
        )
        .unwrap()
    else {
        panic!("expected FingerprintsComputed");
    };
    let mut screen_blobs = blobs.clone();
    let cand_fp = fp_out.fingerprints[0].1.clone();
    let cand_raw = cand_fp.data.bytes(&fp_out.blobs).unwrap();
    let cand_offset = screen_blobs.len() as u32;
    screen_blobs.extend_from_slice(cand_raw);
    let mut cand_wire = cand_fp;
    cand_wire.data.offset = cand_offset;
    let screen_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: fp_cfg,
        task: GruEvalTask::Screen {
            candidate: cand_wire,
            threshold: 0.0,
            history: vec![
                (20, GruReference::Source(Box::new(gru_src))),
                (21, GruReference::Source(Box::new(expr_src("close")))),
            ],
        },
        blobs: screen_blobs,
    });
    let (tx3, rx3) = std::sync::mpsc::channel();
    let k3 = kernel.clone();
    std::thread::spawn(move || {
        let _ = tx3.send(k3.execute_with_progress(screen_req, &AtomicBool::new(false), None));
    });
    let screen_out = rx3
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("1-core cold GRU Screen deadlocked")
        .unwrap();
    assert!(matches!(
        screen_out,
        ComputeResponse::EvalGru(inner) if matches!(inner.as_ref(), EvalGruResponse::Screened(_))
    ));
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);
}

#[test]
fn two_concurrent_cold_gru_corr_matrix_requests_complete_on_two_effective_cores() {
    let (_dir, kernel, eval) = gru_test_kernel(2);
    let mut blobs_a = Vec::new();
    let gru_a = make_real_gru_source(&eval, 201, &mut blobs_a);
    let mut blobs_b = Vec::new();
    let gru_b = make_real_gru_source(&eval, 202, &mut blobs_b);

    let req_a = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(101, gru_a), (102, expr_src("close"))],
            targets: Vec::new(),
        },
        blobs: blobs_a,
    });
    let req_b = ComputeRequest::EvalGru(EvalGruRequest {
        eval,
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(201, gru_b), (202, expr_src("open"))],
            targets: Vec::new(),
        },
        blobs: blobs_b,
    });

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (tx, rx) = std::sync::mpsc::channel();
    for (tag, req) in [(0usize, req_a), (1usize, req_b)] {
        let b = barrier.clone();
        let k = kernel.clone();
        let tx = tx.clone();
        std::thread::spawn(move || {
            b.wait();
            let res = k.execute_with_progress(req, &AtomicBool::new(false), None);
            let _ = tx.send((tag, res));
        });
    }

    for _ in 0..2 {
        let (tag, res) = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("2-core concurrent cold GRU CorrMatrix deadlocked");
        let out = res.unwrap_or_else(|e| panic!("request {tag} failed: {e}"));
        assert!(matches!(
            out,
            ComputeResponse::EvalGru(inner)
                if matches!(inner.as_ref(), EvalGruResponse::CorrPairs(pairs) if pairs.len() == 3)
        ));
    }
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);
}

#[test]
fn saturated_cold_gru_and_expr_corr_matrix_cancel_promptly_and_release_leases() {
    let (_dir, kernel, eval) = gru_test_kernel(2);
    let never = AtomicBool::new(false);
    // Saturate all 2 effective cores so external_leased == 2 and pool worker_limit == 0.
    let held = kernel.broker.lease_external(2, &never).unwrap();
    assert_eq!(kernel.broker.external_leased(), 2);
    assert_eq!(kernel.pool.effective_threads(), 0);

    let mut blobs = Vec::new();
    let gru_src = make_real_gru_source(&eval, 301, &mut blobs);
    let gru_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(301, gru_src)],
            targets: Vec::new(),
        },
        blobs,
    });
    let expr_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval,
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(302, expr_src("close")), (303, expr_src("open"))],
            targets: Vec::new(),
        },
        blobs: Vec::new(),
    });

    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = std::sync::mpsc::channel();
    for (label, req) in [("gru", gru_req), ("expr", expr_req)] {
        let k = kernel.clone();
        let s = stop.clone();
        let tx = tx.clone();
        std::thread::spawn(move || {
            let _ = tx.send((label, k.execute_with_progress(req, &s, None)));
        });
    }

    std::thread::sleep(std::time::Duration::from_millis(30));
    stop.store(true, Ordering::Release);

    for _ in 0..2 {
        let (label, res) = rx
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("cancelled saturated CorrMatrix hung");
        assert!(
            matches!(res, Err(ProtoError::Cancelled)),
            "{label} should return Cancelled, got {res:?}"
        );
    }

    drop(held);
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);
}

#[test]
fn duplicate_factor_id_still_validates_every_combine_and_gru_attachment_cold_and_warm() {
    let (_dir, kernel, eval) = gru_test_kernel(2);
    let stop = AtomicBool::new(false);

    let mut blobs = Vec::new();
    let valid_combine = make_linear_combine(&eval, vec![0.5, 0.5], &mut blobs);
    let valid_gru = make_real_gru_source(&eval, 402, &mut blobs);

    let corrupt_sha = |src: &WireFactorSource| {
        let mut s = src.clone();
        match &mut s {
            WireFactorSource::Combine { model_sha256, .. }
            | WireFactorSource::Gru { model_sha256, .. } => {
                *model_sha256 = "0".repeat(64);
            }
            WireFactorSource::Expr { .. } => unreachable!(),
        }
        s
    };
    let oob_blob = |src: &WireFactorSource| {
        let mut s = src.clone();
        match &mut s {
            WireFactorSource::Combine { model_blob, .. }
            | WireFactorSource::Gru { model_blob, .. } => {
                model_blob.offset = blobs.len() as u32 + 16;
                model_blob.len = 32;
            }
            WireFactorSource::Expr { .. } => unreachable!(),
        }
        s
    };

    for (label, id, valid) in [
        ("combine", 401i64, valid_combine.clone()),
        ("gru", 402i64, valid_gru.clone()),
    ] {
        // Test BOTH cold cache (first pass) and warm cache (second pass after valid warm run).
        for phase in ["cold", "warm"] {
            if phase == "warm" {
                let warm = ComputeRequest::EvalGru(EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::CorrMatrix {
                        queries: vec![(id, valid.clone())],
                        targets: Vec::new(),
                    },
                    blobs: blobs.clone(),
                });
                kernel.execute_with_progress(warm, &stop, None).unwrap();
            }

            for (fault_name, bad) in [
                ("sha_mismatch", corrupt_sha(&valid)),
                ("oob_blob", oob_blob(&valid)),
            ] {
                // Duplicate ID inside queries: first valid, second corrupted.
                let dup_in_queries = ComputeRequest::EvalGru(EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::CorrMatrix {
                        queries: vec![(id, valid.clone()), (id, bad.clone())],
                        targets: Vec::new(),
                    },
                    blobs: blobs.clone(),
                });
                assert!(
                    kernel
                        .execute_with_progress(dup_in_queries, &stop, None)
                        .is_err(),
                    "{label} {phase} duplicate in queries must reject {fault_name}"
                );

                // Duplicate ID across queries and targets: query valid, target corrupted.
                let dup_across_targets = ComputeRequest::EvalGru(EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::CorrMatrix {
                        queries: vec![(id, valid.clone())],
                        targets: vec![(id, bad)],
                    },
                    blobs: blobs.clone(),
                });
                assert!(
                    kernel
                        .execute_with_progress(dup_across_targets, &stop, None)
                        .is_err(),
                    "{label} {phase} duplicate across targets must reject {fault_name}"
                );
            }
        }
    }
    assert_eq!(kernel.broker.external_leased(), 0);
    assert_pool_idle(&kernel.pool);
}

#[test]
fn rolling_combine_linear_lgbm_and_gru_2x2_complete_on_1_and_2_core_pools() {
    let make_rolling_equal_rank = |eval: &EvalConfig, weights: Vec<f64>, blobs: &mut Vec<u8>| {
        let mid: qsuite_core::TradeDate = "2024-01-12".parse().unwrap();
        let folds = vec![
            FoldModelSnapshot {
                fold_index: 0,
                pred_start: eval.start,
                pred_end: mid,
                best_iteration: 1,
                model_str: String::new(),
                members: vec![],
                linear: Some(LinearFoldModel {
                    intercept: 0.0,
                    weights: weights.clone(),
                    feature_means: vec![0.0, 0.0],
                    feature_scales: vec![1.0, 1.0],
                    selected_alpha: 0.0,
                    min_valid_feature_ratio: 0.5,
                    missing_policy: Default::default(),
                }),
                active_input_indices: None,
            },
            FoldModelSnapshot {
                fold_index: 1,
                pred_start: "2024-01-13".parse().unwrap(),
                pred_end: "2024-12-31".parse().unwrap(),
                best_iteration: 1,
                model_str: String::new(),
                members: vec![],
                linear: Some(LinearFoldModel {
                    intercept: 0.0,
                    weights,
                    feature_means: vec![0.0, 0.0],
                    feature_scales: vec![1.0, 1.0],
                    selected_alpha: 0.0,
                    min_valid_feature_ratio: 0.5,
                    missing_policy: Default::default(),
                }),
                active_input_indices: None,
            },
        ];
        let model_bytes = encode_fold_models_blob(&folds).unwrap();
        let model_sha256 = sha256_hex(&model_bytes);
        let offset = blobs.len() as u32;
        let len = model_bytes.len() as u32;
        blobs.extend_from_slice(&model_bytes);
        WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: Some(3.0),
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: eval.universe.clone(),
            train_benchmark: eval.resolved_benchmark(),
            train_min_list_days: 0,
            input_exprs: vec![
                "[steps]\noutput='open'".into(),
                "[steps]\noutput='close'".into(),
            ],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256,
            model_blob: BlobRef { offset, len },
        }
    };

    // 1. 1-core pool: 2x2 rolling Combine (equal_rank + EMA), plus mixed 2x2 Combine + GRU,
    //    and concurrent 2x2 rolling Combine alongside cold GRU must complete cleanly with 0 leaks.
    let (_dir1, kernel1, eval1) = gru_test_kernel(1);
    let mut blobs1 = Vec::new();
    let comb_a = make_rolling_equal_rank(&eval1, vec![0.5, 0.5], &mut blobs1);
    let comb_b = make_rolling_equal_rank(&eval1, vec![0.7, -0.3], &mut blobs1);
    let gru_a = make_real_gru_source(&eval1, 503, &mut blobs1);

    let req_2x2_combine = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval1.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(501, comb_a.clone()), (502, comb_b.clone())],
            targets: Vec::new(),
        },
        blobs: blobs1.clone(),
    });
    let req_2x2_mixed = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval1.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(503, gru_a.clone()), (501, comb_a.clone())],
            targets: Vec::new(),
        },
        blobs: blobs1.clone(),
    });
    let barrier1 = Arc::new(std::sync::Barrier::new(2));
    let (tx1, rx1) = std::sync::mpsc::channel();
    for (label, req) in [
        ("2x2_combine", req_2x2_combine),
        ("2x2_mixed", req_2x2_mixed),
    ] {
        let k = kernel1.clone();
        let b = barrier1.clone();
        let tx = tx1.clone();
        std::thread::spawn(move || {
            b.wait();
            let _ = tx.send((
                label,
                k.execute_with_progress(req, &AtomicBool::new(false), None),
            ));
        });
    }
    for _ in 0..2 {
        let (label, res) = rx1
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("1-core 2x2 rolling Combine + GRU deadlocked");
        let ComputeResponse::EvalGru(inner) = res.unwrap() else {
            panic!("{label}: expected EvalGru");
        };
        assert!(matches!(inner.as_ref(), EvalGruResponse::CorrPairs(p) if p.len() == 3));
    }
    assert_eq!(kernel1.broker.external_leased(), 0);
    assert_pool_idle(&kernel1.pool);

    // 2. 2-core pool: two concurrent 2x2 rolling Combine + GRU blocks, PLUS saturated cancel
    //    of a 2x2 rolling Combine request when external leases saturate all 2 cores.
    let (_dir2, kernel2, eval2) = gru_test_kernel(2);
    let mut blobs2 = Vec::new();
    let c1 = make_rolling_equal_rank(&eval2, vec![0.5, 0.5], &mut blobs2);
    let c2 = make_rolling_equal_rank(&eval2, vec![0.2, 0.8], &mut blobs2);
    let g1 = make_real_gru_source(&eval2, 603, &mut blobs2);
    let g2 = make_real_gru_source(&eval2, 604, &mut blobs2);

    let r1 = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval2.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(603, g1), (601, c1.clone())],
            targets: Vec::new(),
        },
        blobs: blobs2.clone(),
    });
    let r2 = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval2.clone(),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(604, g2), (602, c2.clone())],
            targets: Vec::new(),
        },
        blobs: blobs2.clone(),
    });
    let barrier2 = Arc::new(std::sync::Barrier::new(2));
    let (tx2, rx2) = std::sync::mpsc::channel();
    for (label, req) in [("b1", r1), ("b2", r2)] {
        let k = kernel2.clone();
        let b = barrier2.clone();
        let tx = tx2.clone();
        std::thread::spawn(move || {
            b.wait();
            let _ = tx.send((
                label,
                k.execute_with_progress(req, &AtomicBool::new(false), None),
            ));
        });
    }
    for _ in 0..2 {
        let (label, res) = rx2
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("2-core concurrent 2x2 rolling Combine + GRU deadlocked");
        let ComputeResponse::EvalGru(inner) = res.unwrap() else {
            panic!("{label}: expected EvalGru");
        };
        assert!(matches!(inner.as_ref(), EvalGruResponse::CorrPairs(p) if p.len() == 3));
    }

    // Saturated external leases (worker_limit == 0) + cancellation on 2x2 rolling Combine:
    let never = AtomicBool::new(false);
    let mut held = Vec::new();
    while kernel2.broker.external_leased() < 2 {
        let need = 2 - kernel2.broker.external_leased();
        held.push(kernel2.broker.lease_external(need, &never).unwrap());
    }
    assert_eq!(kernel2.pool.effective_threads(), 0);
    let sat_req = ComputeRequest::EvalGru(EvalGruRequest {
        eval: eval2,
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(605, c1), (606, c2)],
            targets: Vec::new(),
        },
        blobs: blobs2,
    });
    let stop = Arc::new(AtomicBool::new(false));
    let (tx3, rx3) = std::sync::mpsc::channel();
    let k3 = kernel2.clone();
    let s3 = stop.clone();
    std::thread::spawn(move || {
        let _ = tx3.send(k3.execute_with_progress(sat_req, &s3, None));
    });
    std::thread::sleep(std::time::Duration::from_millis(30));
    stop.store(true, Ordering::Release);
    let sat_res = rx3
        .recv_timeout(std::time::Duration::from_secs(3))
        .expect("saturated cancelled 2x2 rolling Combine hung");
    assert!(matches!(sat_res, Err(ProtoError::Cancelled)));
    drop(held);
    assert_eq!(kernel2.broker.external_leased(), 0);
    assert_pool_idle(&kernel2.pool);

    // 3. Real LightGBM 2x2 CorrMatrix (and mixed Lgbm + GRU) on 1-core pool:
    //    verifies CombineModelKind::Lgbm prediction via ComputePool + predict_on_view_with_progress
    //    never triggers nested lease_external or self-deadlock.
    if qsuite_lgbm::LgbmLibrary::load(None).is_ok() {
        use qsuite_core::{
            Board, DailyBar, Decimal, RiskStatus, SecurityInfo, TradeDate, TradeStatus,
            TradingCalendar,
        };
        let lgbm_dir = tempfile::tempdir().unwrap();
        let store = qsuite_store::DataStore::new(lgbm_dir.path());
        let dates: Vec<TradeDate> =
            std::iter::successors(Some(TradeDate::from_ymd(2024, 1, 2).unwrap()), |d| {
                d.next_day().ok()
            })
            .take(40)
            .collect();
        let listed: TradeDate = "2020-01-01".parse().unwrap();
        let mut securities =
            vec![SecurityInfo::index("000300.SH".parse().unwrap(), "Idx", listed, None).unwrap()];
        let mut bars = Vec::new();
        for s in 0..8u32 {
            let id = format!("6000{s:02}.SH").parse().unwrap();
            securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
            let mut prev = 1000i64;
            for (t, &d) in dates.iter().enumerate() {
                let close = 1000 + ((s as i64 * 17 + t as i64 * 13) % 97);
                let open = 1000 + ((s as i64 * 11 + t as i64 * 7) % 89);
                let vol = 100 + ((s as i64 * 23 + t as i64 * 19) % 53);
                bars.push(DailyBar {
                    security_id: id,
                    trade_date: d,
                    open: Decimal::from(open),
                    high: Decimal::from(close.max(open)),
                    low: Decimal::from(close.min(open)),
                    close: Decimal::from(close),
                    pre_close: Decimal::from(prev),
                    volume: vol,
                    amount: Decimal::from(close * vol),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
                prev = close;
            }
        }
        store
            .publish_trading_calendar(
                &TradingCalendar::new(
                    std::iter::once(qsuite_core::CALENDAR_START_DATE)
                        .chain(dates.iter().copied())
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        store.publish_security_info(&securities).unwrap();
        store
            .publish_market_tables(&[], &[(2024, bars)].into(), true)
            .unwrap();

        let mut lgbm_eval = EvalConfig::new(dates[20]);
        lgbm_eval.end = Some(*dates.last().unwrap());
        lgbm_eval.universe = UniverseSpec::AllStock;
        lgbm_eval.neutralize = Some(NeutralizeMode::None);
        lgbm_eval.min_list_days = 0;

        let lgbm_kernel = Arc::new(ComputeKernel::new(
            Arc::new(SharedDataEngine::new(store)),
            Arc::new(ComputePool::new(1)),
            Arc::new(DedupPanelCache::new(64 * 1024 * 1024)),
        ));

        let mut cfg = qsuite_factor_types::combine::CombineConfig {
            train_window: 8,
            valid_window: 3,
            retrain_every: 4,
            label_horizon: 1,
            embargo_days: Some(2),
            preprocess: FeaturePreprocess::CsRank,
            ..Default::default()
        };
        cfg.lgbm.num_boost_round = 3;
        cfg.lgbm.early_stopping_rounds = 1;
        cfg.lgbm.min_data_in_leaf = 2;
        let input_exprs = vec![
            "[steps]\noutput='open'".to_owned(),
            "[steps]\noutput='close'".to_owned(),
        ];
        let inputs: Vec<WireCombineInputFactor> = input_exprs
            .iter()
            .enumerate()
            .map(|(i, e)| WireCombineInputFactor {
                id: Some(i as i64 + 1),
                name: format!("f{i}"),
                expr_toml: e.clone(),
            })
            .collect();
        let run_req = ComputeRequest::RunCombine(RunCombineRequest {
            segment_start: lgbm_eval.start,
            segment_end: lgbm_eval.end,
            eval_template: lgbm_eval.clone(),
            combine_config: cfg,
            inputs,
            extra_inputs: vec![],
            factor_set_slices: vec![],
            fold_index_offset: 0,
            leg_sources: vec![],
            blobs: vec![],
        });
        let ComputeResponse::CombineCompleted(ran) = lgbm_kernel
            .execute_with_progress(run_req, &AtomicBool::new(false), None)
            .unwrap()
        else {
            panic!("expected CombineCompleted");
        };
        let mut lgbm_blobs = Vec::new();
        let lgbm_raw = ran.model_blob.bytes(&ran.blobs).unwrap();
        let lgbm_offset = lgbm_blobs.len() as u32;
        let lgbm_len = lgbm_raw.len() as u32;
        lgbm_blobs.extend_from_slice(lgbm_raw);
        let lgbm_src = WireFactorSource::Combine {
            model_kind: CombineModelKind::Lgbm,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: lgbm_eval.universe.clone(),
            train_benchmark: lgbm_eval.resolved_benchmark(),
            train_min_list_days: 0,
            input_exprs,
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: ran.model_sha256,
            model_blob: BlobRef {
                offset: lgbm_offset,
                len: lgbm_len,
            },
        };
        let lgbm_gru = make_real_gru_source(&lgbm_eval, 702, &mut lgbm_blobs);
        let lgbm_2x2 = ComputeRequest::EvalGru(EvalGruRequest {
            eval: lgbm_eval,
            fp: FingerprintConfig::default(),
            task: GruEvalTask::CorrMatrix {
                queries: vec![(701, lgbm_src), (702, lgbm_gru)],
                targets: Vec::new(),
            },
            blobs: lgbm_blobs,
        });
        let (tx4, rx4) = std::sync::mpsc::channel();
        let k4 = lgbm_kernel.clone();
        std::thread::spawn(move || {
            let _ = tx4.send(k4.execute_with_progress(lgbm_2x2, &AtomicBool::new(false), None));
        });
        let lgbm_out = rx4
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("1-core 2x2 Lgbm + GRU CorrMatrix deadlocked")
            .unwrap();
        assert!(matches!(
            lgbm_out,
            ComputeResponse::EvalGru(inner)
                if matches!(inner.as_ref(), EvalGruResponse::CorrPairs(p) if p.len() == 3)
        ));
        assert_eq!(lgbm_kernel.broker.external_leased(), 0);
        assert_pool_idle(&lgbm_kernel.pool);
    }
}
