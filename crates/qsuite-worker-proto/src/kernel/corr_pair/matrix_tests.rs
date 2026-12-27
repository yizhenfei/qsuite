use super::*;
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
