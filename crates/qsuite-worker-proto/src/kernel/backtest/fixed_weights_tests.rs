use super::model_tests::Fixture;
use super::*;
use qsuite_eval::UniverseSpec;
use qsuite_factor_types::combine::{
    CombineModelKind, FeaturePreprocess, FoldModelSnapshot, LinearFoldModel, MissingLegPolicy,
    encode_fold_models_blob,
};
use qsuite_gru::{
    BuiltinFeatureSet, DevicePreference, GruModel, GruModelEntry, GruTrainConfig,
    encode_gru_models_blob,
};

mod post_neutralize;

#[test]
fn fixed_weights_three_leg_linear_gru_expr_backtest_and_export_parity() {
    assert_meta_export(Fixture::new(), false);
}

fn assert_meta_export(fixture: Fixture, check_styles: bool) {
    let (mut linear_leg, linear_bytes) = fixture.linear(None);

    let mut gru_cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::None,
        seq_len: 3,
        ..Default::default()
    };
    gru_cfg.gru.hidden_size = 4;
    let seed = gru_cfg.gru.seeds[0];
    let gru_model = GruModel::new(
        1,
        &gru_cfg.gru,
        seed,
        &qsuite_gru::resolve_device(DevicePreference::Cpu).unwrap(),
    )
    .unwrap();
    let gru_bytes = encode_gru_models_blob(&[GruModelEntry {
        fold_index: 0,
        seed,
        pred_start: fixture.dates[9],
        pred_end: fixture.dates[59],
        best_epoch: 1,
        active_extra_indices: None,
        safetensors_bytes: gru_model.to_bytes().unwrap(),
    }])
    .unwrap();
    let gru_sha = sha256_hex(&gru_bytes);

    let meta_folds = vec![FoldModelSnapshot {
        fold_index: 0,
        pred_start: fixture.dates[16],
        pred_end: fixture.dates[59],
        best_iteration: 1,
        model_str: String::new(),
        members: vec![],
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights: vec![0.5, 0.3, 0.2],
            feature_means: vec![0.0; 3],
            feature_scales: vec![1.0; 3],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.0,
            missing_policy: MissingLegPolicy::Renormalize,
        }),
        active_input_indices: None,
    }];
    let meta_bytes = encode_fold_models_blob(&meta_folds).unwrap();
    let meta_sha = sha256_hex(&meta_bytes);

    let mut builder = BlobAttachmentBuilder::new();
    let lin_sha = sha256_hex(&linear_bytes);
    let lin_ref = builder.attach_bytes(&lin_sha, &linear_bytes).unwrap();
    let gru_ref = builder.attach_bytes(&gru_sha, &gru_bytes).unwrap();
    let meta_ref = builder.attach_bytes(&meta_sha, &meta_bytes).unwrap();
    if let WireFactorSource::Combine { model_blob, .. } = &mut linear_leg {
        *model_blob = lin_ref;
    }
    let gru_leg = WireFactorSource::Gru {
        spec_hash: "gru-leg".into(),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: "000300.SH".parse().unwrap(),
        train_min_list_days: 0,
        gru_config: gru_cfg,
        extra_factors: vec![WireCombineInputFactor {
            id: Some(1),
            name: "a".into(),
            expr_toml: "[steps]\noutput = 'ts_sma(close, 3, 2)'".into(),
        }],
        model_sha256: gru_sha.clone(),
        model_blob: gru_ref,
    };
    let expr_leg = WireFactorSource::Expr {
        expr_toml: "[steps]\noutput = 'close / ts_mean(close, 3) - 1'".into(),
    };
    let meta_source = WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: "000300.SH".parse().unwrap(),
        train_min_list_days: 0,
        input_exprs: vec![],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![linear_leg, gru_leg, expr_leg],
        model_sha256: meta_sha.clone(),
        model_blob: meta_ref,
    };
    assert!(meta_source.has_gru());
    assert!(!meta_source.requires_lightgbm());
    assert_eq!(meta_source.max_combine_depth(), 1);
    let blobs = builder.into_bytes();

    // First resolve populates BacktestSignalCache; check_hot verifies hot cache hit,
    // exact ExportFactorScores parity, and single-slot BacktestEngine execution.
    let cache = Arc::new(BacktestSignalCache::default());
    let (cold, origin, calls) = fixture
        .resolve(&cache, &meta_source, &blobs, (25, 40))
        .unwrap();
    assert_eq!(origin, CacheOrigin::Miss);
    assert_eq!(calls, 3);
    assert!(!cold.is_empty());
    fixture.check_hot(&cache, &meta_source, &blobs, (25, 40));
    if check_styles {
        post_neutralize::assert_style_replay(&fixture, &cache, &meta_source, &blobs, &cold);
        return;
    }

    // Corrupting the first byte of the child linear leg's blob (while leaving the parent
    // meta-combine blob intact) MUST fail even when the hot BacktestSignalCache is populated!
    let mut bad_blobs = blobs.clone();
    bad_blobs[lin_ref.offset as usize] ^= 0xff;
    let err = fixture
        .resolve(&cache, &meta_source, &bad_blobs, (25, 40))
        .unwrap_err();
    assert!(
        matches!(err, ProtoError::Invalid(_) | ProtoError::Parse(_)),
        "expected SHA mismatch error on hot cache with corrupted child blob, got {err:?}"
    );

    // Bonus QA case: swapping a child leg to a DIFFERENT VALID model version (same parent SHA,
    // new child SHA & blob) on the SAME hot BacktestSignalCache must cache-miss and recompute!
    let linear_folds_v2 = vec![FoldModelSnapshot {
        fold_index: 0,
        pred_start: fixture.dates[16],
        pred_end: fixture.dates[59],
        best_iteration: 1,
        model_str: String::new(),
        members: vec![],
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights: vec![-1.0, 0.25],
            feature_means: vec![0.0; 2],
            feature_scales: vec![1.0; 2],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.0,
            missing_policy: MissingLegPolicy::ZeroFill,
        }),
        active_input_indices: None,
    }];
    let linear_bytes_v2 = encode_fold_models_blob(&linear_folds_v2).unwrap();
    let lin_sha_v2 = sha256_hex(&linear_bytes_v2);
    let mut b_v2 = BlobAttachmentBuilder::new();
    let lin_ref_v2 = b_v2.attach_bytes(&lin_sha_v2, &linear_bytes_v2).unwrap();
    let gru_ref_v2 = b_v2.attach_bytes(&gru_sha, &gru_bytes).unwrap();
    let meta_ref_v2 = b_v2.attach_bytes(&meta_sha, &meta_bytes).unwrap();
    let mut meta_source_v2 = meta_source.clone();
    if let WireFactorSource::Combine {
        leg_sources,
        model_blob,
        ..
    } = &mut meta_source_v2
    {
        *model_blob = meta_ref_v2;
        if let WireFactorSource::Combine {
            model_sha256,
            model_blob,
            ..
        } = &mut leg_sources[0]
        {
            *model_sha256 = lin_sha_v2;
            *model_blob = lin_ref_v2;
        }
        if let WireFactorSource::Gru { model_blob, .. } = &mut leg_sources[1] {
            *model_blob = gru_ref_v2;
        }
    }
    let blobs_v2 = b_v2.into_bytes();
    let (v2_table, v2_origin, v2_calls) = fixture
        .resolve(&cache, &meta_source_v2, &blobs_v2, (25, 40))
        .unwrap();
    assert_eq!(v2_origin, CacheOrigin::Miss);
    assert_eq!(v2_calls, 3);
    assert!(!v2_table.is_empty());

    // EMA anchoring on later window (30, 45) where earliest (dates[16]) < dates[30]:
    // exercises anchor_ema, _history reservation, and ScoreExport extend_for_ema!
    let mut meta_ema = meta_source.clone();
    if let WireFactorSource::Combine {
        signal_ema_halflife,
        ..
    } = &mut meta_ema
    {
        *signal_ema_halflife = Some(2.0);
    }
    let (ema_cold, ema_origin, _) = fixture
        .resolve(&cache, &meta_ema, &blobs, (30, 45))
        .unwrap();
    assert_eq!(ema_origin, CacheOrigin::Miss);
    assert!(!ema_cold.is_empty());
    fixture.check_hot(&cache, &meta_ema, &blobs, (30, 45));

    // Mismatched fold linear weight dimension must fail cleanly.
    let bad_meta_folds = vec![FoldModelSnapshot {
        fold_index: 0,
        pred_start: fixture.dates[16],
        pred_end: fixture.dates[59],
        best_iteration: 1,
        model_str: String::new(),
        members: vec![],
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights: vec![0.5, 0.5], // 2 weights != 3 legs
            feature_means: vec![0.0; 2],
            feature_scales: vec![1.0; 2],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.0,
            missing_policy: MissingLegPolicy::ZeroFill,
        }),
        active_input_indices: None,
    }];
    let bad_meta_bytes = encode_fold_models_blob(&bad_meta_folds).unwrap();
    let bad_meta_sha = sha256_hex(&bad_meta_bytes);
    let mut b_bad = BlobAttachmentBuilder::new();
    let lin_ref_b = b_bad.attach_bytes(&lin_sha, &linear_bytes).unwrap();
    let gru_ref_b = b_bad.attach_bytes(&gru_sha, &gru_bytes).unwrap();
    let meta_ref_b = b_bad.attach_bytes(&bad_meta_sha, &bad_meta_bytes).unwrap();
    let mut bad_dim_src = meta_source;
    if let WireFactorSource::Combine {
        leg_sources,
        model_sha256,
        model_blob,
        ..
    } = &mut bad_dim_src
    {
        *model_sha256 = bad_meta_sha;
        *model_blob = meta_ref_b;
        if let WireFactorSource::Combine { model_blob, .. } = &mut leg_sources[0] {
            *model_blob = lin_ref_b;
        }
        if let WireFactorSource::Gru { model_blob, .. } = &mut leg_sources[1] {
            *model_blob = gru_ref_b;
        }
    }
    assert!(
        fixture
            .resolve(&cache, &bad_dim_src, &b_bad.into_bytes(), (25, 40))
            .is_err()
    );
}

#[test]
fn corr_panel_cache_key_validates_and_tracks_meta_combine_child_legs() {
    let (_dir, _data) = crate::kernel::curation::seed_market();
    let start: TradeDate = "2024-01-03".parse().unwrap();
    let end: TradeDate = "2024-12-31".parse().unwrap();
    let make_linear_bytes = |weights: Vec<f64>| {
        let folds = vec![FoldModelSnapshot {
            fold_index: 0,
            pred_start: start,
            pred_end: end,
            best_iteration: 1,
            model_str: String::new(),
            members: vec![],
            linear: Some(LinearFoldModel {
                intercept: 0.0,
                weights,
                feature_means: vec![0.0; 2],
                feature_scales: vec![1.0; 2],
                selected_alpha: 0.0,
                min_valid_feature_ratio: 0.0,
                missing_policy: MissingLegPolicy::ZeroFill,
            }),
            active_input_indices: None,
        }];
        let bytes = encode_fold_models_blob(&folds).unwrap();
        let sha = sha256_hex(&bytes);
        (bytes, sha)
    };
    let (child_v1_bytes, child_v1_sha) = make_linear_bytes(vec![0.8, 0.2]);
    let (child_v2_bytes, child_v2_sha) = make_linear_bytes(vec![0.2, 0.8]);
    let (parent_bytes, parent_sha) = make_linear_bytes(vec![0.6, 0.4]);
    let bench: qsuite_core::SecurityId = "000300.SH".parse().unwrap();

    let build_meta = |child_bytes: &[u8], child_sha: &str| {
        let mut b = BlobAttachmentBuilder::new();
        let child_ref = b.attach_bytes(child_sha, child_bytes).unwrap();
        let parent_ref = b.attach_bytes(&parent_sha, &parent_bytes).unwrap();
        let child_src = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: bench,
            train_min_list_days: 0,
            input_exprs: vec![
                "[steps]\noutput='close'".into(),
                "[steps]\noutput='open'".into(),
            ],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: child_sha.to_owned(),
            model_blob: child_ref,
        };
        let parent_src = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: bench,
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![
                child_src,
                WireFactorSource::Expr {
                    expr_toml: "[steps]\noutput='volume'".into(),
                },
            ],
            model_sha256: parent_sha.clone(),
            model_blob: parent_ref,
        };
        (parent_src, b.into_bytes(), child_ref)
    };

    let (src_v1, blobs_v1, child_ref_v1) = build_meta(&child_v1_bytes, &child_v1_sha);
    let (src_v2, blobs_v2, _) = build_meta(&child_v2_bytes, &child_v2_sha);
    let k1 = crate::kernel::gru::corr_panel_cache_key(&src_v1, &blobs_v1).unwrap();
    let k2 = crate::kernel::gru::corr_panel_cache_key(&src_v2, &blobs_v2).unwrap();
    assert_ne!(
        k1, k2,
        "child leg version swap under same parent SHA must produce distinct corr_panel_cache_key"
    );

    // Tampering with child attachment bytes must be rejected before hot panel_cache hit.
    let mut corrupted = blobs_v1.clone();
    corrupted[child_ref_v1.offset as usize] ^= 0xff;
    assert!(
        crate::kernel::gru::corr_panel_cache_key(&src_v1, &corrupted).is_err(),
        "corrupted child leg attachment must fail corr_panel_cache_key"
    );

    // Nesting depth > MAX_COMBINE_DEPTH must be rejected.
    let mut deep_src = src_v1;
    for _ in 0..=qsuite_combine::MAX_COMBINE_DEPTH {
        let parent_ref = BlobRef {
            offset: child_ref_v1.offset,
            len: child_ref_v1.len,
        };
        deep_src = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: bench,
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![deep_src],
            model_sha256: child_v1_sha.clone(),
            model_blob: parent_ref,
        };
    }
    assert!(
        crate::kernel::gru::corr_panel_cache_key(&deep_src, &blobs_v1).is_err(),
        "over-deep meta-combine must fail corr_panel_cache_key"
    );
}
