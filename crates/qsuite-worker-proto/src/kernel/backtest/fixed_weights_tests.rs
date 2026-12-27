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

#[test]
fn fixed_weights_three_leg_linear_gru_expr_backtest_and_export_parity() {
    let fixture = Fixture::new();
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
        model_sha256: gru_sha,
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
        winsor_clip_sigma: Some(3.0),
        train_universe: UniverseSpec::AllStock,
        train_benchmark: "000300.SH".parse().unwrap(),
        train_min_list_days: 0,
        input_exprs: vec![],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![linear_leg, gru_leg, expr_leg],
        model_sha256: meta_sha,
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
}
