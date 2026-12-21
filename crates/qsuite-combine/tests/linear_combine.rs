mod common;

use qsuite_combine::{
    CombineRuntimeOptions, CombineShardFinalInput, decode_fold_models_blob,
    encode_fold_models_blob, finalize_combine_shards, predict_combo_signals_with_threads,
    prepare_combine_schedule, run_combine_shard_with_options, run_combine_with_options,
};
use qsuite_data_engine::DataEngine;
use qsuite_factor_types::combine::{LinearLoss, LinearTrainParams, LinearValidMetric};
use std::path::Path;
use std::sync::atomic::AtomicBool;

#[test]
fn linear_walk_forward_runs_without_lgbm_and_is_shard_bit_exact() {
    let (_dir, store, dates) = common::fixture(false);
    let mut engine = DataEngine::new(store);
    let inputs = common::inputs();
    let specs: Vec<_> = inputs.iter().map(|i| i.spec.clone()).collect();
    let (eval_cfg, mut cfg) = common::configs(&dates);
    cfg.train_window = 30;
    cfg.valid_window = 10;
    cfg.retrain_every = 5;
    cfg.label_horizon = 2;
    cfg.linear = Some(LinearTrainParams {
        loss: LinearLoss::Huber,
        huber_delta: Some(1.35),
        alpha: 1.0,
        alpha_grid: Some(vec![0.1, 1.0, 10.0]),
        valid_metric: LinearValidMetric::RankIc,
        l1_ratio: 0.3,
        min_valid_feature_ratio: 0.5,
        time_decay_halflife: Some(20.0),
        ..Default::default()
    });
    let mut eval_cfg = eval_cfg;
    eval_cfg.end = Some(*dates.last().unwrap());
    let nonexistent = Some(Path::new("/nonexistent/lib_lightgbm.so"));
    let opts = CombineRuntimeOptions::default();

    let info = prepare_combine_schedule(&mut engine, &inputs, &eval_cfg, &cfg).unwrap();
    assert!(info.total_folds >= 2);

    // Full run with 1 thread and no LightGBM library
    let (_scope1, report1) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &cfg,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert_eq!(report1.folds.len(), info.total_folds);
    assert!(report1.fold_models.iter().all(|m| m.linear.is_some()));
    assert!(report1.folds.iter().all(|f| f.selected_alpha.is_some()));
    assert!(report1.folds.iter().all(|f| f.active_features.is_some()));
    assert!(
        report1
            .feature_importance
            .iter()
            .all(|r| r.mean_coef.is_some() && r.coef_std.is_some())
    );

    // Verify CAS v3 roundtrip & prediction without LightGBM library
    let blob = encode_fold_models_blob(&report1.fold_models).unwrap();
    let decoded = decode_fold_models_blob(&blob).unwrap();
    assert_eq!(decoded, report1.fold_models);
    let stop = AtomicBool::new(false);
    let signals = predict_combo_signals_with_threads(
        &mut engine,
        eval_cfg.start,
        eval_cfg.end.unwrap(),
        &eval_cfg.universe,
        eval_cfg.benchmark,
        eval_cfg.min_list_days,
        cfg.projection(),
        &specs,
        &decoded,
        nonexistent,
        Some(2),
        &stop,
    )
    .unwrap();
    assert!(!signals.is_empty());

    // Multi-thread full run must be bit-exact with single-thread run
    let (_scope2, report2) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &cfg,
        nonexistent,
        || Ok((Some(4), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert_eq!(report1.combo_hash, report2.combo_hash);
    assert_eq!(report1.fold_models, report2.fold_models);
    assert_eq!(report1.feature_importance, report2.feature_importance);
    assert_eq!(report1.oos_predicted_cells, report2.oos_predicted_cells);

    // Changing unused lgbm field must NOT change linear combo_hash
    let mut cfg_lgbm_changed = cfg.clone();
    cfg_lgbm_changed.lgbm.num_leaves = 99;
    let (_scope3, report3) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &cfg_lgbm_changed,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert_eq!(report1.combo_hash, report3.combo_hash);

    // Distributed fold sharding must be bit-exact with full run
    let mid = info.total_folds / 2;
    let s0 = run_combine_shard_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &cfg,
        nonexistent,
        0..mid,
        || Ok((Some(2), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    let s1 = run_combine_shard_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &cfg,
        nonexistent,
        mid..info.total_folds,
        || Ok((Some(2), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    let factors = s0.factors.clone();
    let (_scope_s, report_sharded) = finalize_combine_shards(
        &mut engine,
        &inputs,
        &eval_cfg,
        &cfg,
        factors,
        vec![
            CombineShardFinalInput {
                fold_start: s0.fold_start,
                fold_end: s0.fold_end,
                oos_row_start: s0.oos_row_start,
                oos_row_end: s0.oos_row_end,
                securities_count: s0.securities_count,
                folds: s0.folds,
                fold_models: s0.fold_models,
                per_fold_gain: s0.per_fold_gain,
                per_fold_split: s0.per_fold_split,
                oos_raw_signals: s0.oos_raw_signals,
            },
            CombineShardFinalInput {
                fold_start: s1.fold_start,
                fold_end: s1.fold_end,
                oos_row_start: s1.oos_row_start,
                oos_row_end: s1.oos_row_end,
                securities_count: s1.securities_count,
                folds: s1.folds,
                fold_models: s1.fold_models,
                per_fold_gain: s1.per_fold_gain,
                per_fold_split: s1.per_fold_split,
                oos_raw_signals: s1.oos_raw_signals,
            },
        ],
        || false,
    )
    .unwrap();
    assert_eq!(report1.combo_hash, report_sharded.combo_hash);
    assert_eq!(report1.fold_models, report_sharded.fold_models);
    assert_eq!(
        report1.feature_importance,
        report_sharded.feature_importance
    );
    assert_eq!(
        report1.oos_predicted_cells,
        report_sharded.oos_predicted_cells
    );
}
