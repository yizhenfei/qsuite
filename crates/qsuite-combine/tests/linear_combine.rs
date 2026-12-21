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

#[test]
fn statistical_linear_modes_cover_full_segment_parity_and_validation() {
    use qsuite_combine::{
        CombineConfig, FeaturePreprocess, LinearMethod, schedule, validate_linear_fold_model,
    };

    let (_dir, store, dates) = common::fixture(false);
    let mut engine = DataEngine::new(store);
    let inputs = common::inputs();
    let specs: Vec<_> = inputs.iter().map(|i| i.spec.clone()).collect();
    let (mut eval_cfg, base_cfg) = common::configs(&dates);
    eval_cfg.end = Some(*dates.last().unwrap());
    let nonexistent = Some(Path::new("/nonexistent/lib_lightgbm.so"));
    let opts = CombineRuntimeOptions::default();

    // 1. equal_rank: zero history days, 1 fold covering entire segment, canonical hash ignores train_window
    let mut eq_cfg = base_cfg.clone();
    eq_cfg.train_window = 999;
    eq_cfg.valid_window = 0;
    eq_cfg.linear = Some(LinearTrainParams {
        method: LinearMethod::EqualRank,
        min_valid_feature_ratio: 0.5,
        ..Default::default()
    });
    assert_eq!(eq_cfg.required_history_days(), 0);
    eq_cfg.validate().unwrap();
    let eq_folds: Vec<_> = schedule(0..10, &eq_cfg).collect();
    assert_eq!(eq_folds.len(), 1);
    assert_eq!(eq_folds[0].train, 0..0);
    assert_eq!(eq_folds[0].pred, 0..10);

    let (_scope_eq, eq_report) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &eq_cfg,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert_eq!(eq_report.folds.len(), 1);
    assert_eq!(eq_report.folds[0].train_samples, 0);
    assert!(eq_report.folds[0].selected_alpha.is_none());
    // `common::configs` sets `decay = 3`, so `obs_dates` spans `eval_cfg.start - 3` through `end - 2`.
    assert_eq!(eq_report.folds[0].pred_start, dates[67]);
    assert_eq!(eq_report.folds[0].pred_end, dates[dates.len() - 3]);
    let eq_model = eq_report.fold_models[0].linear.as_ref().unwrap();
    validate_linear_fold_model(eq_model).unwrap();
    assert_eq!(
        eq_model.weights,
        vec![1.0 / inputs.len() as f64; inputs.len()]
    );

    let mut eq_cfg2 = eq_cfg.clone();
    eq_cfg2.train_window = 10;
    eq_cfg2.label_horizon = 20;
    eq_cfg2.embargo_days = Some(21);
    let (_s, eq_report2) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &eq_cfg2,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert_eq!(eq_report.combo_hash, eq_report2.combo_hash);

    // 2. winsor_zscore with custom clip_sigma round-trips cleanly via CAS v3 & predict_combo_signals
    let mut wz_cfg = base_cfg.clone();
    wz_cfg.linear = Some(LinearTrainParams {
        method: LinearMethod::WinsorZscore,
        clip_sigma: Some(2.0),
        min_valid_feature_ratio: 0.5,
        ..Default::default()
    });
    assert_eq!(wz_cfg.required_history_days(), 0);
    wz_cfg.validate().unwrap();
    let (_scope_wz, wz_report) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &wz_cfg,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    let wz_blob = encode_fold_models_blob(&wz_report.fold_models).unwrap();
    let wz_decoded = decode_fold_models_blob(&wz_blob).unwrap();
    let stop = AtomicBool::new(false);
    let wz_signals = predict_combo_signals_with_threads(
        &mut engine,
        wz_report.folds[0].pred_start,
        wz_report.folds[0].pred_end,
        &eval_cfg.universe,
        eval_cfg.benchmark,
        eval_cfg.min_list_days,
        wz_cfg.projection(),
        &specs,
        &wz_decoded,
        nonexistent,
        Some(2),
        &stop,
    )
    .unwrap();
    // `predict_combo_signals_with_threads` uses `lookback = 1` when `sim_context` is None,
    // so it prepends one prior observation day before `start`.
    let predicted_cells: usize = wz_signals
        .range(wz_report.folds[0].pred_start..=wz_report.folds[0].pred_end)
        .map(|(_, row)| row.len())
        .sum();
    assert_eq!(predicted_cells, wz_report.oos_predicted_cells);

    // 3. ic_ir_linear: walk-forward, shrinkage=1.0 equals exact 1/F, bit-exact across threads
    let mut ic_cfg = base_cfg.clone();
    ic_cfg.train_window = 30;
    ic_cfg.valid_window = 0;
    ic_cfg.retrain_every = 5;
    ic_cfg.label_horizon = 2;
    ic_cfg.preprocess = FeaturePreprocess::CsRank;
    ic_cfg.linear = Some(LinearTrainParams {
        method: LinearMethod::IcIrLinear,
        shrinkage: Some(1.0),
        ..Default::default()
    });
    ic_cfg.validate().unwrap();
    let (_s_ic1, ic_report_eq) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &ic_cfg,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert!(
        ic_report_eq
            .folds
            .iter()
            .all(|f| f.selected_alpha.is_none())
    );
    for fm in &ic_report_eq.fold_models {
        let w = &fm.linear.as_ref().unwrap().weights;
        for &wj in w {
            assert!((wj - 1.0 / inputs.len() as f64).abs() < 1e-12);
        }
    }

    ic_cfg.linear.as_mut().unwrap().shrinkage = Some(0.25);
    ic_cfg.linear.as_mut().unwrap().time_decay_halflife = Some(15.0);
    let (_s_ic2, ic_serial) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &ic_cfg,
        nonexistent,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    let (_s_ic3, ic_par) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval_cfg,
        &ic_cfg,
        nonexistent,
        || Ok((Some(4), ())),
        || false,
        None,
        None,
        opts,
    )
    .unwrap();
    assert_eq!(ic_serial.fold_models, ic_par.fold_models);
    assert_eq!(ic_serial.feature_importance, ic_par.feature_importance);
    assert_eq!(ic_serial.oos_predicted_cells, ic_par.oos_predicted_cells);

    // 4. Validation guards reject illegal cross-method combinations
    let bad_configs = [
        CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::Regularized,
                clip_sigma: Some(2.5),
                ..Default::default()
            }),
            ..base_cfg.clone()
        },
        CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::EqualRank,
                shrinkage: Some(0.2),
                ..Default::default()
            }),
            ..base_cfg.clone()
        },
        CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::EqualRank,
                non_negative: Some(true),
                ..Default::default()
            }),
            ..base_cfg.clone()
        },
        CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                alpha_grid: Some(vec![1.0, 10.0]),
                ..Default::default()
            }),
            ..base_cfg.clone()
        },
        CombineConfig {
            preprocess: FeaturePreprocess::TsZscore,
            linear: Some(LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                ..Default::default()
            }),
            ..base_cfg
        },
    ];
    for cfg in bad_configs {
        assert!(
            cfg.validate().is_err(),
            "expected validation error for {cfg:?}"
        );
    }
}
