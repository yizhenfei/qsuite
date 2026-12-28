mod common;

use qsuite_combine::{
    LinearMethod, LinearTrainParams, PoolSummary, PredictScope, SampleFilter, Threshold,
    run_combine, run_combine_with_progress,
};
use qsuite_data_engine::DataEngine;

#[test]
fn zero_param_sampling_keeps_the_pool_without_label_days() {
    let (_dir, market, dates) = common::market(false, 100, 120);
    let mut engine = DataEngine::new(market);
    let inputs = common::inputs();
    let (mut eval, mut config) = common::configs(&dates);
    eval.fee_bps = 15.0;
    for method in [LinearMethod::EqualRank, LinearMethod::WinsorZscore] {
        config.linear = Some(LinearTrainParams {
            method,
            ..Default::default()
        });
        for (cap, within, scope, width) in [
            (20, true, PredictScope::Filtered, 50),
            (20, false, PredictScope::Filtered, 50),
            (20, true, PredictScope::All, 100),
            // The 50-label minimum does not apply to prediction rows.
            (50, true, PredictScope::Filtered, 49),
        ] {
            config.sample_filter = Some(Box::new(SampleFilter {
                min_circ_cap_yi: Some(Threshold(cap.into())),
                exclude_st: true,
                exclude_bj: true,
                ..Default::default()
            }));
            config.rank_within_filtered = Some(within);
            config.predict_scope = Some(scope);
            let mut log = String::new();
            let (_, report) = run_combine_with_progress(
                &mut engine,
                &inputs,
                &eval,
                &config,
                None,
                Some(1),
                || false,
                Some(&mut |event| log.push_str(&event.line)),
            )
            .unwrap();
            assert_eq!(report.folds.len(), 1);
            let fold = &report.folds[0];
            assert_eq!((fold.train_samples, fold.valid_samples), (0, 0));
            // The fixture covers 51 prediction days, including the decay history.
            assert_eq!(fold.pred_samples, 51 * width);
            assert_eq!(report.oos_predicted_cells, fold.pred_samples);
            assert_eq!(
                fold.pool,
                Some(PoolSummary {
                    days: 0,
                    before: 0,
                    after: 0,
                    skipped_days: 0,
                })
            );
            assert!(log.contains("train_samples=0 valid_samples=0"));
            assert!(!log.contains("日均样本"));
        }
    }
}

#[test]
fn unfiltered_equal_rank_omits_the_pool() {
    let (_dir, market, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.linear = Some(LinearTrainParams {
        method: LinearMethod::EqualRank,
        ..Default::default()
    });
    let report = run_combine(
        &mut DataEngine::new(market),
        &common::inputs(),
        &eval,
        &config,
    )
    .unwrap();
    let fold = &report.folds[0];
    assert_eq!(fold.pred_samples, 51 * 10 - 2);
    assert!(serde_json::to_value(fold).unwrap().get("pool").is_none());
}
