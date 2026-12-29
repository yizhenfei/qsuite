use qsuite_combine::PostNeutralizeStyle;

#[test]
fn size_and_joint_match_sharded_ema_and_inference_across_models() {
    for style in [PostNeutralizeStyle::Size, PostNeutralizeStyle::VolSize] {
        super::assert_post_neutralize_model_parity(style);
    }
}

#[test]
fn cross_sectional_replay_rejects_ts_zscore_before_preprocessing() {
    use super::common::{configs, fixture, inputs};
    use qsuite_combine::{
        CombineError, FeaturePreprocess, LinearMethod, LinearTrainParams, PostNeutralizeConfig,
        Projection, combine_fields, predict_combo_signals, predict_on_view,
        predict_precomputed_legs_on_view, run_combine,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::EvalContext;
    use qsuite_factor::check_factor;
    use std::collections::BTreeMap;

    let (_dir, store, dates) = fixture(false);
    let (eval, mut config) = configs(&dates);
    config.linear = Some(LinearTrainParams {
        method: LinearMethod::EqualRank,
        ..Default::default()
    });
    let inputs = inputs();
    let mut engine = DataEngine::new(store.clone());
    let report = run_combine(&mut engine, &inputs, &eval, &config).unwrap();
    let folds = &report.fold_models;
    let specs = inputs.map(|i| i.spec);
    let checked = specs.each_ref().map(|s| check_factor(s).unwrap());
    let mut replay = DataEngine::new(store);
    let ctx = EvalContext::prepare(&mut replay, &eval, 20, combine_fields(&checked)).unwrap();
    let leg = BTreeMap::from([(
        ctx.0.obs_dates()[0],
        vec![(ctx.0.securities()[0].security_id, 1.0)],
    )]);

    for style in [
        None,
        Some(PostNeutralizeStyle::Size),
        Some(PostNeutralizeStyle::VolSize),
    ] {
        let projection = Projection {
            post_neutralize: style.map(|style| PostNeutralizeConfig {
                style,
                controls: style.default_controls(),
                strength: 1.0,
                lookback_days: 20,
            }),
            ..Projection::from(FeaturePreprocess::TsZscore)
        };
        for result in [
            predict_combo_signals(
                &mut engine,
                eval.start,
                *dates.last().unwrap(),
                &eval.universe,
                eval.benchmark,
                eval.min_list_days,
                projection.clone(),
                &specs,
                folds,
                None,
            ),
            predict_on_view(ctx.0, projection.clone(), &checked, folds, None),
            predict_precomputed_legs_on_view(ctx.0, projection, &[&leg, &leg], folds, || false),
        ] {
            assert!(
                matches!(result, Err(CombineError::InvalidConfig(msg)) if msg.contains("ts_zscore"))
            );
        }
    }
}
