use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams, Objective};

fn key(config: &CombineConfig) -> String {
    config.validate().unwrap();
    config.canonical_dedup_key().unwrap()
}

#[test]
fn linear_identity_tracks_effective_preprocessing_and_column_roles() {
    for method in [
        LinearMethod::EqualRank,
        LinearMethod::WinsorZscore,
        LinearMethod::IcIrLinear,
    ] {
        let mut config = CombineConfig {
            linear: Some(LinearTrainParams {
                method,
                ..Default::default()
            }),
            extra_factor_ids: Some(vec![14, 17]),
            ts_zscore_factor_ids: Some(vec![14]),
            ..Default::default()
        };
        let original = key(&config);
        config.lgbm.seed += 1;
        config.ts_norm_window = Some(config.resolved_ts_norm_window());
        let linear = config.linear.as_mut().unwrap();
        linear.alpha = 20.0;
        if method == LinearMethod::IcIrLinear {
            linear.shrinkage = Some(linear.resolved_shrinkage());
            linear.non_negative = Some(true);
        } else {
            config.train_window += 40;
            if method == LinearMethod::WinsorZscore {
                linear.clip_sigma = Some(linear.resolved_clip_sigma());
            }
        }
        assert_eq!(original, key(&config));
        let mut changed = config.clone();
        changed.ts_norm_window = Some(config.resolved_ts_norm_window() + 1);
        assert_ne!(original, key(&changed));
        changed = config.clone();
        changed.extra_factor_ids = Some(vec![14]);
        assert_ne!(original, key(&changed));
        config.linear.as_mut().unwrap().min_valid_feature_ratio = 0.8;
        assert_ne!(original, key(&config));
    }
}

#[test]
fn resolved_grid_and_tree_defaults_do_not_create_an_extra_model() {
    let mut config = CombineConfig {
        linear: Some(LinearTrainParams {
            alpha_grid: Some(vec![1.0, 2.0]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let original = key(&config);
    let params = config.linear.as_mut().unwrap();
    params.alpha_grid = Some(vec![2.0, 1.0]);
    params.alpha = 10.0;
    params.non_negative = Some(false);
    config.embargo_days = Some(config.resolved_embargo());
    assert_eq!(original, key(&config));
    config.valid_window = 0;
    config.linear = None;
    config.lgbm.objective = Objective::LambdaRank;
    config.ensemble_seeds = Some(vec![1, 2]);
    let tree_key = key(&config);
    config.lgbm.seed += 1;
    config.lgbm.early_stopping_rounds += 1;
    config.lgbm.lambdarank_truncation_level = Some(30);
    assert_eq!(tree_key, key(&config));
    config.lgbm.lambdarank_truncation_level = Some(10);
    assert_ne!(tree_key, key(&config));
}
