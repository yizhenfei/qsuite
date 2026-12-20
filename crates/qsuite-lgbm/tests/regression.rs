use qsuite_lgbm::{Booster, Dataset, ImportanceType, LgbmError, Objective, TrainParams};

const N_FEATURES: usize = 3;

fn synthetic_data(nrow: usize, mut seed: u64) -> (Vec<f32>, Vec<f32>) {
    let mut uniform = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        ((seed >> 40) as f32) / 8_388_608.0 - 1.0
    };
    let mut x = Vec::with_capacity(nrow * N_FEATURES);
    let mut y = Vec::with_capacity(nrow);
    for row in 0..nrow {
        let first = uniform();
        let second = uniform();
        let noise = uniform();
        let missing = row % 17 == 0;
        x.extend([if missing { f32::NAN } else { first }, second, noise]);
        y.push(3.0 * if missing { 0.0 } else { first } + 2.0 * second);
    }
    (x, y)
}

fn test_params() -> TrainParams {
    TrainParams {
        num_threads: 1,
        min_data_in_leaf: 12,
        ..TrainParams::default()
    }
}

fn r_squared(labels: &[f32], predictions: &[f64]) -> f64 {
    assert_eq!(labels.len(), predictions.len());
    let mean = labels.iter().map(|&label| f64::from(label)).sum::<f64>() / labels.len() as f64;
    let residuals = labels
        .iter()
        .zip(predictions)
        .map(|(&label, prediction)| (f64::from(label) - prediction).powi(2))
        .sum::<f64>();
    let variance = labels
        .iter()
        .map(|&label| (f64::from(label) - mean).powi(2))
        .sum::<f64>();
    1.0 - residuals / variance
}

#[test]
fn both_objectives_learn_and_rank_signal_above_noise() {
    let (train_x, train_y) = synthetic_data(1_000, 42);
    let (valid_x, valid_y) = synthetic_data(300, 51);
    let (test_x, test_y) = synthetic_data(400, 73);

    for objective in [Objective::Regression, Objective::Huber] {
        let params = TrainParams {
            objective,
            num_boost_round: 300,
            num_leaves: 31,
            max_depth: -1,
            ..test_params()
        };
        let (booster, summary) = Booster::train(
            &train_x,
            &train_y,
            Some((&valid_x, &valid_y)),
            N_FEATURES,
            &params,
        )
        .unwrap();
        let predictions = booster
            .predict_row_major_f32(&test_x, test_y.len(), N_FEATURES, summary.best_iteration)
            .unwrap();
        let score = r_squared(&test_y, &predictions);
        assert!(score > 0.85, "{objective} out-of-sample R² was {score}");

        assert_eq!(booster.num_feature().unwrap(), N_FEATURES);
        let gain = booster
            .feature_importance(summary.best_iteration, ImportanceType::Gain)
            .unwrap();
        assert_eq!(gain.len(), N_FEATURES);
        assert!(
            gain[0] > gain[2] && gain[1] > gain[2],
            "{objective} gain: {gain:?}"
        );
    }
}

#[test]
fn training_is_deterministic_without_validation() {
    let (train_x, train_y) = synthetic_data(500, 42);
    let (test_x, test_y) = synthetic_data(200, 73);
    let params = TrainParams {
        num_boost_round: 40,
        ..test_params()
    };
    let (first, first_summary) =
        Booster::train(&train_x, &train_y, None, N_FEATURES, &params).unwrap();
    let (second, second_summary) =
        Booster::train(&train_x, &train_y, None, N_FEATURES, &params).unwrap();
    assert_eq!(first_summary, second_summary);
    assert_eq!(first_summary.best_iteration, first_summary.iterations_run);
    assert_eq!(first_summary.best_valid_loss, None);

    let first = first
        .predict_row_major_f32(&test_x, test_y.len(), N_FEATURES, 0)
        .unwrap();
    let second = second
        .predict_row_major_f32(&test_x, test_y.len(), N_FEATURES, 0)
        .unwrap();
    assert_eq!(first, second);
}

#[test]
fn early_stopping_uses_validation_loss() {
    let (train_x, train_y) = synthetic_data(500, 42);
    let (valid_x, mut valid_y) = synthetic_data(300, 51);
    for label in &mut valid_y {
        *label = -*label;
    }
    let mut params = TrainParams {
        num_boost_round: 40,
        early_stopping_rounds: 2,
        ..test_params()
    };
    let valid = Some((valid_x.as_slice(), valid_y.as_slice()));
    let (_, summary) = Booster::train(&train_x, &train_y, valid, N_FEATURES, &params).unwrap();
    assert!(summary.iterations_run < params.num_boost_round);
    assert!(summary.best_iteration > 0 && summary.best_iteration <= summary.iterations_run);
    assert!(summary.best_valid_loss.is_some());
    assert_eq!(
        summary.iterations_run - summary.best_iteration,
        params.early_stopping_rounds
    );

    params.early_stopping_rounds = 0;
    let (_, full_summary) = Booster::train(&train_x, &train_y, valid, N_FEATURES, &params).unwrap();
    assert_eq!(full_summary.iterations_run, params.num_boost_round);
    assert!(full_summary.best_valid_loss.is_some());
}

#[test]
fn invalid_inputs_are_rejected() {
    let params = test_params();
    assert!(matches!(
        Dataset::from_row_major_f32(&[], 0, N_FEATURES, &params, None),
        Err(LgbmError::InvalidInput(_))
    ));
    assert!(matches!(
        Booster::train(&[0.0, 1.0], &[0.0], None, N_FEATURES, &params),
        Err(LgbmError::InvalidInput(_))
    ));

    let (x, y) = synthetic_data(100, 42);
    let invalid = TrainParams {
        learning_rate: f64::NAN,
        ..test_params()
    };
    assert!(matches!(
        Booster::train(&x, &y, None, N_FEATURES, &invalid),
        Err(LgbmError::InvalidInput(_))
    ));

    let mut data = Dataset::from_row_major_f32(&x, y.len(), N_FEATURES, &params, None).unwrap();
    assert_eq!(data.num_data().unwrap(), y.len());
    assert_eq!(data.num_feature().unwrap(), N_FEATURES);
    assert!(matches!(
        data.set_label_f32(&y[..1]),
        Err(LgbmError::InvalidInput(_))
    ));

    let (booster, _) = Booster::train(&x, &y, None, N_FEATURES, &params).unwrap();
    assert!(
        booster
            .predict_row_major_f32(&[], 0, N_FEATURES, 0)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        booster.predict_row_major_f32(&[0.0], 0, N_FEATURES, 0),
        Err(LgbmError::InvalidInput(_))
    ));
    assert!(matches!(
        booster.predict_row_major_f32(&[0.0], 1, 1, 0),
        Err(LgbmError::InvalidInput(_))
    ));
}

#[test]
fn weighted_and_ranking_datasets_reuse_across_seeds() {
    use qsuite_lgbm::LgbmLibrary;

    let library = LgbmLibrary::load_default().unwrap();
    let (train_x, train_y_raw) = synthetic_data(400, 11);
    let (valid_x, valid_y_raw) = synthetic_data(200, 19);
    let weights: Vec<f32> = (0..400)
        .map(|i| if i % 5 == 0 { 3.0 } else { 1.0 })
        .collect();
    let valid_weights: Vec<f32> = (0..200)
        .map(|i| if i % 5 == 0 { 3.0 } else { 1.0 })
        .collect();
    let reg_params = TrainParams {
        num_boost_round: 10,
        early_stopping_rounds: 0,
        ..test_params()
    };
    let train_ds = Dataset::build_with_library(
        &library,
        &train_x,
        &train_y_raw,
        Some(&weights),
        None,
        N_FEATURES,
        &reg_params,
        None,
    )
    .unwrap();
    let valid_ds = Dataset::build_with_library(
        &library,
        &valid_x,
        &valid_y_raw,
        Some(&valid_weights),
        None,
        N_FEATURES,
        &reg_params,
        Some(&train_ds),
    )
    .unwrap();
    for seed in [42, 1024, 2025] {
        let mut p = reg_params.clone();
        p.seed = seed;
        let (booster, summary) =
            Booster::train_on_datasets(train_ds.clone(), Some(valid_ds.clone()), &p, || false)
                .unwrap();
        assert_eq!(summary.best_iteration, 10);
        let model_str = booster
            .save_model_to_string(summary.best_iteration)
            .unwrap();
        let (reloaded, _) = Booster::load_from_string(&library, &model_str).unwrap();
        let a = booster
            .predict_row_major_f32(&valid_x, 200, N_FEATURES, summary.best_iteration)
            .unwrap();
        let b = reloaded
            .predict_row_major_f32(&valid_x, 200, N_FEATURES, summary.best_iteration)
            .unwrap();
        assert_eq!(a, b);
    }

    // Discretized relevance labels 0..=4 with 4 groups of 100 / 2 groups of 100
    let rel = |ys: &[f32]| -> Vec<f32> {
        ys.chunks(100)
            .flat_map(|chunk| {
                let mut order: Vec<_> = (0..chunk.len()).collect();
                order.sort_by(|&a, &b| chunk[a].total_cmp(&chunk[b]));
                let mut out = vec![0.0_f32; chunk.len()];
                for (pos, idx) in order.into_iter().enumerate() {
                    out[idx] = ((pos * 5) / chunk.len()).min(4) as f32;
                }
                out
            })
            .collect()
    };
    let train_y = rel(&train_y_raw);
    let valid_y = rel(&valid_y_raw);
    for objective in [Objective::LambdaRank, Objective::RankXendcg] {
        let rank_params = TrainParams {
            objective,
            num_boost_round: 12,
            early_stopping_rounds: 5,
            lambdarank_truncation_level: (objective == Objective::LambdaRank).then_some(30),
            ..test_params()
        };
        let train_ds = Dataset::build_with_library(
            &library,
            &train_x,
            &train_y,
            None,
            Some(&[100, 100, 100, 100]),
            N_FEATURES,
            &rank_params,
            None,
        )
        .unwrap();
        let valid_ds = Dataset::build_with_library(
            &library,
            &valid_x,
            &valid_y,
            None,
            Some(&[100, 100]),
            N_FEATURES,
            &rank_params,
            Some(&train_ds),
        )
        .unwrap();
        for seed in [42, 1024, 2025] {
            let mut p = rank_params.clone();
            p.seed = seed;
            let (booster, summary) =
                Booster::train_on_datasets(train_ds.clone(), Some(valid_ds.clone()), &p, || false)
                    .unwrap();
            assert!(summary.best_iteration >= 1);
            assert!(
                summary
                    .best_valid_loss
                    .is_some_and(|v| v.is_finite() && v > 0.0)
            );
            let model_str = booster
                .save_model_to_string(summary.best_iteration)
                .unwrap();
            let (reloaded, _) = Booster::load_from_string(&library, &model_str).unwrap();
            let a = booster
                .predict_row_major_f32(&valid_x, 200, N_FEATURES, summary.best_iteration)
                .unwrap();
            let b = reloaded
                .predict_row_major_f32(&valid_x, 200, N_FEATURES, summary.best_iteration)
                .unwrap();
            assert_eq!(a, b);
        }
    }

    // Invalid weights / groups rejected
    assert!(
        Dataset::build_with_library(
            &library,
            &train_x,
            &train_y_raw,
            Some(&vec![0.0; 400]),
            None,
            N_FEATURES,
            &reg_params,
            None,
        )
        .is_err()
    );
    assert!(
        Dataset::build_with_library(
            &library,
            &train_x,
            &train_y,
            None,
            Some(&[100, 299]),
            N_FEATURES,
            &reg_params,
            None,
        )
        .is_err()
    );
}
