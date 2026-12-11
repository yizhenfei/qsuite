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
