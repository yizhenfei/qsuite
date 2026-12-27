use super::*;
#[test]
fn observed_training_and_shard_preserve_weights_and_plan() {
    let (_dir, store, dates) = fixture();
    let eval = eval_config(&dates);
    let config = GruTrainConfig {
        train_window: 5,
        valid_window: 2,
        label_horizon: 1,
        retrain_every: 5,
        seq_len: 3,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        window_mode: WindowMode::Expanding,
        gru: GruHyperParams {
            hidden_size: 4,
            epochs: 1,
            early_stopping_patience: 1,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut engine = DataEngine::new(store);
    let stop = AtomicBool::new(false);
    let options = GruRuntimeOptions {
        compute_threads: Some(2),
        ..Default::default()
    };
    let baseline =
        run_gru_train_with_options(&mut engine, &[], &eval, &config, None, options, &stop, None)
            .unwrap();
    let probe = TrainObservation::default();
    let observed = run_gru_train_observed(
        &mut engine,
        &[],
        &[],
        0,
        &eval,
        &config,
        None,
        options,
        &stop,
        None,
        Some(&probe),
    )
    .unwrap();
    let stats = probe.snapshot();
    assert_eq!(stats["device"], "cpu");
    assert_eq!(stats["plan"]["compute_threads"], 2);
    assert_eq!(stats["fold_starts"], baseline.folds.len());
    assert_eq!(stats["seed_starts"], baseline.fold_models.len());
    assert!((1..=2).contains(&stats["seed_peak"].as_u64().unwrap()));
    assert_eq!(baseline.oos_signals, observed.oos_signals);
    assert_eq!(baseline.fold_models.len(), observed.fold_models.len());
    for (a, b) in baseline.fold_models.iter().zip(&observed.fold_models) {
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    let shard = TrainObservation::default();
    let result = run_gru_shard_observed(
        &mut engine,
        &[],
        &[],
        0,
        &eval,
        &config,
        1..2,
        baseline.folds.len(),
        options,
        &stop,
        None,
        Some(&shard),
    )
    .unwrap();
    assert_eq!(result.fold_models.len(), 2);
    assert_eq!(shard.snapshot()["plan"]["fold_start"], 1);
    assert_eq!(
        result.fold_models[0].safetensors_bytes,
        baseline.fold_models[2].safetensors_bytes
    );
    let cancelled = TrainObservation::default();
    assert!(matches!(
        run_gru_train_observed(
            &mut engine,
            &[],
            &[],
            0,
            &eval,
            &config,
            None,
            options,
            &AtomicBool::new(true),
            None,
            Some(&cancelled)
        ),
        Err(GruError::Cancelled)
    ));
    assert!(cancelled.snapshot()["device"].is_null());
}
