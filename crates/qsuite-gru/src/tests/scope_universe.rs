use super::*;
use qsuite_combine::{PredictScope, SampleFilter};

#[test]
fn scope_universe_separates_projection_from_training_and_preserves_gru_history() {
    let (_temp, store, dates) = sized_market(100, false);
    let index = "000300.SH".parse().unwrap();
    let price = Decimal::from(1000);
    let bars = dates
        .iter()
        .map(|&date| {
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect::<Vec<_>>();
    // At row 33 the last twenty names replace the first twenty. A new member
    // with a complete history can score on its first day in the index.
    let members = (0..100)
        .map(|i| {
            let id = format!("6000{i:02}.SH").parse().unwrap();
            IndexConstituent::new(
                index,
                id,
                dates[if i < 80 { 0 } else { 33 }],
                (i < 20).then_some(dates[33]),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    store.publish_index_tables(&bars, &members).unwrap();
    let eval = eval_config(&dates);
    let mut config = GruTrainConfig {
        scope_universe: Some(index.to_string()),
        train_window: 5,
        valid_window: 2,
        retrain_every: 4,
        label_horizon: 1,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 3,
        min_valid_steps_ratio: 1.0,
        preprocess: FeaturePreprocess::CsRank,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.0,
            loss: GruLoss::IcLoss,
            epochs: 1,
            days_per_batch: 2,
            seeds: vec![42],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut engine = DataEngine::new(store);
    let stop = AtomicBool::new(false);
    let options = GruRuntimeOptions {
        compute_threads: Some(1),
        ..Default::default()
    };
    for rank in [None, Some(false)] {
        config.rank_within_filtered = rank;
        config.sample_filter = rank.map(|_| {
            Box::new(SampleFilter {
                min_price: Some(qsuite_combine::Threshold(Decimal::from(300))),
                ..Default::default()
            })
        });
        config.predict_scope = None;
        let filtered = run_gru_train_with_options(
            &mut engine,
            &[],
            &eval,
            &config,
            None,
            options,
            &stop,
            None,
        )
        .unwrap();
        let counts = filtered.eval.scope_coverage.as_ref().unwrap();
        assert_eq!(counts.prediction_ratio, Some(1.0));
        if rank.is_none() {
            assert_eq!(counts.universe_ratio, Some(0.8));
        } else {
            assert!(counts.universe_ratio.unwrap() < 0.8);
        }
        assert!(
            counts
                .daily
                .iter()
                .all(|d| d.universe_count == 100 && d.signal_count == d.prediction_count)
        );
        let n = filtered.folds.len();
        assert!(n >= 2);
        config.predict_scope = Some(PredictScope::All);
        let shards = [0..1, 1..n]
            .into_iter()
            .map(|range| {
                let shard = run_gru_shard_with_options(
                    &mut engine,
                    &[],
                    &eval,
                    &config,
                    range,
                    n,
                    options,
                    &stop,
                    None,
                )
                .unwrap();
                GruShardFinalInput {
                    fold_start: shard.fold_start,
                    fold_end: shard.fold_end,
                    oos_row_start: shard.oos_row_start,
                    oos_row_end: shard.oos_row_end,
                    securities_count: shard.securities_count,
                    oos_predicted_cells: shard.oos_predicted_cells,
                    folds: shard.folds,
                    fold_models: shard.fold_models,
                    oos_signals_slice: shard.oos_signals_slice,
                }
            })
            .collect();
        let all =
            finalize_gru_shards(&mut engine, &[], &eval, &config, None, shards, &stop).unwrap();
        assert_ne!(filtered.spec_hash, all.spec_hash);
        assert_eq!(all.eval.scope_coverage.unwrap().universe_ratio, Some(1.0));
        for (left, right) in filtered.fold_models.iter().zip(&all.fold_models) {
            assert_eq!(left.safetensors_bytes, right.safetensors_bytes);
        }
        let restored =
            predict_gru_signals(&mut engine, &eval, &[], &config, &filtered.fold_models).unwrap();
        if rank == Some(false) {
            let no_filter = GruTrainConfig {
                rank_within_filtered: None,
                sample_filter: None,
                ..config.clone()
            };
            // rank=false fits all transforms on the index, including the seed transform.
            let same_reference =
                predict_gru_signals(&mut engine, &eval, &[], &no_filter, &filtered.fold_models)
                    .unwrap();
            assert_eq!(same_reference, restored);
        }
        let grid = engine.resident_view().unwrap();
        for (i, &actual) in restored.iter().enumerate() {
            assert!(actual.is_finite());
            assert_eq!(actual.to_bits(), all.oos_signals[i].to_bits());
            let day = dates.binary_search(&grid.obs_dates()[i / 100]).unwrap();
            let col = i % 100;
            let member = if day < 33 { col < 80 } else { col >= 20 };
            let close = 100 + col * 6 + day * (col + 1) + col % 3;
            let eligible = member && (rank.is_none() || close >= 300);
            assert_eq!(filtered.oos_signals[i].is_finite(), eligible);
            if eligible {
                assert_eq!(actual.to_bits(), filtered.oos_signals[i].to_bits());
            }
        }
    }
}
