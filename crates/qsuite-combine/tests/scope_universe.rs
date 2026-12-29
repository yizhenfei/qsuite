mod common;

use qsuite_combine::*;
use qsuite_core::{IndexConstituent, SecurityId, TradeDate};
use qsuite_data_engine::{DataEngine, DataRequest};
use qsuite_eval::UniverseSpec;
use qsuite_factor::check_factor;
use serde_json::json;

const INDEX: &str = "000300.SH";

fn stock(col: usize) -> SecurityId {
    format!("6000{col:02}.SH").parse().unwrap()
}

fn setup() -> (tempfile::TempDir, DataEngine, Vec<TradeDate>) {
    let (dir, store, dates) = common::market(false, 100, 112);
    let members = (0..71)
        .map(|col| {
            let first = if col == 70 { 86 } else { 10 };
            let end = (col == 0).then_some(dates[86]);
            IndexConstituent::new(INDEX.parse().unwrap(), stock(col), dates[first], end).unwrap()
        })
        .collect::<Vec<_>>();
    store.publish_index_constituent(&members).unwrap();
    (dir, DataEngine::new(store), dates)
}

#[test]
fn scope_universe_limits_percentiles_and_reference_but_not_next_day_labels() {
    let (_dir, mut engine, dates) = setup();
    let inputs = common::inputs().map(|f| check_factor(&f.spec).unwrap());
    let mut request = DataRequest {
        eval_start: dates[11],
        eval_end: Some(dates[100]),
        warmup_days: 5,
        universe: UniverseSpec::AllStock,
        benchmark: Some(INDEX.parse().unwrap()),
        min_list_days: 0,
        fields: combine_fields(&inputs),
        sim_context: None,
    };
    let view = engine.prepare(&request).unwrap();
    let mut config: CombineConfig = serde_json::from_value(json!({
        "scope_universe":INDEX,"rank_within_filtered":false,"sample_filter":{"min_circ_cap_pct":0.5}
    }))
    .unwrap();
    let pool = view.sample_pool(config.sampling(), false).unwrap().unwrap();
    let pos = |day: usize| view.dates().binary_search(&dates[day]).unwrap() * 100;
    let day = pos(85);
    assert_eq!(
        pool.members[day..day + 100].iter().filter(|&&x| x).count(),
        35
    );
    let reference = pool.reference().unwrap();
    assert!(reference[day..day + 70].iter().all(|&x| x));
    assert!(!reference[day + 70]);
    assert!(!reference[pos(86)]);
    assert!(reference[pos(86) + 70]);
    config.sample_filter = None;
    config.rank_within_filtered = None;
    let unfiltered = view
        .sample_pool_from(config.sampling(), true, view.panel_view().eval_start_idx)
        .unwrap()
        .unwrap();
    assert!(unfiltered.label(day));
    assert!(!unfiltered.label(pos(86)));
    assert!(unfiltered.label(pos(86) + 70));
    request.eval_start = dates[10];
    let err = engine
        .prepare(&request)
        .unwrap()
        .sample_pool(config.sampling(), false)
        .err()
        .unwrap()
        .to_string();
    assert!(
        err.contains(INDEX) && err.contains(&dates[9].to_string()),
        "{err}"
    );
}

#[test]
fn scope_universe_ensemble_and_linear_apply_training_statistics_to_the_parent() {
    let (_dir, mut engine, dates) = setup();
    let (eval, mut config) = common::configs(&dates);
    let inputs = common::inputs();
    let specs = inputs.clone().map(|f| f.spec);
    config.scope_universe = Some(INDEX.into());
    config.ensemble_seeds = Some(vec![7, 21]);
    config.lgbm.num_boost_round = 3;
    config.lgbm.early_stopping_rounds = 2;
    for linear in [
        None,
        Some(LinearMethod::EqualRank),
        Some(LinearMethod::WinsorZscore),
    ] {
        if let Some(method) = linear {
            config.ensemble_seeds = None;
            config.linear = Some(LinearTrainParams {
                method,
                ..Default::default()
            });
        }
        let mut rows = Vec::new();
        for scope in [PredictScope::Filtered, PredictScope::All] {
            config.predict_scope = Some(scope);
            let report = run_combine(&mut engine, &inputs, &eval, &config).unwrap();
            let coverage = report.eval.scope_coverage.as_ref().unwrap();
            let expected = if scope == PredictScope::Filtered {
                70
            } else {
                100
            };
            assert!(!coverage.daily.is_empty());
            for day in &coverage.daily {
                assert_eq!(
                    (day.universe_count, day.prediction_count, day.signal_count),
                    (100, expected, expected)
                );
            }
            let signals = predict_combo_signals(
                &mut engine,
                dates[75],
                dates[95],
                &INDEX.parse().unwrap(),
                Some(INDEX.parse().unwrap()),
                0,
                config.projection(),
                &specs,
                &report.fold_models,
                None,
            )
            .unwrap();
            rows.push((report, signals));
        }
        let [(filtered, inside), (all, parent)] = rows.as_slice() else {
            unreachable!()
        };
        assert_ne!(filtered.combo_hash, all.combo_hash);
        assert_eq!(filtered.fold_models, all.fold_models);
        assert!(inside.contains_key(&dates[85]) && inside.contains_key(&dates[86]));
        for (date, row) in inside {
            assert_eq!(row.len(), 70);
            assert_eq!(parent[date].len(), 100);
            assert_eq!(row.iter().any(|(id, _)| *id == stock(0)), *date < dates[86]);
            assert_eq!(
                row.iter().any(|(id, _)| *id == stock(70)),
                *date >= dates[86]
            );
            for (id, score) in row {
                let other = parent[date].iter().find(|(s, _)| s == id).unwrap().1;
                assert_eq!(score.to_bits(), other.to_bits(), "{linear:?} {date} {id}");
            }
        }
    }
}

#[test]
fn scope_universe_null_preserves_legacy_bytes_and_canonical_key() {
    let (_dir, store, dates) = common::fixture(false);
    let mut engine = DataEngine::new(store);
    let (eval, base) = common::configs(&dates);
    let mut raw = serde_json::to_value(&base).unwrap();
    assert!(raw.get("scope_universe").is_none());
    raw["scope_universe"] = serde_json::Value::Null;
    let mut config: CombineConfig = serde_json::from_value(raw).unwrap();
    assert_eq!(
        serde_json::to_vec(&base).unwrap(),
        serde_json::to_vec(&config).unwrap()
    );
    assert_eq!(
        base.canonical_dedup_key().unwrap(),
        config.canonical_dedup_key().unwrap()
    );
    let inputs = common::inputs();
    let legacy = run_combine(&mut engine, &inputs, &eval, &base).unwrap();
    let explicit = run_combine(&mut engine, &inputs, &eval, &config).unwrap();
    assert_eq!(legacy.combo_hash, explicit.combo_hash);
    assert_eq!(legacy.fold_models, explicit.fold_models);
    assert!(explicit.eval.scope_coverage.is_none());
    config.scope_universe = Some(INDEX.into());
    assert!(
        config
            .validate_for_universe(&INDEX.parse().unwrap())
            .is_err()
    );
    let scoped = config.canonical_dedup_key().unwrap();
    assert_ne!(scoped, base.canonical_dedup_key().unwrap());
    config.predict_scope = Some(PredictScope::Filtered);
    assert_eq!(scoped, config.canonical_dedup_key().unwrap());
    config.rank_within_filtered = Some(false);
    assert!(config.validate().is_err());
}

#[test]
fn scope_universe_shards_reproduce_single_run_with_post_neutralization_and_ema() {
    let (_dir, mut engine, dates) = setup();
    let (eval, mut config) = common::configs(&dates);
    let inputs = common::inputs();
    config.scope_universe = Some(INDEX.into());
    config.signal_ema_halflife = Some(3.0);
    config.lgbm.num_boost_round = 3;
    config.lgbm.early_stopping_rounds = 2;
    config.post_neutralize = Some(PostNeutralizeConfig {
        style: PostNeutralizeStyle::Size,
        controls: PostNeutralizeControls::None,
        lookback_days: 20,
        strength: 0.8,
    });
    let expected = run_combine(&mut engine, &inputs, &eval, &config).unwrap();
    let total = prepare_combine_schedule(&mut engine, &inputs, &eval, &config)
        .unwrap()
        .total_folds;
    assert!(total > 1);
    let mut parts = Vec::new();
    for range in [0..total / 2, total / 2..total] {
        let shard = run_combine_shard_with_options(
            &mut engine,
            &inputs,
            &eval,
            &config,
            None,
            range,
            || Ok((Some(2), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        parts.push(CombineShardFinalInput {
            fold_start: shard.fold_start,
            fold_end: shard.fold_end,
            oos_row_start: shard.oos_row_start,
            oos_row_end: shard.oos_row_end,
            securities_count: shard.securities_count,
            folds: shard.folds,
            fold_models: shard.fold_models,
            per_fold_gain: shard.per_fold_gain,
            per_fold_split: shard.per_fold_split,
            oos_raw_signals: shard.oos_raw_signals,
        });
    }
    let (_, replayed) = finalize_combine_shards(
        &mut engine,
        &inputs,
        &eval,
        &config,
        expected.factors.clone(),
        parts,
        || false,
    )
    .unwrap();
    assert_eq!(replayed.combo_hash, expected.combo_hash);
    assert_eq!(replayed.fold_models, expected.fold_models);
    assert_eq!(replayed.oos_predicted_cells, expected.oos_predicted_cells);
    assert_eq!(
        serde_json::to_vec(&replayed.eval).unwrap(),
        serde_json::to_vec(&expected.eval).unwrap()
    );
}

#[test]
fn scope_universe_empty_reference_never_falls_back_to_the_parent_in_lightgbm() {
    let (_dir, mut engine, dates) = setup();
    let (eval, mut config) = common::configs(&dates);
    let inputs = common::inputs();
    let specs = inputs.clone().map(|f| f.spec);
    config.scope_universe = Some(INDEX.into());
    config.lgbm.num_boost_round = 3;
    config.lgbm.early_stopping_rounds = 2;
    let report = run_combine(&mut engine, &inputs, &eval, &config).unwrap();
    let mut replay = |config: &CombineConfig| {
        predict_combo_signals(
            &mut engine,
            dates[80],
            dates[89],
            &INDEX.parse().unwrap(),
            Some(INDEX.parse().unwrap()),
            0,
            config.projection(),
            &specs,
            &report.fold_models,
            None,
        )
        .unwrap()
    };
    config.predict_scope = Some(PredictScope::All);
    // Only columns outside the training index are above the price floor.
    config.sample_filter = Some(serde_json::from_value(json!({"min_price":7500})).unwrap());
    let empty = replay(&config);
    assert!(!empty.is_empty() && empty.values().all(Vec::is_empty));
    config.rank_within_filtered = Some(false);
    config.signal_ema_halflife = Some(2.0);
    config.sample_filter = Some(serde_json::from_value(json!({"min_price":2000})).unwrap());
    let all = replay(&config);
    config.predict_scope = Some(PredictScope::Filtered);
    let filtered = replay(&config);
    for (date, row) in filtered {
        assert_eq!(all[&date].len(), 100);
        assert!(!row.is_empty() && row.len() < 70);
        // EMA is comparable only for names present since the first model day.
        let stable: Vec<_> = row
            .iter()
            .filter(|(id, _)| (stock(50)..=stock(69)).contains(id))
            .collect();
        assert_eq!(stable.len(), 20);
        for &(id, score) in stable {
            let parent = all[&date].iter().find(|(s, _)| *s == id).unwrap().1;
            assert_eq!(score.to_bits(), parent.to_bits());
        }
    }
}
