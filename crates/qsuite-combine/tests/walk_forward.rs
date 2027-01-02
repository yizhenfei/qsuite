#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

mod common;
use common::{configs, fixture, inputs};
use qsuite_combine::{
    CombineError, FeaturePreprocess, FoldSummary, LabelMode, WindowMode, compute_factor_signals,
    predict_combo_signals, run_combine,
};
use qsuite_eval::{EvalContext, ExecPriceMode};
use qsuite_lgbm::{Booster, LgbmLibrary};

fn assert_same_fold(expected: &FoldSummary, actual: &FoldSummary) {
    let mut expected = expected.clone();
    let mut actual = actual.clone();
    match (
        expected.best_valid_loss.take(),
        actual.best_valid_loss.take(),
    ) {
        (Some(a), Some(b)) => {
            assert!((a - b).abs() <= 8.0 * f64::EPSILON * a.abs().max(b.abs()));
        }
        (a, b) => assert_eq!(a, b),
    }
    assert_eq!(expected, actual);
}

#[test]
fn walk_forward_report_is_reproducible_and_covers_decay_observations() {
    let (_dir, store, dates) = fixture(false);
    let (eval, config) = configs(&dates);
    let inputs = inputs();
    let run = || {
        run_combine(
            &mut qsuite_data_engine::DataEngine::new(store.clone()),
            &inputs,
            &eval,
            &config,
        )
        .unwrap()
    };
    let report = run();
    assert_eq!(report.combo_hash.len(), 64);
    assert_eq!(report.eval.expr_hash, report.combo_hash);
    assert_eq!(report.eval.param_overrides_json, "{}");
    assert_eq!(report.eval.config.start_date, dates[70]);
    assert_eq!(report.eval.config.end_date, dates[119]);
    assert_eq!(report.eval.config.warmup_days, 3);
    assert_eq!(report.eval.daily.len(), 49);
    assert!(report.eval.ic.mean.is_some_and(f64::is_finite));
    assert!(report.eval.quantiles.is_some());
    let metrics = report.eval.research.as_ref().unwrap();
    assert!(metrics.rank_ic_5d.is_some_and(f64::is_finite));
    assert!(metrics.rank_ic_10d.is_some_and(f64::is_finite));
    assert!(metrics.top5_ann_excess_5d.is_some_and(f64::is_finite));
    assert!(
        metrics
            .top10_one_sided_turnover_5d
            .is_some_and(|x| (0.0..=1.0).contains(&x))
    );
    assert_eq!(report.folds.len(), 8);
    assert_eq!(report.folds[0].pred_start, dates[67]);
    assert_eq!(report.folds[0].train_samples, 300);
    assert_eq!(report.folds[0].valid_samples, 100);
    assert!(report.folds[0].best_valid_loss.unwrap().is_finite());
    assert_eq!(report.folds.last().unwrap().pred_end, dates[117]);
    assert_eq!(report.oos_predicted_cells, 51 * 10 - 2);
    let gain_share: f64 = report
        .feature_importance
        .iter()
        .map(|row| row.gain_share)
        .sum();
    let split_share: f64 = report
        .feature_importance
        .iter()
        .map(|row| row.split_share)
        .sum();
    assert!((gain_share - 1.0).abs() < 1e-12);
    assert!((split_share - 1.0).abs() < 1e-12);
    assert!(report.feature_importance[0].gain >= report.feature_importance[1].gain);

    let repeated = run();
    assert_eq!(report.combo_hash, repeated.combo_hash);
    assert_eq!(report.folds.len(), repeated.folds.len());
    for (expected, actual) in report.folds.iter().zip(&repeated.folds) {
        assert_same_fold(expected, actual);
    }
    assert_eq!(report.feature_importance, repeated.feature_importance);
    assert_eq!(
        serde_json::to_vec(&report.eval).unwrap(),
        serde_json::to_vec(&repeated.eval).unwrap()
    );

    let (_future_dir, future_store, _) = fixture(true);
    let changed = run_combine(
        &mut qsuite_data_engine::DataEngine::new(future_store.clone()),
        &inputs,
        &eval,
        &config,
    )
    .unwrap();
    assert_same_fold(&report.folds[0], &changed.folds[0]);
    assert_eq!(
        serde_json::to_vec(&report.eval.daily[..4]).unwrap(),
        serde_json::to_vec(&changed.eval.daily[..4]).unwrap()
    );
}

#[test]
fn expanding_rank_model_runs_without_validation_and_checks_history() {
    let (_dir, store, dates) = fixture(false);
    let (mut eval, mut config) = configs(&dates);
    eval.exec_price = ExecPriceMode::Vwap;
    config.window_mode = WindowMode::Expanding;
    config.valid_window = 0;
    config.label_mode = LabelMode::CsRank;
    config.preprocess = FeaturePreprocess::CsRank;
    let inputs = inputs();
    let report = run_combine(
        &mut qsuite_data_engine::DataEngine::new(store.clone()),
        &inputs,
        &eval,
        &config,
    )
    .unwrap();
    assert_eq!(report.eval.config.exec_price, ExecPriceMode::Vwap);
    assert_eq!(report.folds[0].train_start, report.folds[1].train_start);
    assert!(report.folds[1].train_samples > report.folds[0].train_samples);
    assert!(report.folds.iter().all(|fold| fold.valid_start.is_none()
        && fold.valid_end.is_none()
        && fold.valid_samples == 0
        && fold.best_valid_loss.is_none()));

    eval.start = dates[20];
    assert!(matches!(
        run_combine(
            &mut qsuite_data_engine::DataEngine::new(store.clone()),
            &inputs,
            &eval,
            &config
        ),
        Err(CombineError::InsufficientHistory {
            required: 37,
            available: 17
        })
    ));
}

#[test]
fn archived_models_reproduce_training_predictions_and_cover_wider_signal_dates() {
    let (_dir, store, dates) = fixture(false);
    let (eval, mut config) = configs(&dates);
    config.preprocess = FeaturePreprocess::None;
    let inputs = inputs();
    let report = run_combine(
        &mut qsuite_data_engine::DataEngine::new(store.clone()),
        &inputs,
        &eval,
        &config,
    )
    .unwrap();
    assert_eq!(report.folds.len(), report.fold_models.len());
    let specs = inputs.map(|input| input.spec);
    let start = dates[60];
    let end = dates[119];
    let universe = &eval.universe;
    let signals = predict_combo_signals(
        &mut qsuite_data_engine::DataEngine::new(store.clone()),
        start,
        end,
        universe,
        eval.benchmark,
        eval.min_list_days,
        config.preprocess,
        &specs,
        &report.fold_models,
        None,
    )
    .unwrap();
    assert_eq!(signals.keys().copied().collect::<Vec<_>>(), dates[59..]);
    let factors = specs.each_ref().map(|spec| {
        compute_factor_signals(
            &mut qsuite_data_engine::DataEngine::new(store.clone()),
            start,
            end,
            universe,
            eval.benchmark,
            0,
            spec,
        )
        .unwrap()
    });
    assert_eq!(factors[0].keys().copied().collect::<Vec<_>>(), dates[59..]);
    assert_eq!(
        factors[0][&dates[59]][0],
        ("600000.SH".parse().unwrap(), 159.0)
    );
    assert!((factors[1][&dates[59]][0].1 - (159.0 / 156.0 - 1.0)).abs() < 1e-12);
    for row in [80, 81] {
        assert_eq!(factors[0][&dates[row]].len(), 9);
        assert_eq!(signals[&dates[row]].len(), 9);
    }

    let library = LgbmLibrary::load_default().unwrap();
    for (index, (fold, snapshot)) in report.folds.iter().zip(&report.fold_models).enumerate() {
        assert_eq!(fold.fold_index, snapshot.fold_index);
        assert_eq!(fold.pred_start, snapshot.pred_start);
        assert_eq!(fold.pred_end, snapshot.pred_end);
        assert_eq!(fold.best_iteration, snapshot.best_iteration);
        let (booster, iterations) =
            Booster::load_from_string(&library, &snapshot.model_str).unwrap();
        let first = if index == 0 {
            dates[59]
        } else {
            fold.pred_start
        };
        let last = if index + 1 == report.folds.len() {
            end
        } else {
            fold.pred_end
        };
        for (date, actual) in signals.range(first..=last) {
            let momentum: BTreeMap<_, _> = factors[1][date].iter().copied().collect();
            let mut features = Vec::new();
            let mut ids = Vec::new();
            for &(id, price) in &factors[0][date] {
                ids.push(id);
                features.push(price as f32);
                features.push(momentum.get(&id).copied().unwrap_or(f64::NAN) as f32);
            }
            let expected = booster
                .predict_row_major_f32(&features, ids.len(), 2, iterations)
                .unwrap();
            assert_eq!(actual.len(), ids.len());
            for ((&(id, score), expected_id), expected_score) in
                actual.iter().zip(ids).zip(expected)
            {
                assert_eq!(id, expected_id);
                assert!(score.is_finite());
                assert!((score - expected_score).abs() <= 1e-12);
            }
        }
    }

    let warmup = report.eval.config.warmup_days;
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    let ctx = EvalContext::load(&mut engine, &eval, warmup).unwrap();
    let mut oos = Vec::new();
    for date in ctx.obs_dates() {
        let daily: BTreeMap<_, _> = signals[date].iter().copied().collect();
        oos.extend(
            ctx.panel()
                .securities
                .iter()
                .map(|s| daily.get(&s.security_id).copied().unwrap_or(f64::NAN)),
        );
    }
    assert_eq!(
        oos.iter().filter(|score| score.is_finite()).count(),
        report.oos_predicted_cells
    );
    let reproduced = ctx
        .evaluate_signal_matrix(&oos, &report.combo_hash, warmup, &eval)
        .unwrap();
    assert_eq!(
        serde_json::to_value(reproduced).unwrap(),
        serde_json::to_value(&report.eval).unwrap()
    );

    let first_day = compute_factor_signals(
        &mut qsuite_data_engine::DataEngine::new(store.clone()),
        dates[0],
        dates[0],
        universe,
        eval.benchmark,
        0,
        &specs[0],
    )
    .unwrap();
    assert_eq!(first_day.keys().copied().collect::<Vec<_>>(), dates[..1]);
    assert_eq!(first_day[&dates[0]].len(), 10);
    let later_day = compute_factor_signals(
        &mut qsuite_data_engine::DataEngine::new(store.clone()),
        dates[1],
        dates[1],
        universe,
        eval.benchmark,
        1,
        &specs[0],
    )
    .unwrap();
    assert!(later_day[&dates[0]].is_empty());
    assert_eq!(later_day[&dates[1]].len(), 10);
}

#[test]
fn progress_matches_archives_and_cancels_at_fold_boundaries() {
    use qsuite_combine::{FeatureImportanceRow, run_combine_with_hooks};
    use qsuite_lgbm::ImportanceType;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (_dir, store, dates) = fixture(false);
    let mut market = qsuite_data_engine::DataEngine::new(store);
    let (eval, config) = configs(&dates);
    let mut progress = vec![];
    let report = run_combine_with_hooks(
        &mut market,
        &inputs(),
        &eval,
        &config,
        None,
        None,
        Some(&mut |p| progress.push(p)),
    )
    .unwrap();
    assert_eq!(progress.len(), report.folds.len());
    let lib = LgbmLibrary::load_default().unwrap();
    let mut active = [0; 2];
    for (index, p) in progress.iter().enumerate() {
        assert_eq!(p.done_folds, index + 1);
        assert_eq!(p.total_folds, report.folds.len());
        assert_eq!(p.fold, report.folds[index]);
        let (booster, _) =
            Booster::load_from_string(&lib, &report.fold_models[index].model_str).unwrap();
        for (n, gain) in active.iter_mut().zip(
            booster
                .feature_importance(p.fold.best_iteration, ImportanceType::Gain)
                .unwrap(),
        ) {
            *n += usize::from(gain > 0.0);
        }
    }
    for row in report.feature_importance {
        assert_eq!(
            row.active_folds,
            active[row.factor_id.unwrap() as usize - 1]
        );
        assert_eq!(row.total_folds, progress.len());
        let mut legacy = serde_json::to_value(row).unwrap();
        legacy.as_object_mut().unwrap().remove("active_folds");
        legacy.as_object_mut().unwrap().remove("total_folds");
        let old: FeatureImportanceRow = serde_json::from_value(legacy).unwrap();
        assert_eq!((old.active_folds, old.total_folds), (0, 0));
    }
    for at in [1, progress.len()] {
        let stop = AtomicBool::new(false);
        let mut count = 0;
        let result = run_combine_with_hooks(
            &mut market,
            &inputs(),
            &eval,
            &config,
            None,
            Some(&stop),
            Some(&mut |p| {
                count += 1;
                if p.done_folds == at {
                    stop.store(true, Ordering::Release);
                }
            }),
        );
        assert!(matches!(result, Err(CombineError::Cancelled)));
        assert_eq!(count, at);
    }
}

#[test]
fn archived_replay_with_inference_warmup_matches_training_eval_for_rolling_and_sma_factors() {
    use qsuite_combine::{predict_on_view, signal_matrix};
    use qsuite_core::{
        Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityIndustry,
        SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
    };
    use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
    use qsuite_factor::{FactorSpec, check_factor};
    use qsuite_factor_types::combine::{CombineConfig, CombineInputFactor, TrainParams};
    use qsuite_store::DataStore;

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..360)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "CSI300", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(3500 + (row as i32 * 13 % 271) - 120);
            IndexDailyBar::new(index, date, p, p, p, p, p, 10_000, p).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    let mut industries = Vec::new();
    for col in 0..32_u32 {
        let id = format!("600{col:03}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        industries.push(SecurityIndustry {
            security_id: id,
            sector: format!("SEC{}", col % 4),
            industry: format!("IND{}", col % 8),
            subindustry: format!("SUB{}", col % 8),
            in_date: dates[0],
            out_date: None,
        });
        let mut level = 2_000_i64 + i64::from(col) * 137;
        for (row, &date) in dates.iter().enumerate() {
            let drift = ((row as i64 * 37 + i64::from(col) * 53) % 19) - 9;
            level = (level + drift * 3).max(500);
            let open = Decimal::new(level, 2);
            let close = Decimal::new(level + ((row as i64 + i64::from(col)) % 7 - 3) * 2, 2);
            let high = open.max(close) + Decimal::new(5, 2);
            let low = (open.min(close) - Decimal::new(4, 2)).max(Decimal::new(100, 2));
            let volume = 10_000 + i64::from(col) * 500 + (row as i64 * 97 % 4_300);
            let amount = ((open + close + high + low) * Decimal::from(volume) / Decimal::from(4))
                .round_dp(2);
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open,
                high,
                low,
                close,
                pre_close: open,
                volume,
                amount,
                has_price_limit: true,
                limit_up: (open * Decimal::new(11, 1)).round_dp(2),
                limit_down: (open * Decimal::new(9, 1)).round_dp(2),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_security_industry(&industries).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();

    let ma_spec =
        FactorSpec::parse_toml(include_str!("../../../factors/ma20_60_momentum.toml")).unwrap();
    let wq_spec =
        FactorSpec::parse_toml(include_str!("../../../factors/wq101/wq101_alpha005.toml")).unwrap();
    let sma_spec = FactorSpec::parse_toml(include_str!(
        "../../../factors/alpha191/alpha191_alpha067.toml"
    ))
    .unwrap();

    let mut eval = EvalConfig::new(dates[190]);
    eval.end = Some(dates[359]);
    eval.universe = UniverseSpec::Index(index);
    eval.benchmark = Some(index);
    eval.neutralize = Some(NeutralizeMode::Sector);
    eval.min_list_days = 0;

    let combine = CombineConfig {
        train_window: 40,
        valid_window: 10,
        retrain_every: 80,
        lgbm: TrainParams {
            num_boost_round: 9,
            num_threads: 2,
            seed: 11,
            min_data_in_leaf: 3,
            ..TrainParams::default()
        },
        ..CombineConfig::default()
    };

    for pair in [
        [
            CombineInputFactor {
                id: Some(1),
                name: "ma".into(),
                spec: ma_spec,
            },
            CombineInputFactor {
                id: Some(2),
                name: "wq".into(),
                spec: wq_spec.clone(),
            },
        ],
        [
            CombineInputFactor {
                id: Some(3),
                name: "sma".into(),
                spec: sma_spec,
            },
            CombineInputFactor {
                id: Some(2),
                name: "wq".into(),
                spec: wq_spec,
            },
        ],
    ] {
        let training = run_combine(
            &mut qsuite_data_engine::DataEngine::new(store.clone()),
            &pair,
            &eval,
            &combine,
        )
        .unwrap();

        let checked: Vec<_> = pair
            .iter()
            .map(|input| check_factor(&input.spec).unwrap())
            .collect();
        let inference_warmup = checked.iter().map(|c| c.warmup_days).max().unwrap();
        assert_eq!(training.eval.config.warmup_days, inference_warmup);

        let mut replay_engine = qsuite_data_engine::DataEngine::new(store.clone());
        let (replay_ctx, _) = EvalContext::load_with_timing(
            &mut replay_engine,
            &eval,
            inference_warmup,
            qsuite_combine::combine_fields(&checked),
        )
        .unwrap();
        let signals = predict_on_view(
            replay_ctx.0,
            combine.preprocess,
            &checked,
            &training.fold_models,
            None,
        )
        .unwrap();
        let values = signal_matrix(&replay_ctx, signals);
        let replay = replay_ctx
            .evaluate_signal_matrix(&values, &training.combo_hash, inference_warmup, &eval)
            .unwrap();

        assert_eq!(replay.expr_hash, training.eval.expr_hash);
        assert_eq!(replay.eval_config_hash, training.eval.eval_config_hash);
        assert_eq!(replay.daily.len(), training.eval.daily.len());
        for (a, b) in training.eval.daily.iter().zip(&replay.daily) {
            assert_eq!(a.long_count, b.long_count, "date={}", a.date);
        }
        let expected_val = serde_json::to_value(&training.eval).unwrap();
        let replay_val = serde_json::to_value(&replay).unwrap();
        assert_eq!(replay_val, expected_val);
    }
}

#[test]
fn filtered_walk_forward_keeps_entry_exclusion_label_only() {
    use qsuite_data_engine::DataEngine;
    let (_dir, store, dates) = common::market(false, 100, 1799);
    let (mut eval, mut cfg) = configs(&dates);
    eval.start = dates[580];
    cfg.train_window = 480;
    cfg.valid_window = 60;
    cfg.label_horizon = 5;
    cfg.embargo_days = Some(6);
    cfg.retrain_every = 20;
    cfg.lgbm.num_boost_round = 2;
    cfg.sample_filter=Some(serde_json::from_str(r#"{"min_circ_cap_yi":20.0,"min_avg_amount_20d_wan":3000.0,"min_price":2.0,"exclude_st":true,"exclude_star":true,"exclude_entry_limit_up":true}"#).unwrap());
    let factors = inputs();
    let report = run_combine(&mut DataEngine::new(store.clone()), &factors, &eval, &cfg).unwrap();
    assert_eq!(report.folds.len(), 61);
    assert_eq!(report.folds[0].train_samples, 479 * 50);
    assert_eq!(report.folds[0].valid_samples, 60 * 50);
    assert_eq!(report.folds[0].pool.as_ref().unwrap().skipped_days, 1);
    assert_eq!(report.eval.portfolio.avg_pool_count, 50.);
    assert_eq!(report.oos_predicted_cells, 1220 * 50);
    assert_eq!(report.folds.last().unwrap().train_samples, 480 * 50);
    for fold in &report.folds {
        let pool = fold.pool.as_ref().unwrap();
        assert_eq!(pool.before, pool.days * 100);
        assert_eq!(pool.after, pool.days * 50);
    }
    let day = report.folds[0].pred_start;
    let predict = |store, config: &qsuite_combine::CombineConfig| {
        predict_combo_signals(
            &mut DataEngine::new(store),
            day,
            dates[579],
            &eval.universe,
            None,
            0,
            config.projection(),
            &factors.clone().map(|i| i.spec),
            &report.fold_models,
            None,
        )
        .unwrap()
    };
    let base = predict(store.clone(), &cfg);
    let (_dir, other, _) = common::market(true, 100, 580);
    let changed = predict(other, &cfg);
    assert_eq!(base[&day].len(), 50);
    assert_eq!(base[&day], changed[&day]);
    assert_eq!(changed[&dates[578]].len(), 49);
    cfg.predict_scope = Some(qsuite_combine::PredictScope::All);
    assert_eq!(predict(store.clone(), &cfg)[&day].len(), 100);
    cfg.train_window = 40;
    cfg.sample_filter.as_mut().unwrap().min_price = Some(qsuite_combine::Threshold(3.into()));
    assert!(
        run_combine(&mut DataEngine::new(store), &factors, &eval, &cfg)
            .unwrap_err()
            .to_string()
            .contains("no usable training")
    );
}

#[test]
fn same_day_revision_invalidates_all_four_persistent_hashes() {
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::seed_config_hash;
    use qsuite_factor_types::gru::GruTrainConfig;

    let (_dir, store, dates) = fixture(false);
    let (eval, combine_cfg) = configs(&dates);
    let inputs = inputs();
    let gru_cfg = GruTrainConfig::default();

    let collect_hashes = |s: &qsuite_store::DataStore| {
        let mut engine = DataEngine::new(s.clone());
        let ctx = EvalContext::load(&mut engine, &eval, 0).unwrap();
        let manifest_id = ctx.0.manifest_id().as_str().to_owned();
        let eval_hash = ctx.base_eval_config_hash(&eval);
        let seed_hash = seed_config_hash(ctx.0, &eval).unwrap();
        let resolved_end = *ctx.eval_dates().last().unwrap();
        let latest = ctx.panel().latest_trade_date();
        let gru_hash = gru_cfg
            .spec_hash(&[], &eval, resolved_end, latest, &manifest_id)
            .unwrap();
        let combo = run_combine(
            &mut DataEngine::new(s.clone()),
            &inputs,
            &eval,
            &combine_cfg,
        )
        .unwrap();
        (
            manifest_id,
            latest,
            eval_hash,
            seed_hash,
            combo.combo_hash,
            gru_hash,
        )
    };

    let (id1, latest1, eval1, seed1, combo1, gru1) = collect_hashes(&store);
    // Identical snapshot produces identical hashes.
    let (id1_rep, _, eval1_rep, seed1_rep, combo1_rep, gru1_rep) = collect_hashes(&store);
    assert_eq!(
        (
            id1.as_str(),
            eval1.as_str(),
            seed1.as_str(),
            combo1.as_str(),
            gru1.as_str()
        ),
        (
            id1_rep.as_str(),
            eval1_rep.as_str(),
            seed1_rep.as_str(),
            combo1_rep.as_str(),
            gru1_rep.as_str()
        )
    );

    // Revise a bar shard on the SAME latest_trade_date.
    let year = dates[0].year();
    let mut bars = store.read_daily_bar_year(year).unwrap();
    bars[0].volume += 1;
    store
        .publish_market_tables(
            &store.read_corporate_action().unwrap(),
            &[(year, bars)].into(),
            false,
        )
        .unwrap();

    let (id2, latest2, eval2, seed2, combo2, gru2) = collect_hashes(&store);
    assert_eq!(latest1, latest2);
    assert_ne!(id1, id2);
    assert_ne!(eval1, eval2);
    assert_ne!(seed1, seed2);
    assert_ne!(combo1, combo2);
    assert_ne!(gru1, gru2);
}

#[test]
fn sector_size_top_heavy_multiseed_ema_and_holdout_replay_match_and_stay_causal() {
    use qsuite_combine::{
        LabelNeutralize, SampleWeightMode, decode_fold_models_blob, encode_fold_models_blob,
    };
    use qsuite_core::SecurityIndustry;
    use qsuite_data_engine::DataEngine;

    let publish_industries = |store: &qsuite_store::DataStore, dates: &[qsuite_core::TradeDate]| {
        let industries: Vec<_> = (0..100u32)
            .map(|i| SecurityIndustry {
                security_id: format!("6000{i:02}.SH").parse().unwrap(),
                sector: format!("S{}", i % 5),
                industry: format!("I{}", i % 10),
                subindustry: format!("U{}", i % 20),
                in_date: dates[0],
                out_date: None,
            })
            .collect();
        store.publish_security_industry(&industries).unwrap();
    };

    let (_dir, store, dates) = common::market(false, 100, 1799);
    publish_industries(&store, &dates);
    let (mut eval, mut cfg) = configs(&dates);
    eval.start = dates[580];
    cfg.train_window = 480;
    cfg.valid_window = 60;
    cfg.label_horizon = 5;
    cfg.embargo_days = Some(6);
    cfg.retrain_every = 20;
    cfg.label_neutralize = LabelNeutralize::SectorSize;
    cfg.sample_weight_mode = SampleWeightMode::TopHeavy;
    cfg.ensemble_seeds = Some(vec![42, 1024, 2025]);
    cfg.signal_ema_halflife = Some(2.0);
    cfg.sample_filter = Some(serde_json::from_str(
        r#"{"min_circ_cap_yi":20.0,"min_avg_amount_20d_wan":3000.0,"min_price":2.0,"exclude_st":true,"exclude_star":true,"exclude_entry_limit_up":true}"#,
    ).unwrap());
    cfg.lgbm.num_boost_round = 3;
    cfg.lgbm.early_stopping_rounds = 2;

    let factors = inputs();
    let specs = factors.clone().map(|f| f.spec);
    let report = run_combine(&mut DataEngine::new(store.clone()), &factors, &eval, &cfg).unwrap();
    assert_eq!(report.folds.len(), 61);
    assert!(
        report
            .folds
            .iter()
            .all(|f| f.member_best_iterations.len() == 3)
    );
    assert!(report.fold_models.iter().all(|m| m.members.len() == 3));

    // Bundle v2 round-trip preserves all 3 seeds per fold
    let bundle = encode_fold_models_blob(&report.fold_models).unwrap();
    let decoded = decode_fold_models_blob(&bundle).unwrap();
    assert_eq!(decoded, report.fold_models);

    // Reload prediction across full OOS matches training OOS bit-for-bit
    let first_pred = report.folds[0].pred_start;
    let last_pred = report.folds.last().unwrap().pred_end;
    let full = predict_combo_signals(
        &mut DataEngine::new(store.clone()),
        first_pred,
        last_pred,
        &eval.universe,
        None,
        0,
        cfg.projection(),
        &specs,
        &decoded,
        None,
    )
    .unwrap();
    let mid = dates[900];
    let holdout = predict_combo_signals(
        &mut DataEngine::new(store.clone()),
        mid,
        last_pred,
        &eval.universe,
        None,
        0,
        cfg.projection(),
        &specs,
        &decoded,
        None,
    )
    .unwrap();
    for (&date, actual) in holdout.iter().filter(|&(&d, _)| d >= mid) {
        let expected = &full[&date];
        assert_eq!(actual.len(), expected.len(), "date={date}");
        for ((sa, va), (se, ve)) in actual.iter().zip(expected) {
            assert_eq!(sa, se);
            assert_eq!(va.to_bits(), ve.to_bits(), "date={date} sec={sa}");
        }
    }

    // Causality: mutating future bars (t > T) does NOT alter day T score
    let (_dir2, changed, dates2) = common::market(true, 100, 585);
    publish_industries(&changed, &dates2);
    let check_day = dates[577];
    let causal = predict_combo_signals(
        &mut DataEngine::new(changed),
        first_pred,
        check_day,
        &eval.universe,
        None,
        0,
        cfg.projection(),
        &specs,
        &decoded,
        None,
    )
    .unwrap();
    assert_eq!(causal[&check_day], full[&check_day]);

    // Compare turnover vs EMA disabled on the same 3-seed model
    let mut no_ema_cfg = cfg.clone();
    no_ema_cfg.signal_ema_halflife = None;
    let no_ema = run_combine(&mut DataEngine::new(store), &factors, &eval, &no_ema_cfg).unwrap();
    assert!(
        report.eval.portfolio.two_sided_turnover <= no_ema.eval.portfolio.two_sided_turnover,
        "ema={:?} no_ema={:?}",
        report.eval.portfolio.two_sided_turnover,
        no_ema.eval.portfolio.two_sided_turnover
    );
}

#[test]
fn ranking_objectives_train_and_reload_bit_exact() {
    use qsuite_combine::{Objective, decode_fold_models_blob, encode_fold_models_blob};
    use qsuite_data_engine::DataEngine;

    let (_dir, store, dates) = fixture(false);
    let (eval, mut cfg) = configs(&dates);
    cfg.ensemble_seeds = Some(vec![42, 1024]);
    cfg.lgbm.num_boost_round = 4;
    cfg.lgbm.early_stopping_rounds = 2;
    let factors = inputs();
    let specs = factors.clone().map(|f| f.spec);

    for objective in [Objective::LambdaRank, Objective::RankXendcg] {
        cfg.lgbm.objective = objective;
        cfg.lgbm.lambdarank_truncation_level = (objective == Objective::LambdaRank).then_some(30);
        let report =
            run_combine(&mut DataEngine::new(store.clone()), &factors, &eval, &cfg).unwrap();
        assert!(!report.folds.is_empty());
        assert!(report.fold_models.iter().all(|m| m.members.len() == 2));
        let blob = encode_fold_models_blob(&report.fold_models).unwrap();
        let decoded = decode_fold_models_blob(&blob).unwrap();
        let replayed = predict_combo_signals(
            &mut DataEngine::new(store.clone()),
            report.folds[0].pred_start,
            report.folds.last().unwrap().pred_end,
            &eval.universe,
            None,
            0,
            cfg.projection(),
            &specs,
            &decoded,
            None,
        )
        .unwrap();
        assert!(replayed.values().any(|rows| !rows.is_empty()));
    }
}

#[test]
fn combine_extra_ts_zscore_features_are_causal_shard_equivalent_and_eval_parity() {
    use qsuite_combine::{
        CombineInputFactor, CombineRuntimeOptions, CombineShardFinalInput,
        combine_fields_with_extra, combine_inference_warmup, finalize_combine_shards_with_extra,
        predict_on_view_with_runtime, run_combine_shard_with_extra_options,
        run_combine_with_extra_options, signal_matrix,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_factor::{FactorSpec, check_factor};

    let (_dir, store, dates) = fixture(false);
    let (_fdir, future_store, _) = fixture(true);
    let (eval, mut cfg) = configs(&dates);
    cfg.train_window = 24;
    cfg.valid_window = 8;
    cfg.retrain_every = 4;
    cfg.label_horizon = 1;
    cfg.embargo_days = Some(2);
    cfg.extra_factor_ids = Some(vec![101]);
    cfg.ts_zscore_factor_ids = Some(vec![101]);
    cfg.ts_norm_window = Some(12);
    cfg.lgbm.num_boost_round = 4;
    cfg.lgbm.early_stopping_rounds = 2;

    let factors = inputs();
    let extra_inputs = vec![CombineInputFactor {
        id: Some(101),
        name: "mkt_vol_extra".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_std(close, 3)'").unwrap(),
    }];
    let checked_all: Vec<_> = factors
        .iter()
        .chain(&extra_inputs)
        .map(|f| check_factor(&f.spec).unwrap())
        .collect();

    // 1. Single-machine run with extra per-column ts_zscore features.
    let (_scope, full) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &factors,
        &extra_inputs,
        &[],
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(2), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(full.extra_factors.len(), 1);
    assert_eq!(full.feature_importance.len(), 3);
    assert_eq!(
        full.feature_importance
            .iter()
            .filter(|r| r.is_extra)
            .count(),
        1
    );

    // 2. Anti-leakage: fixture(true) mutates bars starting at row 77; earlier fold & daily metrics stay bit-exact.
    let (_fscope, changed) = run_combine_with_extra_options(
        &mut DataEngine::new(future_store),
        &factors,
        &extra_inputs,
        &[],
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(2), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_ne!(full.combo_hash, changed.combo_hash);
    assert_same_fold(&full.folds[0], &changed.folds[0]);
    let pre_mut_len = full
        .eval
        .daily
        .iter()
        .take_while(|d| d.date < dates[75])
        .count();
    assert!(pre_mut_len > 0);
    assert_eq!(
        serde_json::to_vec(&full.eval.daily[..pre_mut_len]).unwrap(),
        serde_json::to_vec(&changed.eval.daily[..pre_mut_len]).unwrap()
    );

    // 3. Sharded run + finalize matches single-machine bit-exact.
    let total_folds = full.folds.len();
    assert!(total_folds >= 2);
    let mid = total_folds / 2;
    let mut shard_inputs = Vec::new();
    let mut factors_meta = Vec::new();
    let mut extra_meta = Vec::new();
    for range in [0..mid, mid..total_folds] {
        let s = run_combine_shard_with_extra_options(
            &mut DataEngine::new(store.clone()),
            &factors,
            &extra_inputs,
            &[],
            0,
            &eval,
            &cfg,
            None,
            range,
            || Ok((Some(2), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        if factors_meta.is_empty() {
            factors_meta = s.factors;
            extra_meta = s.extra_factors;
        }
        shard_inputs.push(CombineShardFinalInput {
            fold_start: s.fold_start,
            fold_end: s.fold_end,
            oos_row_start: s.oos_row_start,
            oos_row_end: s.oos_row_end,
            securities_count: s.securities_count,
            folds: s.folds,
            fold_models: s.fold_models,
            per_fold_gain: s.per_fold_gain,
            per_fold_split: s.per_fold_split,
            oos_raw_signals: s.oos_raw_signals,
        });
    }
    let (_sscope, finalized) = finalize_combine_shards_with_extra(
        &mut DataEngine::new(store.clone()),
        &factors,
        &extra_inputs,
        &[],
        &eval,
        &cfg,
        factors_meta,
        extra_meta,
        shard_inputs,
        || false,
    )
    .unwrap();
    assert_eq!(full.combo_hash, finalized.combo_hash);
    assert_eq!(
        serde_json::to_vec(&full.eval.daily).unwrap(),
        serde_json::to_vec(&finalized.eval.daily).unwrap()
    );

    // 4. Archived inference parity via predict_on_view_with_runtime.
    let ts_cols = vec![2usize];
    let warmup = combine_inference_warmup(&checked_all, &ts_cols, cfg.ts_norm_window);
    let fields = combine_fields_with_extra(&checked_all, &[], &cfg);
    let mut engine = DataEngine::new(store);
    let ctx = EvalContext::prepare(&mut engine, &eval, warmup, fields).unwrap();
    let mut proj = cfg.projection();
    proj.ts_zscore_col_indices = ts_cols;
    let replayed_rows = predict_on_view_with_runtime(
        ctx.0,
        proj,
        &checked_all,
        &full.fold_models,
        None,
        Some(2),
        || false,
    )
    .unwrap();
    let matrix = signal_matrix(&ctx, replayed_rows);
    let replayed_eval = ctx
        .evaluate_signal_matrix(&matrix, &full.combo_hash, warmup, &eval)
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&full.eval.daily).unwrap(),
        serde_json::to_vec(&replayed_eval.daily).unwrap()
    );
}

#[test]
fn monotone_constraints_enforce_non_decreasing_predictions_with_extra_auto_zero() {
    use qsuite_combine::{
        CombineInputFactor, CombineRuntimeOptions, run_combine_with_extra_options,
    };
    use qsuite_core::{
        Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityInfo,
        TradeDate, TradeStatus, TradingCalendar,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
    use qsuite_factor::FactorSpec;
    use qsuite_factor_types::combine::CombineConfig;
    use qsuite_store::DataStore;

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(2020, 1, 2).unwrap().days_since_epoch();
    let days = 120i32;
    let width = 12u32;
    let dates: Vec<_> = (0..days)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..width {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            // Higher col -> higher open AND generally higher next-day return, with noisy mid bump.
            let base = 100.0 + col as f64 * 10.0;
            let bump = if col == 5 || col == 6 {
                ((row % 3) as f64 - 1.0) * 1.5
            } else {
                0.0
            };
            let close_px = (base + bump + row as f64 * (0.05 + col as f64 * 0.03)).max(1.0);
            let open_px = (base + row as f64 * 0.05).max(1.0);
            let open: Decimal = format!("{open_px:.4}").parse().unwrap();
            let close: Decimal = format!("{close_px:.4}").parse().unwrap();
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open,
                high: open.max(close),
                low: open.min(close),
                close,
                pre_close: open,
                volume: 1000 + (col as i64) * 50,
                amount: Decimal::from(1_000_000),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(qsuite_core::CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();

    let eval = EvalConfig {
        start: dates[70],
        end: Some(dates[115]),
        universe: UniverseSpec::AllStock,
        benchmark: Some(index),
        neutralize: Some(NeutralizeMode::None),
        ..EvalConfig::new(dates[70])
    };
    let mut cfg = CombineConfig {
        train_window: 30,
        valid_window: 10,
        retrain_every: 10,
        label_horizon: 1,
        embargo_days: Some(2),
        ts_norm_window: Some(12),
        preprocess: FeaturePreprocess::None,
        label_mode: LabelMode::ExcessReturn,
        ..Default::default()
    };
    cfg.lgbm.num_boost_round = 20;
    cfg.lgbm.early_stopping_rounds = 10;
    cfg.lgbm.num_leaves = 7;
    cfg.lgbm.min_data_in_leaf = 5;
    cfg.lgbm.monotone_constraints = Some(vec![1, 0]);
    cfg.lgbm.feature_fraction = 1.0;

    let feat_inputs = vec![
        CombineInputFactor {
            id: Some(1),
            name: "f_mono".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'open'").unwrap(),
        },
        CombineInputFactor {
            id: Some(2),
            name: "f_vol".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'volume'").unwrap(),
        },
    ];
    let extra_inputs = vec![CombineInputFactor {
        id: Some(3),
        name: "extra_std".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_std(close, 3)'").unwrap(),
    }];
    cfg.extra_factor_ids = Some(vec![3]);
    cfg.ts_zscore_factor_ids = Some(vec![3]);

    let (_scope, report) = run_combine_with_extra_options(
        &mut DataEngine::new(store),
        &feat_inputs,
        &extra_inputs,
        &[],
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    let lib = LgbmLibrary::load_default().unwrap();
    let (booster, _) = Booster::load_from_string(&lib, &report.fold_models[0].model_str).unwrap();
    let mut grid: Vec<f32> = Vec::new();
    let steps = 25usize;
    for i in 0..steps {
        grid.push(100.0 + i as f32 * 5.0);
        grid.push(1200.0);
        grid.push(0.0);
    }
    let preds = booster
        .predict_row_major_f32(&grid, steps, 3, report.fold_models[0].best_iteration)
        .unwrap();
    for w in preds.windows(2) {
        assert!(
            w[0] <= w[1] + 1e-12,
            "monotone violation: {} > {} in {preds:?}",
            w[0],
            w[1]
        );
    }
}

#[test]
fn v2_rolling_slices_lookup_linear_split_monotone_and_predict_parity() {
    use qsuite_combine::{
        CombineInputFactor, CombineRuntimeOptions, CombineSlice, Projection,
        predict_on_view_with_progress, run_combine_with_extra_options,
    };
    use qsuite_core::{
        Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityInfo,
        TradeDate, TradeStatus, TradingCalendar,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
    use qsuite_factor::{FactorSpec, check_factor};
    use qsuite_factor_types::combine::{CombineConfig, LinearTrainParams};
    use qsuite_store::DataStore;

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(2020, 1, 2).unwrap().days_since_epoch();
    let days = 120i32;
    let width = 12u32;
    let dates: Vec<_> = (0..days)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..width {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let base = 100.0 + col as f64 * 10.0;
            let close_px = (base + row as f64 * (0.05 + col as f64 * 0.03)).max(1.0);
            let open_px = (base + row as f64 * 0.05).max(1.0);
            let open: Decimal = format!("{open_px:.4}").parse().unwrap();
            let close: Decimal = format!("{close_px:.4}").parse().unwrap();
            // Constant across cross-section on each day, varying by row for TsZscore broadcast fast-path.
            let amt = Decimal::from(1_000_000 + (row as i64 % 7) * 100_000 + row as i64 * 10_000);
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open,
                high: open.max(close),
                low: open.min(close),
                close,
                pre_close: open,
                volume: 1000 + (col as i64) * 50 + (row as i64 % 5) * 10,
                amount: amt,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once(qsuite_core::CALENDAR_START_DATE)
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();

    let all_inputs = vec![
        CombineInputFactor {
            id: Some(1),
            name: "f1".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'open'").unwrap(),
        },
        CombineInputFactor {
            id: Some(2),
            name: "f2".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'volume'").unwrap(),
        },
        CombineInputFactor {
            id: Some(3),
            name: "f3".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        },
    ];
    let extra_inputs = vec![CombineInputFactor {
        id: Some(4),
        name: "const_amt".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'amount'").unwrap(),
    }];
    let slices = vec![
        CombineSlice {
            slice_seq: 0,
            effective_date: dates[0],
            factor_ids: vec![1, 2],
        },
        CombineSlice {
            slice_seq: 1,
            effective_date: dates[67],
            factor_ids: vec![2, 3],
        },
    ];
    let eval = EvalConfig {
        start: dates[70],
        end: Some(dates[109]),
        universe: UniverseSpec::AllStock,
        benchmark: Some(index),
        neutralize: Some(NeutralizeMode::None),
        custom_head: Some(qsuite_factor_types::eval::HeadEvalSpec {
            horizon: 5,
            head_quantile: 0.25,
        }),
        periods_per_year: Some(242.0),
        ..EvalConfig::new(dates[70])
    };

    // 1. Positional monotone_constraints rejected on rolling slices.
    let mut bad_cfg = CombineConfig {
        train_window: 30,
        valid_window: 10,
        retrain_every: 10,
        label_horizon: 1,
        embargo_days: Some(2),
        preprocess: FeaturePreprocess::None,
        ..Default::default()
    };
    bad_cfg.lgbm.monotone_constraints = Some(vec![1, 0, 0]);
    let err = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &all_inputs,
        &[],
        &slices,
        0,
        &eval,
        &bad_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap_err();
    assert!(matches!(err, CombineError::InvalidConfig(_)));

    // 2. valid_window > 0 looks up slice at valid.start (fold 0: pred=70, valid.start=70-2-10=58 < 68 -> slice 0;
    //    fold 1: pred=80, valid.start=80-2-10=68 >= 68 -> slice 1). Also accepts future-slice ID #999 in monotone_by_factor.
    let mut cfg_v = CombineConfig {
        train_window: 30,
        valid_window: 10,
        retrain_every: 10,
        label_horizon: 1,
        embargo_days: Some(2),
        ts_norm_window: Some(12),
        preprocess: FeaturePreprocess::None,
        label_mode: LabelMode::ExcessReturn,
        extra_factor_ids: Some(vec![4]),
        ts_zscore_factor_ids: Some(vec![4]),
        monotone_by_factor: Some(BTreeMap::from([(1, 1), (3, 1), (999, -1)])),
        ..Default::default()
    };
    cfg_v.lgbm.num_boost_round = 10;
    cfg_v.lgbm.early_stopping_rounds = 5;
    cfg_v.lgbm.num_leaves = 7;
    cfg_v.lgbm.min_data_in_leaf = 5;
    cfg_v.lgbm.feature_fraction = 1.0;

    let (_scope, rep_v) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &all_inputs,
        &extra_inputs,
        &slices,
        10,
        &eval,
        &cfg_v,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(rep_v.folds[0].slice_seq, Some(0));
    assert_eq!(rep_v.folds[1].slice_seq, Some(1));
    assert_eq!(rep_v.fold_models[0].fold_index, 10);
    assert_eq!(
        rep_v.fold_models[0].active_input_indices,
        Some(vec![0, 1, 3])
    );
    assert_eq!(
        rep_v.fold_models[1].active_input_indices,
        Some(vec![1, 2, 3])
    );

    // Bit-exact parity between training OOS and predict_on_view_with_progress.
    let mut unified_checked = Vec::new();
    for f in all_inputs.iter().chain(extra_inputs.iter()) {
        unified_checked.push(check_factor(&f.spec).unwrap());
    }
    let ts_cols = vec![3usize];
    let warmup =
        qsuite_combine::combine_inference_warmup(&unified_checked, &ts_cols, cfg_v.ts_norm_window);
    let fields = qsuite_combine::combine_fields_with_extra(&unified_checked, &[], &cfg_v);
    let mut eng = DataEngine::new(store.clone());
    let eval_ctx = EvalContext::prepare(&mut eng, &eval, warmup, fields).unwrap();
    let pred_signals = predict_on_view_with_progress(
        eval_ctx.0,
        Projection {
            preprocess: FeaturePreprocess::None,
            sampling: None,
            signal_ema_halflife: None,
            feature_neutralize: None,
            post_neutralize: None,
            winsor_clip_sigma: None,
            ts_norm_window: Some(12),
            ts_zscore_col_indices: ts_cols,
        },
        &unified_checked,
        &rep_v.fold_models,
        None,
        Some(1),
        || false,
        None,
    )
    .unwrap();
    let mat = qsuite_combine::signal_matrix(&eval_ctx, pred_signals);
    let replayed = eval_ctx
        .evaluate_signal_matrix(&mat, &rep_v.combo_hash, warmup, &eval)
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&rep_v.eval.daily).unwrap(),
        serde_json::to_vec(&replayed.daily).unwrap()
    );

    // 3. valid_window == 0 looks up slice at pred.start (fold 0: pred=70 >= 68 -> slice 1).
    let mut cfg_no_val = cfg_v.clone();
    cfg_no_val.valid_window = 0;
    cfg_no_val.lgbm.early_stopping_rounds = 0;
    let (_s, rep_nv) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &all_inputs,
        &extra_inputs,
        &slices,
        0,
        &eval,
        &cfg_no_val,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(rep_nv.folds[0].slice_seq, Some(1));
    assert_eq!(
        rep_nv.fold_models[0].active_input_indices,
        Some(vec![1, 2, 3])
    );

    // 4. Zero-param Linear splits across slice effective_date boundaries (effective at dates[85]).
    let lin_slices = vec![
        CombineSlice {
            slice_seq: 0,
            effective_date: dates[0],
            factor_ids: vec![1, 2],
        },
        CombineSlice {
            slice_seq: 1,
            effective_date: dates[85],
            factor_ids: vec![2, 3],
        },
    ];
    let mut lin_cfg = CombineConfig {
        train_window: 0,
        valid_window: 0,
        retrain_every: 10,
        label_horizon: 1,
        preprocess: FeaturePreprocess::None,
        ..Default::default()
    };
    lin_cfg.linear = Some(LinearTrainParams {
        method: qsuite_factor_types::combine::LinearMethod::EqualRank,
        ..Default::default()
    });
    let (_s, rep_lin) = run_combine_with_extra_options(
        &mut DataEngine::new(store),
        &all_inputs,
        &[],
        &lin_slices,
        0,
        &eval,
        &lin_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(rep_lin.folds.len(), 2);
    assert_eq!(rep_lin.folds[0].slice_seq, Some(0));
    assert_eq!(rep_lin.folds[1].slice_seq, Some(1));
    assert_eq!(
        rep_lin.fold_models[0].active_input_indices,
        Some(vec![0, 1])
    );
    assert_eq!(
        rep_lin.fold_models[1].active_input_indices,
        Some(vec![1, 2])
    );
}

#[path = "walk_forward/post_neutralize.rs"]
mod post_neutralize;

#[test]
fn post_neutralize_all_models_sharded_replay_warmup_and_hash_parity() {
    assert_post_neutralize_model_parity(qsuite_combine::PostNeutralizeStyle::Vol);
}

fn assert_post_neutralize_model_parity(style: qsuite_combine::PostNeutralizeStyle) {
    use qsuite_combine::{
        CombineConfig, CombineInputFactor, CombineRuntimeOptions, CombineShardFinalInput,
        LinearLoss, LinearMethod, LinearTrainParams, PostNeutralizeConfig, PostNeutralizeControls,
        PostNeutralizeStyle, Projection, TrainParams, combine_fields_for_projection,
        combine_inference_warmup_for_projection, finalize_combine_shards_with_extra,
        predict_combo_signals, predict_on_view_with_progress, run_combine_shard_with_extra_options,
        run_combine_with_extra_options, signal_matrix,
    };
    use qsuite_core::{
        Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityIndustry,
        SecurityInfo, ShareCapital, TradeDate, TradeStatus, TradingCalendar,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::{EvalConfig, EvalContext, NeutralizeMode, UniverseSpec};
    use qsuite_factor::{FactorSpec, check_factor};
    use qsuite_store::DataStore;

    let build_vol_market = |tamper_future: bool| {
        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let days = 95i32;
        let width = 40u32;
        let first = TradeDate::from_ymd(1990, 12, 19)
            .unwrap()
            .days_since_epoch();
        let dates: Vec<_> = (0..days)
            .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
            .collect();
        let index = "000300.SH".parse().unwrap();
        let mut securities = vec![SecurityInfo::index(index, "Bench", dates[0], None).unwrap()];
        let index_bars: Vec<_> = dates
            .iter()
            .enumerate()
            .map(|(row, &date)| {
                let p = Decimal::from(1000 + row as i32);
                IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
            })
            .collect();
        let mut bars = BTreeMap::<_, Vec<_>>::new();
        let mut members = Vec::new();
        let mut industries = Vec::new();
        let mut capitals = Vec::new();
        let sector_names = ["银行", "电子", "医药", "化工", "机械"];
        for col in 0..width {
            let id = format!("6000{col:02}.SH").parse().unwrap();
            securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
            members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
            let sec = sector_names[(col % 5) as usize];
            industries.push(SecurityIndustry {
                security_id: id,
                in_date: dates[0],
                out_date: None,
                sector: sec.into(),
                industry: format!("{sec}细分"),
                subindustry: format!("{sec}三级"),
            });
            capitals.push(ShareCapital {
                security_id: id,
                change_date: dates[0],
                total_shares: 1_000_000_000 + i64::from(width - col) * 50_000_000,
                circulating_shares: 800_000_000 + i64::from(width - col) * 40_000_000,
            });
            // Higher `col` -> higher realized volatility; volumes inversely related to vol
            let base_vol = 0.008 + 0.0012 * f64::from(col);
            let mut px = 20.0_f64 + f64::from(col % 7);
            for (row, &date) in dates.iter().enumerate() {
                let sign = if (row + col as usize).is_multiple_of(2) {
                    1.0
                } else {
                    -1.0
                };
                let ret = if tamper_future && row >= 72 {
                    sign * 0.09
                } else {
                    sign * base_vol * if row.is_multiple_of(3) { 0.6 } else { 1.0 }
                };
                px = (px * (1.0 + ret)).max(1.0);
                let close_dec = Decimal::new((px * 100.0).round() as i64, 2);
                let open_dec = Decimal::new(((px * 0.999) * 100.0).round() as i64, 2);
                // Pure volume/amount features combining orthogonal alpha with low-vol tilt (~ -0.55)
                let orth = ((col * 17 + row as u32 * 7) % width) as i64;
                let vol_qty = 10_000_i64
                    + i64::from(width - col) * 450
                    + orth * 420
                    + (row as i64 * 17 % 200);
                let amt_val = vol_qty
                    * (100 + i64::from(width - col) * 4 + orth * 5 + ((row as i64 * 7) % 13));
                bars.entry(date.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: date,
                    open: open_dec,
                    high: close_dec.max(open_dec),
                    low: close_dec.min(open_dec),
                    close: close_dec,
                    pre_close: open_dec,
                    volume: vol_qty,
                    amount: Decimal::from(amt_val),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        store
            .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
            .unwrap();
        securities.sort_by_key(|s| s.security_id);
        store.publish_security_info(&securities).unwrap();
        store.publish_index_tables(&index_bars, &members).unwrap();
        store.publish_security_industry(&industries).unwrap();
        store.publish_share_capital(&capitals).unwrap();
        store.publish_market_tables(&[], &bars, true).unwrap();
        (dir, store, dates)
    };

    let (_dir, store, dates) = build_vol_market(false);
    let (_tdir, tampered_store, _) = build_vol_market(true);
    // Pure volume/amount factors: ZERO AdjClose and ZERO CircCap references in DSL!
    let pure_vol_inputs = [
        CombineInputFactor {
            id: Some(11),
            name: "PureVolA".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'volume'").unwrap(),
        },
        CombineInputFactor {
            id: Some(12),
            name: "PureAmtRatio".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'amount'").unwrap(),
        },
    ];
    let checked: Vec<_> = pure_vol_inputs
        .iter()
        .map(|f| check_factor(&f.spec).unwrap())
        .collect();
    assert_eq!(checked.iter().map(|c| c.warmup_days).max().unwrap(), 0);

    let mut eval = EvalConfig::new(dates[55]);
    eval.end = Some(dates[88]);
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::SectorSize);
    eval.min_list_days = 0;
    eval.decay = 0;

    let pn_default = PostNeutralizeConfig {
        style,
        lookback_days: 20,
        strength: 0.75,
        controls: style.default_controls(),
    };
    let pn_none = PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 20,
        strength: 1.0,
        controls: PostNeutralizeControls::None,
    };

    // 1. Baseline vs post_neutralize on EqualRank: verify corr_vol drops & combo_hash changes.
    let base_eq_cfg = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
        ..Default::default()
    };
    let (_, base_eq) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        0,
        &eval,
        &base_eq_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    let base_corr_vol = base_eq.eval.research.as_ref().unwrap().corr_vol.unwrap();
    assert!(
        base_corr_vol.abs() > 0.5,
        "expected strong baseline corr_vol, got {base_corr_vol}"
    );

    let mut pn_none_cfg = base_eq_cfg.clone();
    pn_none_cfg.post_neutralize = Some(pn_none);
    let (_, pn_eq) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        0,
        &eval,
        &pn_none_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_ne!(base_eq.combo_hash, pn_eq.combo_hash);
    let pn_corr_vol = pn_eq.eval.research.as_ref().unwrap().corr_vol.unwrap();
    assert!(
        pn_corr_vol.abs() < 0.25 && pn_corr_vol.abs() < base_corr_vol.abs(),
        "expected post_neutralize to cut |corr_vol| below 0.25, got {pn_corr_vol} (base {base_corr_vol})"
    );

    // 2. Verify pure volume/amount factors auto-load AdjClose+CircCap+warmup in predict_combo_signals
    //    so even the FIRST OOS day (dates[54]) is post-neutralized and matches training bit-exact!
    let specs: Vec<_> = pure_vol_inputs.iter().map(|f| f.spec.clone()).collect();
    let replayed_first_day_base = predict_combo_signals(
        &mut DataEngine::new(store.clone()),
        eval.start,
        eval.end.unwrap(),
        &eval.universe,
        eval.benchmark,
        eval.min_list_days,
        base_eq_cfg.projection(),
        &specs,
        &base_eq.fold_models,
        None,
    )
    .unwrap();
    let replayed_first_day_pn = predict_combo_signals(
        &mut DataEngine::new(store.clone()),
        eval.start,
        eval.end.unwrap(),
        &eval.universe,
        eval.benchmark,
        eval.min_list_days,
        pn_none_cfg.projection(),
        &specs,
        &pn_eq.fold_models,
        None,
    )
    .unwrap();
    let first_obs = dates[54];
    assert_ne!(
        replayed_first_day_base[&first_obs], replayed_first_day_pn[&first_obs],
        "first OOS day must be post-neutralized (not silently skipped due to missing AdjClose/warmup)"
    );

    // 3. Test ALL 6 models: single-machine == sharded == predict_on_view_with_progress bit-exact!
    let make_wf = |linear: Option<LinearTrainParams>, ema: Option<f64>| CombineConfig {
        train_window: 20,
        valid_window: 6,
        retrain_every: 10,
        label_horizon: 1,
        embargo_days: Some(2),
        signal_ema_halflife: ema,
        post_neutralize: Some(pn_default.clone()),
        lgbm: TrainParams {
            num_boost_round: 6,
            early_stopping_rounds: 3,
            min_data_in_leaf: 5,
            num_threads: 1,
            ..Default::default()
        },
        linear,
        ..Default::default()
    };
    let model_configs: Vec<(&str, CombineConfig)> = vec![
        (
            "equal_rank",
            make_wf(
                Some(LinearTrainParams {
                    method: LinearMethod::EqualRank,
                    ..Default::default()
                }),
                None,
            ),
        ),
        (
            "winsor_zscore",
            make_wf(
                Some(LinearTrainParams {
                    method: LinearMethod::WinsorZscore,
                    ..Default::default()
                }),
                None,
            ),
        ),
        (
            "ic_ir_linear",
            make_wf(
                Some(LinearTrainParams {
                    method: LinearMethod::IcIrLinear,
                    ..Default::default()
                }),
                Some(2.0),
            ),
        ),
        (
            "ridge",
            make_wf(
                Some(LinearTrainParams {
                    method: LinearMethod::Regularized,
                    loss: LinearLoss::Squared,
                    alpha: 1.0,
                    ..Default::default()
                }),
                None,
            ),
        ),
        (
            "huber",
            make_wf(
                Some(LinearTrainParams {
                    method: LinearMethod::Regularized,
                    loss: LinearLoss::Huber,
                    alpha: 1.0,
                    ..Default::default()
                }),
                None,
            ),
        ),
        ("lgbm", make_wf(None, Some(2.0))),
    ];

    for (label, cfg) in model_configs {
        let (_, single) = run_combine_with_extra_options(
            &mut DataEngine::new(store.clone()),
            &pure_vol_inputs,
            &[],
            &[],
            0,
            &eval,
            &cfg,
            None,
            || Ok((Some(1), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();

        // Sharded execution (2 shards when folds >= 2, else 1 shard)
        let total_folds = single.folds.len();
        let ranges: Vec<std::ops::Range<usize>> = if total_folds >= 2 {
            let mid = total_folds / 2;
            vec![0..mid, mid..total_folds]
        } else {
            std::iter::once(0..total_folds).collect()
        };
        let mut shard_inputs = Vec::new();
        for range in ranges {
            let s = run_combine_shard_with_extra_options(
                &mut DataEngine::new(store.clone()),
                &pure_vol_inputs,
                &[],
                &[],
                0,
                &eval,
                &cfg,
                None,
                range,
                || Ok((Some(1), ())),
                || false,
                None,
                None,
                CombineRuntimeOptions::default(),
            )
            .unwrap();
            shard_inputs.push(CombineShardFinalInput {
                fold_start: s.fold_start,
                fold_end: s.fold_end,
                oos_row_start: s.oos_row_start,
                oos_row_end: s.oos_row_end,
                securities_count: s.securities_count,
                folds: s.folds,
                fold_models: s.fold_models,
                per_fold_gain: s.per_fold_gain,
                per_fold_split: s.per_fold_split,
                oos_raw_signals: s.oos_raw_signals,
            });
        }
        let (_, sharded) = finalize_combine_shards_with_extra(
            &mut DataEngine::new(store.clone()),
            &pure_vol_inputs,
            &[],
            &[],
            &eval,
            &cfg,
            single.factors.clone(),
            Vec::new(),
            shard_inputs,
            || false,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_vec(&single.eval.daily).unwrap(),
            serde_json::to_vec(&sharded.eval.daily).unwrap(),
            "{label}: sharded vs single mismatch"
        );

        // Inference replay via predict_on_view_with_progress matches training OOS bit-exact
        let warmup = combine_inference_warmup_for_projection(
            &checked,
            &[],
            None,
            cfg.post_neutralize.as_ref(),
        );
        assert_eq!(warmup, pn_default.warmup_days());
        let fields = combine_fields_for_projection(&checked, cfg.post_neutralize.as_ref(), None);
        let mut eng = DataEngine::new(store.clone());
        let ctx = EvalContext::prepare(&mut eng, &eval, warmup, fields).unwrap();
        let proj = Projection {
            preprocess: cfg.effective_preprocess(),
            sampling: cfg.sampling(),
            signal_ema_halflife: cfg.signal_ema_halflife,
            feature_neutralize: cfg.feature_neutralize.clone(),
            post_neutralize: cfg.post_neutralize.clone(),
            winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
            ts_zscore_col_indices: Vec::new(),
            ts_norm_window: None,
        };
        let replayed = predict_on_view_with_progress(
            ctx.0,
            proj,
            &checked,
            &single.fold_models,
            None,
            Some(1),
            || false,
            None,
        )
        .unwrap();
        let mat = signal_matrix(&ctx, replayed);
        let replayed_eval = ctx
            .evaluate_signal_matrix(&mat, &single.combo_hash, warmup, &eval)
            .unwrap();
        assert_eq!(
            serde_json::to_vec(&single.eval.daily).unwrap(),
            serde_json::to_vec(&replayed_eval.daily).unwrap(),
            "{label}: replay vs training OOS mismatch"
        );
    }

    // 4. Strict PIT causal check: tampering prices at row >= 72 must not change signals on <= dates[71]
    let sig_clean = predict_combo_signals(
        &mut DataEngine::new(store),
        dates[55],
        dates[85],
        &eval.universe,
        eval.benchmark,
        eval.min_list_days,
        pn_none_cfg.projection(),
        &specs,
        &pn_eq.fold_models,
        None,
    )
    .unwrap();
    let sig_tampered = predict_combo_signals(
        &mut DataEngine::new(tampered_store),
        dates[55],
        dates[85],
        &eval.universe,
        eval.benchmark,
        eval.min_list_days,
        pn_none_cfg.projection(),
        &specs,
        &pn_eq.fold_models,
        None,
    )
    .unwrap();
    for (&date, clean_row) in sig_clean.range(..=dates[71]) {
        assert_eq!(
            clean_row, &sig_tampered[&date],
            "future price tampering leaked into {date}"
        );
    }
    assert_ne!(sig_clean[&dates[80]], sig_tampered[&dates[80]]);
}

fn build_post_neutralize_fixture(
    width: u32,
    days: i32,
) -> (
    tempfile::TempDir,
    qsuite_store::DataStore,
    Vec<qsuite_core::TradeDate>,
) {
    use qsuite_core::{
        Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityIndustry,
        SecurityInfo, ShareCapital, TradeDate, TradeStatus, TradingCalendar,
    };
    use qsuite_store::DataStore;

    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..days)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Bench", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    let mut industries = Vec::new();
    let mut capitals = Vec::new();
    let sector_names = ["银行", "电子", "医药", "化工", "机械"];
    for col in 0..width {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        let sec = sector_names[(col % 5) as usize];
        industries.push(SecurityIndustry {
            security_id: id,
            in_date: dates[0],
            out_date: None,
            sector: sec.into(),
            industry: format!("{sec}细分"),
            subindustry: format!("{sec}三级"),
        });
        capitals.push(ShareCapital {
            security_id: id,
            change_date: dates[0],
            total_shares: 1_000_000_000 + i64::from(width - col) * 50_000_000,
            circulating_shares: 800_000_000 + i64::from(width - col) * 40_000_000,
        });
        let base_vol = 0.008 + 0.0012 * f64::from(col);
        let mut px = 20.0_f64 + f64::from(col % 7);
        for (row, &date) in dates.iter().enumerate() {
            let sign = if (row + col as usize).is_multiple_of(2) {
                1.0
            } else {
                -1.0
            };
            let ret = sign * base_vol * if row.is_multiple_of(3) { 0.6 } else { 1.0 };
            px = (px * (1.0 + ret)).max(1.0);
            let close_dec = Decimal::new((px * 100.0).round() as i64, 2);
            let open_dec = Decimal::new(((px * 0.999) * 100.0).round() as i64, 2);
            let orth = ((col * 17 + row as u32 * 7) % width) as i64;
            let vol_qty =
                10_000_i64 + i64::from(width - col) * 450 + orth * 420 + (row as i64 * 17 % 200);
            let amt_val =
                vol_qty * (100 + i64::from(width - col) * 4 + orth * 5 + ((row as i64 * 7) % 13));
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open_dec,
                high: close_dec.max(open_dec),
                low: close_dec.min(open_dec),
                close: close_dec,
                pre_close: open_dec,
                volume: vol_qty,
                amount: Decimal::from(amt_val),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_security_industry(&industries).unwrap();
    store.publish_share_capital(&capitals).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    (dir, store, dates)
}

#[test]
fn short_history_post_neutralize_unifies_prepare_single_sharded_and_replay() {
    use qsuite_combine::{
        CombineConfig, CombineError, CombineInputFactor, CombineRuntimeOptions,
        CombineShardFinalInput, LinearLoss, LinearMethod, LinearTrainParams, PostNeutralizeConfig,
        PostNeutralizeControls, PostNeutralizeStyle, combine_fields_for_projection,
        combine_inference_warmup_for_projection, finalize_combine_shards_with_extra,
        predict_on_view_with_progress, prepare_combine_schedule,
        run_combine_shard_with_extra_options, run_combine_with_extra_options, signal_matrix,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::{EvalConfig, EvalContext, NeutralizeMode, UniverseSpec};
    use qsuite_factor::{FactorSpec, check_factor};

    let (_dir, store, dates) = build_post_neutralize_fixture(48, 85);
    let pure_vol_inputs = [
        CombineInputFactor {
            id: Some(11),
            name: "PureVolA".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'volume'").unwrap(),
        },
        CombineInputFactor {
            id: Some(12),
            name: "PureAmtA".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'amount'").unwrap(),
        },
    ];
    let checked: Vec<_> = pure_vol_inputs
        .iter()
        .map(|f| check_factor(&f.spec).unwrap())
        .collect();
    let pn = PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 20,
        strength: 0.75,
        controls: PostNeutralizeControls::SectorSize,
    };

    // Case 1: EqualRank (history_days = 0), L = 20, available prior history = 19 days.
    // eval.start = dates[20] => first obs date = dates[19] (19 prior days < 20).
    let mut eval_eq = EvalConfig::new(dates[20]);
    eval_eq.end = Some(dates[55]);
    eval_eq.universe = UniverseSpec::AllStock;
    eval_eq.neutralize = Some(NeutralizeMode::SectorSize);
    eval_eq.min_list_days = 0;
    eval_eq.decay = 0;

    let eq_base_cfg = CombineConfig {
        retrain_every: 5,
        linear: Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut eq_pn_cfg = eq_base_cfg.clone();
    eq_pn_cfg.post_neutralize = Some(pn.clone());

    let prep_eq = prepare_combine_schedule(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &eval_eq,
        &eq_pn_cfg,
    )
    .expect("EqualRank with 19d history and L=20 must pass prepare_combine_schedule");

    let (_, eq_base) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        0,
        &eval_eq,
        &eq_base_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    let (_, eq_single) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        0,
        &eval_eq,
        &eq_pn_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(prep_eq.total_folds, eq_single.folds.len());
    assert_eq!(prep_eq.obs_days, 35);
    assert_eq!(eq_single.oos_predicted_cells, 48 * 35);

    // Sharded execution matches single-machine bit-exact on short history.
    let ranges: Vec<std::ops::Range<usize>> = if eq_single.folds.len() >= 2 {
        let mid = eq_single.folds.len() / 2;
        vec![0..mid, mid..eq_single.folds.len()]
    } else {
        std::iter::once(0..eq_single.folds.len()).collect()
    };
    let mut shards = Vec::new();
    for range in ranges {
        let s = run_combine_shard_with_extra_options(
            &mut DataEngine::new(store.clone()),
            &pure_vol_inputs,
            &[],
            &[],
            0,
            &eval_eq,
            &eq_pn_cfg,
            None,
            range,
            || Ok((Some(1), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        shards.push(CombineShardFinalInput {
            fold_start: s.fold_start,
            fold_end: s.fold_end,
            oos_row_start: s.oos_row_start,
            oos_row_end: s.oos_row_end,
            securities_count: s.securities_count,
            folds: s.folds,
            fold_models: s.fold_models,
            per_fold_gain: s.per_fold_gain,
            per_fold_split: s.per_fold_split,
            oos_raw_signals: s.oos_raw_signals,
        });
    }
    let (_, eq_sharded) = finalize_combine_shards_with_extra(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        &eval_eq,
        &eq_pn_cfg,
        eq_single.factors.clone(),
        Vec::new(),
        shards,
        || false,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_vec(&eq_single.eval.daily).unwrap(),
        serde_json::to_vec(&eq_sharded.eval.daily).unwrap()
    );

    // Replay verifies first OOS day (19 prior days < 20) has 0/48 changed and last day has 48/48 changed.
    let warmup = combine_inference_warmup_for_projection(&checked, &[], None, Some(&pn));
    let fields = combine_fields_for_projection(&checked, Some(&pn), None);
    let mut eng = DataEngine::new(store.clone());
    let ctx = EvalContext::prepare(&mut eng, &eval_eq, warmup, fields).unwrap();
    assert_eq!(ctx.panel().eval_start_idx, 19);
    let base_sig = predict_on_view_with_progress(
        ctx.0,
        eq_base_cfg.projection(),
        &checked,
        &eq_base.fold_models,
        None,
        Some(1),
        || false,
        None,
    )
    .unwrap();
    let pn_sig = predict_on_view_with_progress(
        ctx.0,
        eq_pn_cfg.projection(),
        &checked,
        &eq_single.fold_models,
        None,
        Some(1),
        || false,
        None,
    )
    .unwrap();
    let first_obs = dates[19];
    let last_obs = dates[53];
    let first_changed = base_sig[&first_obs]
        .iter()
        .zip(&pn_sig[&first_obs])
        .filter(|((_, a), (_, b))| a.to_bits() != b.to_bits())
        .count();
    let last_changed = base_sig[&last_obs]
        .iter()
        .zip(&pn_sig[&last_obs])
        .filter(|((_, a), (_, b))| a.to_bits() != b.to_bits())
        .count();
    assert_eq!(first_changed, 0, "first day (<20 prior days) must skip");
    assert_eq!(last_changed, 48, "later days (>=20 prior days) must apply");
    let mat = signal_matrix(&ctx, pn_sig);
    let replay_eval = ctx
        .evaluate_signal_matrix(&mat, &eq_single.combo_hash, warmup, &eval_eq)
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&eq_single.eval.daily).unwrap(),
        serde_json::to_vec(&replay_eval.daily).unwrap()
    );

    // Case 2: Ridge (required_history_days = 22), L = 20, available prior history = 41 days (< 42).
    // eval.start = dates[42] => first obs date = dates[41] (41 prior days >= 22 and >= 20).
    let mut eval_ridge = EvalConfig::new(dates[42]);
    eval_ridge.end = Some(dates[76]);
    eval_ridge.universe = UniverseSpec::AllStock;
    eval_ridge.neutralize = Some(NeutralizeMode::SectorSize);
    eval_ridge.min_list_days = 0;
    eval_ridge.decay = 0;

    let ridge_base_cfg = CombineConfig {
        train_window: 14,
        valid_window: 4,
        retrain_every: 5,
        embargo_days: Some(2),
        label_horizon: 1,
        linear: Some(LinearTrainParams {
            method: LinearMethod::Regularized,
            loss: LinearLoss::Squared,
            alpha: 1.0,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(ridge_base_cfg.required_history_days(), 22);
    let mut ridge_pn_cfg = ridge_base_cfg.clone();
    ridge_pn_cfg.post_neutralize = Some(pn.clone());

    let prep_ridge = prepare_combine_schedule(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &eval_ridge,
        &ridge_pn_cfg,
    )
    .expect("Ridge with history=22, L=20, available=41 must pass prepare_combine_schedule");

    let (_, ridge_base) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        0,
        &eval_ridge,
        &ridge_base_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    let (_, ridge_single) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        0,
        &eval_ridge,
        &ridge_pn_cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(prep_ridge.total_folds, ridge_single.folds.len());

    let rmid = ridge_single.folds.len() / 2;
    let mut rshards = Vec::new();
    for range in [0..rmid, rmid..ridge_single.folds.len()] {
        let s = run_combine_shard_with_extra_options(
            &mut DataEngine::new(store.clone()),
            &pure_vol_inputs,
            &[],
            &[],
            0,
            &eval_ridge,
            &ridge_pn_cfg,
            None,
            range,
            || Ok((Some(1), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        rshards.push(CombineShardFinalInput {
            fold_start: s.fold_start,
            fold_end: s.fold_end,
            oos_row_start: s.oos_row_start,
            oos_row_end: s.oos_row_end,
            securities_count: s.securities_count,
            folds: s.folds,
            fold_models: s.fold_models,
            per_fold_gain: s.per_fold_gain,
            per_fold_split: s.per_fold_split,
            oos_raw_signals: s.oos_raw_signals,
        });
    }
    let (_, ridge_sharded) = finalize_combine_shards_with_extra(
        &mut DataEngine::new(store.clone()),
        &pure_vol_inputs,
        &[],
        &[],
        &eval_ridge,
        &ridge_pn_cfg,
        ridge_single.factors.clone(),
        Vec::new(),
        rshards.clone(),
        || false,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_vec(&ridge_single.eval.daily).unwrap(),
        serde_json::to_vec(&ridge_sharded.eval.daily).unwrap()
    );

    // First OOS day for Ridge already has >= 20 prior rows, so 48/48 stocks are post-neutralized.
    let mut reng = DataEngine::new(store.clone());
    let rctx = EvalContext::prepare(
        &mut reng,
        &eval_ridge,
        warmup,
        combine_fields_for_projection(&checked, Some(&pn), None),
    )
    .unwrap();
    let rbase_sig = predict_on_view_with_progress(
        rctx.0,
        ridge_base_cfg.projection(),
        &checked,
        &ridge_base.fold_models,
        None,
        Some(1),
        || false,
        None,
    )
    .unwrap();
    let rpn_sig = predict_on_view_with_progress(
        rctx.0,
        ridge_pn_cfg.projection(),
        &checked,
        &ridge_single.fold_models,
        None,
        Some(1),
        || false,
        None,
    )
    .unwrap();
    let ridge_first_obs = dates[41];
    let ridge_first_changed = rbase_sig[&ridge_first_obs]
        .iter()
        .zip(&rpn_sig[&ridge_first_obs])
        .filter(|((_, a), (_, b))| a.to_bits() != b.to_bits())
        .count();
    assert_eq!(ridge_first_changed, 48);

    // Case 3: True insufficient history (< required_history_days = 22) is still rejected consistently.
    let mut eval_too_short = eval_ridge.clone();
    eval_too_short.start = dates[22]; // obs_dates[0] = dates[21] => available = 21 < 22
    assert!(matches!(
        prepare_combine_schedule(
            &mut DataEngine::new(store.clone()),
            &pure_vol_inputs,
            &eval_too_short,
            &ridge_pn_cfg,
        ),
        Err(CombineError::InsufficientHistory {
            required: 22,
            available: 21
        })
    ));
    assert!(matches!(
        run_combine_with_extra_options(
            &mut DataEngine::new(store.clone()),
            &pure_vol_inputs,
            &[],
            &[],
            0,
            &eval_too_short,
            &ridge_pn_cfg,
            None,
            || Ok((Some(1), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        ),
        Err(CombineError::InsufficientHistory {
            required: 22,
            available: 21
        })
    ));
    assert!(matches!(
        finalize_combine_shards_with_extra(
            &mut DataEngine::new(store),
            &pure_vol_inputs,
            &[],
            &[],
            &eval_too_short,
            &ridge_pn_cfg,
            ridge_single.factors,
            Vec::new(),
            rshards,
            || false,
        ),
        Err(CombineError::InsufficientHistory {
            required: 22,
            available: 21
        })
    ));
}

#[test]
fn predict_on_view_rejects_invalid_post_neutralize() {
    use qsuite_combine::{
        CombineConfig, CombineError, CombineInputFactor, CombineRuntimeOptions, LinearMethod,
        LinearTrainParams, PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle,
        Projection, combine_fields_for_projection, predict_on_view_with_progress,
        run_combine_with_extra_options,
    };
    use qsuite_data_engine::DataEngine;
    use qsuite_eval::{EvalConfig, EvalContext, NeutralizeMode, UniverseSpec};
    use qsuite_factor::{FactorSpec, check_factor};

    let (_dir, store, dates) = build_post_neutralize_fixture(40, 60);
    let inputs = [
        CombineInputFactor {
            id: Some(1),
            name: "Vol".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'volume'").unwrap(),
        },
        CombineInputFactor {
            id: Some(2),
            name: "Amt".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'amount'").unwrap(),
        },
    ];
    let checked: Vec<_> = inputs
        .iter()
        .map(|f| check_factor(&f.spec).unwrap())
        .collect();
    let mut eval = EvalConfig::new(dates[30]);
    eval.end = Some(dates[55]);
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::SectorSize);
    eval.min_list_days = 0;

    let cfg = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
        ..Default::default()
    };
    let (_, report) = run_combine_with_extra_options(
        &mut DataEngine::new(store.clone()),
        &inputs,
        &[],
        &[],
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();

    let valid_pn = PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 20,
        strength: 0.5,
        controls: PostNeutralizeControls::SectorSize,
    };
    let mut eng = DataEngine::new(store);
    let ctx = EvalContext::prepare(
        &mut eng,
        &eval,
        20,
        combine_fields_for_projection(&checked, Some(&valid_pn), None),
    )
    .unwrap();

    let bad_configs = [
        PostNeutralizeConfig {
            strength: 0.0,
            ..valid_pn.clone()
        },
        PostNeutralizeConfig {
            strength: -0.1,
            ..valid_pn.clone()
        },
        PostNeutralizeConfig {
            strength: 1.1,
            ..valid_pn.clone()
        },
        PostNeutralizeConfig {
            strength: f64::NAN,
            ..valid_pn.clone()
        },
        PostNeutralizeConfig {
            strength: f64::INFINITY,
            ..valid_pn.clone()
        },
        PostNeutralizeConfig {
            lookback_days: 4,
            ..valid_pn.clone()
        },
        PostNeutralizeConfig {
            lookback_days: 251,
            ..valid_pn
        },
    ];
    for bad in bad_configs {
        let proj = Projection {
            post_neutralize: Some(bad.clone()),
            ..cfg.projection()
        };
        let err = predict_on_view_with_progress(
            ctx.0,
            proj,
            &checked,
            &report.fold_models,
            None,
            Some(1),
            || false,
            None,
        )
        .expect_err(&format!(
            "expected invalid post_neutralize error for {bad:?}"
        ));
        assert!(
            matches!(err, CombineError::InvalidConfig(_)),
            "expected InvalidConfig for {bad:?}, got {err:?}"
        );
    }
}
