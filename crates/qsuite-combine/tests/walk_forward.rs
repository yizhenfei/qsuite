#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use qsuite_combine::{
    CombineConfig, CombineError, CombineInputFactor, FeaturePreprocess, FoldSummary, LabelMode,
    WindowMode, compute_factor_signals, predict_combo_signals, run_combine,
};
use qsuite_core::{
    Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityInfo, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_eval::{EvalConfig, EvalContext, ExecPriceMode, NeutralizeMode, UniverseSpec};
use qsuite_factor::FactorSpec;
use qsuite_lgbm::{Booster, LgbmLibrary, TrainParams};
use qsuite_store::DataStore;
use tempfile::TempDir;

fn fixture(change_future: bool) -> (TempDir, DataStore, Vec<TradeDate>) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..120)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let price = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();

    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..10_u32 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let suspended = col == 0 && row == 80;
            let price = 100 + col * 6 + row as u32 * (col + 1);
            let open = if change_future && row >= 77 {
                price + (row as u32 * (10 - col) % 71) * 4
            } else {
                price
            };
            let close = open + col % 3;
            let volume = if suspended { 0 } else { 100 };
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: close.into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume,
                amount: ((open + close) * volume as u32 / 2).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
                risk_status: if col == 1 && row == 81 {
                    RiskStatus::St
                } else {
                    RiskStatus::Normal
                },
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    (dir, store, dates)
}

fn inputs() -> [CombineInputFactor; 2] {
    [
        CombineInputFactor {
            id: Some(1),
            name: "Price".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        },
        CombineInputFactor {
            id: Some(2),
            name: "Momentum".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_ret(close, 3)'").unwrap(),
        },
    ]
}

fn configs(dates: &[TradeDate]) -> (EvalConfig, CombineConfig) {
    let mut eval = EvalConfig::new(dates[70]);
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.min_list_days = 0;
    eval.decay = 3;
    let combine = CombineConfig {
        train_window: 30,
        valid_window: 10,
        label_horizon: 3,
        retrain_every: 7,
        lgbm: TrainParams {
            num_boost_round: 16,
            early_stopping_rounds: 4,
            min_data_in_leaf: 5,
            num_threads: 1,
            ..TrainParams::default()
        },
        ..CombineConfig::default()
    };
    (eval, combine)
}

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
    assert_eq!(
        report.eval.config.warmup_days,
        3 + config.required_history_days()
    );
    assert_eq!(report.eval.daily.len(), 49);
    assert!(report.eval.ic.mean.is_some_and(f64::is_finite));
    assert!(report.eval.quantiles.is_some());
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
fn parallel_features_match_serial_reports_models_and_predictions_bit_for_bit() {
    use qsuite_combine::{predict_on_view_with_runtime, run_combine_with_runtime};
    use qsuite_factor::{FieldSet, check_factor};
    let (_dir, store, dates) = fixture(false);
    let (eval, mut config) = configs(&dates);
    let mut inputs = inputs().to_vec();
    for expr in ["open", "high", "low", "ts_ret(open, 2)", "ts_ret(close, 4)"] {
        inputs.push(CombineInputFactor {
            id: None,
            name: expr.into(),
            spec: FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap(),
        });
    }
    let checked = inputs
        .iter()
        .map(|f| check_factor(&f.spec).unwrap())
        .collect::<Vec<_>>();
    for mode in [
        FeaturePreprocess::None,
        FeaturePreprocess::CsZscore,
        FeaturePreprocess::CsRank,
    ] {
        config.preprocess = mode;
        let run = |threads| {
            let mut data = qsuite_data_engine::DataEngine::new(store.clone());
            let report = run_combine_with_runtime(
                &mut data,
                &inputs,
                &eval,
                &config,
                None,
                Some(threads),
                || false,
                None,
            )
            .unwrap();
            let ctx =
                EvalContext::prepare(&mut data, &eval, 4, FieldSet::from_batch(&checked)).unwrap();
            let signals = predict_on_view_with_runtime(
                ctx.0,
                mode,
                &checked,
                &report.fold_models,
                None,
                Some(threads),
                || false,
            )
            .unwrap();
            let bits = signals
                .into_iter()
                .map(|(date, values)| {
                    (
                        date,
                        values
                            .into_iter()
                            .map(|(id, v)| (id, v.to_bits()))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>();
            (
                serde_json::to_vec(&report).unwrap(),
                serde_json::to_vec(&report.fold_models).unwrap(),
                bits,
            )
        };
        let serial = run(1);
        let parallel = run(4);
        assert!(serial.0 == parallel.0, "report differs for {mode:?}");
        assert!(serial.1 == parallel.1, "fold models differ for {mode:?}");
        assert_eq!(serial.2, parallel.2);
    }
}
