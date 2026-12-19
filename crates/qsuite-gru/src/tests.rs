#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use candle_core::{Device, Tensor};
use candle_nn::{AdamW, Optimizer, ParamsAdamW};
use qsuite_core::{
    Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityInfo, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalContext, NeutralizeMode, UniverseSpec};
use qsuite_factor::{BuiltinField::*, ColumnBuffer};
use qsuite_factor::{FactorSpec, UniverseMask, check_factor};
use qsuite_store::DataStore;

use crate::{train::section_loss, *};

fn fixture() -> (tempfile::TempDir, DataStore, Vec<TradeDate>) {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..43)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .map(|&date| {
            let price = Decimal::from(1000);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..12_u32 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let open = 100 + col * 6 + row as u32 * (col + 1);
            let close = open + col % 3;
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: close.into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume: 100,
                amount: ((open + close) * 50).into(),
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
    store.publish_market_tables(&[], &bars, true).unwrap();
    (dir, store, dates)
}

fn eval_config(dates: &[TradeDate]) -> EvalConfig {
    let mut config = EvalConfig::new(dates[30]);
    config.end = dates.last().copied();
    config.universe = UniverseSpec::AllStock;
    config.neutralize = Some(NeutralizeMode::Market);
    config.min_list_days = 0;
    config.decay = 3;
    config
}

#[test]
fn builds_channels_and_windows_without_future_data() {
    let (_dir, store, dates) = fixture();
    let eval = eval_config(&dates);
    let mut engine = DataEngine::new(store);
    let context = EvalContext::prepare(
        &mut engine,
        &eval,
        26,
        features::feature_fields(BuiltinFeatureSet::PriceVolumeStd, &[]),
    )
    .unwrap();
    let mut panel = context.panel().clone();
    let n = panel.securities.len();
    let day = panel.eval_start_idx;
    let mut members = vec![true; panel.dates.len() * n];
    members[day * n + 1] = false;
    let mask = UniverseMask::new(panel.dates.len(), n, members).unwrap();
    let mut status = panel.trade_status.iter().copied().collect::<Vec<_>>();
    status[(day - 1) * n] = Some(TradeStatus::Suspended);
    panel.trade_status = ColumnBuffer::contiguous(status, n);
    panel.loaded.numeric.insert(
        CircCap,
        ColumnBuffer::contiguous(vec![10000.; n * panel.dates.len()], n),
    );
    let config = GruTrainConfig {
        preprocess: FeaturePreprocess::None,
        seq_len: 3,
        min_valid_steps_ratio: 1.0,
        ..Default::default()
    };
    let extra =
        check_factor(&FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap()).unwrap();
    let grid = FeatureGrid::build(&panel, &mask, std::slice::from_ref(&extra), &config).unwrap();
    assert_eq!(grid.feature_count(), 17);
    assert_eq!(required_warmup_days(config.feature_set, 10, 3), 22);
    assert_eq!(required_warmup_days(config.feature_set, 23, 3), 25);
    assert!(!grid.valid_steps(day - 1)[0]);
    let batch = grid.sequence_window(day);
    assert_eq!(batch.securities, (2..n).collect::<Vec<_>>());
    let first = (day - 2) * n + 2;
    assert!(
        (batch.values[0]
            - (panel.loaded.numeric[&AdjClose][first] / panel.loaded.numeric[&AdjClose][first - n])
                .ln() as f32)
            .abs()
            < 1e-6
    );
    assert!(
        (batch.values[14] - (panel.loaded.numeric[&Amount][first] / 10_000.0) as f32).abs() < 1e-6
    );
    assert_eq!(
        batch.values[16],
        panel.loaded.numeric[&AdjClose][first] as f32
    );
    let future = (day + 1) * n;
    let mut close = panel.loaded.numeric[&AdjClose]
        .iter()
        .copied()
        .collect::<Vec<_>>();
    close[future..].fill(999999.);
    panel
        .loaded
        .numeric
        .insert(AdjClose, ColumnBuffer::contiguous(close, n));
    let changed = FeatureGrid::build(&panel, &mask, std::slice::from_ref(&extra), &config)
        .unwrap()
        .sequence_window(day);
    assert_eq!(batch.values, changed.values);
    let basic = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        ..config.clone()
    };
    assert_eq!(
        FeatureGrid::build(&panel, &mask, &[], &basic)
            .unwrap()
            .feature_count(),
        8
    );
    let rank = GruTrainConfig {
        feature_set: BuiltinFeatureSet::None,
        preprocess: FeaturePreprocess::CsRank,
        ..config
    };
    let ranked = FeatureGrid::build(&panel, &mask, &[extra], &rank)
        .unwrap()
        .sequence_window(day);
    assert_eq!(*ranked.values.last().unwrap(), 0.5);
    assert!(
        ranked
            .values
            .iter()
            .all(|value| (-0.5..=0.5).contains(value))
    );
}

#[test]
fn optimizes_each_loss_and_round_trips_weights() {
    let n = 16;
    let mut values = Vec::new();
    let mut targets = Vec::new();
    for col in 0..n {
        let x = col as f32 / 8.0 - 1.0;
        let y = ((col * 7) % 17) as f32 / 8.0 - 1.0;
        values.extend([x * 0.5, y * 0.5, x, y]);
        targets.push(0.8 * y - 0.6 * x + x * y);
    }
    let batch = SequenceBatch {
        securities: (0..n).collect(),
        values,
        steps: 2,
        features: 2,
    };
    let config = GruHyperParams {
        hidden_size: 8,
        num_layers: 2,
        dropout: 0.0,
        ..Default::default()
    };
    let device = Device::Cpu;
    let target = Tensor::from_vec(targets, n, &device).unwrap();
    for loss in [GruLoss::IcLoss, GruLoss::Mse, GruLoss::Huber] {
        let model = GruModel::new(2, &config, 42, &device).unwrap();
        let input = model.input(&batch).unwrap();
        let forward =
            || section_loss(&model.forward(&input, None).unwrap(), &target, loss).unwrap();
        let before = forward().to_scalar::<f32>().unwrap();
        let mut optimizer = AdamW::new(
            model.variables(),
            ParamsAdamW {
                lr: 0.01,
                ..Default::default()
            },
        )
        .unwrap();
        for _ in 0..30 {
            optimizer.backward_step(&forward()).unwrap();
        }
        let after = forward().to_scalar::<f32>().unwrap();
        assert!(after < before - 0.01, "{loss:?}: {before} -> {after}");
        let bytes = model.to_bytes().unwrap();
        let restored = GruModel::from_bytes(2, &config, &bytes, &device).unwrap();
        assert_eq!(
            restored.predict(&batch).unwrap(),
            model.predict(&batch).unwrap()
        );
        assert_eq!(restored.to_bytes().unwrap(), bytes);
    }
}

#[test]
fn trains_repeatable_multiseed_folds_and_predicts_archived_signals() {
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
            epochs: 3,
            early_stopping_patience: 1,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let extras = [FactorSpec::parse_toml("[steps]\noutput = 'ts_ret(close, 3)'").unwrap()];
    let mut engine = DataEngine::new(store);
    let out = run_gru_train(&mut engine, &extras, &eval, &config).unwrap();
    let repeated =
        run_gru_train_with_fingerprint(&mut engine, &extras, &eval, &config, None).unwrap();
    assert!(out.fingerprint.is_some());
    assert!(repeated.fingerprint.is_none());
    assert_eq!(out.spec_hash, out.eval.expr_hash);
    assert_eq!(out.spec_hash.len(), 64);
    assert_eq!(out.spec_hash, repeated.spec_hash);
    assert_eq!(out.folds.len(), 3);
    assert_eq!(out.fold_models.len(), 6);
    assert_eq!(out.folds[0].pred_start, dates[27]);
    assert_eq!(out.oos_predicted_cells, out.oos_signals.len());
    assert_eq!(out.oos_signals, repeated.oos_signals);
    for (a, b) in out.fold_models.iter().zip(&repeated.fold_models) {
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    for fold in &out.folds {
        let train_end = dates.binary_search(&fold.train_end).unwrap();
        let valid_start = dates.binary_search(&fold.valid_start.unwrap()).unwrap();
        let valid_end = dates.binary_search(&fold.valid_end.unwrap()).unwrap();
        let pred_start = dates.binary_search(&fold.pred_start).unwrap();
        assert!(train_end + 2 < valid_start);
        assert!(valid_end + 2 < pred_start);
        assert!(
            fold.seeds
                .iter()
                .all(|seed| seed.best_valid_loss.unwrap().is_finite())
        );
    }
    let bytes = encode_gru_models_blob(&out.fold_models).unwrap();
    let models = decode_gru_models_blob(&bytes).unwrap();
    assert_eq!(
        predict_gru_signals(&mut engine, &eval, &extras, &config, &models).unwrap(),
        out.oos_signals
    );
    let mut other_device = config.clone();
    other_device.gru.device = DevicePreference::Auto;
    other_device.embargo_days = Some(config.resolved_embargo());
    let hash = |config: &GruTrainConfig| {
        config
            .spec_hash(&["extra"], &eval, dates[42], dates[42])
            .unwrap()
    };
    assert_eq!(hash(&other_device), hash(&config));
}

#[test]
fn field_selection_tracks_builtin_and_expression_inputs() {
    let extra =
        check_factor(&FactorSpec::parse_toml("[steps]\noutput = 'raw_close'").unwrap()).unwrap();
    let fields = |set| features::feature_fields(set, std::slice::from_ref(&extra));
    assert_eq!(
        fields(BuiltinFeatureSet::None),
        [RawClose, AdjVolume].into_iter().collect()
    );
    let mut basic = fields(BuiltinFeatureSet::OhlcvBasic);
    assert_eq!(
        basic,
        [
            RawClose, AdjVolume, AdjOpen, AdjHigh, AdjLow, AdjClose, AdjVwap, Amount
        ]
        .into_iter()
        .collect()
    );
    assert!(basic.insert(CircCap));
    assert_eq!(basic, fields(BuiltinFeatureSet::PriceVolumeStd));
}
