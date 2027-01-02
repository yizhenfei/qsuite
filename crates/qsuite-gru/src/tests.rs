#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::{collections::BTreeMap, sync::atomic::AtomicBool};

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
mod feature_neutralize;
mod observation;
mod scope_universe;

fn fixture() -> (tempfile::TempDir, DataStore, Vec<TradeDate>) {
    sized_market(12, false)
}
fn sized_market(width: u32, locked: bool) -> (tempfile::TempDir, DataStore, Vec<TradeDate>) {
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
    for col in 0..width {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let open = 100 + col * 6 + row as u32 * (col + 1);
            let limit = width == 100 && col == 51 && (row == 12 || (locked && row == 28));
            let close = if limit { open } else { open + col % 3 };
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: close.into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume: 100,
                amount: if width == 100 {
                    if col >= 50 {
                        30_000_000.into()
                    } else {
                        100.into()
                    }
                } else {
                    ((open + close) * 50).into()
                },
                has_price_limit: limit,
                limit_up: if limit { close.into() } else { Decimal::ZERO },
                limit_down: if limit { Decimal::ONE } else { Decimal::ZERO },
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
    let mut members = vec![true; panel.rows() * n];
    members[day * n + 1] = false;
    let mask = UniverseMask::new(panel.rows(), n, members).unwrap();
    let mut status = panel.trade_status.iter().copied().collect::<Vec<_>>();
    status[(day - 1) * n] = Some(TradeStatus::Suspended);
    panel.trade_status = ColumnBuffer::contiguous(status, n);
    panel.loaded.numeric.insert(
        CircCap,
        ColumnBuffer::contiguous(vec![10000.; n * panel.rows()], n),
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
            .spec_hash(
                &["extra"],
                &eval,
                dates[42],
                dates[42],
                engine.manifest_id().unwrap().as_str(),
            )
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

fn crypto_view_fixture(rows: usize) -> qsuite_data_engine::CryptoDataView {
    use qsuite_core::{BarInterval, BarTime, CryptoInstrumentId, CryptoProductKind, MarketDomain};
    use qsuite_data_engine::{CryptoDataView, CryptoFundingEvent};
    use qsuite_factor::{LoadedColumns, MarketPanel};

    let cols = 2;
    let interval = BarInterval::H1;
    let base_ms = 1_704_067_200_000_i64; // 2024-01-01T00:00:00Z
    let step = interval.millis();
    let bar_times: Vec<_> = (0..rows)
        .map(|t| BarTime::from_millis(base_ms + t as i64 * step))
        .collect();
    let instrument_ids = vec![
        CryptoInstrumentId::new(
            "BTCUSDT",
            CryptoProductKind::UsdtPerp,
            qsuite_core::CryptoExchange::Binance,
        )
        .unwrap(),
        CryptoInstrumentId::new(
            "ETHUSDT",
            CryptoProductKind::Spot,
            qsuite_core::CryptoExchange::Binance,
        )
        .unwrap(),
    ];
    let asset_ids: Vec<String> = instrument_ids.iter().map(|id| id.to_string()).collect();

    let mut open = vec![0.0; rows * cols];
    let mut high = vec![0.0; rows * cols];
    let mut low = vec![0.0; rows * cols];
    let mut close = vec![0.0; rows * cols];
    let mut vwap = vec![0.0; rows * cols];
    let mut vol = vec![0.0; rows * cols];
    let mut amt = vec![0.0; rows * cols];
    let mut taker_ratio = vec![0.5; rows * cols];
    let mut funding = vec![0.0; rows * cols];
    let mut perp_basis = vec![0.0; rows * cols];

    for t in 0..rows {
        for c in 0..cols {
            let phase = t as f64 * (0.25 + c as f64 * 0.11);
            let drift = 1.0 + 0.001 * t as f64;
            let px = (100.0 + c as f64 * 50.0) * drift * (1.0 + 0.03 * phase.sin());
            let prev = if t > 0 { close[(t - 1) * cols + c] } else { px };
            let k = t * cols + c;
            open[k] = prev;
            close[k] = px;
            high[k] = prev.max(px) * 1.005;
            low[k] = prev.min(px) * 0.995;
            vwap[k] = 0.5 * (open[k] + close[k]);
            vol[k] = 1000.0 + 200.0 * (phase * 1.3).cos();
            amt[k] = vol[k] * vwap[k];
            taker_ratio[k] = 0.5 + 0.15 * phase.sin();
            if c == 0 {
                funding[k] = 0.0001 * phase.cos();
                perp_basis[k] = 0.0005 * phase.sin();
            }
        }
    }

    let mut loaded = LoadedColumns::default();
    loaded
        .numeric
        .insert(AdjOpen, ColumnBuffer::contiguous(open.clone(), cols));
    loaded
        .numeric
        .insert(AdjHigh, ColumnBuffer::contiguous(high, cols));
    loaded
        .numeric
        .insert(AdjLow, ColumnBuffer::contiguous(low, cols));
    loaded
        .numeric
        .insert(AdjClose, ColumnBuffer::contiguous(close.clone(), cols));
    loaded
        .numeric
        .insert(AdjVwap, ColumnBuffer::contiguous(vwap.clone(), cols));
    loaded
        .numeric
        .insert(AdjVolume, ColumnBuffer::contiguous(vol, cols));
    loaded
        .numeric
        .insert(Amount, ColumnBuffer::contiguous(amt, cols));
    loaded
        .numeric
        .insert(TakerBuyRatio, ColumnBuffer::contiguous(taker_ratio, cols));
    loaded
        .numeric
        .insert(FundingRate, ColumnBuffer::contiguous(funding, cols));
    loaded
        .numeric
        .insert(PerpBasis, ColumnBuffer::contiguous(perp_basis, cols));

    let eval_start_idx = 90;
    let panel = MarketPanel {
        market: MarketDomain::Crypto,
        interval,
        latest_bar_time: *bar_times.last().unwrap(),
        bar_times,
        asset_ids,
        calendar_offset: 0,
        loaded,
        eval_start_idx,
        securities: Vec::new(),
        adj_factor: ColumnBuffer::contiguous(vec![1.0; rows * cols], cols),
        trade_status: ColumnBuffer::contiguous(vec![Some(TradeStatus::Trading); rows * cols], cols),
        risk_status: ColumnBuffer::contiguous(vec![Some(RiskStatus::Normal); rows * cols], cols),
        sector_group: ColumnBuffer::contiguous(vec![0; rows * cols], cols),
        industry_group: ColumnBuffer::contiguous(vec![0; rows * cols], cols),
        subindustry_group: ColumnBuffer::contiguous(vec![0; rows * cols], cols),
    };
    let mask = UniverseMask::new(rows, cols, vec![true; rows * cols]).unwrap();

    let mut perp_events = Vec::new();
    for t in (8..rows).step_by(8) {
        perp_events.push(CryptoFundingEvent {
            funding_time_ms: base_ms + t as i64 * step,
            funding_rate: 0.0001,
            mark_price: Some(close[t * cols]),
        });
    }

    CryptoDataView {
        panel,
        mask,
        instrument_ids,
        interval,
        eval_start_idx,
        data_cutoff_time_ms: base_ms + (rows as i64 - 1) * step,
        exec_open: open,
        exec_vwap: vwap,
        halted: vec![false; rows * cols],
        mark_close: close,
        funding_by_asset: vec![perp_events, Vec::new()],
    }
}

#[test]
fn net_sharpe_loss_backward_produces_finite_nonzero_gradients() {
    let device = Device::Cpu;
    let hp = GruHyperParams {
        hidden_size: 4,
        num_layers: 1,
        dropout: 0.0,
        loss: GruLoss::NetSharpe,
        turnover_penalty: 0.01,
        trajectory_len: Some(16),
        ..Default::default()
    };
    let model = GruModel::new(3, &hp, 42, &device).unwrap();
    let x_vec: Vec<f32> = (0..16 * 3).map(|i| ((i as f32) * 0.37).sin()).collect();
    let r_vec: Vec<f32> = (0..16).map(|i| ((i as f32) * 0.5).sin() * 0.02).collect();
    let f_vec: Vec<f32> = (0..16)
        .map(|i| if i % 8 == 0 { 0.0001 } else { 0.0 })
        .collect();
    let x = Tensor::from_vec(x_vec, (1, 16, 3), &device).unwrap();
    let r = Tensor::from_vec(r_vec, 16, &device).unwrap();
    let f = Tensor::from_vec(f_vec, 16, &device).unwrap();

    let logits = model.forward_trajectory(&x, None).unwrap();
    let pos =
        model::activate_positions(&logits, qsuite_eval::TimeSeriesPositionMode::LongShort).unwrap();
    let loss = train::net_sharpe_loss(&pos, &r, &f, 0.0005, 8760.0, 0.01).unwrap();
    let before = loss.to_scalar::<f32>().unwrap();
    assert!(before.is_finite());

    let grads = loss.backward().unwrap();
    let grad_sq: f32 = model
        .variables()
        .iter()
        .filter_map(|v| grads.get(v))
        .map(|g| {
            g.sqr()
                .unwrap()
                .sum_all()
                .unwrap()
                .to_scalar::<f32>()
                .unwrap()
        })
        .sum();
    assert!(grad_sq.is_finite() && grad_sq > 0.0, "grad_sq={grad_sq}");

    let mut opt = AdamW::new(
        model.variables(),
        ParamsAdamW {
            lr: 0.02,
            ..Default::default()
        },
    )
    .unwrap();
    for _ in 0..15 {
        let l = train::net_sharpe_loss(
            &model::activate_positions(
                &model.forward_trajectory(&x, None).unwrap(),
                qsuite_eval::TimeSeriesPositionMode::LongShort,
            )
            .unwrap(),
            &r,
            &f,
            0.0005,
            8760.0,
            0.01,
        )
        .unwrap();
        opt.backward_step(&l).unwrap();
    }
    let after = train::net_sharpe_loss(
        &model::activate_positions(
            &model.forward_trajectory(&x, None).unwrap(),
            qsuite_eval::TimeSeriesPositionMode::LongShort,
        )
        .unwrap(),
        &r,
        &f,
        0.0005,
        8760.0,
        0.01,
    )
    .unwrap()
    .to_scalar::<f32>()
    .unwrap();
    assert!(after < before, "{before} -> {after}");
}

#[test]
fn train_crypto_gru_net_sharpe_reproducible_and_leak_free() {
    let view = crypto_view_fixture(160);
    let eval_cfg = qsuite_eval::TimeSeriesEvalConfig {
        interval: qsuite_core::BarInterval::H1,
        start_time_ms: view.panel.bar_times[view.eval_start_idx].as_millis(),
        end_time_ms: Some(view.panel.bar_times.last().unwrap().as_millis()),
        norm_window_bars: Some(24),
        fee_bps: 5.0,
        position_mode: qsuite_eval::TimeSeriesPositionMode::LongShort,
        exec_price: qsuite_eval::ExecPriceMode::Open,
        z_max: 2.0,
        param_overrides: Vec::new(),
    };
    let config = GruTrainConfig {
        train_window: 30,
        valid_window: 12,
        label_horizon: 4,
        retrain_every: 20,
        seq_len: 8,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        preprocess: FeaturePreprocess::TsZscore,
        window_mode: WindowMode::Expanding,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.0,
            epochs: 2,
            early_stopping_patience: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            loss: GruLoss::NetSharpe,
            turnover_penalty: 0.005,
            trajectory_len: Some(16),
            ..Default::default()
        },
        ..Default::default()
    };
    let stop = std::sync::atomic::AtomicBool::new(false);
    let out1 = train_crypto_gru(&view, &[], &config, &eval_cfg, true, &stop).unwrap();
    let out2 = train_crypto_gru(&view, &[], &config, &eval_cfg, false, &stop).unwrap();
    assert!(out1.fingerprint.is_some());
    assert!(out2.fingerprint.is_none());
    assert_eq!(out1.spec_hash, out2.spec_hash);
    assert_eq!(out1.oos_positions, out2.oos_positions);
    assert_eq!(out1.fold_models.len(), out2.fold_models.len());
    for (a, b) in out1.fold_models.iter().zip(&out2.fold_models) {
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    assert!(
        out1.oos_positions
            .iter()
            .all(|p| p.is_finite() && (-1.0..=1.0).contains(p))
    );
    let step = view.interval.millis();
    let embargo_ms = config.resolved_embargo() as i64 * step;
    for fold in &out1.folds {
        assert!(fold.train_end_ms + embargo_ms < fold.valid_start_ms.unwrap());
        assert!(fold.valid_end_ms.unwrap() + embargo_ms < fold.pred_start_ms);
    }

    // LongOnly mode stays bounded in [0, 1].
    let mut lo_eval = eval_cfg.clone();
    lo_eval.position_mode = qsuite_eval::TimeSeriesPositionMode::LongOnly;
    let lo_out = train_crypto_gru(&view, &[], &config, &lo_eval, false, &stop).unwrap();
    assert!(
        lo_out
            .oos_positions
            .iter()
            .all(|p| p.is_finite() && (0.0..=1.0).contains(p))
    );

    // Mutate bars strictly after fold 0 prediction end: fold 0 models and predictions stay identical.
    let mut mutated = view.clone();
    let fold0_end_ms = out1.folds[0].pred_end_ms;
    let cols = mutated.instrument_ids.len();
    let mut close_vec: Vec<f64> = mutated.panel.loaded.numeric[&AdjClose]
        .iter()
        .copied()
        .collect();
    for t in 0..mutated.panel.rows() {
        if mutated.panel.bar_times[t].as_millis() > fold0_end_ms {
            for c in 0..cols {
                let k = t * cols + c;
                close_vec[k] *= 10.0;
                mutated.exec_open[k] *= 10.0;
                mutated.exec_vwap[k] *= 10.0;
            }
        }
    }
    mutated
        .panel
        .loaded
        .numeric
        .insert(AdjClose, ColumnBuffer::contiguous(close_vec, cols));
    let out_mut = train_crypto_gru(&mutated, &[], &config, &eval_cfg, false, &stop).unwrap();
    for seed_idx in 0..config.gru.seeds.len() {
        assert_eq!(
            out1.fold_models[seed_idx].safetensors_bytes,
            out_mut.fold_models[seed_idx].safetensors_bytes
        );
    }
    for t in 0..view.panel.rows() {
        if view.panel.bar_times[t].as_millis() <= fold0_end_ms {
            assert_eq!(
                &out1.oos_positions[t * cols..(t + 1) * cols],
                &out_mut.oos_positions[t * cols..(t + 1) * cols]
            );
        }
    }
}

#[test]
fn train_crypto_gru_vol_scaled_return_huber_works() {
    let view = crypto_view_fixture(160);
    let eval_cfg = qsuite_eval::TimeSeriesEvalConfig {
        interval: qsuite_core::BarInterval::H1,
        start_time_ms: view.panel.bar_times[view.eval_start_idx].as_millis(),
        end_time_ms: Some(view.panel.bar_times.last().unwrap().as_millis()),
        norm_window_bars: Some(24),
        fee_bps: 5.0,
        position_mode: qsuite_eval::TimeSeriesPositionMode::LongShort,
        exec_price: qsuite_eval::ExecPriceMode::Open,
        z_max: 2.0,
        param_overrides: Vec::new(),
    };
    let config = GruTrainConfig {
        train_window: 30,
        valid_window: 12,
        label_horizon: 4,
        label_mode: LabelMode::VolScaledReturn,
        retrain_every: 20,
        seq_len: 8,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        preprocess: FeaturePreprocess::TsZscore,
        window_mode: WindowMode::Expanding,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.0,
            epochs: 2,
            early_stopping_patience: 2,
            seeds: vec![42],
            device: DevicePreference::Cpu,
            loss: GruLoss::Huber,
            trajectory_len: Some(16),
            ..Default::default()
        },
        ..Default::default()
    };
    let stop = std::sync::atomic::AtomicBool::new(false);
    let out = train_crypto_gru(&view, &[], &config, &eval_cfg, true, &stop).unwrap();
    assert!(!out.folds.is_empty());
    assert!(out.oos_predicted_cells > 0);
    assert!(out.eval.metrics.total_net_return.is_finite());
    assert!(
        out.oos_positions
            .iter()
            .all(|p| p.is_finite() && (-1.0..=1.0).contains(p))
    );
}
#[test]
fn gru_train_and_archived_inference_match_with_ts_sma_and_suspension() {
    // Build a market fixture with a stock suspended during [eval_start - total_warmup, eval_start - inference_warmup)
    // and continuing suspended into eval_start, plus a path-dependent `ts_sma(close, 5, 1)` extra factor.
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..80)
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
    let eval_start_row = 55usize;
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..14_u32 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            // Security 0 is suspended across the boundary between total_warmup and inference_warmup
            // and resumes 3 days after eval_start!
            let suspended = col == 0 && (10..=eval_start_row + 2).contains(&row);
            let open = 100 + col * 5 + (row as u32 % 17) * (col + 1) + (row as u32) / 3;
            let close = open + (col + row as u32) % 4 + 1;
            let (o, h, l, c, pc) = if suspended {
                (open, open, open, open, open)
            } else {
                (open, close, open, close, open)
            };
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: o.into(),
                high: h.into(),
                low: l.into(),
                close: c.into(),
                pre_close: pc.into(),
                volume: if suspended { 0 } else { 100 },
                amount: if suspended {
                    Decimal::ZERO
                } else {
                    ((open + close) * 50).into()
                },
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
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

    let mut eval = EvalConfig::new(dates[eval_start_row]);
    eval.end = dates.last().copied();
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.min_list_days = 0;

    let extra = FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 5, 1)'").unwrap();
    let checked_extra = check_factor(&extra).unwrap();
    let mut config = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        train_window: 10,
        valid_window: 4,
        retrain_every: 10,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 3,
        ..Default::default()
    };
    config.gru.epochs = 2;
    config.gru.hidden_size = 4;
    config.gru.seeds = vec![7];
    config.gru.device = DevicePreference::Cpu;

    let inference_warmup = gru_inference_warmup(&config, [checked_extra.warmup_days]);
    let mut train_engine = DataEngine::new(store.clone());
    let trained = run_gru_train(
        &mut train_engine,
        std::slice::from_ref(&extra),
        &eval,
        &config,
    )
    .unwrap();
    assert_eq!(trained.eval.config.warmup_days, inference_warmup);

    let mut infer_engine = DataEngine::new(store);
    let archived_signals = predict_gru_signals(
        &mut infer_engine,
        &eval,
        std::slice::from_ref(&extra),
        &config,
        &trained.fold_models,
    )
    .unwrap();
    assert_eq!(trained.oos_signals.len(), archived_signals.len());
    let mut finite_compared = 0usize;
    for (a, b) in trained.oos_signals.iter().zip(&archived_signals) {
        if a.is_nan() && b.is_nan() {
            continue;
        }
        assert!(
            (a - b).abs() < 1e-12,
            "OOS signal drift between train ({a}) and archived inference ({b})"
        );
        finite_compared += 1;
    }
    assert!(finite_compared > 0);

    let archived_ctx = EvalContext(infer_engine.resident_view().unwrap());
    let archived_eval = archived_ctx
        .evaluate_signal_matrix(
            &archived_signals,
            &trained.spec_hash,
            inference_warmup,
            &eval,
        )
        .unwrap();
    assert_eq!(
        trained.eval.config.warmup_days,
        archived_eval.config.warmup_days
    );
    assert_eq!(trained.eval.daily.len(), archived_eval.daily.len());
    let assert_opt_near = |a: Option<f64>, b: Option<f64>, label: &str| match (a, b) {
        (Some(x), Some(y)) => assert!((x - y).abs() < 1e-12, "{label}: {x} != {y}"),
        (None, None) => {}
        other => panic!("{label}: mismatch {other:?}"),
    };
    assert!(
        (trained.eval.portfolio.total_excess_return - archived_eval.portfolio.total_excess_return)
            .abs()
            < 1e-12
    );
    assert!(
        (trained.eval.portfolio.ann_excess_return - archived_eval.portfolio.ann_excess_return)
            .abs()
            < 1e-12
    );
    assert!(
        (trained.eval.portfolio.ann_raw_return - archived_eval.portfolio.ann_raw_return).abs()
            < 1e-12
    );
    assert_opt_near(
        trained.eval.portfolio.two_sided_turnover,
        archived_eval.portfolio.two_sided_turnover,
        "two_sided_turnover",
    );
    assert_opt_near(
        trained.eval.rank_ic.mean,
        archived_eval.rank_ic.mean,
        "rank_ic.mean",
    );
    for (a, b) in trained.eval.daily.iter().zip(&archived_eval.daily) {
        assert_eq!(a.date, b.date);
        assert_eq!(a.long_count, b.long_count);
        assert!((a.excess_pnl - b.excess_pnl).abs() < 1e-12);
        assert!((a.two_sided_turnover - b.two_sided_turnover).abs() < 1e-12);
    }
}

#[test]
fn cpu_parallel_fold_prediction_is_bit_exact() {
    let (_dir, store, dates) = fixture();
    let eval = eval_config(&dates);
    let extra_specs = vec![
        FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        FactorSpec::parse_toml("[steps]\noutput = 'open'").unwrap(),
    ];
    let extras = check_gru_extras(&extra_specs).unwrap();
    let config = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        preprocess: FeaturePreprocess::CsRank,
        train_window: 10,
        valid_window: 0,
        retrain_every: 4,
        label_horizon: 1,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.0,
            epochs: 1,
            days_per_batch: 2,
            seeds: vec![7],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut engine = DataEngine::new(store);
    let trained = run_gru_train_cancellable(
        &mut engine,
        &extra_specs,
        &eval,
        &config,
        None,
        &AtomicBool::new(false),
    )
    .unwrap();
    assert!(trained.folds.len() >= 2);
    let warmup = gru_inference_warmup(&config, extras.iter().map(|e| e.warmup_days));
    let view = engine
        .prepare(&qsuite_data_engine::DataRequest {
            eval_start: eval.start,
            eval_end: eval.end,
            universe: eval.universe.clone(),
            benchmark: eval.benchmark,
            min_list_days: eval.min_list_days,
            warmup_days: warmup,
            fields: feature_fields(config.feature_set, &extras),
            sim_context: None,
        })
        .unwrap();
    let obs_dates = &view.panel().cn_a_dates()[view.panel().eval_start_idx..];
    let stop = AtomicBool::new(false);
    let serial = predict_gru_signals_on_view_with_threads(
        view,
        obs_dates,
        &extras,
        &config,
        &trained.fold_models,
        Some(1),
        &stop,
        None,
    )
    .unwrap();
    let mut progress_hits = 0usize;
    let parallel = predict_gru_signals_on_view_with_threads(
        view,
        obs_dates,
        &extras,
        &config,
        &trained.fold_models,
        Some(4),
        &stop,
        Some(&mut |done, total| {
            assert!(done >= 1 && done <= total);
            progress_hits += 1;
        }),
    )
    .unwrap();
    assert_eq!(progress_hits, trained.folds.len());
    assert_eq!(serial.len(), parallel.len());
    for (i, (a, b)) in serial.iter().zip(&parallel).enumerate() {
        assert_eq!(a.to_bits(), b.to_bits(), "cell {i}: {a} != {b}");
    }
}

#[test]
fn sample_filter_uses_only_history_for_gru_replay() {
    let (_dir, store, dates) = sized_market(100, false);
    let eval = eval_config(&dates);
    let mut config = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        train_window: 10,
        valid_window: 4,
        retrain_every: 10,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 3,
        sample_filter: Some(Box::new(qsuite_combine::SampleFilter {
            min_avg_amount_20d_wan: Some(qsuite_combine::Threshold(3000.into())),
            exclude_entry_limit_up: true,
            ..Default::default()
        })),
        ..Default::default()
    };
    config.gru.epochs = 1;
    config.gru.hidden_size = 4;
    config.gru.seeds = vec![7];
    config.gru.device = DevicePreference::Cpu;
    let trained = run_gru_train(&mut DataEngine::new(store.clone()), &[], &eval, &config).unwrap();
    assert_eq!(trained.folds[0].train_samples, 450);
    assert_eq!(trained.folds[0].valid_samples, 200);
    assert_eq!(trained.folds[0].pool.as_ref().unwrap().skipped_days, 1);
    assert_eq!(trained.eval.portfolio.avg_pool_count, 50.);
    let score = |store, config: &GruTrainConfig| {
        predict_gru_signals(
            &mut DataEngine::new(store),
            &eval,
            &[],
            config,
            &trained.fold_models,
        )
        .unwrap()
    };
    let scores = score(store.clone(), &config);
    assert_eq!(
        trained
            .oos_signals
            .iter()
            .map(|x| x.to_bits())
            .collect::<Vec<_>>(),
        scores.iter().map(|x| x.to_bits()).collect::<Vec<_>>()
    );
    assert!(scores[..50].iter().all(|v| v.is_nan()));
    let (_dir, changed, _) = sized_market(100, true);
    let second = score(changed, &config);
    assert_eq!(scores[50..100], second[50..100]);
    config.predict_scope = Some(qsuite_combine::PredictScope::All);
    assert!(score(store, &config)[..100].iter().all(|v| v.is_finite()));
}

#[test]
fn gru_train_progress_is_monotonic_and_preserves_outputs() {
    let (_dir, store, dates) = sized_market(100, false);
    let eval = eval_config(&dates);
    let config = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        train_window: 10,
        valid_window: 4,
        retrain_every: 10,
        label_horizon: 1,
        seq_len: 3,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.0,
            epochs: 5,
            early_stopping_patience: 1,
            days_per_batch: 4,
            seeds: vec![7, 11],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let baseline = run_gru_train(&mut DataEngine::new(store.clone()), &[], &eval, &config).unwrap();
    let mut events = Vec::new();
    let with_progress = run_gru_train_cancellable_with_progress(
        &mut DataEngine::new(store),
        &[],
        &eval,
        &config,
        Some(&qsuite_eval::FingerprintConfig::default()),
        &AtomicBool::new(false),
        Some(&mut |p| events.push(p)),
    )
    .unwrap();
    assert_eq!(with_progress.oos_signals.len(), baseline.oos_signals.len());
    for (a, b) in with_progress.oos_signals.iter().zip(&baseline.oos_signals) {
        assert_eq!(a.to_bits(), b.to_bits());
    }
    assert_eq!(events.first().unwrap().phase, GruTrainPhase::Preparing);
    assert_eq!(events.last().unwrap().phase, GruTrainPhase::Evaluating);
    assert_eq!(events.last().unwrap().fraction, 1.0);
    assert!(events.windows(2).all(|w| w[1].fraction >= w[0].fraction));
    assert!(events.iter().any(|e| e.phase == GruTrainPhase::Training));
    assert!(events.iter().any(|e| e.phase == GruTrainPhase::Predicting));
    let total_fs = with_progress.folds.len() * config.gru.seeds.len();
    assert!(
        events
            .iter()
            .filter(|e| e.phase == GruTrainPhase::Training && e.completed_fold_seeds == total_fs)
            .count()
            >= 1
    );
}

#[test]
fn rolling_feature_window_matches_feature_grid_bit_exact_with_recursive_and_origin() {
    use crate::features::{FeatureGrid, RollingFeatureWindow};
    let (_dir, store, dates) = sized_market(12, false);
    let eval = eval_config(&dates);
    let sma =
        check_factor(&FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 3, 1)'").unwrap())
            .unwrap();
    let ratio =
        check_factor(&FactorSpec::parse_toml("[steps]\noutput = 'open / close'").unwrap()).unwrap();
    let extras = vec![sma, ratio];
    let config = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 4,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    let mut engine = DataEngine::new(store);
    let fields = features::feature_fields(config.feature_set, &extras);
    let view = engine
        .prepare(&qsuite_data_engine::DataRequest {
            eval_start: eval.start,
            eval_end: eval.end,
            warmup_days: 3,
            universe: eval.universe.clone(),
            benchmark: eval.benchmark,
            min_list_days: eval.min_list_days,
            fields,
            sim_context: None,
        })
        .unwrap();
    let panel = view.panel_view();
    let mask = view.mask();
    let origin = 2usize;
    let stop = AtomicBool::new(false);

    let grid = FeatureGrid::build_from(panel, mask, &extras, &config, origin).unwrap();
    let mut rolling =
        RollingFeatureWindow::new(panel, mask, &extras, &config, origin, None).unwrap();
    assert!(rolling.any_depends_on_start());
    assert_eq!(rolling.feature_count(), grid.feature_count());

    for day in origin..panel.rows() {
        rolling.advance_to(day + 1, 1, &stop).unwrap();
        let expected_members: Vec<usize> = grid.sequence_members(day).collect();
        let actual_members: Vec<usize> = rolling.sequence_members_active(day, None).collect();
        assert_eq!(actual_members, expected_members, "day {day} members");

        let expected = grid.sequence_window(day);
        let actual = rolling.sequence_window(day);
        assert_eq!(
            actual.securities, expected.securities,
            "day {day} securities"
        );
        assert_eq!(actual.steps, expected.steps);
        assert_eq!(actual.features, expected.features);
        assert_eq!(
            actual
                .values
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            expected
                .values
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            "day {day} values"
        );
        if day + 1 >= config.seq_len {
            rolling.release_before((day + 2).saturating_sub(config.seq_len));
        }
    }
}

#[test]
fn combine_and_gru_share_strict_walk_forward_fold_boundaries() {
    let (_dir, store, dates) = fixture();
    let eval = eval_config(&dates);
    let inputs = [
        qsuite_combine::CombineInputFactor {
            id: Some(1),
            name: "f1".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        },
        qsuite_combine::CombineInputFactor {
            id: Some(2),
            name: "f2".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_ret(close, 3)'").unwrap(),
        },
    ];
    for window_mode in [WindowMode::Rolling, WindowMode::Expanding] {
        for valid_window in [0, 3] {
            let gru_cfg = GruTrainConfig {
                feature_set: BuiltinFeatureSet::OhlcvBasic,
                window_mode,
                train_window: 8,
                valid_window,
                retrain_every: 4,
                label_horizon: 2,
                embargo_days: Some(3),
                seq_len: 2,
                gru: GruHyperParams {
                    hidden_size: 4,
                    epochs: 1,
                    early_stopping_patience: 1,
                    days_per_batch: 2,
                    seeds: vec![7],
                    device: DevicePreference::Cpu,
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut combine_cfg = gru_cfg.walk_forward();
            combine_cfg.lgbm.num_boost_round = 2;
            combine_cfg.lgbm.min_data_in_leaf = 2;
            combine_cfg.lgbm.num_threads = 1;

            let gru_out =
                run_gru_train(&mut DataEngine::new(store.clone()), &[], &eval, &gru_cfg).unwrap();
            let lgbm_out = qsuite_combine::run_combine(
                &mut DataEngine::new(store.clone()),
                &inputs,
                &eval,
                &combine_cfg,
            )
            .unwrap();
            assert_eq!(gru_out.folds.len(), lgbm_out.folds.len());
            for (g, l) in gru_out.folds.iter().zip(&lgbm_out.folds) {
                assert_eq!(g.train_start, l.train_start);
                assert_eq!(g.train_end, l.train_end);
                assert_eq!(g.valid_start, l.valid_start);
                assert_eq!(g.valid_end, l.valid_end);
                assert_eq!(g.pred_start, l.pred_start);
                assert_eq!(g.pred_end, l.pred_end);
            }
        }
    }
}

#[test]
fn base_investable_and_sample_filter_match_across_combine_and_gru() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let first = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..12)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let target_day = 8;
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .map(|&date| {
            let p = Decimal::from(1000);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut members = Vec::new();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    // 0: normal investable
    // 1: ST on target_day
    // 2: Suspended on target_day
    // 3: zero volume while Trading on target_day
    // 4: delisted on target_day
    // 5: outside index constituent mask
    for col in 0..6u32 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        let delist = (col == 4).then_some(dates[target_day]);
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], delist).unwrap());
        if col != 5 {
            members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        }
        for (row, &date) in dates.iter().enumerate() {
            if col == 4 && row >= target_day {
                continue;
            }
            let suspended = row == target_day && col == 2;
            let open = 10 + col;
            let close = if suspended { open } else { open + 1 };
            let volume = if row == target_day && (col == 2 || col == 3) {
                0
            } else {
                100
            };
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
                risk_status: if row == target_day && col == 1 {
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

    let mut eval = EvalConfig::new(dates[target_day]);
    eval.end = Some(dates[target_day + 1]);
    eval.universe = UniverseSpec::Index(index);
    eval.benchmark = Some(index);
    eval.min_list_days = 0;

    let mut engine = DataEngine::new(store);
    let view = engine
        .prepare(&qsuite_data_engine::DataRequest {
            eval_start: eval.start,
            eval_end: eval.end,
            warmup_days: 2,
            universe: eval.universe.clone(),
            benchmark: eval.benchmark,
            min_list_days: 0,
            fields: features::feature_fields(BuiltinFeatureSet::OhlcvBasic, &[]),
            sim_context: None,
        })
        .unwrap();
    let panel = view.panel_view();
    let mask = view.mask();
    let row = panel.index_of_date(dates[target_day]).unwrap();
    let mut base = vec![false; panel.securities.len()];
    qsuite_factor::fill_base_investable_row(panel, mask, row, &mut base);
    let base_ids: Vec<_> = base
        .iter()
        .enumerate()
        .filter_map(|(c, &ok)| ok.then_some(panel.securities[c].security_id.to_string()))
        .collect();
    assert_eq!(base_ids, ["600000.SH"]);

    // Even when sample_filter sets exclude_suspended=false and exclude_st=false, base investable is never relaxed
    let relaxed = qsuite_combine::Sampling {
        scope_universe: None,
        filter: Box::new(qsuite_combine::SampleFilter {
            exclude_suspended: false,
            exclude_st: false,
            ..Default::default()
        }),
        rank_within_filtered: true,
        predict_scope: qsuite_combine::PredictScope::Filtered,
    };
    let pool = view.sample_pool(Some(relaxed), false).unwrap().unwrap();
    let n = panel.securities.len();
    let pool_ids: Vec<_> = (0..n)
        .filter_map(|c| {
            pool.members[row * n + c].then_some(panel.securities[c].security_id.to_string())
        })
        .collect();
    assert_eq!(pool_ids, ["600000.SH"]);

    // GRU FeatureGrid and RollingFeatureWindow agree with the exact same base set
    let cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 2,
        min_valid_steps_ratio: 1.0,
        ..Default::default()
    };
    let grid = FeatureGrid::build(panel, mask, &[], &cfg).unwrap();
    let mut rolling = features::RollingFeatureWindow::new(panel, mask, &[], &cfg, 0, None).unwrap();
    rolling
        .advance_to(row + 1, 1, &AtomicBool::new(false))
        .unwrap();
    let grid_ids: Vec<_> = grid
        .sequence_members(row)
        .map(|c| panel.securities[c].security_id.to_string())
        .collect();
    let roll_ids: Vec<_> = rolling
        .sequence_members_active(row, None)
        .map(|c| panel.securities[c].security_id.to_string())
        .collect();
    assert_eq!(grid_ids, ["600000.SH"]);
    assert_eq!(roll_ids, ["600000.SH"]);

    // Also verify base row with pool=Some(relaxed) matches base_ids
    let grid_filtered = FeatureGrid::build_with_pool(
        panel,
        mask,
        &[],
        &GruTrainConfig {
            sample_filter: Some(Box::new(qsuite_combine::SampleFilter {
                exclude_suspended: false,
                exclude_st: false,
                ..Default::default()
            })),
            ..cfg
        },
        0,
        Some(1),
        Some(&pool),
    )
    .unwrap();
    let grid_filtered_ids: Vec<_> = grid_filtered
        .sequence_members(row)
        .map(|c| panel.securities[c].security_id.to_string())
        .collect();
    assert_eq!(grid_filtered_ids, ["600000.SH"]);
}

#[test]
fn dsl_operators_and_model_preprocess_follow_unified_semantics() {
    let d0 = TradeDate::from_ymd(2024, 1, 2).unwrap();
    let cols = 5usize;
    let securities: Vec<_> = (0..cols as u32)
        .map(|i| {
            SecurityInfo::stock(
                format!("6000{i:02}.SH").parse().unwrap(),
                Board::Main,
                "S",
                d0,
                None,
            )
            .unwrap()
        })
        .collect();
    let mut numeric = std::collections::HashMap::new();
    numeric.insert(
        AdjClose,
        ColumnBuffer::contiguous(vec![1.0, 1.0, 1.0, 1.0, 10.0], cols),
    );
    let panel = qsuite_factor::MarketPanel {
        market: qsuite_core::MarketDomain::CnA,
        interval: qsuite_core::BarInterval::D1,
        calendar_offset: 0,
        loaded: qsuite_factor::LoadedColumns {
            numeric,
            boolean: std::collections::HashMap::new(),
        },
        bar_times: vec![qsuite_core::BarTime::from_cn_a_trade_date(d0)],
        eval_start_idx: 0,
        latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(d0),
        asset_ids: Vec::new(),
        securities,
        adj_factor: ColumnBuffer::contiguous(vec![1.0; cols], cols),
        trade_status: ColumnBuffer::contiguous(vec![Some(TradeStatus::Trading); cols], cols),
        risk_status: ColumnBuffer::contiguous(vec![Some(RiskStatus::Normal); cols], cols),
        sector_group: ColumnBuffer::contiguous(vec![0; cols], cols),
        industry_group: ColumnBuffer::contiguous(vec![0; cols], cols),
        subindustry_group: ColumnBuffer::contiguous(vec![0; cols], cols),
    };
    let mask = UniverseMask::new(1, cols, vec![true; cols]).unwrap();

    // cs_zscore matches qsuite_combine::zscore bit-for-bit on zero-MAD input
    let z_spec =
        check_factor(&FactorSpec::parse_toml("[steps]\noutput = 'cs_zscore(close)'").unwrap())
            .unwrap();
    let dsl_z = qsuite_factor::evaluate_on_panel(&z_spec, &panel, &mask)
        .unwrap()
        .values;
    let mut model_z: Vec<_> = [1.0, 1.0, 1.0, 1.0, 10.0].into_iter().enumerate().collect();
    qsuite_combine::preprocess_section(&mut model_z, FeaturePreprocess::CsZscore, None);
    for (i, &actual) in dsl_z.iter().enumerate() {
        assert_eq!(actual.to_bits(), model_z[i].1.to_bits());
    }
    assert!((dsl_z[4] - 2.0).abs() < 1e-12);

    // cs_rank DSL is [0, 1], model preprocess CsRank is [-0.5, 0.5] via unit_rank - 0.5
    let r_spec =
        check_factor(&FactorSpec::parse_toml("[steps]\noutput = 'cs_rank(close)'").unwrap())
            .unwrap();
    let dsl_r = qsuite_factor::evaluate_on_panel(&r_spec, &panel, &mask)
        .unwrap()
        .values;
    let mut model_r: Vec<_> = [1.0, 1.0, 1.0, 1.0, 10.0].into_iter().enumerate().collect();
    qsuite_combine::preprocess_section(&mut model_r, FeaturePreprocess::CsRank, None);
    for (i, &actual) in dsl_r.iter().enumerate() {
        assert_eq!((actual - 0.5).to_bits(), model_r[i].1.to_bits());
    }
    assert_eq!(dsl_r[4], 1.0);
    assert_eq!(model_r[4].1, 0.5);

    // Singleton: DSL cs_rank is NaN, model preprocess CsRank is 0.0
    let single_mask = UniverseMask::new(1, cols, vec![false, false, false, false, true]).unwrap();
    let dsl_single = qsuite_factor::evaluate_on_panel(&r_spec, &panel, &single_mask)
        .unwrap()
        .values;
    assert!(dsl_single[4].is_nan());
    let mut model_single = vec![(4, 10.0)];
    qsuite_combine::preprocess_section(&mut model_single, FeaturePreprocess::CsRank, None);
    assert_eq!(model_single[0].1, 0.0);
}

#[test]
fn adaptive_gru_memory_budget_and_parallelism_planning() {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    assert_eq!(adaptive_gru_memory_limit_bytes(0), GIB as usize);
    assert_eq!(
        adaptive_gru_memory_limit_bytes(448 * MIB),
        128 * MIB as usize
    );
    assert_eq!(
        adaptive_gru_memory_limit_bytes(1024 * MIB),
        256 * MIB as usize
    );
    assert_eq!(adaptive_gru_memory_limit_bytes(2 * GIB), GIB as usize);
    assert_eq!(
        adaptive_gru_memory_limit_bytes(58 * GIB),
        (58 * GIB / 4) as usize
    );
    assert_eq!(
        adaptive_gru_memory_limit_bytes(128 * GIB),
        16 * GIB as usize
    );

    // GPU always degrades to (1, 1).
    assert_eq!(
        train::plan_gru_parallelism(false, 16, 8, 11, 3, 1024, 16 * GIB as usize),
        (1, 1)
    );
    // Physical core cap prevents SMT oversubscription (16 logical, 8 physical).
    assert_eq!(
        train::plan_gru_parallelism(true, 16, 8, 11, 1, 500 * MIB as usize, 16 * GIB as usize),
        (8, 1)
    );
    // Tight memory falls back to intra-fold multi-seed sharing.
    assert_eq!(
        train::plan_gru_parallelism(true, 8, 8, 11, 3, 4 * GIB as usize, 4 * GIB as usize),
        (1, 3)
    );
    assert_eq!(
        train::plan_gru_parallelism(true, 8, 8, 11, 3, 2 * GIB as usize, 4 * GIB as usize),
        (2, 3)
    );
}

#[test]
fn p0_parallel_fold_and_seed_training_is_bit_exact_with_recursive_extra_and_filter() {
    let (_dir, store, dates) = sized_market(100, false);
    let mut eval = eval_config(&dates);
    eval.start = dates[31];
    eval.end = Some(dates[42]);
    let extra = [FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 3, 1)'").unwrap()];
    let cfg = GruTrainConfig {
        scope_universe: None,
        feature_neutralize: None,
        window_mode: WindowMode::Rolling,
        train_window: 5,
        valid_window: 2,
        retrain_every: 2,
        embargo_days: None,
        label_horizon: 1,
        label_mode: LabelMode::CsRank,
        preprocess: FeaturePreprocess::CsZscore,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        sample_filter: Some(Box::new(qsuite_combine::SampleFilter {
            min_price: Some(qsuite_combine::Threshold(Decimal::from(1))),
            ..Default::default()
        })),
        rank_within_filtered: Some(true),
        predict_scope: Default::default(),
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            layer_norm: true,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 2,
            early_stopping_patience: 2,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
    };
    let stop = AtomicBool::new(false);
    let mut engine1 = DataEngine::new(store.clone());
    let out1 = run_gru_train_with_options(
        &mut engine1,
        &extra,
        &eval,
        &cfg,
        None,
        GruRuntimeOptions {
            compute_threads: Some(1),
            train_memory_budget_bytes: 512 * 1024 * 1024,
        },
        &stop,
        None,
    )
    .unwrap();
    let mut engine4 = DataEngine::new(store);
    let out4 = run_gru_train_with_options(
        &mut engine4,
        &extra,
        &eval,
        &cfg,
        None,
        GruRuntimeOptions {
            compute_threads: Some(4),
            train_memory_budget_bytes: 512 * 1024 * 1024,
        },
        &stop,
        None,
    )
    .unwrap();

    assert!(out1.folds.len() >= 3);
    assert_eq!(out1.spec_hash, out4.spec_hash);
    assert_eq!(out1.oos_predicted_cells, out4.oos_predicted_cells);
    assert_eq!(out1.folds.len(), out4.folds.len());
    for (a, b) in out1.folds.iter().zip(&out4.folds) {
        assert_eq!(a.fold_index, b.fold_index);
        assert_eq!(a.train_samples, b.train_samples);
        assert_eq!(a.valid_samples, b.valid_samples);
        assert_eq!(a.pred_samples, b.pred_samples);
        assert_eq!(a.seeds, b.seeds);
    }
    assert_eq!(out1.fold_models.len(), out4.fold_models.len());
    for (a, b) in out1.fold_models.iter().zip(&out4.fold_models) {
        assert_eq!(a.fold_index, b.fold_index);
        assert_eq!(a.seed, b.seed);
        assert_eq!(a.best_epoch, b.best_epoch);
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    assert_eq!(
        out1.oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        out4.oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        out1.eval.rank_ic.mean.unwrap().to_bits(),
        out4.eval.rank_ic.mean.unwrap().to_bits()
    );
}

#[test]
fn p0_parallel_crypto_gru_is_bit_exact() {
    let view = crypto_view_fixture(160);
    let eval_cfg = qsuite_eval::TimeSeriesEvalConfig {
        interval: qsuite_core::BarInterval::H1,
        start_time_ms: view.panel.bar_times[view.eval_start_idx].as_millis(),
        end_time_ms: Some(view.panel.bar_times.last().unwrap().as_millis()),
        norm_window_bars: Some(24),
        fee_bps: 5.0,
        position_mode: qsuite_eval::TimeSeriesPositionMode::LongShort,
        exec_price: qsuite_eval::ExecPriceMode::Open,
        z_max: 2.0,
        param_overrides: Vec::new(),
    };
    let config = GruTrainConfig {
        train_window: 30,
        valid_window: 12,
        label_horizon: 4,
        retrain_every: 12,
        seq_len: 8,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        preprocess: FeaturePreprocess::TsZscore,
        window_mode: WindowMode::Expanding,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.0,
            epochs: 2,
            early_stopping_patience: 2,
            seeds: vec![42],
            device: DevicePreference::Cpu,
            loss: GruLoss::NetSharpe,
            turnover_penalty: 0.005,
            trajectory_len: Some(16),
            ..Default::default()
        },
        ..Default::default()
    };
    let stop = AtomicBool::new(false);
    let out1 = train_crypto_gru_with_options(
        &view,
        &[],
        &config,
        &eval_cfg,
        true,
        GruRuntimeOptions {
            compute_threads: Some(1),
            train_memory_budget_bytes: 512 * 1024 * 1024,
        },
        &stop,
    )
    .unwrap();
    let out4 = train_crypto_gru_with_options(
        &view,
        &[],
        &config,
        &eval_cfg,
        true,
        GruRuntimeOptions {
            compute_threads: Some(4),
            train_memory_budget_bytes: 512 * 1024 * 1024,
        },
        &stop,
    )
    .unwrap();
    assert!(out1.folds.len() >= 3);
    assert_eq!(out1.oos_predicted_cells, out4.oos_predicted_cells);
    assert_eq!(
        out1.oos_positions
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        out4.oos_positions
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    for (a, b) in out1.fold_models.iter().zip(&out4.fold_models) {
        assert_eq!(a.fold_index, b.fold_index);
        assert_eq!(a.seed, b.seed);
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
}

#[test]
fn p0_parallel_training_stops_cleanly_on_cancel() {
    let (_dir, store, dates) = sized_market(100, false);
    let mut eval = eval_config(&dates);
    eval.start = dates[26];
    eval.end = Some(dates[40]);
    let cfg = GruTrainConfig {
        window_mode: WindowMode::Rolling,
        train_window: 8,
        valid_window: 3,
        retrain_every: 3,
        embargo_days: None,
        label_horizon: 2,
        label_mode: LabelMode::CsRank,
        preprocess: FeaturePreprocess::CsZscore,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 20,
            early_stopping_patience: 20,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    };
    let stop = AtomicBool::new(false);
    let mut engine = DataEngine::new(store);
    let mut seen = 0usize;
    let res = run_gru_train_with_options(
        &mut engine,
        &[],
        &eval,
        &cfg,
        None,
        GruRuntimeOptions {
            compute_threads: Some(4),
            train_memory_budget_bytes: 512 * 1024 * 1024,
        },
        &stop,
        Some(&mut |_p| {
            seen += 1;
            if seen >= 2 {
                stop.store(true, std::sync::atomic::Ordering::Release);
            }
        }),
    );
    assert!(matches!(res, Err(GruError::Cancelled)));
}

#[test]
fn p1_fused_gru_matches_candle_nn_reference_and_batched_gradients() {
    use candle_nn::{GRUConfig, Init, Module, RNN, VarBuilder, VarMap};

    // Verify auto-vectorizable fast math helpers against libm across near-zero and saturation.
    let mut xs = vec![
        -80.0_f32, -20.0, -10.0, -1.0, -0.1, -1e-3, -1e-6, 0.0, 1e-6, 1e-3, 0.1, 1.0, 10.0, 20.0,
        80.0,
    ];
    for k in -200..=200 {
        xs.push(k as f32 * 0.1);
    }
    for x in xs {
        let exact_exp = x.exp();
        let approx_exp = model::fast_exp_f32(x);
        let rel = (approx_exp - exact_exp).abs() / exact_exp.max(1e-30);
        assert!(
            rel < 1e-6,
            "fast_exp({x}): {approx_exp} vs {exact_exp} (rel={rel})"
        );

        let exact_sig = 1.0 / (1.0 + (-x).exp());
        let approx_sig = model::fast_sigmoid_f32(x);
        assert!(
            (approx_sig - exact_sig).abs() < 1e-6,
            "fast_sigmoid({x}): {approx_sig} vs {exact_sig}"
        );

        let exact_tanh = x.tanh();
        let approx_tanh = model::fast_tanh_f32(x);
        assert!(
            (approx_tanh - exact_tanh).abs() < 1e-6,
            "fast_tanh({x}): {approx_tanh} vs {exact_tanh}"
        );
    }

    let device = Device::Cpu;
    let features = 6usize;
    let batch = 9usize;
    let steps = 5usize;
    let x_vec: Vec<f32> = (0..batch * steps * features)
        .map(|i| (((i * 37) % 101) as f32 - 50.0) * 0.03)
        .collect();
    let target_vec: Vec<f32> = (0..batch)
        .map(|i| ((i * 19) % 50) as f32 * 0.02 - 0.5)
        .collect();
    let target = Tensor::from_vec(target_vec, batch, &device).unwrap();
    let x_btf = Tensor::from_vec(x_vec.clone(), (batch, steps, features), &device).unwrap();
    let x_tfb = x_btf.permute((1, 2, 0)).unwrap().contiguous().unwrap();

    for num_layers in [1usize, 2] {
        for layer_norm in [false, true] {
            let hyper = GruHyperParams {
                hidden_size: 8,
                num_layers,
                layer_norm,
                dropout: 0.0,
                loss: GruLoss::Mse,
                epochs: 1,
                early_stopping_patience: 1,
                days_per_batch: 2,
                seeds: vec![42],
                device: DevicePreference::Cpu,
                ..Default::default()
            };
            let model = GruModel::new(features, &hyper, 123, &device).unwrap();
            let bytes = model.to_bytes().unwrap();

            // Build reference candle_nn::GRU from the exact same safetensors bytes.
            let loaded = candle_core::safetensors::load_buffer(&bytes, &device).unwrap();
            let vars = VarMap::new();
            let vb = VarBuilder::from_varmap(&vars, candle_core::DType::F32, &device);
            let zero = Init::Const(0.0);
            let init = GRUConfig {
                w_ih_init: zero,
                w_hh_init: zero,
                ..GRUConfig::default()
            };
            let ref_layers: Vec<_> = (0..num_layers)
                .map(|l| {
                    let in_dim = if l == 0 { features } else { hyper.hidden_size };
                    candle_nn::gru(in_dim, hyper.hidden_size, init, vb.pp(format!("gru_{l}")))
                        .unwrap()
                })
                .collect();
            let ref_norm = layer_norm
                .then(|| candle_nn::layer_norm(hyper.hidden_size, 1e-5, vb.pp("norm")).unwrap());
            let ref_out = candle_nn::Linear::new(
                vb.pp("output")
                    .get_with_hints((1, hyper.hidden_size), "weight", zero)
                    .unwrap(),
                Some(vb.pp("output").get_with_hints(1, "bias", zero).unwrap()),
            );
            for (name, var) in vars.data().lock().unwrap().iter() {
                var.set(&loaded[name]).unwrap();
            }
            let mut seq = x_btf.clone();
            let mut ref_pred = None;
            for (i, layer) in ref_layers.iter().enumerate() {
                let states = layer.seq(&seq).unwrap();
                if i + 1 == ref_layers.len() {
                    let mut h = states.last().unwrap().h().clone();
                    if let Some(n) = &ref_norm {
                        h = n.forward(&h).unwrap();
                    }
                    ref_pred = Some(ref_out.forward(&h).unwrap().squeeze(1).unwrap());
                } else {
                    let hs: Vec<_> = states.iter().map(|s| s.h()).collect();
                    seq = Tensor::stack(&hs, 1).unwrap();
                }
            }
            let ref_pred_t = ref_pred.unwrap();
            let ref_vals: Vec<f32> = ref_pred_t.to_vec1().unwrap();
            let ref_loss = section_loss(&ref_pred_t, &target, GruLoss::Mse).unwrap();
            let ref_grads = ref_loss.backward().unwrap();

            let fused_pred_t = model.forward_tfb(&x_tfb, None).unwrap();
            let fused_vals: Vec<f32> = fused_pred_t.to_vec1().unwrap();
            let fused_loss = section_loss(&fused_pred_t, &target, GruLoss::Mse).unwrap();
            let fused_grads = fused_loss.backward().unwrap();

            let view = model.inference_view().unwrap();
            let view_vals: Vec<f32> = view.predict_tfb(&x_tfb).unwrap();

            for i in 0..batch {
                let err_train = (fused_vals[i] - ref_vals[i]).abs();
                let err_view = (view_vals[i] - ref_vals[i]).abs();
                assert!(
                    err_train < 1e-5,
                    "layers={num_layers} ln={layer_norm} i={i} train={:.8} ref={:.8}",
                    fused_vals[i],
                    ref_vals[i]
                );
                assert!(
                    err_view < 1e-5,
                    "layers={num_layers} ln={layer_norm} i={i} view={:.8} ref={:.8}",
                    view_vals[i],
                    ref_vals[i]
                );
            }

            // Direct backward gradient parity against candle_nn::GRU for every parameter.
            let ref_map = vars.data().lock().unwrap();
            for (name, fused_var) in model.named_variables() {
                let ref_var = &ref_map[name];
                match (fused_grads.get(fused_var), ref_grads.get(ref_var)) {
                    (None, None) => continue,
                    (Some(fg), Some(rg)) => {
                        let fv: Vec<f32> = fg.flatten_all().unwrap().to_vec1().unwrap();
                        let rv: Vec<f32> = rg.flatten_all().unwrap().to_vec1().unwrap();
                        for (k, (a, b)) in fv.iter().zip(&rv).enumerate() {
                            assert!(
                                (a - b).abs() < 1e-4,
                                "layers={num_layers} ln={layer_norm} param={name}[{k}]: fused={a} ref={b}"
                            );
                        }
                    }
                    (a, b) => panic!(
                        "layers={num_layers} ln={layer_norm} param={name} grad presence mismatch: fused={}, ref={}",
                        a.is_some(),
                        b.is_some()
                    ),
                }
            }
            drop(ref_map);

            // Verify safetensors round-trip via from_bytes matches bit-for-bit.
            let reloaded = GruModel::from_bytes(features, &hyper, &bytes, &device).unwrap();
            let re_vals: Vec<f32> = reloaded
                .inference_view()
                .unwrap()
                .predict_tfb(&x_tfb)
                .unwrap();
            assert_eq!(re_vals, view_vals);
        }
    }

    // Verify batched multi-day gradients and chunked gradient accumulation match (< 1e-4),
    // including AdamW step parity.
    let hyper = GruHyperParams {
        hidden_size: 8,
        num_layers: 1,
        layer_norm: true,
        dropout: 0.0,
        loss: GruLoss::IcLoss,
        epochs: 1,
        early_stopping_patience: 1,
        days_per_batch: 4,
        seeds: vec![42],
        device: DevicePreference::Cpu,
        ..Default::default()
    };
    let model = GruModel::new(features, &hyper, 77, &device).unwrap();
    let make_day = |seed: usize, rows: usize| features::CachedDaySection {
        securities: rows,
        values: (0..steps * features * rows)
            .map(|i| (((i + seed * 13) % 89) as f32 - 44.0) * 0.02)
            .collect(),
        targets: (0..rows)
            .map(|i| (((i + seed * 7) % 100) as f32 / 100.0) - 0.5)
            .collect(),
    };
    let d1 = make_day(1, 14);
    let d2 = make_day(2, 18);
    let d3 = make_day(3, 12);
    let d4 = make_day(4, 16);
    let days = [&d1, &d2, &d3, &d4];
    let (x_batched, counts) =
        features::pack_cached_days_tfb(&days, steps, features, &device).unwrap();
    let p_batched = model.forward_tfb(&x_batched, None).unwrap();
    let mut losses = Vec::new();
    let mut offset = 0usize;
    for (d, &len) in days.iter().zip(&counts) {
        let t = Tensor::from_slice(&d.targets, len, &device).unwrap();
        losses.push(
            section_loss(
                &p_batched.narrow(0, offset, len).unwrap(),
                &t,
                GruLoss::IcLoss,
            )
            .unwrap(),
        );
        offset += len;
    }
    let grads_batched = Tensor::stack(&losses, 0)
        .unwrap()
        .mean_all()
        .unwrap()
        .backward()
        .unwrap();

    let mut sep_losses = Vec::new();
    for d in days {
        let (x, _) = features::pack_cached_days_tfb(&[d], steps, features, &device).unwrap();
        let t = Tensor::from_slice(&d.targets, d.securities, &device).unwrap();
        sep_losses.push(
            section_loss(&model.forward_tfb(&x, None).unwrap(), &t, GruLoss::IcLoss).unwrap(),
        );
    }
    let grads_sep = Tensor::stack(&sep_losses, 0)
        .unwrap()
        .mean_all()
        .unwrap()
        .backward()
        .unwrap();

    for var in model.variables() {
        match (grads_batched.get(&var), grads_sep.get(&var)) {
            (None, None) => continue,
            (Some(b_t), Some(s_t)) => {
                let gb: Vec<f32> = b_t.flatten_all().unwrap().to_vec1().unwrap();
                let gs: Vec<f32> = s_t.flatten_all().unwrap().to_vec1().unwrap();
                for (a, b) in gb.iter().zip(&gs) {
                    assert!((a - b).abs() < 1e-4, "grad mismatch: batched={a} sep={b}");
                }
            }
            (a, b) => panic!(
                "grad presence mismatch: batched={}, sep={}",
                a.is_some(),
                b.is_some()
            ),
        }
    }

    // Verify chunked gradient accumulation (micro_batch_days=1 and 2) matches single-pass (4)
    // after a full AdamW step. Use Mse so output.bias has a non-degenerate gradient
    // (under mean-centered IcLoss, output.bias gradient is pure fp32 cancellation ~1e-9).
    let mse_hyper = GruHyperParams {
        loss: GruLoss::Mse,
        ..hyper.clone()
    };
    let cache = features::FoldTensorCache {
        steps,
        features,
        train_days: vec![
            make_day(1, 14),
            make_day(2, 18),
            make_day(3, 12),
            make_day(4, 16),
        ],
        valid_days: vec![make_day(9, 15)],
    };
    let stop = AtomicBool::new(false);
    let abort = AtomicBool::new(false);
    let completed = std::sync::atomic::AtomicUsize::new(0);
    let m_full = GruModel::new(features, &mse_hyper, 77, &device).unwrap();
    let init_bytes = m_full.to_bytes().unwrap();
    train::fit_seed_for_test(
        &m_full, &cache, &mse_hyper, 42, &device, 4, 4, true, &stop, &abort, 0, 1, &completed,
    )
    .unwrap();
    let full_bytes = m_full.to_bytes().unwrap();
    let full_w = candle_core::safetensors::load_buffer(&full_bytes, &device).unwrap();
    for micro in [1usize, 2] {
        let m_acc = GruModel::from_bytes(features, &mse_hyper, &init_bytes, &device).unwrap();
        train::fit_seed_for_test(
            &m_acc, &cache, &mse_hyper, 42, &device, micro, 1, true, &stop, &abort, 0, 1,
            &completed,
        )
        .unwrap();
        let acc_bytes = m_acc.to_bytes().unwrap();
        let acc_w = candle_core::safetensors::load_buffer(&acc_bytes, &device).unwrap();
        for (name, ft) in &full_w {
            let fv: Vec<f32> = ft.flatten_all().unwrap().to_vec1().unwrap();
            let av: Vec<f32> = acc_w[name].flatten_all().unwrap().to_vec1().unwrap();
            for (a, b) in fv.iter().zip(&av) {
                assert!(
                    (a - b).abs() < 1e-5,
                    "micro={micro} param={name}: acc={b} full={a}"
                );
            }
        }
    }
}

#[test]
fn p2_sharded_gru_train_and_finalize_is_bit_exact_with_recursive_extra_and_filter() {
    let (_dir, store, dates) = sized_market(100, false);
    let mut eval = eval_config(&dates);
    eval.start = dates[31];
    eval.end = Some(dates[42]);
    let extra = vec![FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 3, 1)'").unwrap()];
    let cfg = GruTrainConfig {
        scope_universe: None,
        feature_neutralize: None,
        window_mode: WindowMode::Rolling,
        train_window: 5,
        valid_window: 2,
        retrain_every: 2,
        embargo_days: None,
        label_horizon: 1,
        label_mode: LabelMode::CsRank,
        preprocess: FeaturePreprocess::CsZscore,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        sample_filter: Some(Box::new(qsuite_combine::SampleFilter {
            min_price: Some(qsuite_combine::Threshold(Decimal::from(1))),
            ..Default::default()
        })),
        rank_within_filtered: Some(true),
        predict_scope: Default::default(),
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            layer_norm: true,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 2,
            early_stopping_patience: 2,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
    };
    let stop = AtomicBool::new(false);
    let opts = GruRuntimeOptions {
        compute_threads: Some(2),
        train_memory_budget_bytes: 512 * 1024 * 1024,
    };

    let mut full_engine = DataEngine::new(store.clone());
    let full = run_gru_train_with_options(
        &mut full_engine,
        &extra,
        &eval,
        &cfg,
        None,
        opts,
        &stop,
        None,
    )
    .unwrap();

    let mut prep_engine = DataEngine::new(store.clone());
    let info = prepare_gru_schedule(&mut prep_engine, &extra, &eval, &cfg, &stop).unwrap();
    assert_eq!(info.total_folds, full.folds.len());
    assert!(info.total_folds >= 4);
    assert_eq!(info.spec_hash, full.spec_hash);

    let mid = info.total_folds / 2;
    let mut s1_engine = DataEngine::new(store.clone());
    let s1 = run_gru_shard_with_options(
        &mut s1_engine,
        &extra,
        &eval,
        &cfg,
        0..mid,
        info.total_folds,
        opts,
        &stop,
        None,
    )
    .unwrap();
    let mut s2_engine = DataEngine::new(store.clone());
    let mut s2_progress = Vec::new();
    let mut on_s2_progress = |p: GruTrainProgress| {
        s2_progress.push((p.fold_index, p.folds_total));
    };
    let s2 = run_gru_shard_with_options(
        &mut s2_engine,
        &extra,
        &eval,
        &cfg,
        mid..info.total_folds,
        info.total_folds,
        opts,
        &stop,
        Some(&mut on_s2_progress),
    )
    .unwrap();
    assert!(!s2_progress.is_empty());
    assert!(s2_progress.iter().all(|&(fold_idx, folds_total)| {
        folds_total == info.total_folds && fold_idx >= mid && fold_idx < folds_total
    }));

    // Pass shards in reverse order to verify finalize sorts and stitches deterministically.
    let mut fin_engine = DataEngine::new(store);
    let sharded = finalize_gru_shards(
        &mut fin_engine,
        &extra,
        &eval,
        &cfg,
        None,
        vec![
            GruShardFinalInput {
                fold_start: s2.fold_start,
                fold_end: s2.fold_end,
                oos_row_start: s2.oos_row_start,
                oos_row_end: s2.oos_row_end,
                securities_count: s2.securities_count,
                oos_predicted_cells: s2.oos_predicted_cells,
                folds: s2.folds,
                fold_models: s2.fold_models,
                oos_signals_slice: s2.oos_signals_slice,
            },
            GruShardFinalInput {
                fold_start: s1.fold_start,
                fold_end: s1.fold_end,
                oos_row_start: s1.oos_row_start,
                oos_row_end: s1.oos_row_end,
                securities_count: s1.securities_count,
                oos_predicted_cells: s1.oos_predicted_cells,
                folds: s1.folds,
                fold_models: s1.fold_models,
                oos_signals_slice: s1.oos_signals_slice,
            },
        ],
        &stop,
    )
    .unwrap();

    assert_eq!(sharded.spec_hash, full.spec_hash);
    assert_eq!(sharded.oos_predicted_cells, full.oos_predicted_cells);
    assert_eq!(sharded.folds.len(), full.folds.len());
    for (a, b) in sharded.folds.iter().zip(&full.folds) {
        assert_eq!(a.fold_index, b.fold_index);
        assert_eq!(a.train_samples, b.train_samples);
        assert_eq!(a.valid_samples, b.valid_samples);
        assert_eq!(a.pred_samples, b.pred_samples);
        assert_eq!(a.seeds, b.seeds);
    }
    assert_eq!(sharded.fold_models.len(), full.fold_models.len());
    for (a, b) in sharded.fold_models.iter().zip(&full.fold_models) {
        assert_eq!(a.fold_index, b.fold_index);
        assert_eq!(a.seed, b.seed);
        assert_eq!(a.best_epoch, b.best_epoch);
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    assert_eq!(
        sharded
            .oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        full.oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        sharded.eval.rank_ic.mean.map(f64::to_bits),
        full.eval.rank_ic.mean.map(f64::to_bits)
    );
    assert_eq!(
        sharded.eval.portfolio.ir.map(f64::to_bits),
        full.eval.portfolio.ir.map(f64::to_bits)
    );
}

#[test]
fn gru_slice_active_extra_indices_matches_subset_bit_exact_and_supports_mixed_widths() {
    let (_dir, store, dates) = sized_market(16, false);
    let eval = eval_config(&dates);
    let mut cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::None,
        train_window: 10,
        valid_window: 0,
        retrain_every: 5,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    cfg.gru.hidden_size = 4;
    cfg.gru.num_layers = 1;
    cfg.gru.epochs = 2;
    cfg.gru.days_per_batch = 2;
    cfg.gru.seeds = vec![7];
    cfg.gru.device = DevicePreference::Cpu;

    let f0 = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
    let f1 = FactorSpec::parse_toml("[steps]\noutput = 'open'").unwrap();
    let f2 = FactorSpec::parse_toml("[steps]\noutput = 'high'").unwrap();
    let stop = AtomicBool::new(false);

    // Baseline: trained directly on [f0, f1] without slices.
    let mut engine_sub = DataEngine::new(store.clone());
    let subset_out = run_gru_train_with_slices_options(
        &mut engine_sub,
        &[f0.clone(), f1.clone()],
        &[],
        0,
        &eval,
        &cfg,
        None,
        GruRuntimeOptions::default(),
        &stop,
        None,
    )
    .unwrap();

    // Sliced: trained on [f0, f1, f2] with GruSlice picking only [0, 1].
    let slices = vec![GruSlice {
        slice_seq: 0,
        effective_date: dates[0],
        extra_indices: vec![0, 1],
    }];
    let mut engine_sliced = DataEngine::new(store.clone());
    let sliced_out = run_gru_train_with_slices_options(
        &mut engine_sliced,
        &[f0.clone(), f1.clone(), f2.clone()],
        &slices,
        0,
        &eval,
        &cfg,
        None,
        GruRuntimeOptions::default(),
        &stop,
        None,
    )
    .unwrap();

    assert_eq!(sliced_out.fold_models.len(), subset_out.fold_models.len());
    for (s, b) in sliced_out.fold_models.iter().zip(&subset_out.fold_models) {
        assert_eq!(s.active_extra_indices, Some(vec![0, 1]));
        assert_eq!(b.active_extra_indices, None);
        assert_eq!(s.safetensors_bytes, b.safetensors_bytes);
    }
    assert_eq!(
        sliced_out
            .oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        subset_out
            .oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    // Inference with sliced models matches direct subset inference bit-exact.
    let mut engine_p1 = DataEngine::new(store.clone());
    let pred_sub = predict_gru_signals_cancellable(
        &mut engine_p1,
        &eval,
        &[f0.clone(), f1.clone()],
        &cfg,
        &subset_out.fold_models,
        &stop,
    )
    .unwrap();
    let mut engine_p2 = DataEngine::new(store.clone());
    let pred_sliced = predict_gru_signals_cancellable(
        &mut engine_p2,
        &eval,
        &[f0.clone(), f1.clone(), f2.clone()],
        &cfg,
        &sliced_out.fold_models,
        &stop,
    )
    .unwrap();
    assert_eq!(
        pred_sliced.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
        pred_sub.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
    );

    // Mixed-width folds in a single bundle: slice 0 uses [0, 1], slice 1 uses [0, 1, 2].
    let mixed_slices = vec![
        GruSlice {
            slice_seq: 0,
            effective_date: dates[0],
            extra_indices: vec![0, 1],
        },
        GruSlice {
            slice_seq: 1,
            effective_date: dates[35],
            extra_indices: vec![0, 1, 2],
        },
    ];
    let mut engine_mixed = DataEngine::new(store.clone());
    let mixed_out = run_gru_train_with_slices_options(
        &mut engine_mixed,
        &[f0.clone(), f1.clone(), f2.clone()],
        &mixed_slices,
        4,
        &eval,
        &cfg,
        None,
        GruRuntimeOptions::default(),
        &stop,
        None,
    )
    .unwrap();
    assert!(mixed_out.folds.len() >= 2);
    assert_eq!(mixed_out.folds[0].fold_index, 4);
    assert_eq!(mixed_out.folds[0].slice_seq, Some(0));
    assert_eq!(
        mixed_out.fold_models[0].active_extra_indices,
        Some(vec![0, 1])
    );
    let last_m = mixed_out.fold_models.last().unwrap();
    assert_eq!(last_m.active_extra_indices, Some(vec![0, 1, 2]));
    let blob = encode_gru_models_blob(&mixed_out.fold_models).unwrap();
    let decoded = decode_gru_models_blob(&blob).unwrap();
    let mut engine_mp = DataEngine::new(store);
    let mixed_pred = predict_gru_signals_cancellable(
        &mut engine_mp,
        &eval,
        &[f0, f1, f2],
        &cfg,
        &decoded,
        &stop,
    )
    .unwrap();
    assert!(mixed_pred.iter().any(|v| v.is_finite()));
}

#[test]
fn gru_non_sharded_and_sharded_rolling_slices_late_start_bit_exact() {
    let (_dir, store, dates) = sized_market(16, false);
    let eval = eval_config(&dates);
    let n = 16usize;
    let mut cfg = GruTrainConfig {
        feature_set: BuiltinFeatureSet::None,
        train_window: 10,
        valid_window: 0,
        retrain_every: 1,
        embargo_days: Some(2),
        label_horizon: 1,
        seq_len: 3,
        min_valid_steps_ratio: 0.5,
        ..Default::default()
    };
    cfg.gru.hidden_size = 4;
    cfg.gru.num_layers = 1;
    cfg.gru.epochs = 1;
    cfg.gru.days_per_batch = 2;
    cfg.gru.seeds = vec![17];
    cfg.gru.device = DevicePreference::Cpu;

    let extra = vec![
        FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        FactorSpec::parse_toml("[steps]\noutput = 'open'").unwrap(),
    ];
    // First rolling slice starts strictly after eval.start (dates[30]) so oos_row_start > 0.
    let slices = vec![
        GruSlice {
            slice_seq: 0,
            effective_date: dates[34],
            extra_indices: vec![0],
        },
        GruSlice {
            slice_seq: 1,
            effective_date: dates[38],
            extra_indices: vec![0, 1],
        },
    ];
    let fp_cfg = qsuite_eval::FingerprintConfig::default();
    let stop = AtomicBool::new(false);
    let opts = GruRuntimeOptions {
        compute_threads: Some(2),
        train_memory_budget_bytes: 512 * 1024 * 1024,
    };

    let mut full_engine = DataEngine::new(store.clone());
    let full = run_gru_train_with_slices_options(
        &mut full_engine,
        &extra,
        &slices,
        0,
        &eval,
        &cfg,
        Some(&fp_cfg),
        opts,
        &stop,
        None,
    )
    .unwrap();

    let mut prep_engine = DataEngine::new(store.clone());
    let info =
        prepare_gru_schedule_with_slices(&mut prep_engine, &extra, &slices, &eval, &cfg, &stop)
            .unwrap();
    assert!(info.total_folds >= 4);
    let mid = info.total_folds / 2;
    let mut s1_engine = DataEngine::new(store.clone());
    let s1 = run_gru_shard_with_slices_options(
        &mut s1_engine,
        &extra,
        &slices,
        0,
        &eval,
        &cfg,
        0..mid,
        info.total_folds,
        opts,
        &stop,
        None,
    )
    .unwrap();
    assert!(s1.oos_row_start > 0);
    let mut s2_engine = DataEngine::new(store.clone());
    let s2 = run_gru_shard_with_slices_options(
        &mut s2_engine,
        &extra,
        &slices,
        0,
        &eval,
        &cfg,
        mid..info.total_folds,
        info.total_folds,
        opts,
        &stop,
        None,
    )
    .unwrap();

    let mut fin_engine = DataEngine::new(store);
    let sharded = finalize_gru_shards_with_slices(
        &mut fin_engine,
        &extra,
        &slices,
        0,
        &eval,
        &cfg,
        Some(&fp_cfg),
        vec![
            GruShardFinalInput {
                fold_start: s1.fold_start,
                fold_end: s1.fold_end,
                oos_row_start: s1.oos_row_start,
                oos_row_end: s1.oos_row_end,
                securities_count: s1.securities_count,
                oos_predicted_cells: s1.oos_predicted_cells,
                folds: s1.folds,
                fold_models: s1.fold_models,
                oos_signals_slice: s1.oos_signals_slice,
            },
            GruShardFinalInput {
                fold_start: s2.fold_start,
                fold_end: s2.fold_end,
                oos_row_start: s2.oos_row_start,
                oos_row_end: s2.oos_row_end,
                securities_count: s2.securities_count,
                oos_predicted_cells: s2.oos_predicted_cells,
                folds: s2.folds,
                fold_models: s2.fold_models,
                oos_signals_slice: s2.oos_signals_slice,
            },
        ],
        &stop,
    )
    .unwrap();

    assert_eq!(full.oos_signals.len(), sharded.oos_signals.len());
    assert_eq!(full.oos_signals.len() % n, 0);
    assert!(full.oos_signals.len() > s1.oos_row_start * n);
    assert!(
        full.oos_signals[..s1.oos_row_start * n]
            .iter()
            .all(|v| v.is_nan())
    );
    assert!(
        full.oos_signals[s1.oos_row_start * n..]
            .iter()
            .any(|v| v.is_finite())
    );
    assert_eq!(full.spec_hash, sharded.spec_hash);
    assert_eq!(full.oos_predicted_cells, sharded.oos_predicted_cells);
    assert_eq!(full.folds, sharded.folds);
    assert_eq!(full.fold_models.len(), sharded.fold_models.len());
    for (a, b) in full.fold_models.iter().zip(&sharded.fold_models) {
        assert_eq!(a.fold_index, b.fold_index);
        assert_eq!(a.seed, b.seed);
        assert_eq!(a.best_epoch, b.best_epoch);
        assert_eq!(a.active_extra_indices, b.active_extra_indices);
        assert_eq!(a.safetensors_bytes, b.safetensors_bytes);
    }
    assert_eq!(
        full.oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        sharded
            .oos_signals
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        full.eval.rank_ic.mean.map(f64::to_bits),
        sharded.eval.rank_ic.mean.map(f64::to_bits)
    );
    assert_eq!(
        full.eval.portfolio.ir.map(f64::to_bits),
        sharded.eval.portfolio.ir.map(f64::to_bits)
    );
    assert!(full.fingerprint.is_some());
    assert_eq!(
        serde_json::to_vec(&full.fingerprint).unwrap(),
        serde_json::to_vec(&sharded.fingerprint).unwrap()
    );
}
