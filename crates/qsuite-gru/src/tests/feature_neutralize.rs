use super::*;
use crate::features::RollingFeatureWindow;
use qsuite_combine::{SampleFilter, Threshold};
use qsuite_core::{SecurityIndustry, ShareCapital};

fn config() -> GruTrainConfig {
    GruTrainConfig {
        feature_neutralize: Some(serde_json::from_str(r#"{"mode":"sector_size"}"#).unwrap()),
        train_window: 5,
        valid_window: 2,
        retrain_every: 3,
        label_horizon: 1,
        seq_len: 3,
        min_valid_steps_ratio: 0.,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        preprocess: FeaturePreprocess::CsRank,
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            epochs: 1,
            days_per_batch: 2,
            seeds: vec![7, 11],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn factor(expr: &str) -> FactorSpec {
    FactorSpec::parse_toml(&format!("[steps]\noutput='{expr}'")).unwrap()
}

#[test]
fn grid_and_rolling_use_each_steps_own_exposures_and_validity() {
    let (_dir, store, dates) = sized_market(40, false);
    let cfg = config();
    let mut engine = DataEngine::new(store);
    let extras = check_gru_extras(&[factor("close"), factor("open")]).unwrap();
    let fields = feature_fields_for_config(&cfg, &extras);
    assert!(fields.contains(&CircCap));
    let ctx = EvalContext::prepare(&mut engine, &eval_config(&dates), 8, fields).unwrap();
    let mut panel = ctx.panel().clone();
    let n = panel.securities.len();
    let day = panel.eval_start_idx;
    let start = day + 1 - cfg.seq_len;
    let mut cap = Vec::new();
    let mut sectors = Vec::new();
    for row in 0..panel.rows() {
        for i in 0..n {
            sectors.push(if i == 0 {
                qsuite_factor::MISSING_GROUP
            } else {
                ((row + i) % 3) as u16
            });
            let good =
                !(row == day && i == 1 || row == start && i == 2 || row == day + 1 && i >= 30);
            cap.push(if good {
                ((i * (row + 7) + row) % 41 + 1) as f64
            } else {
                0.
            });
        }
    }
    panel.sector_group = ColumnBuffer::contiguous(sectors, n);
    panel
        .loaded
        .numeric
        .insert(CircCap, ColumnBuffer::contiguous(cap, n));
    let grid =
        FeatureGrid::build_from_with_threads(&panel, ctx.mask(), &extras, &cfg, start, Some(2))
            .unwrap();
    let mut rolling =
        RollingFeatureWindow::new(&panel, ctx.mask(), &extras, &cfg, start, None).unwrap();
    rolling
        .advance_to(day + 2, 2, &AtomicBool::new(false))
        .unwrap();
    let batch = grid.sequence_window(day);
    assert_eq!(batch.securities, (1..n).collect::<Vec<_>>());
    assert!(!grid.valid_steps(day)[1]);
    assert!(!grid.valid_steps(start)[2]);
    assert!(grid.valid_steps(day + 1).iter().all(|v| !*v));
    let actual = rolling.sequence_window(day);
    assert_eq!(batch.securities, actual.securities);
    assert_eq!(batch.values, actual.values);
    let predicted = rolling.extract_predict_day_tfb_active(day, Some(&[1, 0]));
    assert_eq!(predicted.securities, batch.securities);
    let mut labels = vec![1.; n];
    labels[4] = f32::NAN;
    let train = rolling
        .extract_labeled_day_section_active(day, &labels, 1, Some(&[1, 0]))
        .unwrap();
    assert_eq!(train.securities, n - 2);
    for step in 0..cfg.seq_len {
        let row = start + step;
        for channel in 0..batch.features {
            let f = if channel >= 8 { 17 - channel } else { channel };
            let mut group_sums = [0.; 3];
            let mut dot = 0.;
            let mut norm = 0.;
            let mut size_norm = 0.;
            let mut j = 0;
            for (i, &col) in batch.securities.iter().enumerate() {
                let x = batch.values[(i * batch.steps + step) * batch.features + channel];
                let tf = step * batch.features + f;
                assert_eq!(
                    predicted.values[tf * batch.securities.len() + i].to_bits(),
                    x.to_bits()
                );
                if col != 4 {
                    assert_eq!(
                        train.values[tf * train.securities + j].to_bits(),
                        x.to_bits()
                    );
                    j += 1;
                }
                if !grid.valid_steps(row)[col] {
                    assert_eq!(x, 0.);
                    continue;
                }
                let size = panel.loaded.numeric[&CircCap].row(row)[col].ln_1p();
                let x = f64::from(x);
                group_sums[usize::from(panel.sector_group.row(row)[col])] += x;
                norm += x * x;
                dot += x * size;
                size_norm += size * size;
            }
            if channel == 8 {
                assert!(norm > 0.);
            }
            assert!(group_sums.iter().all(|x| x.abs() <= 1e-6 * norm.sqrt()));
            assert!(dot.abs() <= 1e-6 * (norm * size_norm).sqrt());
        }
    }
    let mut strict = cfg;
    strict.min_valid_steps_ratio = 1.;
    let grid = FeatureGrid::build_from(&panel, ctx.mask(), &extras, &strict, start).unwrap();
    assert_eq!(
        grid.sequence_window(day).securities,
        (3..n).collect::<Vec<_>>()
    );
}

#[test]
fn zero_residual_is_valid_but_inactive_or_missing_channels_do_not_rescue_a_sequence() {
    let (_dir, store, dates) = sized_market(40, false);
    let mut cfg = config();
    cfg.feature_set = BuiltinFeatureSet::None;
    let extras = check_gru_extras(&[factor("volume"), factor("close / (open - open)")]).unwrap();
    let mut engine = DataEngine::new(store);
    let ctx = EvalContext::prepare(
        &mut engine,
        &eval_config(&dates),
        6,
        feature_fields_for_config(&cfg, &extras),
    )
    .unwrap();
    let mut panel = ctx.panel().clone();
    let n = panel.cols();
    let cells = n * panel.rows();
    panel.loaded.numeric.insert(
        CircCap,
        ColumnBuffer::contiguous((0..cells).map(|k| 1. + (k % n) as f64).collect(), n),
    );
    panel.sector_group = ColumnBuffer::contiguous(vec![0; cells], n);
    let mut rolling =
        RollingFeatureWindow::new(&panel, ctx.mask(), &extras, &cfg, 0, None).unwrap();
    let day = panel.eval_start_idx;
    rolling
        .advance_to(day + 1, 1, &AtomicBool::new(false))
        .unwrap();
    let valid = rolling.extract_predict_day_tfb_active(day, Some(&[0]));
    assert_eq!(valid.securities.len(), n);
    assert!(valid.values.iter().all(|v| *v == 0.));
    assert!(
        rolling
            .extract_predict_day_tfb_active(day, Some(&[1]))
            .securities
            .is_empty()
    );
    assert!(
        rolling
            .extract_labeled_day_section_active(day, &vec![1.; n], 1, Some(&[1]))
            .is_none()
    );
    assert_eq!(rolling.sequence_members_active(day, Some(&[1])).count(), 0);
}

fn publish_sectors(store: &DataStore, dates: &[TradeDate], width: usize) {
    let mut groups = Vec::new();
    let mut caps = Vec::new();
    for i in 0..width {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        let name = ["银行", "电子", "医药"][i % 3];
        groups.push(SecurityIndustry {
            security_id: id,
            in_date: dates[0],
            out_date: None,
            sector: name.into(),
            industry: format!("{name}细分"),
            subindustry: format!("{name}三级"),
        });
        caps.push(ShareCapital {
            security_id: id,
            change_date: dates[0],
            total_shares: 1_000_000_000,
            circulating_shares: 100_000_000 + 1_000_000 * (i % 13) as i64,
        });
    }
    store.publish_security_industry(&groups).unwrap();
    store.publish_share_capital(&caps).unwrap();
}

#[test]
fn recursive_slices_share_daily_projection_and_replay_identically_across_shards() {
    let (_dir, store, dates) = sized_market(80, false);
    publish_sectors(&store, &dates, 80);
    let mut cfg = config();
    cfg.sample_filter = Some(Box::new(SampleFilter {
        min_price: Some(Threshold(Decimal::from(160))),
        ..Default::default()
    }));
    cfg.predict_scope = Some(qsuite_combine::PredictScope::All);
    cfg.preprocess = FeaturePreprocess::CsZscore;
    let mut eval = eval_config(&dates);
    eval.start = dates[31];
    let extras = [
        factor("ts_sma(close,3,1)"),
        factor("open / close"),
        factor("high"),
    ];
    let slices = [
        GruSlice {
            slice_seq: 1,
            effective_date: dates[0],
            extra_indices: vec![1, 0],
        },
        GruSlice {
            slice_seq: 2,
            effective_date: dates[27],
            extra_indices: vec![2],
        },
        GruSlice {
            slice_seq: 3,
            effective_date: dates[34],
            extra_indices: vec![0, 2],
        },
    ];
    let stop = AtomicBool::new(false);
    let opts = GruRuntimeOptions {
        compute_threads: Some(2),
        ..Default::default()
    };
    let mut engine = DataEngine::new(store);
    let probe = TrainObservation::default();
    let full = run_gru_train_observed(
        &mut engine,
        &extras,
        &slices,
        4,
        &eval,
        &cfg,
        None,
        opts,
        &stop,
        None,
        Some(&probe),
    )
    .unwrap();
    let plan = prepare_gru_schedule_with_slices(&mut engine, &extras, &slices, &eval, &cfg, &stop)
        .unwrap();
    assert_eq!(plan.spec_hash, full.spec_hash);
    assert!(probe.snapshot()["feature_neutralize"].is_string());
    let mut off = cfg.clone();
    off.feature_neutralize = None;
    assert_ne!(
        full.spec_hash,
        prepare_gru_schedule_with_slices(&mut engine, &extras, &slices, &eval, &off, &stop)
            .unwrap()
            .spec_hash
    );
    assert_eq!(full.folds[0].slice_seq, Some(1));
    assert_eq!(full.folds[1].slice_seq, Some(2));
    assert_eq!(full.folds.last().unwrap().slice_seq, Some(3));
    for fold in &full.folds {
        let summary = fold.feature_neutralize.as_ref().unwrap();
        let days = dates
            .iter()
            .filter(|&&d| d >= fold.pred_start && d <= fold.pred_end)
            .count() as u64;
        let width = if fold.slice_seq == Some(2) { 9 } else { 10 };
        assert_eq!(summary.column_days, days * width);
        assert!(summary.reference_cells < 80 * summary.column_days);
        assert!(summary.reference_cells >= 50 * summary.column_days);
        assert_eq!(summary.valid_cells, summary.reference_cells);
        assert!(summary.zero_columns > 0);
        assert!(summary.observation_digest.is_none());
    }
    let last = plan.total_folds - 1;
    let shards = [1..last, 0..1, last..plan.total_folds]
        .into_iter()
        .map(|range| {
            let part = run_gru_shard_with_slices_options(
                &mut engine,
                &extras,
                &slices,
                4,
                &eval,
                &cfg,
                range,
                plan.total_folds,
                opts,
                &stop,
                None,
            )
            .unwrap();
            assert_eq!(part.spec_hash, full.spec_hash);
            GruShardFinalInput {
                fold_start: part.fold_start,
                fold_end: part.fold_end,
                oos_row_start: part.oos_row_start,
                oos_row_end: part.oos_row_end,
                securities_count: part.securities_count,
                oos_predicted_cells: part.oos_predicted_cells,
                folds: part.folds,
                fold_models: part.fold_models,
                oos_signals_slice: part.oos_signals_slice,
            }
        })
        .collect();
    let combined = finalize_gru_shards_with_slices(
        &mut engine,
        &extras,
        &slices,
        4,
        &eval,
        &cfg,
        None,
        shards,
        &stop,
    )
    .unwrap();
    assert_eq!(full.fold_models, combined.fold_models);
    assert_eq!(full.folds, combined.folds);
    assert_eq!(full.oos_signals, combined.oos_signals);
    let scores = predict_gru_signals(&mut engine, &eval, &extras, &cfg, &full.fold_models).unwrap();
    assert_eq!(scores, full.oos_signals);
}

fn publish_cne5(store: &DataStore, dates: &[TradeDate]) {
    use qsuite_core::cne5::{Cne5ExposureRow, SECTOR_CODES, SPEC_VERSION};
    use qsuite_store::{Cne5Source, PartitionedTableManifest};
    publish_sectors(store, dates, 40);
    store.publish_financial_report(&[]).unwrap();
    let mut manifest = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    let mut session = store.begin_publish().unwrap();
    let mut years = BTreeMap::<_, Vec<_>>::new();
    for i in 0..40 {
        for (t, &date) in dates.iter().enumerate() {
            if i == t % 40 {
                continue;
            }
            years.entry(date.year()).or_default().push(Cne5ExposureRow {
                security_id: format!("6000{i:02}.SH").parse().unwrap(),
                trade_date: date,
                styles: std::array::from_fn(|k| ((i * (k + 3) + t) % 11) as f32 - 5.),
                sector_code: SECTOR_CODES[i % 2],
                in_est_universe: false,
                est_weight: 0.,
                specific_ret_c2c: None,
                specific_ret_o2o: None,
            });
        }
    }
    for &date in dates {
        manifest.tables.cne5_digests.insert(
            date,
            [
                format!("{:064x}", date.days_since_epoch()),
                "0".repeat(64),
                "0".repeat(64),
            ],
        );
    }
    manifest.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: years.values().map(|v| v.len() as u64).sum(),
        partitions: years
            .iter()
            .map(|(&year, rows)| session.stage_cne5_year(year, rows).unwrap())
            .collect(),
        latest_trade_date: Some(dates.last().unwrap().to_string()),
    });
    manifest.tables.cne5_factor_return = Some(session.stage_cne5_returns(&[]).unwrap());
    manifest.tables.cne5_source = Some(Cne5Source {
        spec_version: SPEC_VERSION.into(),
        snapshot_digest: manifest.cne5_source_hash().unwrap(),
        years: BTreeMap::new(),
        openings: BTreeMap::new(),
    });
    session.commit(manifest).unwrap();
}

#[test]
fn cne5_grid_requires_view_and_training_reports_only_observation_dates() {
    let (_dir, store, dates) = sized_market(40, false);
    publish_cne5(&store, &dates);
    let manifest = store.read_manifest().unwrap();
    let mut cfg = config();
    cfg.feature_neutralize =
        Some(serde_json::from_str(r#"{"mode":"cne5","cne5_styles":["size","bp"]}"#).unwrap());
    let eval = eval_config(&dates);
    let mut engine = DataEngine::new(store);
    let fields = feature_fields_for_config(&cfg, &[]);
    assert_eq!(fields, feature_fields(cfg.feature_set, &[]));
    let ctx = EvalContext::prepare(&mut engine, &eval, 10, fields).unwrap();
    let failed = FeatureGrid::build(ctx.panel(), ctx.mask(), &[], &cfg);
    assert!(matches!(failed,Err(GruError::Combine(e)) if e.to_string().contains("CNE5")));
    let grid = FeatureGrid::build_on_view(ctx.0, &[], &cfg, 1, None).unwrap();
    for (row, date) in ctx.dates().iter().enumerate().skip(1) {
        let missing = dates.binary_search(date).unwrap() % 40;
        assert_eq!(grid.valid_steps(row).iter().filter(|v| **v).count(), 39);
        assert!(!grid.valid_steps(row)[missing]);
    }
    let out = run_gru_train_with_fingerprint(&mut engine, &[], &eval, &cfg, None).unwrap();
    for fold in &out.folds {
        let stats = fold.feature_neutralize.as_ref().unwrap();
        let days: Vec<_> = dates
            .iter()
            .copied()
            .filter(|&d| d >= fold.pred_start && d <= fold.pred_end)
            .collect();
        assert_eq!(stats.column_days, days.len() as u64 * 8);
        assert_eq!(stats.uncovered_exposures, stats.column_days);
        assert_eq!(stats.valid_cells, stats.column_days * 39);
        assert_eq!(
            stats.observation_digest,
            Some(manifest.cne5_observation_digest(&days).unwrap())
        );
    }
    let scores = predict_gru_signals(&mut engine, &eval, &[], &cfg, &out.fold_models).unwrap();
    assert_eq!(scores, out.oos_signals);
    let daily = predict_gru_signals_for_backtest(
        &mut engine,
        &eval,
        &[],
        &cfg,
        &out.fold_models,
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(daily[&eval.start].len(), 40);
}

#[test]
fn crypto_grid_and_training_reject_feature_neutralization() {
    let cfg = config();
    let view = crypto_view_fixture(128);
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

    assert!(
        matches!(TsFeatureGrid::build(&view,&[],&cfg,10),Err(GruError::InvalidConfig(e)) if e.contains("feature_neutralize"))
    );
    assert!(
        matches!(train_crypto_gru(&view,&[],&cfg,&eval_cfg,false,&AtomicBool::new(false)),Err(GruError::InvalidConfig(e)) if e.contains("feature_neutralize"))
    );
}
