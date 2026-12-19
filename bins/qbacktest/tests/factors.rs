use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use qbacktest::{resolve_factors, run_with_io};
use qsuite_backtest::BacktestConfig;
use qsuite_combine::{
    CombineConfig, CombineInputFactor, encode_fold_models_blob, predict_combo_signals, run_combine,
};
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
use qsuite_factor::FactorSpec;
use qsuite_factor_store::{
    CreateFactorInput, CreateLgbmFactorInput, FactorSource, FactorStore, LgbmInputFactorSnapshot,
};
use qsuite_storage::{PathSource, StorageLayout, sqlite::SqliteConfig};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{FactorView, Symbol};
use sha2::{Digest, Sha256};

const RECENTLY_LISTED: &str = "600009.SH";

fn market_fixture(layout: &StorageLayout) -> (DataStore, Vec<TradeDate>) {
    let store = DataStore::new(layout.market_dir());
    let first = CALENDAR_START_DATE.days_since_epoch();
    let dates: Vec<_> = (0..120)
        .map(|row| TradeDate::from_days_since_epoch(first + row + (row + 2) / 5 * 2).unwrap())
        .collect();
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();

    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut constituents = Vec::new();
    for col in 0..10 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        let list_row = if col == 9 { 61 } else { 0 };
        constituents.push(IndexConstituent::new(index, id, dates[list_row], None).unwrap());
        securities
            .push(SecurityInfo::stock(id, Board::Main, "Stock", dates[list_row], None).unwrap());
        let price = |row| Decimal::from(100 + col * 6 + row as i32 * (col + 1));
        for (row, &date) in dates.iter().enumerate().skip(list_row) {
            let close = price(row);
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                pre_close: price(row.saturating_sub(1)),
                open: close,
                high: close,
                low: close,
                close,
                volume: 10_000,
                amount: close * Decimal::from(10_000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
    }
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let price = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_index_tables(&index_bars, &constituents)
        .unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    (store, dates)
}

fn baseline(layout: &StorageLayout) -> FactorStore {
    let factors = FactorStore::open_cli_default(layout.db_path());
    use qsuite_factor_store::{CreateStudyInput, PhaseKind, StudyPhaseBinding, StudySegmentInput};
    factors
        .create_study(CreateStudyInput {
            name: "baseline",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 2,
            neutralize: "market",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Research".into(),
                start_date: "1990-12-19".into(),
                end_date: None,
            }],
            phases: &[
                PhaseKind::FactorMining,
                PhaseKind::FactorCombine,
                PhaseKind::StrategyBacktest,
            ]
            .map(|phase_kind| StudyPhaseBinding {
                phase_kind,
                segment_seq: 1,
            }),
            set_default: true,
        })
        .unwrap();
    factors
}

#[test]
fn archived_and_expression_factors_drive_point_in_time_trades() {
    let home = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(home.path().into(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let (market, dates) = market_fixture(&layout);
    let factors = baseline(&layout);
    let records = [
        ("price", "[steps]\noutput = 'close'"),
        ("mom_20d", "[steps]\noutput = 'ts_ret(close, 20)'"),
    ]
    .map(|(name, expr_toml)| {
        factors
            .create_factor(CreateFactorInput {
                name: Some(name),
                expr_toml,
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            })
            .unwrap()
    });
    let parent_ids = records.each_ref().map(|record| record.id);
    let inputs = records.each_ref().map(|record| CombineInputFactor {
        id: Some(record.id),
        name: record.name.clone().unwrap(),
        spec: FactorSpec::parse_toml(&record.expr_toml).unwrap(),
    });
    let mut eval = EvalConfig::new(dates[72]);
    eval.end = Some(dates[95]);
    eval.universe = UniverseSpec::AllStock;
    eval.benchmark = Some("000300.SH".parse().unwrap());
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.min_list_days = 2;
    let mut combine = CombineConfig {
        train_window: 25,
        valid_window: 5,
        label_horizon: 2,
        retrain_every: 7,
        ..CombineConfig::default()
    };
    combine.lgbm.num_boost_round = 8;
    combine.lgbm.min_data_in_leaf = 5;
    combine.lgbm.num_threads = 1;
    let report = run_combine(
        &mut qsuite_data_engine::DataEngine::new(market.clone()),
        &inputs,
        &eval,
        &combine,
    )
    .unwrap();
    assert!(report.fold_models.len() > 1);
    let bundle = encode_fold_models_blob(&report.fold_models).unwrap();
    let sha = qsuite_storage::blobs::put_blob(&layout.blobs_dir(), &bundle).unwrap();
    let snapshots: Vec<_> = report
        .factors
        .iter()
        .zip(&records)
        .map(|(meta, record)| LgbmInputFactorSnapshot {
            id: meta.id,
            name: meta.name.clone(),
            expr_hash: meta.expr_hash.clone(),
            warmup_days: meta.warmup_days,
            expr_toml: record.expr_toml.clone(),
        })
        .collect();
    let (lgbm, _) = factors
        .create_lgbm_factor(CreateLgbmFactorInput {
            factor_set_id: None,
            base_factor_id: None,
            name: Some("lgbm_v1"),
            description: None,
            parent_ids: &parent_ids,
            train_min_list_days: eval.min_list_days,
            input_factors: &snapshots,
            report: &report,
            model_blob_sha256: &sha,
        })
        .unwrap();

    let start = 65;
    let end = 98;
    let mut config = BacktestConfig {
        benchmark: None,
        initial_cash: Decimal::from(10_000_000),
        ..BacktestConfig::new(dates[start], dates[end])
    };
    let entries = ["lgbm_v1".into(), "mom_20d".into()];
    let sqlite = SqliteConfig::default();
    config.factors = resolve_factors(&entries, &layout, &sqlite, &market, &config, None).unwrap();
    assert!(dates[start] < report.fold_models[0].pred_start);
    assert!(dates[end - 1] > report.fold_models.last().unwrap().pred_end);
    let expected_lgbm = &config.factors["lgbm_v1"];
    let numeric = resolve_factors(
        &[lgbm.id.to_string(), parent_ids[1].to_string()],
        &layout,
        &sqlite,
        &market,
        &config,
        None,
    )
    .unwrap();
    for (id, name) in [(lgbm.id, "lgbm_v1"), (parent_ids[1], "mom_20d")] {
        assert_eq!(numeric[&id.to_string()], config.factors[name]);
        assert_eq!(numeric[name], config.factors[name]);
    }
    for &date in &dates[start - 1..=end] {
        let factors = &expected_lgbm[&date];
        assert_eq!(factors.len(), 10);
        assert!(factors.iter().all(|entry| entry.value.is_finite()));
        assert!(
            factors
                .windows(2)
                .all(|pair| pair[0].symbol < pair[1].symbol)
        );
        assert!(
            !config.factors["mom_20d"][&date]
                .iter()
                .any(|entry| entry.symbol.as_str() == RECENTLY_LISTED)
        );
    }

    let fold_checks = [(dates[start - 1], &report.fold_models[0])]
        .into_iter()
        .chain(
            report
                .fold_models
                .iter()
                .map(|model| (model.pred_start, model)),
        )
        .chain([(dates[end], report.fold_models.last().unwrap())]);
    let input_specs = inputs.map(|input| input.spec);
    for (date, model) in fold_checks {
        let single_fold = predict_combo_signals(
            &mut qsuite_data_engine::DataEngine::new(market.clone()),
            date,
            date,
            &eval.universe,
            eval.benchmark,
            eval.min_list_days,
            combine.preprocess,
            &input_specs,
            std::slice::from_ref(model),
            None,
        )
        .unwrap();
        let predicted: BTreeMap<_, _> = single_fold[&date]
            .iter()
            .map(|(id, value)| (Symbol::from_str(&id.to_string()), value.to_bits()))
            .collect();
        for entry in &expected_lgbm[&date] {
            assert_eq!(entry.value.to_bits(), predicted[&entry.symbol]);
        }
    }

    let plugin = build_factor_plugin(
        &home.path().join("plugin"),
        include_str!("fixtures/factor_trader.rs"),
    );
    let export = home.path().join("report");
    let (code, error) = factor_cli(
        &layout,
        &plugin,
        dates[start],
        dates[end],
        &["lgbm_v1", "mom_20d"],
        &[
            "--export-dir",
            export.to_str().unwrap(),
            "--cash",
            "10000000",
        ],
    );
    assert_eq!(code, 0, "{error}");
    let trades = fs::read_to_string(export.join("trades.csv")).unwrap();
    assert_eq!(trades.lines().skip(1).count(), end - start + 1);
    for (row, trade) in (start..=end).zip(trades.lines().skip(1)) {
        let fields: Vec<_> = trade.split(',').collect();
        let symbol = top_factor(&expected_lgbm[&dates[row - 1]]);
        assert_eq!(
            fields[1..5],
            [
                dates[row].to_string(),
                symbol.to_string(),
                "Buy".into(),
                "100".into()
            ]
        );
    }

    let standalone = Command::new(env!("CARGO_BIN_EXE_qbacktest"))
        .current_dir(home.path().join("plugin"))
        .args(["inspect", "--format", "json"])
        .arg(&plugin)
        .output()
        .unwrap();
    assert!(
        standalone.status.success(),
        "{}",
        String::from_utf8_lossy(&standalone.stderr)
    );
    let inspection: serde_json::Value = serde_json::from_slice(&standalone.stdout).unwrap();
    assert_eq!(inspection["metadata"]["name"], "factor-trader");
    use qsuite_backtest_store::{BacktestStore, CreateStrategyInput, RecordBuildSuccessInput};
    let store = BacktestStore::open_cli(layout.db_path()).unwrap();
    let source = include_str!("fixtures/factor_trader.rs");
    let strategy = store
        .create_strategy(&CreateStrategyInput {
            name: "demo".into(),
            source_code: source.into(),
            ..Default::default()
        })
        .unwrap()
        .strategy;
    let build = store
        .record_strategy_build_success(
            strategy.id,
            &RecordBuildSuccessInput {
                source_code: source.into(),
                source_sha256: format!("{:x}", Sha256::digest(source.as_bytes())),
                ..Default::default()
            },
        )
        .unwrap();
    let (code, error) = factor_cli(
        &layout,
        &plugin,
        dates[start],
        dates[end],
        &["signal=price", "mom_20d"],
        &[
            "--study",
            "baseline",
            "--save",
            "--strategy-id",
            &strategy.id.to_string(),
            "--strategy-build-id",
            &build.id.to_string(),
            "--cash",
            "10000000",
        ],
    );
    assert_eq!(code, 0, "{error}");
    let saved = store.list_runs(None).unwrap().remove(0);
    assert_eq!(saved.strategy_id, Some(strategy.id));
    assert_eq!(saved.strategy_build_id, Some(build.id));
    assert_eq!(saved.factor_bindings[0].slot, "signal");
    assert_eq!(saved.factor_bindings[0].factor_id, records[0].id);
    assert_eq!(
        saved.factor_bindings[0].factor_name.as_deref(),
        Some("price")
    );
    assert_eq!(saved.factor_bindings[0].factor_kind, "expr");
    let trades = store.get_run(&saved.id.to_string()).unwrap().trades;
    assert!(!trades.is_empty());
    assert!(trades.iter().all(|t| t.security_id == RECENTLY_LISTED));
    let model = &sha;
    fs::write(layout.blob_path(model).unwrap(), b"tampered model").unwrap();
    let error = resolve_factors(&entries, &layout, &sqlite, &market, &config, None)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("SHA-256 mismatch") && error.contains(model),
        "{error}"
    );
    let (code, error) = factor_cli(
        &layout,
        &plugin,
        dates[start],
        dates[end],
        &["lgbm_v1", "mom_20d"],
        &[],
    );
    assert_eq!(code, 2, "{error}");
    assert!(
        error.contains("SHA-256 mismatch") && error.contains(model),
        "{error}"
    );
}

#[test]
fn archived_gru_drives_trades_from_prior_observations() {
    use qsuite_factor_store::{CreateGruFactorInput, FactorStatus};
    use qsuite_gru::{
        BuiltinFeatureSet, DevicePreference, GruHyperParams, GruLoss, GruTrainConfig,
        encode_gru_models_blob, run_gru_train,
    };

    let home = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(home.path().into(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let (market, dates) = market_fixture(&layout);
    let mut eval = EvalConfig::new(dates[72]);
    eval.end = Some(dates[95]);
    eval.universe = "000300.SH".parse().unwrap();
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.min_list_days = 2;
    let config = GruTrainConfig {
        train_window: 12,
        valid_window: 4,
        label_horizon: 2,
        retrain_every: 7,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 2,
        gru: GruHyperParams {
            hidden_size: 3,
            epochs: 1,
            dropout: 0.0,
            loss: GruLoss::Mse,
            device: DevicePreference::Cpu,
            ..GruHyperParams::default()
        },
        ..GruTrainConfig::default()
    };
    let mut engine = qsuite_data_engine::DataEngine::new(market.clone());
    let trained = run_gru_train(&mut engine, &[], &eval, &config).unwrap();
    let context = engine.resident_view().unwrap();
    assert!(trained.folds.len() > 1);
    let bundle = encode_gru_models_blob(&trained.fold_models).unwrap();
    let sha = qsuite_storage::blobs::put_blob(&layout.blobs_dir(), &bundle).unwrap();
    let factors = baseline(&layout);
    let (factor, _) = factors
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru_v1"),
            description: None,
            status: FactorStatus::Evaluated,
            source: FactorSource::Manual,
            study_id: Some(factors.resolve_study(Some("baseline")).unwrap().id),
            segment_seq: Some(1),
            factor_set_id: None,
            model_blob_sha256: &sha,
            gru_config: &config,
            extra_factors: &[],
            folds: &trained.folds,
            oos_predicted_cells: trained.oos_predicted_cells,
            report: &trained.eval,
            fingerprint: None,
        })
        .unwrap();
    let plugin = build_factor_plugin(
        &home.path().join("plugin"),
        r#"
use qsuite_strategy_sdk::{
    OrderRequest, OrderType, Side, Strategy, StrategyContext, StrategyMeta, StrategyResult,
    export_strategy,
};

#[derive(Default)]
struct GruTrader;

impl Strategy for GruTrader {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "gru-trader".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        if let Some(top) = ctx.factors("signal").iter().max_by(|a, b| a.value.total_cmp(&b.value)) {
            ctx.submit_order(&OrderRequest::new(top.symbol, Side::Buy, 100, OrderType::Market))?;
        }
        Ok(())
    }
}

export_strategy!(GruTrader);
"#,
    );
    let end = dates[93];
    let export = home.path().join("gru-report");
    let (code, error) = factor_cli(
        &layout,
        &plugin,
        dates[65],
        end,
        &["signal=gru_v1"],
        &[
            "--study",
            "baseline",
            "--save",
            "--export-dir",
            export.to_str().unwrap(),
            "--cash",
            "10000000",
        ],
    );
    assert_eq!(code, 0, "{error}");
    let trades = fs::read_to_string(export.join("trades.csv")).unwrap();
    let first = trained.fold_models[0].pred_start;
    assert_eq!(first, dates[71]);
    let securities = &context.panel().securities;
    let mut expected = Vec::new();
    for &date in &dates[72..=93] {
        let trading_row = dates.binary_search(&date).unwrap();
        let obs_row = context
            .obs_dates()
            .binary_search(&dates[trading_row - 1])
            .unwrap();
        let scores =
            &trained.oos_signals[obs_row * securities.len()..(obs_row + 1) * securities.len()];
        let mut rows: Vec<_> = securities
            .iter()
            .zip(scores)
            .filter(|(_, value)| value.is_finite())
            .map(|(security, &value)| FactorView {
                symbol: Symbol::from_str(&security.security_id.to_string()),
                value,
            })
            .collect();
        rows.sort_by_key(|row| row.symbol);
        expected.push((date.to_string(), top_factor(&rows).to_string()));
    }
    let actual: Vec<_> = trades
        .lines()
        .skip(1)
        .map(|line| {
            let fields: Vec<_> = line.split(',').collect();
            assert_eq!(&fields[3..5], &["Buy", "100"]);
            (fields[1].to_string(), fields[2].to_string())
        })
        .collect();
    assert_eq!(actual, expected);

    let study = factors.resolve_study(Some("baseline")).unwrap();
    let (bound, bindings) = qbacktest::resolve_in_study(
        Some(&study),
        &[format!("signal={}", factor.id)],
        &layout,
        &SqliteConfig::default(),
        &market,
        &BacktestConfig::new(dates[65], dates[98]),
        None,
    )
    .unwrap();
    let saved = qsuite_backtest_store::BacktestStore::open_cli(layout.db_path())
        .unwrap()
        .list_runs(None)
        .unwrap()
        .remove(0);
    assert_eq!(saved.study_id, Some(study.id));
    assert_eq!(saved.segment_seq, Some(study.current_segment_seq));
    assert_eq!(saved.factor_bindings, bindings);
    assert_eq!(bindings[0].slot, "signal");
    assert_eq!(bindings[0].factor_kind, "gru");
    assert_eq!(bindings[0].factor_id, factor.id);
    assert_eq!(bound["signal"].first_key_value().unwrap().0, &first);
    assert!(!bound["signal"][&dates[97]].is_empty());
    fs::write(layout.blob_path(&sha).unwrap(), b"corrupt").unwrap();
    let (code, error) = factor_cli(&layout, &plugin, dates[65], end, &["gru_v1"], &[]);
    assert_eq!(code, 2, "{error}");
    assert!(error.contains("SHA-256 mismatch"), "{error}");
}

fn top_factor(factors: &[FactorView]) -> Symbol {
    factors
        .iter()
        .max_by(|a, b| a.value.total_cmp(&b.value))
        .unwrap()
        .symbol
}

fn build_factor_plugin(root: &Path, source: &str) -> PathBuf {
    use qsuite_strategy_compiler::{CompileOutcome, StrategyCompiler};
    let compiler = StrategyCompiler::new(
        StorageLayout::new(root.into(), PathSource::Cli),
        env!("CARGO"),
        env!("CARGO_BIN_EXE_qbacktest"),
    );
    let outcome = compiler.compile(source).unwrap();
    let CompileOutcome::Succeeded { source_sha256, .. } = outcome else {
        panic!("{outcome:?}")
    };
    compiler.cached_plugin_path(&source_sha256)
}

fn factor_cli(
    layout: &StorageLayout,
    plugin: &Path,
    start: TradeDate,
    end: TradeDate,
    factors: &[&str],
    extra: &[&str],
) -> (u8, String) {
    let config = layout.home_dir.join("qsuited.toml");
    fs::write(&config, "[paths]\nhome_dir = '.'\n").unwrap();
    let mut args = vec![
        "qbacktest".into(),
        "run".into(),
        plugin.as_os_str().to_owned(),
        "--config".into(),
        config.into_os_string(),
    ];
    args.extend([
        "--start".into(),
        OsString::from(start.to_string()),
        "--end".into(),
        end.to_string().into(),
    ]);
    for factor in factors {
        args.extend(["--factor", factor].map(Into::into));
    }
    args.extend(extra.iter().map(OsString::from));
    let mut stderr = Vec::new();
    let code = run_with_io(args, &mut Vec::new(), &mut stderr);
    (code, String::from_utf8(stderr).unwrap())
}

#[test]
fn malformed_and_duplicate_factor_flags_exit_with_usage_error() {
    let home = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(home.path().into(), PathSource::Cli);
    let date = CALENDAR_START_DATE;
    for (factors, message) in [
        (&[""][..], "invalid --factor"),
        (&["alpha=combo:blend"][..], "invalid --factor"),
        (&["1bad=price"][..], "invalid --factor"),
        (
            &["signal=price", "signal=mom_20d"][..],
            "duplicate --factor",
        ),
        (&["0"][..], "invalid --factor"),
        (&["lgbm_v1", "lgbm_v1"][..], "duplicate --factor target"),
        (&["01", "1"][..], "duplicate --factor target"),
    ] {
        let (code, error) = factor_cli(
            &layout,
            Path::new("unused-plugin"),
            date,
            date,
            factors,
            &[],
        );
        assert_eq!(code, 1, "{error}");
        assert!(error.contains(message), "{error}");
    }
}
