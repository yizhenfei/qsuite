use std::{
    env, fs,
    io::{Read, Write},
    path::Path,
    process::{Command, Stdio},
    sync::Barrier,
    thread,
};

use qsuite_backtest_types::{BacktestMetrics, BacktestRunInput, DailyEquityRow, StoredTradeInput};
use qsuite_core::TradeDate;
use qsuite_factor_service::{CreateMiningRunInput, FactorService};
use qsuite_jobs::{CostPolicy, JobManager, JobStatus, JobsConfig, SubmitMiningJobRequest};
use qsuite_storage::{PathSource, StorageLayout, sqlite};

use rusqlite::Connection;
use rust_decimal::Decimal;
use serde_json::Value;

use super::*;
mod workbench_tests;

fn date(value: &str) -> TradeDate {
    value.parse().unwrap()
}

fn decimal(value: &str) -> Decimal {
    value.parse().unwrap()
}

fn result() -> BacktestRunInput {
    let start = date("2024-01-02");
    let end = date("2024-01-03");
    let initial_cash = Decimal::from(1_000_000);
    let final_equity = decimal("999995.0001");
    let metrics = BacktestMetrics {
        trading_days: 2,
        start_date: start,
        end_date: end,
        initial_cash,
        final_equity,
        total_return: Some(-0.0000049999),
        cagr: None,
        benchmark_total_return: None,
        benchmark_annualized_return: None,
        excess_return: None,
        annualized_excess_return: None,
        volatility: None,
        sharpe: None,
        sortino: None,
        max_drawdown: 0.0000049999,
        max_drawdown_peak_date: Some(start),
        max_drawdown_trough_date: Some(end),
        max_drawdown_recovery_date: None,
        max_drawdown_days: 1,
        calmar: None,
        information_ratio: None,
        daily_win_rate: None,
        total_fills: 1,
        closed_trades: 0,
        trade_win_rate: None,
        profit_loss_ratio: None,
        avg_daily_turnover: None,
        turnover: None,
        utilization: None,
        min_utilization: None,
        utilization_error: None,
        capacity_wan: None,
        cost_ratio: None,
        trades_per_year: None,
        total_commission: decimal("5.0000"),
        total_stamp_duty: Decimal::ZERO,
        total_transfer_fee: decimal("0.0100"),
        total_dividend_tax: Decimal::ZERO,
        total_slippage_cost: Decimal::ZERO,
        reject_stats: Default::default(),
        notices: Vec::new(),
        yearly: Vec::new(),
    };
    let equity_curve = vec![
        DailyEquityRow {
            trade_date: start,
            cash: initial_cash,
            market_value: Decimal::ZERO,
            total_equity: initial_cash,
            daily_return: None,
            benchmark_close: None,
            benchmark_nav: None,
            drawdown: 0.0,
            position_count: 0,
            turnover_amount: Decimal::ZERO,
            unrealized_pnl: Decimal::ZERO,
            margin_used: Decimal::ZERO,
            cumulative_funding: Decimal::ZERO,
        },
        DailyEquityRow {
            trade_date: end,
            cash: decimal("998994.9901"),
            market_value: decimal("1000.0100"),
            total_equity: final_equity,
            daily_return: metrics.total_return,
            benchmark_close: Some(decimal("3500.0123")),
            benchmark_nav: Some(0.999999),
            drawdown: metrics.max_drawdown,
            position_count: 1,
            turnover_amount: decimal("1000.0000"),
            unrealized_pnl: Decimal::ZERO,
            margin_used: Decimal::ZERO,
            cumulative_funding: Decimal::ZERO,
        },
    ];
    BacktestRunInput {
        market: "cn_a".into(),
        bar_interval: "1d".into(),
        quote_currency: "CNY".into(),
        max_leverage: Decimal::ONE,
        total_funding_pnl: Decimal::ZERO,
        liquidation_count: 0,
        holdings_attribution: None,
        strategy_name: "strategy".into(),
        strategy_version: "1.2.3".into(),
        strategy_description: "demo".into(),
        start_date: start,
        end_date: end,
        benchmark: Some("000300.SH".into()),
        initial_cash,
        config_json: serde_json::json!({"initial_cash":initial_cash.to_string()}),
        params: [("window".into(), "10".into())].into(),
        data_latest_date: date("2024-02-01"),
        metrics,
        equity_curve,
        trades: vec![StoredTradeInput {
            order_id: 42,
            trade_date: end,
            security_id: "510300.SH".into(),
            side: "Buy".into(),
            qty: Decimal::from(100),
            price: decimal("10.0000"),
            amount: decimal("1000.0000"),
            commission: decimal("5.0000"),
            stamp_duty: Decimal::ZERO,
            transfer_fee: decimal("0.0100"),
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: None,
        }],
        timing: None,
    }
}

fn create_factor(store: &FactorService, name: &str, formula: &str, parents: &[String]) -> i64 {
    let checked = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, formula).unwrap();
    let parent_ids: Vec<i64> = parents
        .iter()
        .map(|p| {
            store
                .resolve_factor_id(qsuite_core::MarketDomain::CnA, p)
                .unwrap()
        })
        .collect();
    let outcome = store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some(name),
            description: Some("factor from test"),
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked,
                parents: &parent_ids,
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let id = match outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let study_id = store.resolve_study(None).unwrap().id;
    store
        .attach_factor_to_study(
            study_id,
            id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap();
    id
}

#[test]
fn both_stores_can_write_after_initializing_in_either_order() {
    for factors_first in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("db/qsuite.db");
        let factors = FactorService::open_pool_default(&path).unwrap();
        let create_price = || {
            seed_study(&factors, "default");
            create_factor(&factors, "price", "[steps]\noutput = 'close'", &[])
        };
        let price_id = factors_first.then(create_price);
        let backtests = BacktestStore::open_cli(&path).unwrap();
        assert!(backtests.list_runs(None).unwrap().is_empty());
        if !factors_first {
            assert!(
                factors
                    .list_factors(&Default::default())
                    .unwrap()
                    .is_empty()
            );
        }
        let price_id = price_id.unwrap_or_else(create_price);
        let saved = backtests
            .save_run(Some("trial"), "test-hash", result())
            .unwrap();
        let volume_id = create_factor(
            &factors,
            "volume",
            "[steps]\noutput = 'volume'",
            &["price".into()],
        );
        assert_eq!(factors.get_factor("price").unwrap().id, price_id);
        assert_eq!(factors.get_factor("volume").unwrap().id, volume_id);
        assert_eq!(factors.get_factor("volume").unwrap().parent_ids, [price_id]);
        assert_eq!(
            BacktestStore::open_cli(&path)
                .unwrap()
                .get_run("trial")
                .unwrap()
                .summary,
            saved
        );
    }
}

const WRITES: usize = 32;
const FACTOR_PROCESS_DB: &str = "QSUITE_TEST_FACTOR_PROCESS_DB";

fn write_mining_runs(path: &Path, model: &str) {
    let store = FactorService::open_pool_default(path).unwrap();
    for _ in 0..WRITES {
        store
            .create_mining_run_in_arena(
                1,
                CreateMiningRunInput {
                    model,
                    endpoint: "https://example.test",
                    config_hash: "test",
                    config_toml: "[llm]",
                },
            )
            .unwrap();
    }
}

#[test]
#[ignore]
fn factor_writer_subprocess() {
    let path = env::var_os(FACTOR_PROCESS_DB).unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
    write_mining_runs(Path::new(&path), "child");
}

#[test]
fn concurrent_readers_and_stores_share_one_database() {
    let root = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(root.path().join("home"), PathSource::Cli);
    let path = layout.db_path();
    let jobs = JobManager::new(JobsConfig::new(layout)).unwrap();
    let backtests = BacktestStore::open_cli(&path).unwrap();
    let factors = FactorService::open_pool_default(&path).unwrap();
    seed_study(&factors, "default");
    let range = factors
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "concurrent_range",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2024-01-02",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let mut factor_process = Command::new(env::current_exe().unwrap())
        .args(["--ignored", "--exact", "tests::factor_writer_subprocess"])
        .env(FACTOR_PROCESS_DB, &path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    const READERS: usize = 6;
    const JOB_WRITERS: usize = 2;
    let gate = Barrier::new(READERS + JOB_WRITERS + 3);
    thread::scope(|scope| {
        for _ in 0..READERS {
            let (jobs, gate) = (&jobs, &gate);
            scope.spawn(move || {
                gate.wait();
                for _ in 0..WRITES {
                    let queued = jobs
                        .store()
                        .list_jobs(Some(JobStatus::Queued), 50, 0)
                        .unwrap();
                    assert!(queued.iter().all(|job| job.total_rounds == 0));
                    if let Some(job) = queued.first() {
                        assert!(
                            jobs.store()
                                .metrics(job.id, None, None, 10, 0)
                                .unwrap()
                                .is_empty()
                        );
                    }
                }
            });
        }
        for worker in 0..JOB_WRITERS {
            let (jobs, gate) = (&jobs, &gate);
            scope.spawn(move || {
                gate.wait();
                for index in 0..WRITES {
                    let title = format!("job {worker}/{index}");
                    let job = jobs
                        .submit_mining_job(SubmitMiningJobRequest {
                            mining_arena_id: range.id,
                            title: Some(title.clone()),
                            config_toml: Some("[llm]".into()),
                            config_path: None,
                            extra_prompt: None,
                            model_id: 1,
                            cost_policy: CostPolicy {
                                max_cost_per_factor: Some(Decimal::ONE),
                                window_secs: 3600,
                                max_total_cost: None,
                                max_total_output_tokens: None,
                            },
                        })
                        .unwrap();
                    assert_eq!(job.title, title);
                }
            });
        }
        let (factor_path, start) = (&path, &gate);
        scope.spawn(move || {
            start.wait();
            write_mining_runs(factor_path, "parent");
        });
        let start = &gate;
        scope.spawn(move || {
            start.wait();
            let result = result();
            for index in 0..WRITES {
                backtests
                    .save_run(Some(&format!("trial {index}")), "test-hash", result.clone())
                    .unwrap();
            }
        });
        gate.wait();
        factor_process
            .stdin
            .take()
            .unwrap()
            .write_all(&[0])
            .unwrap();
    });
    let output = factor_process.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );

    let backtests = BacktestStore::open_cli(&path).unwrap();
    let stored_jobs = jobs.store().list_jobs(None, 1000, 0).unwrap();
    assert_eq!(stored_jobs.len(), JOB_WRITERS * WRITES);
    assert!(stored_jobs.iter().all(|job| !job.config_toml.is_empty()));
    assert_eq!(backtests.list_runs(None).unwrap().len(), WRITES);
    let run = backtests.get_run("trial 0").unwrap();
    assert_eq!(run.equity_curve.len(), result().equity_curve.len());
    assert_eq!(run.trades.len(), result().trades.len());

    let db = sqlite::open_read_only(&path, &Default::default()).unwrap();
    let runs = |model| {
        db.query_row(
            "SELECT count(*) FROM mining_runs WHERE model = ?1",
            [model],
            |row| row.get::<_, usize>(0),
        )
        .unwrap()
    };
    assert_eq!(runs("parent"), WRITES);
    assert_eq!(runs("child"), WRITES);
    assert_eq!(sqlite::quick_check(&db).unwrap(), ["ok"]);
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn saves_lists_gets_exports_and_deletes_runs() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("qsuite.db");
    let store = BacktestStore::open_cli(&path).unwrap();
    let result = result();
    let saved = store
        .save_run(Some("trial"), "test-hash", result.clone())
        .unwrap();
    assert_eq!(saved.plugin_sha256, "test-hash");
    assert_eq!(saved.strategy_description, "demo");
    assert_eq!(saved.final_equity, "999995.0001");
    assert_eq!(saved.config["initial_cash"], "1000000");
    assert_eq!(saved.metrics, result.metrics);
    assert_eq!(saved.params, result.params);
    assert!(chrono::DateTime::parse_from_rfc3339(&saved.created_at).is_ok());

    let newer = store.save_run(None, "test-hash", result.clone()).unwrap();
    assert!(store.list_runs(Some(0)).unwrap().is_empty());
    assert_eq!(
        store.list_runs(Some(1)).unwrap(),
        std::slice::from_ref(&newer)
    );
    assert_eq!(
        store.list_runs(None).unwrap(),
        [newer.clone(), saved.clone()]
    );
    assert_eq!(
        store.compare_runs("trial", &newer.id.to_string()).unwrap(),
        [saved.clone(), newer]
    );

    let details = store.get_run("trial").unwrap();
    assert_eq!(details, store.get_run(&saved.id.to_string()).unwrap());
    assert_eq!(details.equity_curve, result.equity_curve);
    assert_eq!(details.trades[0].security_id, "510300.SH");
    assert_eq!(details.trades[0].price, "10.0000");
    assert_eq!(details.trades[0].transfer_fee, "0.0100");

    let out = root.path().join("report/export");
    assert_eq!(store.export_run("trial", &out).unwrap(), saved);
    let summary: Value =
        serde_json::from_slice(&fs::read(out.join("summary.json")).unwrap()).unwrap();
    assert_eq!(summary["id"], saved.id);
    assert_eq!(summary["params"]["window"], "10");
    let equity = fs::read_to_string(out.join("equity.csv")).unwrap();
    assert_eq!(equity.lines().count(), 3);
    assert!(equity.contains("2024-01-03,998994.9901,1000.0100,999995.0001"));
    let trades = fs::read_to_string(out.join("trades.csv")).unwrap();
    assert_eq!(
        trades.lines().next(),
        Some(
            "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost,liquidity_role,realized_pnl"
        )
    );
    assert!(trades.contains("42,2024-01-03,510300.SH,Buy,100,10.0000,1000.0000,5.0000,0,0.0100,0"));

    assert_eq!(store.delete_run(&saved.id.to_string()).unwrap(), saved);
    assert!(matches!(
        store.get_run("trial"),
        Err(BacktestStoreError::NotFound(_))
    ));
    assert!(matches!(
        store.delete_run("trial"),
        Err(BacktestStoreError::NotFound(_))
    ));
    let conn = Connection::open(path).unwrap();
    for table in ["backtest_equity", "backtest_trades"] {
        let sql = format!("SELECT count(*) FROM {table} WHERE run_id = ?1");
        let rows: i64 = conn.query_row(&sql, [saved.id], |row| row.get(0)).unwrap();
        assert_eq!(rows, 0);
    }
}

#[test]
fn rejects_duplicate_names_and_rolls_back_partial_writes() {
    let root = tempfile::tempdir().unwrap();
    let store = BacktestStore::open_cli(root.path().join("backtest.db")).unwrap();
    let mut result = result();
    let original = store
        .save_run(Some("trial"), "original", result.clone())
        .unwrap();
    assert!(matches!(
        store.save_run(Some("trial"), "changed", result.clone()),
        Err(BacktestStoreError::DuplicateName(name)) if name == "trial"
    ));
    result.equity_curve.push(result.equity_curve[0].clone());
    assert!(matches!(
        store.save_run(Some("broken"), "failed", result.clone()),
        Err(BacktestStoreError::Sqlite(_))
    ));
    assert_eq!(store.list_runs(None).unwrap(), [original]);
}

#[test]
fn rejects_unsupported_versions() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("qsuite.db");
    let store = BacktestStore::open_cli(&path).unwrap();
    drop(store);
    let latest = BACKTEST_MIGRATIONS.last().unwrap().version;
    let future = latest + 1;
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE schema_migrations SET version = ?1 WHERE namespace = 'backtest' AND version = ?2",
        [future, latest],
    )
    .unwrap();
    assert!(matches!(
        BacktestStore::open_cli(&path),
        Err(BacktestStoreError::UnsupportedVersion { found, supported })
            if found == future && supported == latest
    ));
}

fn seed_study(store: &FactorService, name: &str) -> qsuite_factor_service::StudyRecord {
    use qsuite_factor_service::*;
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
        })
        .unwrap()
}

#[test]
fn study_runs_respect_segment_and_limit() {
    let root = tempfile::tempdir().unwrap();
    let pool = sqlite::SqlitePool::open_with_init(
        root.path().join("backtest.db"),
        &Default::default(),
        1,
        crate::migrate_backtest_schema,
    )
    .unwrap();
    let store = BacktestStore::from_pool(pool.clone());
    let data = result();
    let save = |study, seq| {
        store
            .save_run_in_study(Some(study), Some(seq), None, "test", data.clone())
            .unwrap()
    };
    let first = save(1, 1);
    let last = save(1, 2);
    save(2, 1);
    let unbound = store.save_run(None, "test", data.clone()).unwrap();
    assert_eq!((unbound.study_id, unbound.segment_seq), (None, None));
    assert_eq!((first.study_id, first.segment_seq), (Some(1), Some(1)));
    let reader = BacktestStore::from_pool(pool);
    assert_eq!(
        reader.list_runs_in_study(1, Some(1), None).unwrap(),
        [first]
    );
    assert_eq!(store.list_runs_in_study(1, None, Some(1)).unwrap(), [last]);
}

#[test]
fn backtest_input_round_trips_exactly() {
    let mut input = result();
    input.equity_curve[1].benchmark_close = Some(decimal("123456789012345.1234567890123"));
    let encoded = serde_json::to_vec(&input).unwrap();
    let decoded: BacktestRunInput = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, input);
    assert_eq!(decoded.trades[0].price.scale(), 4);
}

#[test]
fn migration_v5_to_v6_preserves_timing_and_supports_fractional_crypto() {
    use crate::workbench::{CreateStrategyInput, ListStrategiesQuery};
    use qsuite_backtest_types::{BacktestTiming, CacheLookupStatus, FactorSignalTiming};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy_v4.sqlite");
    // Construct a genuine v4 schema without backtest_runs.timing_json or crypto columns.
    {
        let mut conn = Connection::open(&db_path).unwrap();
        sqlite::migrate(&mut conn, "backtest", &BACKTEST_MIGRATIONS[..4]).unwrap();
        qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
        let legacy = result();
        conn.execute(
            "INSERT INTO backtest_runs (
                id, name, strategy_name, strategy_version, strategy_description, plugin_sha256,
                start_date, end_date, data_latest_date, benchmark, initial_cash, final_equity,
                config_json, params_json, metrics_json, created_at, study_id, segment_seq,
                strategy_id, strategy_build_id, factor_bindings_json
             ) VALUES (
                1, 'legacy-run', ?1, ?2, ?3, 'sha-legacy', ?4, ?5, ?6, ?7, ?8, ?9,
                ?10, ?11, ?12, '2024-01-04T00:00:00Z', NULL, NULL, NULL, NULL, '[]'
             )",
            rusqlite::params![
                legacy.strategy_name,
                legacy.strategy_version,
                legacy.strategy_description,
                legacy.start_date.to_string(),
                legacy.end_date.to_string(),
                legacy.data_latest_date.to_string(),
                legacy.benchmark,
                legacy.initial_cash.to_string(),
                legacy.metrics.final_equity.to_string(),
                serde_json::to_string(&legacy.config_json).unwrap(),
                serde_json::to_string(&legacy.params).unwrap(),
                serde_json::to_string(&legacy.metrics).unwrap(),
            ],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO backtest_trades (id,run_id,order_id,trade_date,security_id,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost)
             VALUES (1,1,9,'2024-01-02','510300.SH','Buy',100,'3.5','350','5','0','0','0')",
            [],
        )
        .unwrap();
    }

    // Step to v5 first and verify timing_json persists across v5 -> v6.
    {
        let mut conn = Connection::open(&db_path).unwrap();
        sqlite::migrate(&mut conn, "backtest", &BACKTEST_MIGRATIONS[..5]).unwrap();
        let pre_timing = BacktestTiming {
            worker_total_ms: 88,
            factor_signal_ms: 20,
            market_load_ms: 18,
            engine_exec_ms: 50,
            mounted_factor_count: 0,
            factor_cache_hits: 0,
            factor_single_flight_waits: 0,
            market_cache_status: CacheLookupStatus::Miss,
            factor_details: vec![],
        };
        conn.execute(
            "UPDATE backtest_runs SET timing_json=?1 WHERE id=1",
            [serde_json::to_string(&pre_timing).unwrap()],
        )
        .unwrap();
    }

    let store = BacktestStore::open_cli(&db_path).unwrap();
    let legacy = store.get_run("legacy-run").unwrap();
    assert_eq!(legacy.summary.market, "cn_a");
    assert_eq!(legacy.summary.quote_currency, "CNY");
    assert_eq!(legacy.summary.timing.as_ref().unwrap().worker_total_ms, 88);
    assert_eq!(legacy.trades[0].qty, "100");
    assert_eq!(legacy.trades[0].liquidity_role, "taker");
    assert_eq!(legacy.trades[0].realized_pnl, None);
    let export_dir = dir.path().join("export-legacy");
    let exported = store.export_run("legacy-run", &export_dir).unwrap();
    assert_eq!(exported.timing.as_ref().unwrap().worker_total_ms, 88);

    // Save a fractional crypto trade and verify lossless roundtrip.
    let mut crypto = result();
    crypto.market = "crypto".into();
    crypto.bar_interval = "1h".into();
    crypto.quote_currency = "USDT".into();
    crypto.max_leverage = Decimal::from(3);
    crypto.total_funding_pnl = decimal("-12.34");
    crypto.liquidation_count = 1;
    crypto.trades[0].security_id = "BTCUSDT-PERP.BINANCE".into();
    crypto.trades[0].qty = decimal("0.0125");
    crypto.trades[0].liquidity_role = "maker".into();
    crypto.trades[0].realized_pnl = Some(decimal("42.50"));
    crypto.equity_curve[1].unrealized_pnl = decimal("15.00");
    crypto.equity_curve[1].margin_used = decimal("250.00");
    crypto.equity_curve[1].cumulative_funding = decimal("-12.34");
    let saved = store.save_run(Some("btc_run"), "hash", crypto).unwrap();
    assert_eq!(saved.market, "crypto");
    assert_eq!(saved.bar_interval, "1h");
    assert_eq!(saved.quote_currency, "USDT");
    assert_eq!(saved.max_leverage, "3");
    assert_eq!(saved.total_funding_pnl, "-12.34");
    assert_eq!(saved.liquidation_count, 1);
    let loaded = store.get_run(&saved.id.to_string()).unwrap();
    assert_eq!(loaded.trades[0].qty, "0.0125");
    assert_eq!(loaded.trades[0].liquidity_role, "maker");
    assert_eq!(loaded.trades[0].realized_pnl.as_deref(), Some("42.50"));
    assert_eq!(loaded.equity_curve[1].margin_used, decimal("250.00"));

    // Create a strategy/build + running backtest_task and persist timing in a single tx.
    let strat = store
        .create_strategy(&CreateStrategyInput {
            market: "cn_a".into(),
            name: "s".into(),
            description: "d".into(),
            factor_slots: vec![],
            param_specs: vec![],
            source_code: "code".into(),
        })
        .unwrap();
    store
        .create_strategy(&CreateStrategyInput {
            market: "crypto".into(),
            name: "c_strat".into(),
            source_code: "fn c(){}".into(),
            ..Default::default()
        })
        .unwrap();
    let crypto_strats = store
        .list_strategies(&ListStrategiesQuery {
            market: Some("crypto".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(crypto_strats.total, 1);
    assert_eq!(crypto_strats.items[0].name, "c_strat");

    let build = store
        .record_strategy_build_success(
            strat.strategy.id,
            &RecordBuildSuccessInput {
                source_sha256: "src-sha".into(),
                meta_name: "strategy".into(),
                meta_version: "1".into(),
                meta_description: String::new(),
                factor_slots: vec![],
                param_specs: vec![],
                compile_duration_ms: 10,
                source_code: "code".into(),
                compiler_output: String::new(),
                diagnostics: vec![],
            },
        )
        .unwrap();
    let created = store
        .create_backtest_task(
            1,
            1,
            Some("timed-run"),
            strat.strategy.id,
            build.id,
            &Default::default(),
        )
        .unwrap();
    {
        let mut conn = Connection::open(&db_path).unwrap();
        let tx = conn.transaction().unwrap();
        qsuite_storage::tasks::TaskStore::claim_next_task_in(&tx, 4, "2026-01-01T00:00:00Z")
            .unwrap()
            .unwrap();
        tx.commit().unwrap();
    }
    let timing = BacktestTiming {
        worker_total_ms: 120,
        factor_signal_ms: 40,
        market_load_ms: 25,
        engine_exec_ms: 50,
        mounted_factor_count: 1,
        factor_cache_hits: 0,
        factor_single_flight_waits: 1,
        market_cache_status: CacheLookupStatus::Hit,
        factor_details: vec![FactorSignalTiming {
            slots: vec!["alpha".into()],
            kind: "lgbm".into(),
            duration_ms: 40,
            cache_status: CacheLookupStatus::SingleFlightShared,
        }],
    };
    let mut input = result();
    input.timing = Some(timing.clone());
    let done = store
        .save_and_complete_backtest_task(created.id, "plugin-sha", input)
        .unwrap();
    let run_id = done.run_id.unwrap();
    // Domain save_and_complete does NOT flip tasks.status; TaskManager::finish owns terminal state.
    assert_eq!(done.status, BacktestTaskStatus::Running);
    assert_eq!(done.stage.as_deref(), Some("保存报告"));
    assert_eq!(done.progress_done, Some(2));
    assert_eq!(done.progress_total, Some(2));
    assert_eq!(done.timing.as_ref(), Some(&timing));

    let fetched = store.get_run(&run_id.to_string()).unwrap();
    assert_eq!(fetched.summary.timing.as_ref(), Some(&timing));

    let conn = Connection::open(&db_path).unwrap();
    let (stage_raw, biz_raw): (String, String) = conn
        .query_row(
            "SELECT stage_durations_json, biz_counters_json FROM task_stats WHERE task_id=?1",
            [created.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let stage_json: Value = serde_json::from_str(&stage_raw).unwrap();
    let biz_json: Value = serde_json::from_str(&biz_raw).unwrap();
    assert_eq!(stage_json["factor_signal_ms"], 40);
    assert_eq!(stage_json["market_load_ms"], 25);
    assert_eq!(stage_json["engine_exec_ms"], 50);
    assert_eq!(stage_json["worker_total_ms"], 120);
    assert_eq!(biz_json["mounted_factor_count"], 1);
    assert_eq!(biz_json["factor_single_flight_waits"], 1);
    assert_eq!(biz_json["market_cache_status"], "hit");
}

#[test]
fn v11_to_v12_migration_backfills_phase_group_id() {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_factor_service::migrate_factor_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate_with(
        &mut conn,
        "backtest",
        &BACKTEST_MIGRATIONS[..11],
        |tx, m| {
            if m.version == 7 {
                converge_backtest_tasks_in(tx)?;
            }
            Ok::<_, BacktestStoreError>(())
        },
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO strategies(id,name,source_code,created_at,updated_at)
         VALUES(1,'s1','', '2026-01-01','2026-01-01');
         INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at)
         VALUES(1,1,1,'','h','s1','0.1','',10,'2026-01-01');
         INSERT INTO tasks(task_id,kind,title,status,priority,enqueued_at,created_at,updated_at)
         VALUES(10,'backtest','bt','queued',20,'2026-01-01','2026-01-01','2026-01-01');
         INSERT INTO backtest_tasks(task_id,study_id,segment_seq,strategy_id,strategy_build_id,request_json)
         VALUES(10,1,1,1,1,'{\"phase\":{\"group_id\":\"grp_legacy\",\"manifest_id\":\"m1\",\"offset\":0,\"count\":2}}');",
    )
    .unwrap();
    migrate_backtest_schema(&mut conn).unwrap();
    let group: Option<String> = conn
        .query_row(
            "SELECT phase_group_id FROM backtest_tasks WHERE task_id = 10",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(group.as_deref(), Some("grp_legacy"));
}

#[test]
fn legacy_metrics_json_deserializes_to_canonical_fields() {
    let mut legacy = serde_json::to_value(&result().metrics).unwrap();
    let obj = legacy.as_object_mut().unwrap();
    for (canon, old, val) in [
        ("cagr", "annualized_return", 0.18),
        ("volatility", "annualized_volatility", 0.22),
        ("sharpe", "sharpe_ratio", 1.45),
        ("sortino", "sortino_ratio", 2.10),
        ("calmar", "calmar_ratio", 0.95),
        ("turnover", "annualized_turnover", 3.2),
        ("cost_ratio", "total_cost_ratio", 0.004),
        ("utilization", "avg_utilization", 0.88),
    ] {
        obj.remove(canon);
        obj.insert(old.into(), serde_json::json!(val));
    }
    obj.remove("capacity_wan");
    let decoded: BacktestMetrics = serde_json::from_value(legacy).unwrap();
    assert_eq!(decoded.cagr, Some(0.18));
    assert_eq!(decoded.volatility, Some(0.22));
    assert_eq!(decoded.sharpe, Some(1.45));
    assert_eq!(decoded.sortino, Some(2.10));
    assert_eq!(decoded.calmar, Some(0.95));
    assert_eq!(decoded.turnover, Some(3.2));
    assert_eq!(decoded.cost_ratio, Some(0.004));
    assert_eq!(decoded.utilization, Some(0.88));
    assert_eq!(decoded.capacity_wan, None);
    let reencoded = serde_json::to_value(&decoded).unwrap();
    assert!(reencoded.get("annualized_return").is_none());
    assert!(reencoded.get("sharpe_ratio").is_none());
    assert_eq!(reencoded["cagr"], 0.18);
    assert_eq!(reencoded["sharpe"], 1.45);
}

#[test]
fn v11_migration_backfills_phase_group_and_supports_resolve_leaderboard_meta() {
    let root = tempfile::tempdir().unwrap();
    let db_path = root.path().join("qsuite.db");
    let group_id = "abcdef0123456789abcdef0123456789";
    let study_id = 1_i64;

    // Build DB at v10 first, then insert historical phase-sweep runs linked via backtest_tasks.request_json.
    {
        let mut conn = Connection::open(&db_path).unwrap();
        qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
        sqlite::migrate_with(
            &mut conn,
            "backtest",
            &BACKTEST_MIGRATIONS[..10],
            |tx, migration| -> std::result::Result<(), BacktestStoreError> {
                if migration.version == 7 {
                    crate::converge_backtest_tasks_in(tx)?;
                }
                Ok(())
            },
        )
        .unwrap();
        conn.execute(
            "INSERT INTO strategies(id,name,description,source_code,created_at,updated_at)
             VALUES(1,'strat_a','','code','2026-01-01','2026-01-01'),
                   (2,'strat_b','','code','2026-01-01','2026-01-01')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at)
             VALUES(1,1,1,'code','sha1','strat_a','1.0','',1,'2026-01-01'),
                   (2,2,1,'code','sha2','strat_b','1.0','',1,'2026-01-01')",
            [],
        )
        .unwrap();

        let make_metrics = |cagr: f64, sharpe: f64, maxdd: f64, calmar: f64, cap: f64| {
            let mut m = result().metrics;
            m.cagr = Some(cagr);
            m.sharpe = Some(sharpe);
            m.max_drawdown = maxdd;
            m.calmar = Some(calmar);
            let ha = qsuite_backtest_types::HoldingsAttribution {
                capacity_wan: Some(Decimal::try_from(cap).unwrap()),
                ..Default::default()
            };
            serde_json::to_string(&types::StoredMetrics {
                metrics: &m,
                holdings_attribution: Some(&ha),
            })
            .unwrap()
        };

        for (run_id, name, offset, strat_id, metrics_json, bindings_json, created_at) in [
            (
                10_i64,
                "r18c-p00",
                Some(0_i32),
                1_i64,
                make_metrics(0.20, 1.5, 0.10, 2.0, 5000.0),
                r#"[{"slot":"signal","factor_id":1,"factor_name":"alpha_v1"}]"#,
                "2026-01-02T00:00:00Z",
            ),
            (
                11_i64,
                "r18c-p01",
                Some(1_i32),
                1_i64,
                make_metrics(0.30, 2.5, 0.15, 2.0, 4000.0),
                r#"[{"slot":"signal","factor_id":1,"factor_name":"alpha_v1"}]"#,
                "2026-01-02T00:01:00Z",
            ),
            (
                12_i64,
                "solo_best",
                None,
                2_i64,
                make_metrics(0.40, 3.0, 0.05, 8.0, 2000.0),
                r#"[{"slot":"signal","factor_id":2,"factor_name":"beta_v1"}]"#,
                "2026-01-03T00:00:00Z",
            ),
            (
                13_i64,
                "dup_name",
                None,
                2_i64,
                make_metrics(0.05, 0.4, 0.30, 0.17, 1000.0),
                r#"[{"slot":"signal","factor_id":2,"factor_name":"beta_v1"}]"#,
                "2026-01-01T00:00:00Z",
            ),
        ] {
            conn.execute(
                "INSERT INTO backtest_runs(id,name,strategy_name,strategy_version,strategy_description,plugin_sha256,start_date,end_date,data_latest_date,initial_cash,final_equity,config_json,params_json,metrics_json,created_at,study_id,segment_seq,strategy_id,strategy_build_id,factor_bindings_json)
                 VALUES(?1,?2,?3,'1.0','','plug','2024-01-02','2024-12-31','2024-12-31','1000000','1200000','{}','{}',?4,?5,?6,1,?7,?7,?8)",
                rusqlite::params![
                    run_id,
                    name,
                    if strat_id == 1 { "strat_a" } else { "strat_b" },
                    metrics_json,
                    created_at,
                    study_id,
                    strat_id,
                    bindings_json,
                ],
            )
            .unwrap();
            if let Some(off) = offset {
                let task_id = run_id + 100;
                let req = serde_json::json!({
                    "phase": { "group_id": group_id, "offset": off, "count": 2 }
                })
                .to_string();
                conn.execute(
                    "INSERT INTO tasks(task_id,kind,title,study_id,priority,status,created_at,enqueued_at,updated_at)
                     VALUES(?1,'backtest',?2,?3,2,'completed',?4,?4,?4)",
                    rusqlite::params![task_id, name, study_id, created_at],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO backtest_tasks(task_id,study_id,segment_seq,name,strategy_id,strategy_build_id,request_json,run_id)
                     VALUES(?1,?2,1,?3,?4,?4,?5,?6)",
                    rusqlite::params![task_id, study_id, name, strat_id, req, run_id],
                )
                .unwrap();
            }
        }
    }

    // Re-open runs v11 migration & backfill.
    let store = BacktestStore::open_cli(&db_path).unwrap();

    // 1. Backfill verification & target resolution (group_id, prefix, group_name, run_id, #id, name)
    let resolved_group = store
        .resolve_target_in_study(study_id, 1, group_id)
        .unwrap();
    let ResolvedBacktestTarget::Group {
        group_id: gid,
        name: gname,
        phases,
        summary: gsum,
    } = resolved_group
    else {
        panic!("expected Group");
    };
    assert_eq!(gid, group_id);
    assert_eq!(gname.as_deref(), Some("r18c"));
    assert_eq!(phases.len(), 2);
    assert_eq!(gsum.phases_completed, 2);
    assert_eq!(gsum.phases_expected, 2);
    assert!(gsum.cagr.mean.is_some_and(|v| (0.24..=0.26).contains(&v)));
    assert!(gsum.cagr.stddev.is_some_and(|v| v > 0.0));
    assert!(gsum.sharpe.mean.is_some_and(|v| (1.9..=2.1).contains(&v)));
    assert!(
        gsum.capacity_wan
            .is_some_and(|v| (3999.0..=5001.0).contains(&v))
    );

    assert!(matches!(
        store
            .resolve_target_in_study(study_id, 1, &group_id[..12])
            .unwrap(),
        ResolvedBacktestTarget::Group { .. }
    ));
    assert!(matches!(
        store.resolve_target_in_study(study_id, 1, "r18c").unwrap(),
        ResolvedBacktestTarget::Group { .. }
    ));
    assert!(matches!(
        store.resolve_target_in_study(study_id, 1, "12").unwrap(),
        ResolvedBacktestTarget::Single { run, .. } if run.id == 12
    ));
    assert!(matches!(
        store.resolve_target_in_study(study_id, 1, "#12").unwrap(),
        ResolvedBacktestTarget::Single { run, .. } if run.id == 12
    ));
    assert!(matches!(
        store.resolve_target_in_study(study_id, 1, "solo_best").unwrap(),
        ResolvedBacktestTarget::Single { run, .. } if run.id == 12
    ));

    // Ambiguous group_name conflict: point run 13's group_name to "r18c" (no wait, name "r18c" conflicts with group_name "r18c"!).
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute("UPDATE backtest_runs SET name='r18c' WHERE id=13", [])
            .unwrap();
    }
    assert!(matches!(
        store.resolve_target_in_study(study_id, 1, "r18c"),
        Err(BacktestStoreError::Conflict(_))
    ));
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute("UPDATE backtest_runs SET name='dup_name' WHERE id=13", [])
            .unwrap();
    }

    // 2. Atomic meta update across all phases + archive filtering
    store
        .update_target_meta_in_study(
            study_id,
            1,
            "r18c",
            &UpdateBacktestMetaInput {
                add_tags: vec!["r18".into(), "baseline".into()],
                note: Some(Some("two-phase sweep".into())),
                ..Default::default()
            },
        )
        .unwrap();
    let ResolvedBacktestTarget::Group { phases, .. } =
        store.resolve_target_in_study(study_id, 1, "r18c").unwrap()
    else {
        panic!("expected Group");
    };
    assert!(phases.iter().all(|p| p.tags == vec!["baseline", "r18"]));
    assert!(
        phases
            .iter()
            .all(|p| p.note.as_deref() == Some("two-phase sweep"))
    );

    store
        .update_target_meta_in_study(
            study_id,
            1,
            "dup_name",
            &UpdateBacktestMetaInput {
                archived: Some(true),
                ..Default::default()
            },
        )
        .unwrap();

    // Collapsed default excludes archived run 13 -> 2 rows (r18c group + solo_best).
    let page = store
        .list_experiments_page_in_study(
            study_id,
            1,
            &BacktestListFilter {
                sort: BacktestExperimentSort::Sharpe,
                ..Default::default()
            },
            20,
            0,
        )
        .unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(page.items[0].name.as_deref(), Some("solo_best"));
    assert_eq!(page.items[1].name.as_deref(), Some("r18c"));

    // include_archived brings back run 13; Maxdd sorts ascending (smallest drawdown first).
    let by_dd = store
        .list_experiments_page_in_study(
            study_id,
            1,
            &BacktestListFilter {
                include_archived: true,
                sort: BacktestExperimentSort::Maxdd,
                ..Default::default()
            },
            20,
            0,
        )
        .unwrap();
    assert_eq!(by_dd.total, 3);
    assert_eq!(by_dd.items[0].name.as_deref(), Some("solo_best"));
    assert_eq!(by_dd.items[2].name.as_deref(), Some("dup_name"));

    // Tag AND filter + strategy + factor filters.
    let by_tag = store
        .list_experiments_page_in_study(
            study_id,
            1,
            &BacktestListFilter {
                tags: vec!["r18".into(), "baseline".into()],
                strategy: Some("strat_a".into()),
                factor: Some("alpha_v1".into()),
                ..Default::default()
            },
            20,
            0,
        )
        .unwrap();
    assert_eq!(by_tag.total, 1);
    assert_eq!(by_tag.items[0].group_id.as_deref(), Some(group_id));

    let miss_tag = store
        .list_experiments_page_in_study(
            study_id,
            1,
            &BacktestListFilter {
                tags: vec!["r18".into(), "missing".into()],
                ..Default::default()
            },
            20,
            0,
        )
        .unwrap();
    assert_eq!(miss_tag.total, 0);

    // Unarchive + remove tag.
    store
        .update_target_meta_in_study(
            study_id,
            1,
            "r18c",
            &UpdateBacktestMetaInput {
                remove_tags: vec!["baseline".into()],
                archived: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
    let ResolvedBacktestTarget::Group { phases, .. } =
        store.resolve_target_in_study(study_id, 1, "r18c").unwrap()
    else {
        panic!("expected Group");
    };
    assert!(phases.iter().all(|p| p.tags == vec!["r18"]));
}

#[test]
fn update_target_meta_in_study_rejects_closed_studies() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("qsuite.db");
    let store = BacktestStore::open_cli(&db_path).unwrap();
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE studies (id INTEGER PRIMARY KEY, name TEXT NOT NULL, status TEXT NOT NULL);
         INSERT INTO studies(id, name, status) VALUES (10, 's_act', 'active'), (11, 's_done', 'active'), (12, 's_void', 'active');",
    )
    .unwrap();
    for (sid, name) in [(10_i64, "bt_act"), (11_i64, "bt_done"), (12_i64, "bt_void")] {
        store
            .save_run_in_study(
                Some(sid),
                Some(1),
                Some(name),
                &format!("h_{sid}"),
                result(),
            )
            .unwrap();
    }
    conn.execute_batch(
        "UPDATE studies SET status='completed' WHERE id=11;
         UPDATE studies SET status='voided' WHERE id=12;",
    )
    .unwrap();
    // Active study allows meta update.
    let updated = store
        .update_target_meta_in_study(
            10,
            1,
            "bt_act",
            &UpdateBacktestMetaInput {
                add_tags: vec!["ok".into()],
                note: Some(Some("active note".into())),
                archived: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(
        updated,
        ResolvedBacktestTarget::Single { run, .. } if run.tags == vec!["ok"] && run.note.as_deref() == Some("active note") && run.archived_at.is_some()
    ));

    // Completed and voided studies reject meta update with Conflict and leave DB untouched.
    for (sid, name) in [(11_i64, "bt_done"), (12_i64, "bt_void")] {
        let err = store
            .update_target_meta_in_study(
                sid,
                1,
                name,
                &UpdateBacktestMetaInput {
                    add_tags: vec!["blocked".into()],
                    note: Some(Some("blocked note".into())),
                    archived: Some(true),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(matches!(err, BacktestStoreError::Conflict(_)), "{err}");
        let ResolvedBacktestTarget::Single { run, .. } =
            store.resolve_target_in_study(sid, 1, name).unwrap()
        else {
            panic!("expected Single");
        };
        assert!(run.tags.is_empty());
        assert!(run.note.is_none());
        assert!(run.archived_at.is_none());
    }
}

#[test]
fn experiment_sort_parses_all_aliases_and_rejects_unknown() {
    use std::str::FromStr;
    assert_eq!(
        BacktestExperimentSort::from_str("").unwrap(),
        BacktestExperimentSort::Created
    );
    assert_eq!(
        BacktestExperimentSort::from_str("created_at").unwrap(),
        BacktestExperimentSort::Created
    );
    assert_eq!(
        BacktestExperimentSort::from_str("sharpe_ratio").unwrap(),
        BacktestExperimentSort::Sharpe
    );
    assert_eq!(
        BacktestExperimentSort::from_str("calmar").unwrap(),
        BacktestExperimentSort::Calmar
    );
    assert_eq!(
        BacktestExperimentSort::from_str("annualized_return").unwrap(),
        BacktestExperimentSort::Cagr
    );
    assert_eq!(
        BacktestExperimentSort::from_str("max_dd").unwrap(),
        BacktestExperimentSort::Maxdd
    );
    assert!(BacktestExperimentSort::from_str("bogus").is_err());
}

#[test]
fn holdings_attribution_ownership_fields_are_backwards_compatible() {
    let legacy_json = r#"{
        "invested_days": 2,
        "cap_coverage": 1.0,
        "mean_circ_cap_yi": "100",
        "median_circ_cap_yi": "100",
        "cap_weights": [0.5, 0.5, 0.0, 0.0],
        "sector_coverage": 1.0,
        "mean_top3_sector_weight": 1.0,
        "peak_sector_weight": 0.5,
        "mean_sector_count": 2.0,
        "amount_coverage": 1.0,
        "mean_amount_20d_wan": "500",
        "p10_amount_20d_wan": "500",
        "capacity_wan": "1000",
        "capacity_limit_date": "2024-01-02",
        "capacity_limit_symbol": "600000.SH",
        "capacity_unavailable": null,
        "index_exposures": {}
    }"#;
    let legacy: qsuite_backtest_types::HoldingsAttribution =
        serde_json::from_str(legacy_json).unwrap();
    assert_eq!(legacy.ownership_coverage, None);
    assert_eq!(legacy.ownership_weights, None);

    let mut weights = std::collections::BTreeMap::new();
    for (k, v) in [
        ("central_soe", 0.5),
        ("local_soe", 0.25),
        ("private", 0.0),
        ("foreign", 0.0),
        ("no_controller", 0.0),
        ("other", 0.0),
    ] {
        weights.insert(k.to_owned(), v);
    }
    let with_own = qsuite_backtest_types::HoldingsAttribution {
        ownership_coverage: Some(0.75),
        ownership_weights: Some(weights),
        ..legacy
    };
    let roundtrip: qsuite_backtest_types::HoldingsAttribution =
        serde_json::from_str(&serde_json::to_string(&with_own).unwrap()).unwrap();
    assert_eq!(roundtrip, with_own);
}
