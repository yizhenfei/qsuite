use std::{
    env, fs,
    io::{Read, Write},
    path::Path,
    process::{Command, Stdio},
    sync::Barrier,
    thread,
};

use qsuite_core::TradeDate;
use qsuite_factor_store::{CreateFactorInput, CreateMiningRunInput, FactorSource, FactorStore};
use qsuite_factor_types::backtest::{
    BacktestMetrics, BacktestRunInput, DailyEquityRow, StoredTradeInput,
};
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
        annualized_return: None,
        benchmark_total_return: None,
        benchmark_annualized_return: None,
        excess_return: None,
        annualized_excess_return: None,
        annualized_volatility: None,
        sharpe_ratio: None,
        sortino_ratio: None,
        max_drawdown: 0.0000049999,
        max_drawdown_peak_date: Some(start),
        max_drawdown_trough_date: Some(end),
        max_drawdown_recovery_date: None,
        max_drawdown_days: 1,
        calmar_ratio: None,
        information_ratio: None,
        daily_win_rate: None,
        total_fills: 1,
        closed_trades: 0,
        trade_win_rate: None,
        profit_loss_ratio: None,
        avg_daily_turnover: None,
        annualized_turnover: None,
        total_commission: decimal("5.0000"),
        total_stamp_duty: Decimal::ZERO,
        total_transfer_fee: decimal("0.0100"),
        total_dividend_tax: Decimal::ZERO,
        total_slippage_cost: Decimal::ZERO,
        reject_stats: Default::default(),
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
        },
    ];
    BacktestRunInput {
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
            qty: 100,
            price: decimal("10.0000"),
            amount: decimal("1000.0000"),
            commission: decimal("5.0000"),
            stamp_duty: Decimal::ZERO,
            transfer_fee: decimal("0.0100"),
            slippage_cost: Decimal::ZERO,
        }],
    }
}

fn create_factor(store: &FactorStore, name: &str, formula: &str, parents: &[String]) -> i64 {
    store
        .create_factor(CreateFactorInput {
            expr_toml: formula,
            name: Some(name),
            description: Some("factor from test"),
            parents,
            source: FactorSource::Manual,
            source_model: None,
        })
        .unwrap()
        .id
}

#[test]
fn both_stores_can_write_after_initializing_in_either_order() {
    for factors_first in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("db/qsuite.db");
        let factors = FactorStore::open_cli_default(&path);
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
    let store = FactorStore::open_cli_default(path);
    for _ in 0..WRITES {
        store
            .create_mining_run(CreateMiningRunInput {
                model,
                endpoint: "https://example.test",
                config_hash: "test",
                config_toml: "[llm]",
            })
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
    seed_study(&FactorStore::open_cli_default(&path), "default");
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
                            study_id: None,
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
            "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost"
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
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "UPDATE schema_migrations SET version = 5 WHERE namespace = 'backtest' AND version = 4",
        [],
    )
    .unwrap();
    assert!(matches!(
        BacktestStore::open_cli(&path),
        Err(BacktestStoreError::UnsupportedVersion {
            found: 5,
            supported: 4
        })
    ));
}

fn seed_study(store: &FactorStore, name: &str) -> qsuite_factor_store::StudyRecord {
    use qsuite_factor_store::*;
    store
        .create_study(CreateStudyInput {
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorMining,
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
