use std::{fs, path::Path};

use qsuite_backtest::{
    BacktestConfig, BacktestMetrics, BacktestResult, DailyEquityRow, FillRecord,
};
use qsuite_core::TradeDate;
use qsuite_factor_store::{
    CURRENT_DB_VERSION, CreateFactorInput, FactorSource, FactorStore, MAX_COMPAT_DB_VERSION,
};
use qsuite_strategy_sdk::{Side, StrategyMeta, Symbol};
use rusqlite::Connection;
use rust_decimal::Decimal;
use serde_json::Value;

use super::*;

fn date(value: &str) -> TradeDate {
    value.parse().unwrap()
}

fn decimal(value: &str) -> Decimal {
    value.parse().unwrap()
}

fn result() -> BacktestResult {
    let start = date("2024-01-02");
    let end = date("2024-01-03");
    let config = BacktestConfig::new(start, end);
    let final_equity = decimal("999995.0001");
    let metrics = BacktestMetrics {
        trading_days: 2,
        start_date: start,
        end_date: end,
        initial_cash: config.initial_cash,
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
            cash: config.initial_cash,
            market_value: Decimal::ZERO,
            total_equity: config.initial_cash,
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
    BacktestResult {
        strategy_meta: StrategyMeta {
            name: "strategy".into(),
            version: "1.2.3".into(),
            description: "demo".into(),
        },
        config,
        params: [("window".into(), "10".into())].into(),
        data_latest_date: date("2024-02-01"),
        metrics,
        equity_curve,
        orders: vec![],
        fills: vec![FillRecord {
            order_id: 42,
            trade_date: end,
            symbol: Symbol::from_str("510300.SH"),
            side: Side::Buy,
            qty: 100,
            price: decimal("10.0000"),
            amount: decimal("1000.0000"),
            commission: decimal("5.0000"),
            stamp_duty: Decimal::ZERO,
            transfer_fee: decimal("0.0100"),
            slippage_cost: Decimal::ZERO,
        }],
        final_positions: vec![],
        settlement_events: vec![],
        logs: vec![],
    }
}

fn user_version(path: &Path) -> i32 {
    Connection::open(path)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

fn create_factor(store: &FactorStore, name: &str, formula: &str, parents: &[String]) -> i64 {
    store
        .create_factor(CreateFactorInput {
            expr_toml: formula,
            name: Some(name),
            description: Some("factor from test"),
            parents,
            source: FactorSource::Manual,
        })
        .unwrap()
        .id
}

#[test]
fn initializes_v2_and_interoperates_with_factor_store() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("db/qsuite.db");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    drop(Connection::open(&path).unwrap());
    assert_eq!(user_version(&path), 0);
    let backtests = BacktestStore::open(&path).unwrap();
    assert_eq!(user_version(&path), 2);
    assert!(backtests.list_runs(None).unwrap().is_empty());
    backtests
        .save_run(Some("trial"), "test-hash", &result())
        .unwrap();
    let before = backtests.get_run("trial").unwrap();
    let factors = FactorStore::new(&path);
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "INSERT INTO factors (name, expr_toml, expr_hash, status, source, created_at, updated_at)
         VALUES ('legacy', '[steps]', 'legacy_hash', 'accepted', 'manual', '2025-01-02', '2025-01-02')",
        [],
    )
    .unwrap();
    assert!(
        factors
            .list_accepted_fingerprints("config")
            .unwrap()
            .is_empty()
    );
    let missing = factors.list_missing_fingerprint_factors("config").unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].id, factors.get_factor("legacy").unwrap().id);
    let has_fingerprints = || {
        conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema
                            WHERE type = 'table' AND name = 'factor_fingerprints')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(!has_fingerprints());
    assert_eq!(user_version(&path), 2);

    let factor_id = create_factor(&factors, "price", "[steps]\noutput = 'close'", &[]);
    assert_eq!(factors.get_factor("price").unwrap().id, factor_id);
    assert!(has_fingerprints());
    assert_eq!(user_version(&path), CURRENT_DB_VERSION);
    assert_eq!(backtests.get_run("trial").unwrap(), before);

    let factor_path = root.path().join("factor.db");
    create_factor(
        &FactorStore::new(&factor_path),
        "price",
        "[steps]\noutput = 'close'",
        &[],
    );
    let factor_schema = |conn: &Connection| {
        conn.prepare(
            "SELECT sql FROM sqlite_schema WHERE tbl_name IN ('factors', 'factor_parents', 'factor_evals')
             AND sql IS NOT NULL ORDER BY name",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|sql| {
            sql.unwrap()
                .lines()
                .filter(|line| !line.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .collect::<Vec<_>>()
    };
    assert_eq!(
        factor_schema(&conn),
        factor_schema(&Connection::open(factor_path).unwrap())
    );
    assert_eq!(
        conn.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
}

#[test]
fn migrates_v1_losslessly_and_both_stores_can_write_afterward() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("qsuite.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(include_str!("../../qsuite-factor-store/src/schema.sql"))
        .unwrap();
    conn.execute_batch(
        "ALTER TABLE factor_evals DROP COLUMN benchmark;
         PRAGMA user_version = 1;
         INSERT INTO factors (id, name, expr_toml, expr_hash, status, source, created_at, updated_at)
         VALUES (1, 'price', '[steps]
         output = ''close''', 'price_hash', 'draft', 'manual', '2025-01-02', '2025-01-02'),
                (2, 'volume', '[steps]
         output = ''volume''', 'volume_hash', 'draft', 'manual', '2025-01-02', '2025-01-02');
         INSERT INTO factor_parents (child_id, parent_id) VALUES (2, 1);",
    )
    .unwrap();

    let factors = FactorStore::new(&path);
    let price_id = factors.get_factor("price").unwrap().id;
    let volume_id = factors.get_factor("volume").unwrap().id;
    let before = serde_json::to_value(factors.get_factor("volume").unwrap()).unwrap();
    assert_eq!(user_version(&path), 1);

    let backtests = BacktestStore::open(&path).unwrap();
    assert_eq!(user_version(&path), 2);
    assert_eq!(
        serde_json::to_value(factors.get_factor("volume").unwrap()).unwrap(),
        before
    );
    assert_eq!(factors.get_factor("price").unwrap().id, price_id);
    assert_eq!(factors.get_factor("volume").unwrap().parent_ids, [price_id]);
    let saved = backtests
        .save_run(Some("trial"), "test-hash", &result())
        .unwrap();
    let open_id = create_factor(
        &factors,
        "open_price",
        "[steps]\noutput = 'open'",
        &["volume".into()],
    );
    assert!(open_id > volume_id);
    assert_eq!(
        factors.get_factor("open_price").unwrap().parent_ids,
        [volume_id]
    );
    drop(backtests);
    assert_eq!(
        BacktestStore::open(&path)
            .unwrap()
            .get_run("trial")
            .unwrap()
            .summary,
        saved
    );
    assert_eq!(user_version(&path), CURRENT_DB_VERSION);
}

#[test]
fn initializes_backtests_in_factor_v2_and_v3_databases() {
    for version in [2, CURRENT_DB_VERSION] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("qsuite.db");
        let factors = FactorStore::new(&path);
        create_factor(&factors, "price", "[steps]\noutput = 'close'", &[]);
        let before = serde_json::to_value(factors.get_factor("price").unwrap()).unwrap();
        let conn = Connection::open(&path).unwrap();
        if version == 2 {
            conn.execute_batch(
                "DROP TABLE mining_attempts;
                 DROP TABLE mining_runs;
                 PRAGMA user_version = 2;",
            )
            .unwrap();
        }
        assert_eq!(user_version(&path), version);
        let store = BacktestStore::open(&path).unwrap();
        assert!(store.list_runs(None).unwrap().is_empty());
        let saved = store
            .save_run(Some("trial"), "test-hash", &result())
            .unwrap();
        assert_eq!(store.get_run("trial").unwrap().summary, saved);
        assert_eq!(
            serde_json::to_value(factors.get_factor("price").unwrap()).unwrap(),
            before
        );
        assert_eq!(user_version(&path), version);
    }
}

#[test]
fn saves_lists_gets_exports_and_deletes_runs() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("qsuite.db");
    let store = BacktestStore::open(&path).unwrap();
    let result = result();
    let saved = store.save_run(Some("trial"), "test-hash", &result).unwrap();
    assert_eq!(saved.plugin_sha256, "test-hash");
    assert_eq!(saved.strategy_description, "demo");
    assert_eq!(saved.final_equity, "999995.0001");
    assert_eq!(saved.config["initial_cash"], "1000000");
    assert_eq!(saved.metrics, result.metrics);
    assert_eq!(saved.params, result.params);
    assert!(chrono::DateTime::parse_from_rfc3339(&saved.created_at).is_ok());

    let newer = store.save_run(None, "test-hash", &result).unwrap();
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
    let store = BacktestStore::open(":memory:").unwrap();
    let mut result = result();
    let original = store.save_run(Some("trial"), "original", &result).unwrap();
    assert!(matches!(
        store.save_run(Some("trial"), "changed", &result),
        Err(BacktestStoreError::DuplicateName(name)) if name == "trial"
    ));
    result.equity_curve.push(result.equity_curve[0].clone());
    assert!(matches!(
        store.save_run(Some("broken"), "failed", &result),
        Err(BacktestStoreError::Sqlite(_))
    ));
    assert_eq!(store.list_runs(None).unwrap(), [original]);
}

#[test]
fn rejects_unsupported_versions() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("qsuite.db");
    let conn = Connection::open(&path).unwrap();
    for found in [-1, MAX_COMPAT_DB_VERSION + 1] {
        conn.pragma_update(None, "user_version", found).unwrap();
        assert!(matches!(
            BacktestStore::open(&path),
            Err(BacktestStoreError::UnsupportedVersion {
                found: version,
                supported: MAX_COMPAT_DB_VERSION,
            })
                if version == found
        ));
        assert_eq!(user_version(&path), found);
    }
}
