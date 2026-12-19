use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    io::Write as _,
    path::{Path, PathBuf},
    process::Command,
};

use qsuite_core::{
    CALENDAR_START_DATE, DailyBar, RiskStatus, SecurityInfo, SettlementCycle, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
use rust_decimal::Decimal;
use serde_json::Value;

const FIRST: &str = "510300.SH";
const SECOND: &str = "510500.SH";

fn build_plugin() -> PathBuf {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target = workspace.join("target");
    let manifest =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/etf-momentum/Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args(["build", "--offline", "--locked", "--manifest-path"])
        .arg(manifest)
        .current_dir(workspace)
        .arg("--target-dir")
        .arg(&target)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    target.join("debug").join(format!(
        "{}etf_momentum{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX,
    ))
}

fn publish_market(path: &Path) {
    let dates = [
        "2024-01-31",
        "2024-02-01",
        "2024-02-02",
        "2024-03-01",
        "2024-03-04",
    ]
    .map(|date| date.parse::<TradeDate>().unwrap());
    let calendar =
        TradingCalendar::new(std::iter::once(CALENDAR_START_DATE).chain(dates).collect()).unwrap();
    let data = DataStore::new(path);
    data.publish_trading_calendar(&calendar).unwrap();
    let securities = [FIRST, SECOND].map(|code| {
        SecurityInfo::etf(
            code.parse().unwrap(),
            code,
            CALENDAR_START_DATE,
            None,
            SettlementCycle::TPlus1,
        )
        .unwrap()
    });
    let mut info = securities.to_vec();
    let stock = "600001.SH".parse().unwrap();
    info.push(
        SecurityInfo::stock(
            stock,
            qsuite_core::infer_stock_board(stock).unwrap(),
            "Sample",
            CALENDAR_START_DATE,
            None,
        )
        .unwrap(),
    );
    info.push(
        SecurityInfo::index(
            "000905.SH".parse().unwrap(),
            "CSI 500",
            CALENDAR_START_DATE,
            None,
        )
        .unwrap(),
    );
    info.sort_by_key(|s| s.security_id);
    data.publish_security_info(&info).unwrap();
    let mut rows = Vec::new();
    for (security, prices) in securities
        .iter()
        .zip([[10, 11, 11, 10, 10], [10, 10, 10, 12, 12]])
    {
        let mut pre_close = Decimal::from(prices[0]);
        for (trade_date, price) in dates.into_iter().zip(prices) {
            let close = Decimal::from(price);
            rows.push(DailyBar {
                security_id: security.security_id,
                trade_date,
                pre_close,
                open: close,
                high: close,
                low: close,
                close,
                volume: 1_000_000,
                amount: close * Decimal::from(1_000_000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
            pre_close = close;
        }
    }
    data.publish_market_tables(&[], &BTreeMap::from([(2024, rows)]), true)
        .unwrap();
}

struct Output {
    code: u8,
    stdout: String,
    stderr: String,
}

impl Output {
    fn success(self) -> Self {
        assert_eq!(self.code, 0, "{}", self.stderr);
        self
    }

    fn json(self) -> Value {
        serde_json::from_str(&self.success().stdout).unwrap()
    }

    fn error(self, code: u8, message: &str) {
        assert_eq!(self.code, code, "{}", self.stderr);
        assert!(self.stdout.is_empty());
        assert!(self.stderr.contains(message), "{}", self.stderr);
    }
}

fn config_file(dir: &Path, home: Option<&Path>) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new()
        .prefix("qsuited.toml")
        .rand_bytes(0)
        .tempfile_in(dir)
        .unwrap();
    if let Some(home) = home {
        writeln!(
            file,
            "[paths]\nhome_dir = {}",
            serde_json::to_string(home).unwrap()
        )
        .unwrap();
    }
    file
}

fn cli(home: &Path, args: &[&str]) -> Output {
    let temp = tempfile::tempdir().unwrap();
    let config = config_file(temp.path(), Some(home));
    let args = ["qbacktest", "--config", config.path().to_str().unwrap()]
        .into_iter()
        .chain(args.iter().copied())
        .map(OsString::from);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = qbacktest::run_with_io(args, &mut out, &mut err);
    Output {
        code,
        stdout: String::from_utf8(out).unwrap(),
        stderr: String::from_utf8(err).unwrap(),
    }
}

#[test]
fn all_subcommands_round_trip_with_a_dynamic_strategy() {
    let temp = tempfile::tempdir().unwrap();
    let plugin = build_plugin();
    let plugin = plugin.to_str().unwrap();
    let db = temp.path().join("db/qsuite.db");
    let data = temp.path().join("market");
    publish_market(&data);
    let cli = |args: &[&str]| cli(temp.path(), args);

    let inspection = cli(&["inspect", plugin, "--format", "json"]).json();
    assert_eq!(inspection["metadata"]["name"], "etf_momentum");
    assert_eq!(inspection["abi_version"], ABI_VERSION);
    assert_eq!(inspection["layout_hash"], LAYOUT_HASH);
    let sha = inspection["sha256"].as_str().unwrap();
    assert_eq!(sha.len(), 64);
    assert!(cli(&["inspect", plugin]).success().stdout.contains(sha));

    let params = temp.path().join("params.toml");
    fs::write(
        &params,
        format!("lookback = 99\npool = \"{FIRST},{SECOND}\"\nflag = true\n"),
    )
    .unwrap();
    let run = |extra: &[&str]| {
        let mut args = vec![
            "run",
            plugin,
            "--start",
            "2024-02-01",
            "--end",
            "2024-03-04",
            "--params-file",
            params.to_str().unwrap(),
            "--param",
            "lookback=2",
            "--param",
            "lookback=1",
            "--format",
            "json",
        ];
        args.extend_from_slice(extra);
        cli(&args)
    };

    let report = run(&["--no-benchmark"]).success();
    assert!(
        report
            .stderr
            .contains("ETF momentum lookback: 1 trading days")
    );
    let report = report.json();
    assert!(!temp.path().join("db").exists());
    assert!(report.get("saved_run").is_none());
    assert_eq!(report["plugin_sha256"], sha);
    assert_eq!(
        report["params"],
        serde_json::json!({"lookback": "1", "pool": format!("{FIRST},{SECOND}"), "flag": "true"})
    );
    assert_eq!(report["metrics"]["total_fills"], 3);
    assert_eq!(report["config"]["lookback_days"], 250);
    assert_eq!(report["config"]["commission_rate"], "0.00025");
    assert_eq!(report["config"]["min_commission"], "5");
    assert_eq!(report["config"]["etf_min_commission"], "5");
    assert_eq!(report["config"]["stamp_duty"], "Historical");
    assert_eq!(report["config"]["dividend_tax"], "Statutory");
    assert_eq!(report["metrics"]["total_dividend_tax"], "0");
    assert_eq!(report["config"]["transfer_fee_rate"], "0.00001");
    assert_eq!(report["config"]["slippage_bps"], "0");
    assert_eq!(report["config"]["max_volume_ratio"], "0.10");
    assert_eq!(report["config"]["delist_recovery_ratio"], "1.0");
    assert!(report["config"]["benchmark"].is_null());

    let export = temp.path().join("reports/live");
    let log = temp.path().join("logs/nested/strategy.log");
    let saved = run(&[
        "--benchmark",
        "none",
        "--save",
        "--name",
        "first",
        "--export-dir",
        export.to_str().unwrap(),
        "--log-file",
        log.to_str().unwrap(),
        "--log-level",
        "debug",
        "--cash",
        "1000000.1234",
        "--stamp-duty",
        "0.001",
        "--dividend-tax",
        "none",
        "--slippage-bps",
        "12.3",
        "--slippage-ticks",
        "1",
        "--lookback",
        "2",
        "--delist-recovery-ratio",
        "0.5",
    ])
    .success();
    assert!(saved.stderr.is_empty());
    assert!(
        fs::read_to_string(log)
            .unwrap()
            .contains("ETF momentum lookback")
    );
    let saved = saved.json();
    assert!(db.is_file());
    let first_id = saved["saved_run"]["id"].as_i64().unwrap().to_string();
    assert_eq!(saved["saved_run"]["name"], "first");
    assert_eq!(saved["config"]["initial_cash"], "1000000.1234");
    assert_eq!(saved["config"]["stamp_duty"]["Fixed"], "0.001");
    assert_eq!(saved["config"]["dividend_tax"], "None");
    assert_eq!(saved["config"]["slippage_bps"], "12.3");
    assert_eq!(saved["config"]["slippage_ticks"], 1);
    assert_eq!(saved["config"]["lookback_days"], 2);
    assert_eq!(saved["config"]["delist_recovery_ratio"], "0.5");
    for file in [
        "summary.json",
        "equity.csv",
        "trades.csv",
        "orders.csv",
        "positions.csv",
    ] {
        assert!(export.join(file).is_file(), "{file}");
    }

    let second = run(&["--no-benchmark", "--save", "--log-level", "off"]).success();
    assert!(second.stderr.is_empty());
    let second = second.json();
    assert_eq!(second["config"]["log_level"], "Off");
    assert!(second["saved_run"]["name"].is_null());
    let second_id = second["saved_run"]["id"].as_i64().unwrap().to_string();
    run(&[
        "--no-benchmark",
        "--save",
        "--name",
        "first",
        "--log-level",
        "warn",
    ])
    .error(2, "already exists");
    run(&[
        "--no-benchmark",
        "--param",
        "lookback=0",
        "--log-level",
        "off",
    ])
    .error(2, "lookback must be a positive number");

    let manage = cli;
    let list = manage(&["list", "--limit", "1", "--format", "json"]).json();
    assert_eq!(list.as_array().unwrap().len(), 1);
    assert_eq!(list[0]["id"], second["saved_run"]["id"]);
    assert!(manage(&["list"]).success().stdout.contains("first"));
    let first = manage(&["show", "first", "--format", "json"]).json();
    assert_eq!(first["summary"]["id"], saved["saved_run"]["id"]);
    assert_eq!(
        first["summary"]["strategy_description"],
        inspection["metadata"]["description"]
    );
    assert_eq!(first["equity_curve"].as_array().unwrap().len(), 4);
    assert_eq!(first["trades"].as_array().unwrap().len(), 3);
    assert!(first["equity_curve"][0]["cash"].is_string());
    assert!(
        manage(&["show", &first_id])
            .success()
            .stdout
            .contains("Trading range")
    );
    let comparison = manage(&["compare", "first", &second_id, "--format", "json"]).json();
    assert_eq!(comparison["run_a"]["name"], "first");
    assert_eq!(comparison["run_b"]["id"], second["saved_run"]["id"]);
    assert!(
        manage(&["compare", "first", &second_id])
            .success()
            .stdout
            .contains("Max drawdown")
    );

    let stored_export = temp.path().join("reports/saved");
    manage(&[
        "export",
        &first_id,
        "--out",
        stored_export.to_str().unwrap(),
    ])
    .success();
    for file in ["summary.json", "equity.csv", "trades.csv"] {
        assert!(stored_export.join(file).is_file(), "{file}");
    }
    let prior_orders = fs::read_to_string(export.join("orders.csv")).unwrap();
    let prior_summary = fs::read_to_string(export.join("summary.json")).unwrap();
    manage(&["export", &second_id, "--out", export.to_str().unwrap()])
        .error(2, "already contains orders.csv");
    assert_eq!(
        fs::read_to_string(export.join("orders.csv")).unwrap(),
        prior_orders
    );
    assert_eq!(
        fs::read_to_string(export.join("summary.json")).unwrap(),
        prior_summary
    );
    manage(&["delete", "first"]).success();
    manage(&["show", &first_id]).error(2, "not found");
    manage(&["compare", "first", &second_id]).error(2, "not found");
    manage(&["export", "first", "--out", stored_export.to_str().unwrap()]).error(2, "not found");
    manage(&["delete", "first"]).error(2, "not found");

    let config = config_file(temp.path(), Some(temp.path()));
    let child = Command::new(env!("CARGO_BIN_EXE_qbacktest"))
        .arg("--config")
        .arg(config.path())
        .args(["list", "--format", "json"])
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let runs: Value = serde_json::from_slice(&child.stdout).unwrap();
    assert_eq!(runs.as_array().unwrap().len(), 1);
    assert_eq!(runs[0]["id"], second["saved_run"]["id"]);
}

#[test]
fn reports_argument_plugin_and_storage_errors() {
    let temp = tempfile::tempdir().unwrap();
    let cli = |args: &[&str]| cli(temp.path(), args);
    let absent = temp.path().join("absent");
    let absent = absent.to_str().unwrap();
    cli(&["--help"]).success();
    cli(&["--version"]).success();
    cli(&["run", absent]).error(1, "--start");
    cli(&["run", absent, "--start", "2024-1-01", "--end", "2024-01-02"]).error(1, "invalid value");
    cli(&[
        "run",
        absent,
        "--start",
        "2024-01-03",
        "--end",
        "2024-01-02",
    ])
    .error(1, "start_date must be on or before end_date");
    cli(&[
        "run",
        absent,
        "--start",
        "2024-01-01",
        "--end",
        "2024-01-02",
        "--param",
        "=value",
    ])
    .error(1, "expected KEY=VALUE");
    cli(&[
        "run",
        absent,
        "--start",
        "2024-01-01",
        "--end",
        "2024-01-02",
        "--name",
        "trial",
    ])
    .error(1, "--save");
    cli(&["inspect", absent]).error(2, "plugin file I/O error");

    fs::create_dir(temp.path().join("db")).unwrap();
    let bad_db = temp.path().join("db/qsuite.db");
    fs::write(&bad_db, "not a SQLite database").unwrap();
    cli(&["list"]).error(3, "not a database");
}

#[test]
fn missing_database_is_handled_without_creating_home() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().join("missing");
    let cli = |args: &[&str]| cli(&home, args);
    assert_eq!(
        cli(&["list", "--format", "json"]).json(),
        serde_json::json!([])
    );
    cli(&["show", "one"]).error(2, "not found");
    cli(&["compare", "one", "two"]).error(2, "not found");
    let export = temp.path().join("export");
    cli(&["export", "one", "--out", export.to_str().unwrap()]).error(2, "not found");
    cli(&["delete", "one"]).error(2, "not found");
    assert!(!export.exists());
    assert!(!home.exists());
}

#[test]
fn legacy_storage_options_are_removed() {
    let temp = tempfile::tempdir().unwrap();
    let legacy_db = temp.path().join("legacy.db");
    let legacy_data = temp.path().join("legacy-market");
    let config = config_file(temp.path(), None);
    let output = Command::new(env!("CARGO_BIN_EXE_qbacktest"))
        .current_dir(temp.path())
        .env("QSUITE_HOME", temp.path())
        .env("QSUITE_DB_PATH", &legacy_db)
        .env("QSUITE_DATA_DIR", &legacy_data)
        .args(["list", "--config"])
        .arg(config.path())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("[paths].home_dir"));
    assert!(!legacy_db.exists());
    assert!(!temp.path().join("qsuite.db").exists());
    let rejected = Command::new(env!("CARGO_BIN_EXE_qbacktest"))
        .args(["list", "--home", "legacy"])
        .output()
        .unwrap();
    assert_eq!(rejected.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("unexpected argument '--home'"));
    for flag in ["--db", "--data-dir"] {
        cli(temp.path(), &["list", flag, "legacy"])
            .error(1, &format!("unexpected argument '{flag}'"));
    }
}

#[test]
fn study_run_requires_unlocked_dates_and_saves_binding() {
    use qsuite_factor_store::{
        CreateStudyInput, FactorStore, PhaseKind, StudyPhaseBinding, StudySegmentInput,
    };
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let market = home.join("market");
    publish_market(&market);
    let data = DataStore::new(market);
    let id = "000905.SH".parse().unwrap();
    let p = Decimal::from(1000);
    let bars = [
        "2024-01-31",
        "2024-02-01",
        "2024-02-02",
        "2024-03-01",
        "2024-03-04",
    ]
    .map(|date| qsuite_core::IndexDailyBar {
        index_id: id,
        trade_date: date.parse().unwrap(),
        open: p,
        close: p,
        high: p,
        low: p,
        pre_close: p,
        volume: 1000,
        amount: p,
    });
    data.publish_index_tables(
        &bars,
        &[qsuite_core::IndexConstituent {
            index_id: id,
            security_id: "600001.SH".parse().unwrap(),
            in_date: bars[0].trade_date,
            out_date: None,
        }],
    )
    .unwrap();
    let db = home.join("db/qsuite.db");
    let factors = FactorStore::open_cli_default(&db);
    let study = factors
        .create_study(CreateStudyInput {
            name: "trial",
            description: "",
            universe: "all-etf",
            benchmark: "000905.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Research".into(),
                    start_date: "2024-01-01".into(),
                    end_date: Some("2024-01-31".into()),
                },
                StudySegmentInput {
                    name: "Test".into(),
                    start_date: "2024-02-01".into(),
                    end_date: Some("2024-03-04".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorMining,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::StrategyBacktest,
                    segment_seq: 2,
                },
            ],
            set_default: true,
        })
        .unwrap();
    let plugin = build_plugin();
    let run = |extra: &[&str]| {
        let mut args = vec![
            "run",
            plugin.to_str().unwrap(),
            "--study",
            "trial",
            "--save",
            "--param",
            "lookback=1",
            "--param",
            "pool=510300.SH,510500.SH",
            "--format",
            "json",
        ];
        args.extend_from_slice(extra);
        cli(home, &args)
    };
    run(&[]).error(1, "not unlocked");
    factors.advance_study("trial").unwrap();
    run(&["--end", "2024-03-05"]).error(1, "exceeds unlocked");
    run(&["--start", "2024-01-10"]).error(1, "precedes active segment");
    run(&[]).success();
    let runs = cli(home, &["list", "--study", "trial", "--format", "json"]).json();
    assert_eq!(runs.as_array().unwrap().len(), 1);
    assert_eq!(runs[0]["benchmark"], "000905.SH");
    assert_eq!(runs[0]["study_id"], study.id);
    assert_eq!(runs[0]["segment_seq"], 2);
    assert_eq!(runs[0]["start_date"], "2024-02-01");
    assert_eq!(runs[0]["end_date"], "2024-03-04");

    factors
        .update_study(
            "trial",
            qsuite_factor_store::UpdateStudyInput {
                status: Some(qsuite_factor_store::StudyStatus::Completed),
                ..Default::default()
            },
        )
        .unwrap();
    run(&["--name", "after_complete"]).error(1, "read-only");
    let runs_after = cli(home, &["list", "--study", "trial", "--format", "json"]).json();
    assert_eq!(runs_after.as_array().unwrap().len(), 1);
    cli(
        home,
        &[
            "run",
            plugin.to_str().unwrap(),
            "--study",
            "trial",
            "--param",
            "lookback=1",
            "--param",
            "pool=510300.SH,510500.SH",
            "--format",
            "json",
        ],
    )
    .success();
}
