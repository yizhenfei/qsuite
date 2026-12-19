use qsuite_core::*;
use qsuite_factor::{BuiltinField, Op, SYNTAX_OPERATORS, Shape, ValueType, dsl_typing_rules};
use qsuite_store::DataStore;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qfactor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn fixture(root: &Path) {
    let store = DataStore::new(root);
    let first: TradeDate = "1990-12-19".parse().unwrap();
    let mut dates = vec![first];
    for (month, days) in [
        (
            "2023-12",
            vec![
                1, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 18, 19, 20, 21, 22, 25, 26, 27, 28, 29,
            ],
        ),
        (
            "2024-01",
            vec![
                2, 3, 4, 5, 8, 9, 10, 11, 12, 15, 16, 17, 18, 19, 22, 23, 24, 25, 26, 29, 30, 31,
            ],
        ),
    ] {
        dates.extend(
            days.into_iter()
                .map(|day| format!("{month}-{day:02}").parse::<TradeDate>().unwrap()),
        );
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    let index_id = "000300.SH".parse().unwrap();
    let benchmark_id = "000852.SH".parse().unwrap();
    let mut info = vec![
        SecurityInfo::index(index_id, "CSI 300", first, None).unwrap(),
        SecurityInfo::index(benchmark_id, "CSI 1000", first, None).unwrap(),
    ];
    let mut ids = (0..10).map(|i| format!("60000{i}.SH")).collect::<Vec<_>>();
    ids.extend(
        [
            "000001.SZ",
            "300001.SZ",
            "688001.SH",
            "510300.SH",
            "510500.SH",
            "159915.SZ",
        ]
        .map(str::to_owned),
    );
    let mut industries = vec![];
    let mut constituents = vec![];
    let mut bars = BTreeMap::<i32, Vec<DailyBar>>::new();
    let listed = "2010-01-04".parse().unwrap();
    for (i, code) in ids.iter().enumerate() {
        let security_id = code.parse().unwrap();
        if i < 13 {
            info.push(
                SecurityInfo::stock(
                    security_id,
                    infer_stock_board(security_id).unwrap(),
                    code,
                    listed,
                    None,
                )
                .unwrap(),
            );
            industries.push(SecurityIndustry {
                security_id,
                sector: ["银行", "电子"][i % 2].into(),
                industry: ["股份制银行", "半导体"][i % 2].into(),
                subindustry: ["股份制银行", "半导体"][i % 2].into(),
                in_date: if i == 5 { dates[20] } else { listed },
                out_date: None,
            });
            constituents.push(IndexConstituent {
                security_id,
                index_id,
                in_date: if i == 12 { dates[22] } else { dates[1] },
                out_date: (i == 0).then_some(dates[21]),
            });
        } else {
            info.push(
                SecurityInfo::etf(security_id, code, listed, None, SettlementCycle::TPlus1)
                    .unwrap(),
            );
        }
        let price = |n: usize| {
            format!("{}.{:02}", 10 + i, (n * (1 + i) % 89))
                .parse::<Decimal>()
                .unwrap()
        };
        for (n, &trade_date) in dates.iter().enumerate().skip(1) {
            let suspended = i == 9 && n == 12;
            let pre_close = price(n - 1);
            let open = if suspended { pre_close } else { price(n) };
            let volume = if suspended { 0 } else { 10000 };
            let amount = if suspended {
                "0".into()
            } else {
                ((10 + i) * 10000 + (n * (1 + i) % 89) * 100).to_string()
            };
            bars.entry(if n <= 21 { 2023 } else { 2024 })
                .or_default()
                .push(DailyBar {
                    security_id,
                    trade_date,
                    open,
                    high: open,
                    low: open,
                    close: open,
                    pre_close,
                    volume,
                    amount: amount.parse().unwrap(),
                    has_price_limit: true,
                    limit_up: if i == 11 && n == 10 {
                        open
                    } else {
                        "50".parse().unwrap()
                    },
                    limit_down: "1".parse().unwrap(),
                    trade_status: if suspended {
                        TradeStatus::Suspended
                    } else {
                        TradeStatus::Trading
                    },
                    risk_status: if i == 4 && n == 15 {
                        RiskStatus::St
                    } else {
                        RiskStatus::Normal
                    },
                });
        }
    }
    info.sort_by_key(|s| s.security_id);
    industries.sort_by_key(|s| (s.security_id, s.in_date));
    constituents.sort_by_key(|s| (s.index_id, s.security_id, s.in_date));
    for rows in bars.values_mut() {
        rows.sort_by_key(|b| (b.security_id, b.trade_date));
    }
    store.publish_security_info(&info).unwrap();
    store.publish_security_industry(&industries).unwrap();
    let p = "3000".parse().unwrap();
    let index_bars = [index_id, benchmark_id]
        .into_iter()
        .flat_map(|index_id| {
            dates.iter().map(move |&trade_date| IndexDailyBar {
                index_id,
                trade_date,
                open: p,
                high: p,
                low: p,
                close: p,
                pre_close: p,
                volume: 1000,
                amount: "3000000".parse().unwrap(),
            })
        })
        .collect::<Vec<_>>();
    store
        .publish_index_tables(&index_bars, &constituents)
        .unwrap();
    let action = CorporateAction {
        security_id: ids[2].parse().unwrap(),
        ex_date: dates[14],
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: "0.1".parse().unwrap(),
        share_multiplier: "1".parse().unwrap(),
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: "1.01".parse().unwrap(),
    };
    store.publish_market_tables(&[action], &bars, true).unwrap();
}
const SPEC: &str = "[params]\nk = 1\n[steps]\noutput = 'raw_close / pre_close * k'\n";
fn isolated_command(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_qfactor"));
    command
        .current_dir(dir)
        .env("HOME", dir)
        .env_remove("QSUITE_CONFIG");
    command
}

fn write_config(dir: &Path, contents: &str) -> PathBuf {
    let config = dir.join("qsuited.toml");
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(&config)
        .unwrap()
        .write_all(contents.as_bytes())
        .unwrap();
    config
}

const BASELINE: &[&str] = &[
    "study",
    "create",
    "baseline",
    "--universe",
    "000300.SH",
    "--segment",
    "研发段=1990-12-19..",
    "--bind",
    "factor_mining=1",
    "--bind",
    "factor_combine=1",
    "--bind",
    "strategy_backtest=1",
];
fn fixture_command(dir: &Path) -> Command {
    let mut command = isolated_command(dir);
    command
        .arg("--config")
        .arg(write_config(dir, "[paths]\nhome_dir = '.'"));
    command
}

fn run(dir: &Path, args: &[&str], input: &str, code: i32) -> String {
    run_command(&mut fixture_command(dir), args, input, code)
}
fn run_command(command: &mut Command, args: &[&str], input: &str, code: i32) -> String {
    let mut p = command
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    p.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = p.wait_with_output().unwrap();
    let err = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(code), "{args:?}: {err}");
    if code == 0 {
        String::from_utf8(output.stdout).unwrap()
    } else {
        err
    }
}

#[test]
fn capabilities_json_without_data_store() {
    let tmp = Temp::new();
    let home = tmp.0.join("missing");
    let out = run_command(
        isolated_command(&tmp.0)
            .arg("--config")
            .arg(write_config(&tmp.0, "[paths]\nhome_dir = 'missing'")),
        &["capabilities", "--json"],
        "",
        0,
    );
    let report: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(report["tool"], "qfactor");
    assert_eq!(report["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        report["env"],
        json!({
            "config_path": tmp.0.join("qsuited.toml"),
            "config_source": "cli",
            "home_dir": home,
            "market_dir": home.join("market"),
            "market_source": "derived",
            "market_read_only": false,
            "db_path": home.join("db/qsuite.db"),
            "blobs_dir": home.join("blobs"),
            "log_dir": home.join("logs"),
            "log_source": "derived",
            "cache_dir": home.join("cache"),
            "cache_source": "derived",
            "backup_dir": home.join("backups"),
            "backup_source": "derived",
            "source": "config",
        })
    );
    let data = &report["data_store"];
    assert_eq!(data["available"], false);
    assert!(!data["error"].as_str().unwrap().is_empty());
    assert!(data["latest_trade_date"].is_null());
    assert!(data["tables"].is_null());
    assert_eq!(data["available_index_universes"], json!([]));
    assert_eq!(data["available_benchmarks"], json!([]));
    assert!(!home.exists());

    let dsl = &report["factor_dsl"];
    assert_eq!(dsl["toml_sections"], json!(["params", "steps"]));
    assert_eq!(dsl["output_step"], "output");
    assert_eq!(
        dsl["output_requirement"],
        "final step named 'output' must have shape Panel and non-Bool value_type"
    );
    let fields = dsl["builtin_fields"].as_array().unwrap();
    assert_eq!(fields.len(), BuiltinField::ALL.len());
    for (entry, field) in fields.iter().zip(BuiltinField::ALL) {
        let ty = field.expr_type();
        assert_eq!(entry["name"], field.as_str());
        assert_eq!(entry["shape"], ty.shape.as_str());
        assert_eq!(entry["value_type"], ty.value_type.as_str());
    }
    for name in ["cap", "circ_cap", "bench_open"] {
        assert!(fields.iter().any(|entry| entry["name"] == name));
    }

    let operators = dsl["operators"].as_array().unwrap();
    assert_eq!(operators.len(), Op::ALL_FUNCS.len());
    for (entry, op) in operators.iter().zip(Op::ALL_FUNCS) {
        assert_eq!(entry["name"], op.func_name());
        assert_eq!(entry["arity"], op.arity());
        assert_eq!(entry["category"], op.category());
        assert_eq!(entry["signature"], op.signature());
        assert_eq!(entry["type_rule"], op.type_rule());
        assert_eq!(Op::from_func_name(op.func_name()), Some(*op));
        let args = op
            .signature()
            .strip_prefix(op.func_name())
            .unwrap()
            .strip_prefix('(')
            .unwrap()
            .strip_suffix(')')
            .unwrap();
        assert_eq!(args.split(", ").count(), op.arity());
    }
    for name in [
        "ts_sma",
        "to_raw_number",
        "cs_ind_neutralize_sector",
        "ts_wma",
        "ts_sumac_max",
        "ts_sumac_min",
        "cs_ind_neutralize_subindustry",
    ] {
        assert!(operators.iter().any(|entry| entry["name"] == name));
    }

    let syntax = dsl["syntax_operators"].as_array().unwrap();
    assert_eq!(syntax.len(), SYNTAX_OPERATORS.len());
    for (entry, spec) in syntax.iter().zip(SYNTAX_OPERATORS) {
        assert_eq!(
            *entry,
            json!({
                "symbol": spec.symbol,
                "kind": spec.kind,
                "precedence": spec.precedence,
                "maps_to": spec.op.func_name(),
                "type_rule": spec.op.type_rule(),
            })
        );
    }
    for (symbol, maps_to) in [("/", "safe_div"), ("!", "not")] {
        assert!(
            syntax
                .iter()
                .any(|entry| entry["symbol"] == symbol && entry["maps_to"] == maps_to),
            "{symbol} should map to {maps_to}"
        );
    }
    assert_eq!(
        dsl["typing_rules"],
        json!({
            "shapes": Shape::ALL.iter().map(|shape| shape.as_str()).collect::<Vec<_>>(),
            "value_types": ValueType::ALL.iter().map(|value_type| value_type.as_str()).collect::<Vec<_>>(),
            "rules": dsl_typing_rules(),
        })
    );

    let eval_options = &report["eval_options"];
    let mut existing_options = eval_options.as_object().unwrap().clone();
    existing_options.remove("cli_flags");
    existing_options.remove("preprocessing");
    assert_eq!(
        Value::Object(existing_options),
        json!({
            "default_universe": "000300.SH",
            "special_universes": ["all-stock", "all-etf"],
            "neutralize_modes": ["sector", "industry", "market", "none"],
            "exec_price_modes": ["open", "vwap"],
            "default_min_list_days": 60,
            "default_truncation": 0.08,
            "default_decay": 0,
            "default_booksize": 10000000.0,
            "default_ic_horizon": 1,
        })
    );
    let flags = eval_options["cli_flags"].as_array().unwrap();
    let expected_flags = [
        ("--start", None),
        ("--end", None),
        ("--universe", Some("000300.SH")),
        ("--benchmark", None),
        ("--neutralize", None),
        ("--exec-price", Some("open")),
        ("--truncation", Some("0.08")),
        ("--decay", Some("0")),
        ("--min-list-days", Some("60")),
        ("--booksize", Some("10000000")),
        ("--ic-horizon", Some("1")),
        ("--param", None),
        ("--no-save", Some("false")),
        ("--no-quantiles", Some("false")),
    ];
    assert_eq!(flags.len(), expected_flags.len());
    for (flag, default) in expected_flags {
        let entry = flags.iter().find(|entry| entry["flag"] == flag).unwrap();
        assert_eq!(entry.get("default").unwrap(), &json!(default), "{flag}");
        assert!(!entry["description"].as_str().unwrap().trim().is_empty());
    }
    let preprocessing = &eval_options["preprocessing"];
    assert_eq!(preprocessing["signal_delay"], 1);
    for name in [
        "default_neutralize",
        "normalization",
        "truncation",
        "ic_winsorize",
    ] {
        assert!(!preprocessing[name].as_str().unwrap().trim().is_empty());
    }
    assert_eq!(
        report["commands"],
        json!([
            "check",
            "create",
            "eval",
            "list",
            "show",
            "status",
            "capabilities",
            "dedup",
            "gru"
        ])
    );
}

#[test]
fn capabilities_json_with_data_store() {
    let tmp = Temp::new();
    let root = tmp.0.join("market");
    fixture(&root);
    let read = || {
        let out = run(&tmp.0, &["capabilities", "--json"], "", 0);
        serde_json::from_str::<Value>(&out).unwrap()
    };
    let report = read();
    let data = &report["data_store"];
    assert_eq!(data["available"], true);
    assert!(data["error"].is_null());
    assert_eq!(data["calendar_start_date"], "1990-12-19");
    assert_eq!(data["latest_trade_date"], "2024-01-31");
    assert!(data["schema_version"].is_u64());
    assert!(data["generated_at"].is_string());
    assert_eq!(data["available_index_universes"], json!(["000300.SH"]));
    assert_eq!(
        data["available_benchmarks"],
        json!(["000300.SH", "000852.SH"])
    );
    assert_eq!(
        data["tables"],
        json!({
            "trading_calendar": true,
            "security_info": true,
            "security_industry": true,
            "share_capital": false,
            "corporate_action": true,
            "index_info": true,
            "index_daily_bar": true,
            "index_constituent": true,
            "daily_bar_years": [2023, 2024],
        })
    );

    let manifest = DataStore::new(&root).read_manifest().unwrap();
    let path = manifest.tables.index_constituent.unwrap().path;
    fs::remove_file(root.join(path)).unwrap();
    let report = read();
    let data = &report["data_store"];
    assert_eq!(data["available"], true);
    assert_eq!(data["tables"]["index_constituent"], true);
    assert_eq!(data["available_index_universes"], json!([]));
    assert_eq!(
        data["available_benchmarks"],
        json!(["000300.SH", "000852.SH"])
    );
}

#[test]
fn capabilities_text_summary() {
    let tmp = Temp::new();
    fixture(&tmp.0.join("market"));
    let out = run(&tmp.0, &["capabilities"], "", 0);
    assert!(out.starts_with(concat!("qfactor ", env!("CARGO_PKG_VERSION"))));
    for text in [
        "Home directory = ",
        "Market directory = ",
        "Database path = ",
        "qsuite.db",
        "Data store available",
        "Latest trade date = 2024-01-31",
        "Index universes = 000300.SH",
        "circ_cap",
        "bench_open",
        "time_series = 18",
        "cross_sectional = 6",
        "Syntax operators (",
    ] {
        assert!(out.contains(text), "{text}");
    }
    assert!(out.contains(&format!("Builtin fields ({})", BuiltinField::ALL.len())));
    assert!(out.contains(&format!("Operators ({})", Op::ALL_FUNCS.len())));
}

#[test]
fn legacy_storage_options_are_removed() {
    let tmp = Temp::new();
    let err = run_command(
        isolated_command(&tmp.0)
            .arg("--config")
            .arg(write_config(&tmp.0, ""))
            .env("QSUITE_HOME", tmp.0.join("old-home"))
            .env("QSUITE_DB", tmp.0.join("old-db"))
            .env("QSUITE_DATA_ROOT", tmp.0.join("old-market")),
        &["create"],
        "",
        1,
    );
    assert!(err.contains("[paths].home_dir"), "{err}");
    assert!(!tmp.0.join("db").exists());
    assert!(!tmp.0.join("qsuite.db").exists());
    assert!(!tmp.0.join("old-db").exists());
    for flag in ["--home", "--data-root", "--db"] {
        let err = run(&tmp.0, &["list", flag, "legacy"], "", 1);
        assert!(
            err.contains(&format!("unexpected argument '{flag}'")),
            "{err}"
        );
    }
}

#[test]
fn storage_resolution_reports_config_discovery_precedence() {
    let tmp = Temp::new();
    let root = tmp.0.canonicalize().unwrap();
    let user_dir = root.join(".config/qsuite");
    fs::create_dir_all(&user_dir).unwrap();
    for (file, home) in [
        (user_dir.join("qsuited.toml"), "user-home"),
        (root.join("qsuited.toml"), "cwd-home"),
        (root.join("env.toml"), "env-home"),
        (root.join("explicit.toml"), "cli-home"),
    ] {
        fs::write(file, format!("[paths]\nhome_dir = '{home}'\n")).unwrap();
    }
    let check = |command: &mut Command, file: &Path, home: &str, source: &str| {
        let output = run_command(command, &["capabilities", "--json"], "", 0);
        let report: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(report["env"]["config_path"], json!(file));
        assert_eq!(report["env"]["config_source"], source);
        assert_eq!(
            report["env"]["home_dir"],
            json!(file.parent().unwrap().join(home))
        );
        assert_eq!(report["env"]["source"], "config");
    };
    check(
        isolated_command(&root)
            .env("QSUITE_CONFIG", "env.toml")
            .args(["--config", "explicit.toml"]),
        &root.join("explicit.toml"),
        "cli-home",
        "cli",
    );
    check(
        isolated_command(&root).env("QSUITE_CONFIG", "env.toml"),
        &root.join("env.toml"),
        "env-home",
        "env",
    );
    for command in [
        isolated_command(&root)
            .env("QSUITE_CONFIG", "env.toml")
            .args(["--config", "missing.toml"]),
        isolated_command(&root).env("QSUITE_CONFIG", "missing.toml"),
    ] {
        let err = run_command(command, &["capabilities", "--json"], "", 1);
        assert!(
            err.contains("open configuration") && err.contains("missing.toml"),
            "{err}"
        );
    }
    let cwd_config = root.join("qsuited.toml");
    check(
        &mut isolated_command(&root),
        &cwd_config,
        "cwd-home",
        "config",
    );
    fs::remove_file(cwd_config).unwrap();
    check(
        &mut isolated_command(&root),
        &user_dir.join("qsuited.toml"),
        "user-home",
        "config",
    );
}

#[test]
fn eval_reads_configured_read_only_market() {
    let tmp = Temp::new();
    let market = tmp.0.join("shared/market");
    fixture(&market);
    let mut command = isolated_command(&tmp.0);
    command.arg("--config").arg(write_config(
        &tmp.0,
        "[paths]\nhome_dir = 'sandbox'\nmarket_dir = 'shared/market'\nmarket_read_only = true",
    ));
    let output = run_command(&mut command, &["capabilities", "--json"], "", 0);
    let capabilities: Value = serde_json::from_str(&output).unwrap();
    assert_eq!(capabilities["env"]["market_dir"], json!(market));
    assert_eq!(capabilities["env"]["market_source"], "config");
    assert_eq!(capabilities["env"]["market_read_only"], true);
    assert_eq!(capabilities["data_store"]["available"], true);
    let manifest = fs::read(market.join("manifest.json")).unwrap();
    run_command(
        isolated_command(&tmp.0).args(["--config", "qsuited.toml"]),
        &[
            "eval",
            "--no-save",
            "--start",
            "2023-12-05",
            "--json",
            "report.json",
        ],
        SPEC,
        0,
    );
    assert!(tmp.0.join("report.json").is_file());
    assert!(!tmp.0.join("sandbox").exists());
    assert_eq!(fs::read(market.join("manifest.json")).unwrap(), manifest);
}

#[test]
fn database_directory_is_created_on_write() {
    let tmp = Temp::new();
    let home = tmp.0.join("nested/home");
    let run_nested = |args: &[&str], input: &str| {
        run_command(
            isolated_command(&tmp.0)
                .arg("--config")
                .arg(write_config(&tmp.0, "[paths]\nhome_dir = 'nested/home'")),
            args,
            input,
            0,
        )
    };
    assert_eq!(run_nested(&["list", "--json"], "").trim(), "[]");
    assert!(!home.exists());
    run_nested(BASELINE, "");
    run_nested(&["create", "--name", "nested_factor"], SPEC);
    assert!(home.join("db/qsuite.db").is_file());
    assert!(!home.join("market").exists());
    assert!(run_nested(&["list"], "").contains("nested_factor"));
}
#[test]
fn list_timestamp_orders_and_filters() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    let midnight = "2025-01-02T00:00:00Z";
    let latest_creation = "2025-01-03T00:00:01Z";
    let latest_update = "2025-01-04T00:00:00Z";
    let factors = [
        ("a", "close", "manual", latest_creation, latest_update),
        ("b", "open", "llm", midnight, midnight),
        ("c", "high", "llm", midnight, latest_update),
        (
            "d",
            "low",
            "manual",
            "2025-01-01T23:59:59Z",
            "2025-01-03T00:00:00Z",
        ),
    ];
    for (name, field, source, ..) in factors {
        run(
            dir,
            &["create", "--name", name, "--source", source],
            &format!("[steps]\noutput = '{field}'\n"),
            0,
        );
    }
    let conn = Connection::open(dir.join("db/qsuite.db")).unwrap();
    for (name, _, _, created_at, updated_at) in factors {
        assert_eq!(
            conn.execute(
                "UPDATE factors SET created_at=?1, updated_at=?2 WHERE name=?3",
                [created_at, updated_at, name],
            )
            .unwrap(),
            1
        );
    }

    let list_ids = |args: &[&str]| {
        let mut command = vec!["list", "--json"];
        command.extend_from_slice(args);
        let items: Vec<Value> = serde_json::from_str(&run(dir, &command, "", 0)).unwrap();
        items
            .iter()
            .map(|row| row["factor"]["id"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(list_ids(&["--sort", "created_at"]), [1, 3, 2, 4]);
    assert_eq!(list_ids(&["--sort", "updated_at"]), [3, 1, 4, 2]);
    assert_eq!(list_ids(&["--source", "manual"]), [1, 4]);
    assert_eq!(list_ids(&["--source", "llm"]), [2, 3]);
    assert_eq!(list_ids(&["--since", "2025-01-02"]), [1, 2, 3]);
    assert_eq!(list_ids(&["--since", "2025-01-02T19:00:01-05:00"]), [1]);

    let report = run(
        dir,
        &["list", "--sort", "created_at", "--limit", "1"],
        "",
        0,
    );
    let mut lines = report.lines();
    assert!(lines.next().unwrap().contains("CREATED"));
    assert!(lines.any(|line| line.contains(latest_creation)));
}

#[test]
fn list_rejects_invalid_since_without_a_database() {
    let tmp = Temp::new();
    let error = run(&tmp.0, &["list", "--since", "2025-1-02"], "", 1);
    assert_eq!(
        error.trim(),
        "invalid since \"2025-1-02\" (expected YYYY-MM-DD or RFC3339)"
    );
    assert!(!tmp.0.join("db/qsuite.db").exists());
}

#[test]
fn interactive_and_argument_handling() {
    struct Unread;
    impl Read for Unread {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            panic!("attempted interactive read")
        }
    }
    let tmp = Temp::new();
    let config = write_config(&tmp.0, "[paths]\nhome_dir = '.'");
    for (args, code) in [
        (vec!["check"], 1),
        (vec!["create", "-"], 1),
        (vec!["eval", "--start", "2023-12-01"], 1),
        (vec!["--unknown"], 1),
        (vec!["--help"], 0),
        (vec!["--version"], 0),
    ] {
        let mut out = vec![];
        let mut err = vec![];
        assert_eq!(
            qfactor::run_with_io(
                ["qfactor", "--config", config.to_str().unwrap(),]
                    .into_iter()
                    .chain(args)
                    .map(Into::into),
                &mut Unread,
                true,
                &mut out,
                &mut err
            ),
            code
        );
        assert_eq!(out.is_empty(), code != 0);
        assert_eq!(err.is_empty(), code == 0);
    }
}
#[test]
fn check_inputs() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fs::write(dir.join("factor.toml"), SPEC).unwrap();
    for args in [
        vec!["check", "factor.toml"],
        vec!["check", "-", "--param", "k=2"],
    ] {
        let out = run(dir, &args, SPEC, 0);
        for field in ["expr_hash", "warmup_days", "output: (Panel, Number)"] {
            assert!(out.contains(field));
        }
    }
    for (args, input, code) in [
        (vec!["check"], "  ", 1),
        (vec!["check"], "[", 2),
        (vec!["check", "missing"], "", 2),
        (vec!["check", "--param", "k"], SPEC, 1),
        (vec!["check", "--param", "unknown=1"], SPEC, 1),
        (vec!["eval", "--start", "bad"], SPEC, 1),
    ] {
        run(dir, &args, input, code);
    }
    run(
        dir,
        &["check"],
        &SPEC.replace("raw_close / pre_close * k", "k"),
        2,
    );
    run(
        dir,
        &["eval", "--no-save", "--start", "2023-12-01"],
        SPEC,
        3,
    );
    assert!(!dir.join("db/qsuite.db").exists());
    assert!(!dir.join("market").exists());
}
fn report(dir: &Path, path: &str) -> Value {
    serde_json::from_slice(&fs::read(dir.join(path)).unwrap()).unwrap()
}

#[test]
fn combine_reports_missing_lightgbm_library_from_config() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    run(dir, &["create", "--name", "momentum"], SPEC, 0);
    run(
        dir,
        &["create", "--name", "price"],
        "[steps]\noutput = 'close'",
        0,
    );

    let path = "/nonexistent/lib_lightgbm.so";
    let config = write_config(
        dir,
        &format!("[paths]\nhome_dir = '.'\n[lightgbm]\nlibrary_path = {path:?}\n"),
    );
    let output = isolated_command(dir)
        .arg("--config")
        .arg(&config)
        .args([
            "combine",
            "price",
            "momentum",
            "--no-save",
            "--start",
            "2024-01-05",
            "--end",
            "2024-01-26",
            "--min-list-days",
            "0",
            "--train-window",
            "8",
            "--valid-window",
            "4",
            "--label-horizon",
            "2",
        ])
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("failed to load LightGBM library"),
        "{stderr}"
    );
    assert!(stderr.contains(path), "{stderr}");
}

#[test]
fn combine_runs_and_archives_named_factor_pool() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    run(dir, &["create", "--name", "momentum"], SPEC, 0);
    run(
        dir,
        &["create", "--name", "price"],
        "[steps]\noutput = 'close'",
        0,
    );

    let call = |args: &[&str], code| run(dir, args, "", code);
    for selectors in [
        vec![],
        vec!["price", "--all"],
        vec!["--all", "--status", "draft"],
        vec!["momentum", "1"],
    ] {
        let mut args = vec!["combine", "--start", "2024-01-05"];
        args.extend(selectors);
        call(&args, 1);
    }
    let text = call(
        &[
            "combine",
            "price",
            "2",
            "momentum",
            "--name",
            "lgbm_v1",
            "--desc",
            "offline model",
            "--start",
            "2024-01-05",
            "--end",
            "2024-01-26",
            "--min-list-days",
            "0",
            "--neutralize",
            "market",
            "--train-window",
            "8",
            "--valid-window",
            "4",
            "--retrain-every",
            "7",
            "--label-horizon",
            "2",
            "--num-boost-round",
            "8",
            "--min-data-in-leaf",
            "4",
            "--num-threads",
            "1",
            "--max-depth",
            "-1",
            "--json",
            "combined.json",
            "--daily-csv",
            "daily.csv",
            "--ic-csv",
            "ic.csv",
        ],
        0,
    );
    assert!(text.contains("#3 lgbm_v1 | evaluated"));
    assert!(text.contains("Factors: 2"));
    assert!(text.contains("Feature importance"));
    let exported: qsuite_combine::CombineReport =
        serde_json::from_slice(&fs::read(dir.join("combined.json")).unwrap()).unwrap();
    assert_eq!(
        exported
            .factors
            .iter()
            .map(|factor| factor.name.as_str())
            .collect::<Vec<_>>(),
        ["price", "momentum"]
    );
    assert!(exported.oos_predicted_cells > 0);
    assert!(exported.folds[0].valid_start.is_some());
    assert!(
        fs::read_to_string(dir.join("daily.csv"))
            .unwrap()
            .starts_with("date,excess_pnl,")
    );
    assert!(
        fs::read_to_string(dir.join("ic.csv"))
            .unwrap()
            .starts_with("obs_date,sample_count,")
    );

    let table = call(&["list", "--kind", "lgbm"], 0);
    assert!(table.contains("Kind"));
    assert!(table.contains("lgbm_v1"));
    assert!(!table.contains("momentum"));
    let list: Vec<qsuite_factor_store::FactorListItem> = serde_json::from_str(&call(
        &["list", "--kind", "lgbm", "--sort", "fitness", "--json"],
        0,
    ))
    .unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].factor.name.as_deref(), Some("lgbm_v1"));
    assert_eq!(list[0].factor.kind, qsuite_factor_store::FactorKind::Lgbm);
    assert_eq!(list[0].factor.expr_hash, exported.combo_hash);
    assert!(list[0].eval.is_some());
    let shown: qsuite_factor_store::FactorDetail =
        serde_json::from_str(&call(&["show", "lgbm_v1", "--json"], 0)).unwrap();
    assert_eq!(shown.factor.id, list[0].factor.id);
    assert_eq!(shown.factor.description.as_deref(), Some("offline model"));
    assert_eq!(shown.factor.parent_ids, [1, 2]);
    assert_eq!(shown.evals.len(), 1);
    let spec = shown.lgbm_spec.unwrap();
    assert_eq!(spec.folds, exported.folds);
    assert_eq!(spec.feature_importance.len(), 2);
    assert!(exported.fold_models.is_empty());

    let store = qsuite_factor_store::FactorStore::open_cli_default(dir.join("db/qsuite.db"));
    assert_eq!(
        spec.input_factors
            .iter()
            .map(|factor| factor.expr_toml.clone())
            .collect::<Vec<_>>(),
        [
            store.get_factor("price").unwrap().expr_toml,
            store.get_factor("momentum").unwrap().expr_toml,
        ]
    );
    let blobs = dir.join("blobs");
    let bundle = qsuite_storage::blobs::read_blob(&blobs, &spec.model_blob_sha256).unwrap();
    let models = qsuite_combine::decode_fold_models_blob(&bundle).unwrap();
    assert_eq!(models.len(), exported.folds.len());
    for (artifact, fold) in models.iter().zip(&exported.folds) {
        assert_eq!(artifact.fold_index, fold.fold_index);
        assert_eq!(artifact.pred_start, fold.pred_start);
        assert_eq!(artifact.pred_end, fold.pred_end);
        assert_eq!(artifact.best_iteration, fold.best_iteration);
        assert!(!artifact.model_str.is_empty());
    }
    let show = call(&["show", "lgbm_v1"], 0);
    assert!(show.contains(&format!("Saved models: {}", exported.folds.len())));
    for section in [
        "LightGBM training",
        "Walk-forward folds",
        "Feature importance",
        "Evaluations",
    ] {
        assert!(show.contains(section));
    }
    assert!(call(&["status", "lgbm_v1", "accepted"], 0).contains("accepted"));
    let eval = [
        "eval",
        "lgbm_v1",
        "--start",
        "2024-01-08",
        "--end",
        "2024-01-26",
        "--min-list-days",
        "0",
        "--decay",
        "3",
    ];
    let mut dry = eval.to_vec();
    dry.push("--no-save");
    assert!(call(&dry, 0).contains("lgbm_v1"));
    assert_eq!(store.get_factor_detail("lgbm_v1").unwrap().evals.len(), 1);
    assert!(call(&eval, 0).contains("lgbm_v1"));
    let detail = store.get_factor_detail("lgbm_v1").unwrap();
    assert_eq!(detail.evals.len(), 2);
    assert_eq!(
        detail.factor.status,
        qsuite_factor_store::FactorStatus::Accepted
    );
    let batch = [
        "eval",
        "momentum",
        "lgbm_v1",
        "--start",
        "2024-01-08",
        "--end",
        "2024-01-26",
        "--min-list-days",
        "0",
    ];
    assert!(call(&batch, 0).contains("[Batch Evaluation]"));
    assert_eq!(store.get_factor_detail("lgbm_v1").unwrap().evals.len(), 3);
    assert_eq!(store.get_factor_detail("momentum").unwrap().evals.len(), 1);
    call(&["combine", "lgbm_v1", "price", "--start", "2024-01-08"], 1);
    call(
        &["combine", "--status", "accepted", "--start", "2024-01-08"],
        1,
    );

    fs::write(
        qsuite_storage::blobs::blob_path(&blobs, &spec.model_blob_sha256).unwrap(),
        "tampered",
    )
    .unwrap();
    let output = fixture_command(dir).args(eval).output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("SHA-256 mismatch")
    );
    assert_eq!(store.get_factor_detail("lgbm_v1").unwrap().evals.len(), 3);
}

#[test]
fn timing_outputs() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    let spec = SPEC.replace(
        "raw_close / pre_close * k",
        "(raw_close * k / pre_close) * k",
    );
    let args = [
        "eval",
        "--no-save",
        "--start",
        "2023-12-05",
        "--json",
        "report.json",
    ];
    let plain = run(dir, &args, &spec, 0);
    let report_before = fs::read(dir.join("report.json")).unwrap();
    assert!(!plain.contains("[6] Execution Timing"));

    let mut timed_args = args.to_vec();
    timed_args.extend(["--timing-json", "out/timing.json"]);
    assert_eq!(run(dir, &timed_args, &spec, 0), plain);
    timed_args.push("--timing");
    let timed = run(dir, &timed_args, &spec, 0);
    let section = timed.strip_prefix(&plain).unwrap();
    let mut lines = section.lines();
    assert_eq!(lines.next(), Some("[6] Execution Timing"));
    let stage_header = lines.next().unwrap();
    assert!(stage_header.starts_with(&format!(
        "{:<width$} |",
        "Stage",
        width = "    Initialize panel and metadata".len()
    )));
    assert_eq!(
        stage_header.split('|').map(str::trim).collect::<Vec<_>>(),
        ["Stage", "Time (ms)", "Share"]
    );
    assert!(lines.next().unwrap().contains("-+-"));
    let mut ops = lines.skip_while(|line| !line.starts_with("Op "));
    let op_header = ops.next().unwrap();
    let op_width = op_header.find('|').unwrap() - 1;
    assert!(op_width >= 3);
    assert!(op_header.contains(" | Calls |"));
    assert!(op_header.ends_with(" | Share of Expr"));
    assert!(ops.next().unwrap().contains("-+-"));
    let mul_row = format!("{:<op_width$} |     2 |", "Mul");
    assert!(ops.any(|line| line.starts_with(&mul_row)));
    assert_eq!(fs::read(dir.join("report.json")).unwrap(), report_before);

    let timing = report(dir, "out/timing.json");
    for key in ["total_us", "load_spec_us", "save_db_us", "export_files_us"] {
        assert!(timing[key].is_u64(), "{key}");
    }
    assert_eq!(timing["save_db_us"], 0);
    let eval: qsuite_eval::EvalTiming = serde_json::from_value(timing["eval"].clone()).unwrap();
    assert!(timing["total_us"].as_u64().unwrap() >= eval.total_us);
    assert_eq!(eval.panel_load.cols, 13);
    let bars = DataStore::new(dir.join("market"))
        .read_daily_bar_range(2023, 2024)
        .unwrap();
    assert_eq!(eval.panel_load.daily_bar_rows, bars.len());
    assert_eq!(eval.panel_load.rows, eval.simulate.observation_days + 2);
    assert_eq!(eval.expr_eval.executed_nodes, 6);
    let ops = &eval.expr_eval.op_timings;
    assert_eq!(ops.len(), 2);
    assert!(ops.iter().any(|op| op.op == "Mul" && op.calls == 2));
    assert!(ops.windows(2).all(|w| w[0].duration_us >= w[1].duration_us));
}

#[test]
fn anonymous_exports() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    let out = run(
        dir,
        &[
            "eval",
            "--no-save",
            "--start",
            "2023-12-05",
            "--json",
            "out/report.json",
            "--daily-csv",
            "out/daily.csv",
            "--ic-csv",
            "out/ic.csv",
        ],
        SPEC,
        0,
    );
    for title in [
        "[1] Simulation Config",
        "[2] IC & Rank IC Summary",
        "[3] Long-Only Excess Performance & Yearly Breakdown",
        "[4] Quantile Monotonicity (Q1-Q5)",
        "[5] Execution Constraints",
        "stdin (",
    ] {
        assert!(out.contains(title));
    }
    let r = report(dir, "out/report.json");
    assert_eq!(r["yearly_breakdown"][0]["year"], 2023);
    assert_eq!(r["yearly_breakdown"][1]["year"], 2024);
    for (path, key, date, header) in [
        (
            "daily",
            "daily",
            "date",
            "date,excess_pnl,cum_excess_pnl,raw_pnl,one_sided_turnover,long_count,pool_count",
        ),
        (
            "ic",
            "ic_series",
            "obs_date",
            "obs_date,sample_count,ic,rank_ic",
        ),
    ] {
        let csv = fs::read_to_string(dir.join(format!("out/{path}.csv"))).unwrap();
        let mut lines = csv.lines();
        assert_eq!(lines.next(), Some(header));
        let rows = r[key].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let cells: Vec<_> = lines.next().unwrap().split(',').collect();
            assert_eq!(cells.len(), header.split(',').count());
            assert_eq!(cells[0], row[date]);
            for cell in &cells[1..] {
                cell.parse::<f64>().unwrap();
            }
        }
        assert!(lines.next().is_none());
    }
    let out = run(
        dir,
        &[
            "eval",
            "--no-save",
            "-",
            "--start",
            "2023-12-05",
            "--neutralize",
            "market",
            "--no-quantiles",
            "--json",
            "market.json",
        ],
        SPEC,
        0,
    );
    assert!(!out.contains("[4]"));
    assert!(
        report(dir, "market.json")["daily"][0]["pool_count"].as_u64()
            > r["daily"][0]["pool_count"].as_u64()
    );
    run(
        dir,
        &[
            "eval",
            "--no-save",
            "--start",
            "2023-12-05",
            "--json",
            "out",
        ],
        SPEC,
        3,
    );
    assert!(!dir.join("db/qsuite.db").exists());
}
#[test]
fn lifecycle() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    let call = |args: &[&str], code| run(dir, args, "", code);
    let detail =
        |target| serde_json::from_str::<Value>(&call(&["show", target, "--json"], 0)).unwrap();
    assert!(run(dir, &["create"], SPEC, 0).contains("#1"));
    assert_eq!(detail("1")["factor"]["status"], "draft");
    assert!(run(dir, &["create", "-"], SPEC, 2).contains("#1"));
    call(&["status", "1", "accepted"], 1);
    for _ in 0..2 {
        call(&["eval", "1", "--start", "2023-12-05"], 0);
    }
    assert_eq!(detail("1")["factor"]["status"], "evaluated");
    assert_eq!(detail("1")["evals"].as_array().unwrap().len(), 1);
    call(
        &[
            "eval",
            "1",
            "--start",
            "2023-12-05",
            "--universe",
            "all-stock",
        ],
        0,
    );
    assert_eq!(detail("1")["evals"].as_array().unwrap().len(), 2);
    call(
        &[
            "eval",
            "1",
            "--start",
            "2023-12-05",
            "--universe",
            "all-etf",
            "--neutralize",
            "sector",
        ],
        1,
    );
    call(
        &[
            "eval",
            "1",
            "--start",
            "2023-12-05",
            "--universe",
            "all-etf",
        ],
        0,
    );
    assert!(
        run(
            dir,
            &[
                "create", "--parent", "1", "--name", "alpha_v2", "--desc", "v2", "--source", "llm"
            ],
            &SPEC.replace("raw_close / pre_close * k", "raw_close / pre_close + k"),
            0
        )
        .contains("#2")
    );
    call(&["eval", "alpha_v2", "--start", "2023-12-05"], 0);
    let root = detail("1");
    assert_eq!(root["children"][0]["id"], 2);
    assert!(root["children"][0]["ir"].is_number());
    assert_eq!(detail("alpha_v2")["parents"][0]["id"], 1);
    let show = call(&["show", "alpha_v2"], 0);
    for section in ["Parents", "Children", "Evaluations", "Fitness"] {
        assert!(show.contains(section));
    }
    assert!(call(&["list", "--sort", "ir"], 0).contains("alpha_v2"));
    let list: Vec<Value> =
        serde_json::from_str(&call(&["list", "--universe", "000300.SH", "--json"], 0)).unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["factor"]["name"], "alpha_v2");
    let etfs: Value =
        serde_json::from_str(&call(&["list", "--universe", "all-etf", "--json"], 0)).unwrap();
    assert_eq!(etfs[0]["factor"]["id"], 1);
    assert!(list.iter().all(|v| v["eval"]["universe"] == "000300.SH"));
    call(&["status", "alpha_v2", "accepted", "--note", "good"], 0);
    call(&["status", "1", "rejected", "--note", "baseline"], 0);
    call(
        &[
            "eval",
            "alpha_v2",
            "--start",
            "2023-12-05",
            "--exec-price",
            "vwap",
        ],
        0,
    );
    assert_eq!(detail("alpha_v2")["factor"]["status"], "accepted");
}

#[test]
fn benchmark_override_is_reported_and_archived_separately() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    run(dir, &["create"], SPEC, 0);
    let eval = ["eval", "1", "--start", "2023-12-05"];
    let linked = run(dir, &eval, "", 0);
    assert!(linked.contains("benchmark: 000300.SH"));
    let overridden = [eval.as_slice(), &["--benchmark", "000852.SH"]].concat();
    for _ in 0..2 {
        let output = run(dir, &overridden, "", 0);
        assert!(output.contains("universe: 000300.SH\nbenchmark: 000852.SH"));
    }

    let show = run(dir, &["show", "1"], "", 0);
    assert!(show.contains("Benchmark"));
    assert!(show.contains("000852.SH"));
    let detail: Value = serde_json::from_str(&run(dir, &["show", "1", "--json"], "", 0)).unwrap();
    let evals = detail["evals"].as_array().unwrap();
    assert_eq!(evals.len(), 2);
    assert_eq!(evals[0]["benchmark"], "000852.SH");
    assert_eq!(evals[1]["benchmark"], "000300.SH");
    assert!(evals.iter().all(|eval| eval["universe"] == "000300.SH"));
    assert_ne!(evals[0]["eval_config_hash"], evals[1]["eval_config_hash"]);
}

#[test]
fn batch_evaluation() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    let slow = SPEC.replace(
        "raw_close / pre_close * k",
        "ts_mean(raw_close / pre_close, k)",
    );
    run(dir, &["create", "--name", "fast"], SPEC, 0);
    run(dir, &["create", "--name", "slow"], &slow, 0);
    let eval = |args: &[&str], code| {
        let mut command = vec!["eval", "--start", "2023-12-12", "--param", "k=3"];
        command.extend_from_slice(args);
        run(dir, &command, "", code)
    };
    let detail = |target| {
        serde_json::from_str::<Value>(&run(dir, &["show", target, "--json"], "", 0)).unwrap()
    };

    let timed = eval(
        &[
            "slow",
            "1",
            "--no-save",
            "--timing",
            "--timing-json",
            "out/batch.json",
        ],
        0,
    );
    assert!(timed.contains("max_warmup_days: 3"));
    assert!(timed.contains("factors: 2"));
    assert!(timed.find("slow").unwrap() < timed.find("fast").unwrap());
    for label in [
        "[Batch Execution Timing]",
        "Shared load",
        "Factors sum",
        "Avg per factor",
        "Save (ms)",
    ] {
        assert!(timed.contains(label), "{label}");
    }
    let timing = report(dir, "out/batch.json");
    assert_eq!(timing["context_load"]["panel_load"]["cols"], 13);
    let factors = timing["factors"].as_array().unwrap();
    assert_eq!(factors.len(), 2);
    for (factor, id) in factors.iter().zip([2, 1]) {
        assert_eq!(factor["id"], id);
        assert_eq!(factor["save_db_us"], 0);
        assert!(factor["run"]["expr_eval"]["total_us"].is_u64());
        assert!(factor["run"]["simulate"]["total_us"].is_u64());
    }
    for target in ["fast", "slow"] {
        eval(&[target, "--no-save"], 0);
        assert_eq!(detail(target)["factor"]["status"], "draft");
        assert_eq!(detail(target)["evals"], serde_json::json!([]));
    }

    let selected = eval(&["--status", "draft"], 0);
    assert!(selected.find("fast").unwrap() < selected.find("slow").unwrap());
    for target in ["fast", "slow"] {
        assert_eq!(detail(target)["factor"]["status"], "evaluated");
        assert_eq!(detail(target)["evals"].as_array().unwrap().len(), 1);
    }
    assert!(eval(&["--status", "draft"], 1).contains("no matching factors found"));
    assert!(eval(&["--all", "--no-save"], 0).contains("factors: 2"));

    for (args, message) in [
        (&["fast", "-"][..], "stdin"),
        (&["fast", "slow", "--json", "report.json"][..], "--json"),
        (
            &["fast", "slow", "--daily-csv", "daily.csv"][..],
            "--daily-csv",
        ),
        (&["fast", "slow", "--ic-csv", "ic.csv"][..], "--ic-csv"),
        (&["--all", "fast"][..], "explicit targets"),
        (&["--status", "evaluated", "fast"][..], "explicit targets"),
    ] {
        assert!(eval(args, 1).contains(message), "{args:?}");
    }
}

fn accept_factor(dir: &Path, name: &str, spec: &str) {
    run(dir, &["create", "--name", name], spec, 0);
    run(dir, &["eval", name, "--start", "2023-12-05"], "", 0);
    run(dir, &["status", name, "accepted"], "", 0);
}

fn dedup_json(dir: &Path, subcommand: &str, extra: &[&str], input: &str) -> Value {
    let mut args = vec!["dedup", subcommand, "--start", "2024-01-05", "--json"];
    args.extend_from_slice(extra);
    serde_json::from_str(&run(dir, &args, input, 0)).unwrap()
}

#[test]
fn global_curation_and_study_seed() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    let json_run =
        |args: &[&str]| -> Value { serde_json::from_str(&run(dir, args, "", 0)).unwrap() };
    assert_eq!(
        json_run(&["curate", "stats", "--json"])["total_expr_factors"],
        0
    );
    run(dir, BASELINE, "", 0);
    run(dir, &["create", "--name", "signal"], SPEC, 0);
    let initial = json_run(&["curate", "override", "signal", "keep", "--json"]);
    assert_eq!(initial["manual_override"], "force_keep");
    assert_eq!(initial["curation_version"], 0);
    assert_eq!(initial["canonical_factor_id"], initial["factor_id"]);
    assert!(initial["ast_nodes"].as_u64().unwrap() > 0);
    assert!(initial["coverage_ratio"].is_null());
    let id = initial["factor_id"].to_string();
    assert!(run(dir, &["curate", "inspect", &id], "", 0).contains("force_keep"));
    assert_eq!(
        json_run(&["curate", "stats", "--json"])["pending_factors"],
        1
    );
    fixture(&dir.join("market"));
    let dry = json_run(&[
        "curate",
        "--full",
        "--dry-run",
        "--anchor-start",
        "2024-01-02",
        "--json",
    ]);
    assert_eq!(dry["mode"], "full_rebuild");
    assert_eq!(
        json_run(&["curate", "stats", "--json"])["pending_factors"],
        1
    );
    let run_result = json_run(&["curate", "--json"]);
    assert_eq!(run_result["status"], "completed");
    assert_eq!(run_result["scanned_count"], 1);
    let detail = json_run(&["curate", "inspect", "signal", "--json"]);
    assert_eq!(detail["curation"]["manual_override"], "force_keep");
    assert_eq!(
        detail["curation"]["curation_version"],
        run_result["curation_version"]
    );
    assert!(run(dir, &["curate", "override", &id, "skip"], "", 0).contains("force_skip"));
    assert!(
        json_run(&["curate", "override", "signal", "clear", "--json"])["manual_override"].is_null()
    );
    assert_eq!(
        json_run(&["study", "seed", "--json"])["study_name"],
        "baseline"
    );
    let mut other = BASELINE.to_vec();
    other[2] = "target";
    run(dir, &other, "", 0);
    let result = json_run(&["study", "sync", "target", "--no-curate", "--json"]);
    assert_eq!(result["study_name"], "target");
    assert!(result["accepted_factor_ids"].is_array());
}

#[test]
fn dedup_build_skips_cached_fingerprints() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    assert_eq!(dedup_json(dir, "build", &[], "")["built"], 0);
    accept_factor(dir, "baseline", SPEC);
    run(
        dir,
        &["create", "--name", "draft"],
        "[steps]\noutput = '-raw_close / pre_close'",
        0,
    );

    let first = dedup_json(dir, "build", &[], "");
    assert_eq!(first["built"], 1);
    assert_eq!(first["skipped"], 0);
    let hash = first["fp_config_hash"].as_str().unwrap();
    let store = qsuite_factor_store::FactorStore::open_cli_default(dir.join("db/qsuite.db"));
    let fingerprints = store.list_accepted_fingerprints(hash).unwrap();
    assert_eq!(fingerprints.len(), 1);
    assert_eq!(fingerprints[0].0, 1);
    assert!(!fingerprints[0].1.data.is_empty());

    let second = dedup_json(dir, "build", &[], "");
    assert_eq!(second["built"], 0);
    assert_eq!(second["skipped"], 1);
    assert_eq!(second["fp_config_hash"], first["fp_config_hash"]);
    let forced = dedup_json(dir, "build", &["--force"], "");
    assert_eq!(forced["built"], 1);
    assert_eq!(forced["skipped"], 0);
}

#[test]
fn dedup_check_matches_negation_and_excludes_self() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    accept_factor(dir, "baseline", SPEC);

    let negated = SPEC.replace("raw_close / pre_close * k", "-(raw_close / pre_close * k)");
    let check = dedup_json(dir, "check", &["-"], &negated);
    assert_eq!(check["is_duplicate"], true);
    assert_eq!(check["coarse_candidates"], 1);
    assert_eq!(check["matches"][0]["id"], 1);
    assert!(check["matches"][0]["abs_mean_rank_corr"].as_f64().unwrap() >= 0.99);
    assert!(check["matches"][0]["mean_rank_corr"].as_f64().unwrap() <= -0.99);
    assert_eq!(dedup_json(dir, "build", &[], "")["skipped"], 1);

    fs::write(
        dir.join("distinct.toml"),
        "[steps]\noutput = 'to_raw_number(raw_close)'",
    )
    .unwrap();
    let distinct = dedup_json(dir, "check", &["distinct.toml", "--coarse-margin", "1"], "");
    assert_eq!(distinct["is_duplicate"], false);
    assert_eq!(distinct["coarse_candidates"], 1);
    assert!(
        distinct["matches"][0]["abs_mean_rank_corr"]
            .as_f64()
            .unwrap()
            < 0.60
    );

    for args in [&["baseline"][..], &["--target", "1"][..]] {
        let registered = dedup_json(dir, "check", args, "");
        assert_eq!(registered["is_duplicate"], false);
        assert_eq!(registered["coarse_candidates"], 0);
    }

    let truncated = dedup_json(dir, "check", &["--top", "0"], &negated);
    assert_eq!(truncated["is_duplicate"], true);
    assert!(truncated["matches"].as_array().unwrap().is_empty());
}

#[test]
fn dedup_audit_reports_accepted_pairs_once() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    run(dir, BASELINE, "", 0);
    fixture(&dir.join("market"));
    accept_factor(dir, "baseline", SPEC);
    let initial = dedup_json(dir, "build", &[], "");
    assert_eq!(initial["built"], 1);
    let hash = initial["fp_config_hash"].as_str().unwrap();
    let store = qsuite_factor_store::FactorStore::open_cli_default(dir.join("db/qsuite.db"));
    let original_width = store.list_accepted_fingerprints(hash).unwrap()[0]
        .1
        .security_count;
    let negated = SPEC.replace(
        "raw_close / pre_close * k",
        "-(raw_close / pre_close * k) + ts_mean(raw_close / pre_close, 10) * 0",
    );
    accept_factor(dir, "negated", &negated);
    run(
        dir,
        &["create"],
        &SPEC.replace("raw_close / pre_close * k", "raw_close / pre_close + k"),
        0,
    );

    let result = dedup_json(dir, "audit", &[], "");
    let pairs = result.as_array().unwrap();
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0]["lhs_id"], 1);
    assert_eq!(pairs[0]["id"], 2);
    assert!(pairs[0]["abs_mean_rank_corr"].as_f64().unwrap() >= 0.99);
    let fingerprints = store.list_accepted_fingerprints(hash).unwrap();
    assert_eq!(fingerprints.len(), 2);
    assert!(fingerprints[0].1.security_count > original_width);
    assert_eq!(
        fingerprints[0].1.security_count,
        fingerprints[1].1.security_count
    );
    assert_eq!(dedup_json(dir, "build", &[], "")["skipped"], 2);
}

#[test]
fn study_lifecycle_and_segment_visibility() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    let call = |args: &[&str], code| run(dir, args, "", code);
    let json = |args: &[&str]| serde_json::from_str::<Value>(&call(args, 0)).unwrap();
    let templates = json(&["study", "templates", "--json"]);
    assert_eq!(templates.as_array().unwrap().len(), 4);
    assert_eq!(templates[0]["key"], "standard_2seg");
    assert_eq!(templates[0]["is_default"], true);
    let template = templates
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["key"] == "staged_3seg")
        .unwrap();
    for args in [
        vec!["study", "create", "bad", "--segment", "2023-12-05.."],
        vec![
            "study",
            "create",
            "bad",
            "--template",
            "unknown",
            "--segment",
            "2023-12-05..",
        ],
        vec![
            "study",
            "create",
            "bad",
            "--template",
            "staged_3seg",
            "--segment",
            "2023-12-05..",
        ],
    ] {
        call(&args, 1);
    }
    let other = json(&[
        "study",
        "create",
        "other",
        "--universe",
        "all-etf",
        "--segment",
        "2023-12-05..",
        "--bind",
        "factor_mining=1",
        "--json",
    ]);
    assert_eq!(other["neutralize"], "none");
    assert_eq!(other["segments"][0]["name"], "Segment 1");
    let study = json(&[
        "study",
        "create",
        "research",
        "--template",
        "staged_3seg",
        "--segment",
        "2023-12-05..2024-01-04",
        "--segment",
        "Model=2024-01-05..2024-01-26",
        "--segment",
        "2024-01-29..",
        "--universe",
        "000300.SH",
        "--benchmark",
        "000852.SH",
        "--min-list-days",
        "0",
        "--neutralize",
        "market",
        "--json",
    ]);
    assert_eq!(
        study["segments"][0]["name"],
        template["segments"][0]["name"]
    );
    assert_eq!(study["segments"][1]["name"], "Model");
    assert_eq!(study["phases"], template["phases"]);
    let page = json(&["study", "list", "--json"]);
    assert_eq!(page["total"], 2);
    assert_eq!(page["status_counts"]["active"], 2);
    assert_eq!(
        json(&["study", "use", "research", "--json"])["is_default"],
        true
    );
    assert!(call(&["study", "show"], 0).contains("factor_combine"));
    assert_eq!(
        json(&["study", "show", "--json"])["study"]["name"],
        "research"
    );
    assert!(call(&["study", "advance"], 1).contains("--yes"));
    for (name, spec) in [("momentum", SPEC), ("price", "[steps]\noutput = 'close'")] {
        run(dir, &["create", "--name", name], spec, 0);
        let text = call(&["eval", name], 0);
        assert!(text.contains("2023-12-05..2024-01-04"), "{text}");
        assert!(text.contains("benchmark: 000852.SH"));
        assert!(text.contains("neutralize: market"));
        call(&["status", name, "accepted"], 0);
    }
    assert_eq!(json(&["--study", "other", "list", "--json"]), json!([]));
    call(&["show", "momentum", "--study", "other"], 1);
    for args in [
        vec!["eval", "momentum", "--segment", "2"],
        vec!["eval", "momentum", "--end", "2024-01-05"],
        vec!["eval", "momentum", "--start", "2024-01-05", "--no-save"],
        vec!["list", "--segment", "2"],
        vec!["dedup", "audit", "--end", "2024-01-05"],
        vec!["combine"],
    ] {
        call(&args, 1);
    }
    let db = Connection::open(dir.join("db/qsuite.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE jobs(study_id INTEGER,status TEXT,stop_reason TEXT);
 INSERT INTO jobs VALUES (2,'queued',NULL),(2,'running','prior'),(1,'queued',NULL);",
    )
    .unwrap();
    assert!(call(&["study", "advance"], 1).contains("active_jobs"));
    call(&["study", "advance", "--yes"], 0);
    let states = db
        .prepare("SELECT status,stop_reason FROM jobs ORDER BY rowid")
        .unwrap()
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        states,
        [
            ("cancelled".into(), Some("study_advanced".into())),
            ("running".into(), Some("prior".into())),
            ("queued".into(), None)
        ]
    );
    run(dir, &["create"], "[steps]\noutput = 'open'", 1);
    call(&["status", "momentum", "rejected"], 1);
    assert!(call(&["eval", "momentum"], 0).contains("2024-01-05..2024-01-26"));
    call(
        &[
            "eval",
            "momentum",
            "--segment",
            "2",
            "--start",
            "2023-12-05",
            "--end",
            "2024-01-04",
        ],
        1,
    );
    call(
        &[
            "eval",
            "momentum",
            "--start",
            "2023-12-01",
            "--end",
            "2023-12-04",
        ],
        1,
    );
    call(
        &[
            "combine",
            "--start",
            "2023-12-05",
            "--end",
            "2024-01-04",
            "--train-window",
            "8",
            "--valid-window",
            "4",
            "--retrain-every",
            "7",
            "--label-horizon",
            "2",
            "--num-boost-round",
            "8",
            "--min-data-in-leaf",
            "4",
            "--num-threads",
            "1",
        ],
        1,
    );
    let items = json(&["list", "--json"]);
    let evals = items
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["factor"]["name"] == "momentum")
        .unwrap()["segment_evals"]
        .as_array()
        .unwrap();
    assert_eq!(evals[1]["eval"]["start_date"], "2024-01-05");
    assert_eq!(evals[1]["eval"]["end_date"], "2024-01-26");
    assert_eq!(
        evals
            .iter()
            .map(|e| e["segment_seq"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    let table = call(&["list"], 0);
    assert!(
        table.contains("S1 RankIC") && table.contains("S2 RankIC") && !table.contains("S3 RankIC")
    );
    call(&["eval", "momentum", "--segment", "3"], 1);
    let combined = call(
        &[
            "combine",
            "--train-window",
            "8",
            "--valid-window",
            "4",
            "--retrain-every",
            "7",
            "--label-horizon",
            "2",
            "--num-boost-round",
            "8",
            "--min-data-in-leaf",
            "4",
            "--num-threads",
            "1",
        ],
        0,
    );
    assert!(combined.contains("Factors: 2"));
    assert!(combined.contains("2024-01-05..2024-01-26"));
    call(&["study", "advance", "--yes"], 0);
    assert_eq!(
        json(&["study", "complete", "--json"])["status"],
        "completed"
    );
    let before_closed = json(&["list", "--json"]);
    let closed_err = call(&["eval", "1"], 1);
    assert!(closed_err.contains("read-only"));
    assert_eq!(json(&["list", "--json"]), before_closed);
    call(&["eval", "1", "--no-save"], 0);
    assert_eq!(json(&["list", "--json"]), before_closed);

    run(
        dir,
        &["--study", "other", "create", "--name", "draft_f"],
        SPEC,
        0,
    );
    assert_eq!(
        json(&["study", "void", "other", "--json"])["status"],
        "voided"
    );
    let voided_err = call(&["--study", "other", "eval", "draft_f"], 1);
    assert!(voided_err.contains("read-only"), "{voided_err}");
    assert!(
        json(&["--study", "other", "list", "--json"])[0]["segment_evals"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn explicit_and_study_none_neutralization_is_preserved() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));

    for (universe, default_mode) in [("000300.SH", "sector"), ("all-etf", "market")] {
        let none_path = dir.join(format!("{universe}-none.json"));
        let def_path = dir.join(format!("{universe}-{default_mode}.json"));
        for (mode, out) in [("none", &none_path), (default_mode, &def_path)] {
            run(
                dir,
                &[
                    "eval",
                    "--no-save",
                    "--universe",
                    universe,
                    "--benchmark",
                    "000300.SH",
                    "--start",
                    "2023-12-05",
                    "--end",
                    "2024-01-26",
                    "--neutralize",
                    mode,
                    "--json",
                    out.to_str().unwrap(),
                ],
                SPEC,
                0,
            );
        }
        let none_report: Value =
            serde_json::from_str(&fs::read_to_string(&none_path).unwrap()).unwrap();
        let def_report: Value =
            serde_json::from_str(&fs::read_to_string(&def_path).unwrap()).unwrap();
        assert_eq!(none_report["config"]["neutralize"], "none");
        assert_eq!(def_report["config"]["neutralize"], default_mode);
        assert_ne!(
            none_report["eval_config_hash"],
            def_report["eval_config_hash"]
        );
    }

    run(
        dir,
        &[
            "study",
            "create",
            "raw_signal",
            "--universe",
            "000300.SH",
            "--min-list-days",
            "0",
            "--neutralize",
            "none",
            "--segment",
            "2024-01-05..2024-01-26",
            "--bind",
            "factor_mining=1",
            "--bind",
            "factor_combine=1",
            "--set-default",
        ],
        "",
        0,
    );
    run(dir, &["create", "--name", "m1"], SPEC, 0);
    run(
        dir,
        &["create", "--name", "m2"],
        "[steps]\noutput = 'close'",
        0,
    );
    let eval_text = run(dir, &["eval", "m1"], "", 0);
    assert!(eval_text.contains("neutralize: none"), "{eval_text}");
    let eval_text_2 = run(dir, &["eval", "m2"], "", 0);
    assert!(eval_text_2.contains("neutralize: none"), "{eval_text_2}");
    let detail: Value = serde_json::from_str(&run(dir, &["show", "m1", "--json"], "", 0)).unwrap();
    assert_eq!(detail["segment_evals"][0]["eval"]["neutralize"], "none");
    run(dir, &["status", "m1", "accepted"], "", 0);
    run(dir, &["status", "m2", "accepted"], "", 0);

    let combo_json = dir.join("combo_none.json");
    let _combo_out = run(
        dir,
        &[
            "combine",
            "--name",
            "combo_none",
            "--train-window",
            "8",
            "--valid-window",
            "4",
            "--retrain-every",
            "7",
            "--label-horizon",
            "2",
            "--num-boost-round",
            "6",
            "--min-data-in-leaf",
            "2",
            "--num-threads",
            "1",
            "--json",
            combo_json.to_str().unwrap(),
        ],
        "",
        0,
    );
    let combo_report: Value =
        serde_json::from_str(&fs::read_to_string(&combo_json).unwrap()).unwrap();
    assert_eq!(combo_report["eval"]["config"]["neutralize"], "none");
    let combo_detail: Value =
        serde_json::from_str(&run(dir, &["show", "combo_none", "--json"], "", 0)).unwrap();
    assert_eq!(
        combo_detail["segment_evals"][0]["eval"]["neutralize"],
        "none"
    );
}

const GRU_TRAIN_ARGS: &[&str] = &[
    "--start",
    "2024-01-05",
    "--end",
    "2024-01-26",
    "--min-list-days",
    "0",
    "--neutralize",
    "market",
    "--train-window",
    "8",
    "--valid-window",
    "3",
    "--retrain-every",
    "8",
    "--label-horizon",
    "1",
    "--feature-set",
    "ohlcv_basic",
    "--seq-len",
    "2",
    "--hidden-size",
    "3",
    "--dropout",
    "0",
    "--loss",
    "mse",
    "--epochs",
    "1",
    "--days-per-batch",
    "8",
    "--device",
    "cpu",
];

#[test]
fn gru_train_registers_and_evaluates_builtin_and_expression_features() {
    use qsuite_factor_store::{
        FactorDetail, FactorKind, FactorListItem, FactorSource, FactorStatus, FactorStore,
    };

    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    run(dir, BASELINE, "", 0);
    run(dir, &["create", "--name", "momentum"], SPEC, 0);
    let train = |extra: &[&str], code| {
        let mut args = vec!["gru", "train", "--study", "baseline"];
        args.extend_from_slice(GRU_TRAIN_ARGS);
        args.extend_from_slice(extra);
        run(dir, &args, "", code)
    };
    let text = train(&["--name", "gru_builtin", "--seeds", "42,43"], 0);
    assert!(text.contains("gru_builtin | evaluated"), "{text}");
    let text = train(
        &["momentum", "--name", "gru_expr", "--desc", "extra channel"],
        0,
    );
    assert!(text.contains("gru_expr | evaluated"), "{text}");
    let text = train(&["gru_builtin", "--no-save"], 1);
    assert!(text.contains("Expected an expr factor"), "{text}");

    let models = dir.join("blobs");
    let before = fs::read_dir(&models).unwrap().count();
    train(
        &[
            "--no-save",
            "--seeds",
            "99",
            "--json",
            "gru.json",
            "--daily-csv",
            "gru_daily.csv",
            "--ic-csv",
            "gru_ic.csv",
        ],
        0,
    );
    assert!(
        report(dir, "gru.json")["oos_predicted_cells"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        fs::read_to_string(dir.join("gru_daily.csv"))
            .unwrap()
            .starts_with("date,excess_pnl,")
    );
    assert!(
        fs::read_to_string(dir.join("gru_ic.csv"))
            .unwrap()
            .starts_with("obs_date,sample_count,")
    );
    assert_eq!(fs::read_dir(&models).unwrap().count(), before);

    let list: Vec<FactorListItem> = serde_json::from_str(&run(
        dir,
        &["list", "--kind", "gru", "--source", "manual", "--json"],
        "",
        0,
    ))
    .unwrap();
    assert_eq!(list.len(), 2);
    assert!(list.iter().all(|item| item.factor.kind == FactorKind::Gru
        && item.factor.source == FactorSource::Manual
        && item.factor.status == FactorStatus::Evaluated));
    let text = run(dir, &["show", "gru_builtin"], "", 0);
    for field in [
        "ohlcv_basic",
        "seq_len",
        "hidden_size",
        "num_layers",
        "loss",
        "seeds",
        "Saved models",
        "Best/Run epochs",
    ] {
        assert!(text.contains(field), "{text}");
    }
    let shown: Value =
        serde_json::from_str(&run(dir, &["show", "gru_builtin", "--json"], "", 0)).unwrap();
    let count = shown["gru_spec"]["model_count"].clone();
    let builtin: FactorDetail = serde_json::from_value(shown).unwrap();
    let builtin_spec = builtin.gru_spec.unwrap();
    let bytes = qsuite_storage::blobs::read_blob(&models, &builtin_spec.model_blob_sha256).unwrap();
    let entries = qsuite_gru::decode_gru_models_blob(&bytes).unwrap();
    assert!(text.contains(&builtin_spec.model_blob_sha256));
    assert!(text.contains(&format!("Saved models: {}", entries.len())));
    assert_eq!(count, entries.len());
    assert_eq!(entries.len(), builtin_spec.folds.len() * 2);
    assert!(builtin_spec.extra_factors.is_empty());
    let store = FactorStore::open_cli_default(dir.join("db/qsuite.db"));
    let expr = store.get_factor_detail("gru_expr").unwrap();
    let expr_spec = expr.gru_spec.unwrap();
    assert_eq!(expr.factor.parent_ids, [1]);
    assert_eq!(
        expr_spec.extra_factors[0].expr_hash,
        store.get_factor("momentum").unwrap().expr_hash
    );

    let eval = [
        "eval",
        "gru_expr",
        "--start",
        "2024-01-08",
        "--end",
        "2024-01-26",
        "--neutralize",
        "market",
    ];
    run(dir, &eval, "", 0);
    run(
        dir,
        &[
            "eval",
            "gru_builtin",
            "gru_expr",
            "momentum",
            "--start",
            "2024-01-08",
            "--end",
            "2024-01-26",
            "--no-save",
        ],
        "",
        0,
    );
    assert_eq!(store.get_factor_detail("gru_expr").unwrap().evals.len(), 2);
    run(dir, &["status", "gru_expr", "accepted"], "", 0);
    let built = dedup_json(dir, "build", &["--force"], "");
    assert_eq!(built["built"], 1);
    let matches = dedup_json(dir, "check", &["gru_builtin", "--threshold", "0"], "");
    assert_eq!(matches["matches"][0]["id"], expr.factor.id);
    assert_eq!(dedup_json(dir, "build", &[], "")["skipped"], 1);
    accept_factor(dir, "price", "[steps]\noutput = 'close'");
    run(
        dir,
        &[
            "combine",
            "price",
            "momentum",
            "--name",
            "combo",
            "--start",
            "2024-01-05",
            "--end",
            "2024-01-26",
            "--min-list-days",
            "0",
            "--neutralize",
            "market",
            "--train-window",
            "8",
            "--valid-window",
            "4",
            "--retrain-every",
            "7",
            "--label-horizon",
            "2",
            "--num-boost-round",
            "8",
            "--min-data-in-leaf",
            "4",
            "--num-threads",
            "1",
        ],
        "",
        0,
    );
    run(dir, &["status", "combo", "accepted"], "", 0);
    let check = dedup_json(dir, "check", &["gru_builtin", "--threshold", "0"], "");
    assert_eq!(check["matches"].as_array().unwrap().len(), 3, "{check}");
    assert_eq!(
        dedup_json(dir, "audit", &["--threshold", "0"], "")
            .as_array()
            .unwrap()
            .len(),
        3
    );
    fs::write(dir.join("mixed.toml"), GRU_MINE_TOML).unwrap();
    let rejected: Value = serde_json::from_str(&run(
        dir,
        &[
            "gru",
            "mine",
            "--mine-config",
            "mixed.toml",
            "--max-trials",
            "1",
            "--json",
        ],
        "",
        0,
    ))
    .unwrap();
    assert_eq!(rejected["run"]["total_accepted"], 0);
    assert_eq!(
        rejected["attempts"][0]["outcome"], "gate2_dup",
        "{rejected}"
    );
    fs::write(
        qsuite_storage::blobs::blob_path(&models, &expr_spec.model_blob_sha256).unwrap(),
        b"tampered weights",
    )
    .unwrap();
    assert!(run(dir, &eval, "", 2).contains("SHA-256 mismatch"));
}

const GRU_MINE_TOML: &str = r#"
[eval]
start_date = "2024-01-05"
end_date = "2024-01-26"
universe = "000300.SH"
benchmark = "000300.SH"
min_list_days = 0
neutralize = "market"
exec_price = "open"
truncation = 0.25
decay = 0
booksize = 10000000.0
ic_horizon = 1

[walk_forward]
window_mode = "rolling"
train_window = 8
valid_window = 3
retrain_every = 8
label_mode = "cs_rank"
preprocess = "cs_zscore"

[search]
strategy = "grid"
max_trials = 3
max_accepted = 2
search_seed = 2026
device = "cpu"
feature_sets = ["ohlcv_basic"]
seq_lens = [2]
hidden_sizes = [3]
num_layers = [1]
dropouts = [0.0]
losses = ["mse"]
label_horizons = [1]
learning_rates = [0.001]
epochs = 1
early_stopping_patience = 5
days_per_batch = 8
seeds_groups = [[2], [2], [15]]

[gate1]
min_coverage_ratio = 0.0
min_ic_periods = 1
max_limit_up_blocked_ratio = 1.0
min_rank_ic_mean = 0.0
min_rank_ic_ann_ir = -100.0
min_rank_ic_t_stat = -100.0
min_monotonicity_corr = -1.0
min_ir = -100.0
min_fitness = -100.0
min_margin_bps = -1000000.0
min_positive_year_ratio = 0.0
max_single_year_pnl_share = 1.0
max_two_sided_turnover = 100.0

[gate2]
max_abs_corr = 0.0
sample_days = 60
"#;

#[test]
fn gru_mine_dry_run_gates_and_resume() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    fs::write(dir.join("mine.toml"), GRU_MINE_TOML).unwrap();
    let mine = |file, extra: &[&str]| {
        let mut args = vec!["gru", "mine", "--mine-config", file, "--json"];
        args.extend_from_slice(extra);
        serde_json::from_str::<Value>(&run(dir, &args, "", 0)).unwrap()
    };
    let dry_run = mine("mine.toml", &["--dry-run"]);
    assert_eq!(dry_run["candidates"].as_array().unwrap().len(), 3);
    assert!(!dir.join("db/qsuite.db").exists());
    run(dir, BASELINE, "", 0);
    let first = mine("mine.toml", &["--max-trials", "1", "--study", "baseline"]);
    assert_eq!(first["run"]["study_id"], 1);
    assert_eq!(first["run"]["segment_seq"], 1);
    assert_eq!(first["run"]["total_accepted"], 1, "{first:#}");
    assert_eq!(first["attempts"][0]["outcome"], "accepted");
    let id = first["run"]["id"].to_string();
    let resumed = mine("mine.toml", &["--resume", &id]);
    assert_eq!(resumed["run"]["trials_completed"], 3, "{resumed:#}");
    assert_eq!(resumed["attempts"][0]["id"], first["attempts"][0]["id"]);
    assert_eq!(resumed["attempts"][1]["outcome"], "hash_dup");
    assert_eq!(
        resumed["attempts"][2]["outcome"], "gate2_dup",
        "{resumed:#}"
    );
    let diagnostic: Value =
        serde_json::from_str(resumed["attempts"][2]["diagnostic_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        diagnostic["conflict_factor_id"],
        first["attempts"][0]["factor_id"]
    );
    let mined: Value = serde_json::from_str(&run(
        dir,
        &["list", "--kind", "gru", "--source", "gru", "--json"],
        "",
        0,
    ))
    .unwrap();
    assert_eq!(mined.as_array().unwrap().len(), 1);
    assert!(
        mined[0]["factor"]["name"]
            .as_str()
            .unwrap()
            .starts_with("gru_")
    );

    let strict = GRU_MINE_TOML
        .replace("min_ic_periods = 1", "min_ic_periods = 1000")
        .replace("seeds_groups = [[2], [2], [15]]", "seeds_groups = [[99]]");
    fs::write(dir.join("strict.toml"), strict).unwrap();
    let message = run(
        dir,
        &[
            "gru",
            "mine",
            "--mine-config",
            "strict.toml",
            "--resume",
            &id,
        ],
        "",
        1,
    );
    assert!(message.contains("config_hash mismatch"), "{message}");
    let failed = mine("strict.toml", &[]);
    assert_eq!(
        failed["attempts"][0]["outcome"], "gate1_failed",
        "{failed:#}"
    );
    let store = qsuite_factor_store::FactorStore::open_cli_default(dir.join("db/qsuite.db"));
    let models = store.active_model_blob_hashes().unwrap();
    assert_eq!(models.len(), 1);
    let blobs = dir.join("blobs");
    let saved_models = fs::read_dir(&blobs)
        .unwrap()
        .flat_map(|entry| fs::read_dir(entry.unwrap().path()).unwrap())
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            qsuite_gru::decode_gru_models_blob(&fs::read(&path).unwrap())
                .ok()
                .map(|_| path)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        saved_models,
        [qsuite_storage::blobs::blob_path(&blobs, models.first().unwrap()).unwrap()]
    );
    assert_eq!(mined[0]["factor"]["status"], "accepted");
}

#[cfg(unix)]
#[test]
fn gru_mine_interrupt_leaves_trial_resumable_in_its_study() {
    use std::io::{BufRead, BufReader};

    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    run(dir, BASELINE, "", 0);
    let mut other = BASELINE.to_vec();
    other[2] = "other";
    run(dir, &other, "", 0);
    let config = GRU_MINE_TOML.replace("epochs = 1", "epochs = 25").replace(
        "early_stopping_patience = 5",
        "early_stopping_patience = 25",
    );
    fs::write(dir.join("interrupt.toml"), config).unwrap();
    let args = [
        "gru",
        "mine",
        "--mine-config",
        "interrupt.toml",
        "--max-trials",
        "1",
        "--json",
    ];
    let mut child = fixture_command(dir)
        .args(args)
        .args(["--study", "baseline"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut first_line = String::new();
    BufReader::new(child.stderr.as_mut().unwrap())
        .read_line(&mut first_line)
        .unwrap();
    assert!(first_line.contains("running"), "{first_line}");
    assert!(
        Command::new("kill")
            .arg("-INT")
            .arg(child.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stopped: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(stopped["run"]["status"], "stopped");
    assert_eq!(stopped["run"]["trials_completed"], 0);
    let id = stopped["run"]["id"].to_string();
    let resume = |study, code| {
        let mut resume = args.to_vec();
        resume.extend(["--study", study, "--resume", &id]);
        run(dir, &resume, "", code)
    };
    assert!(resume("other", 1).contains("study or segment mismatch"));
    let result: Value = serde_json::from_str(&resume("baseline", 0)).unwrap();
    assert_eq!(result["run"]["status"], "completed");
    assert_eq!(result["run"]["trials_completed"], 1);
}
