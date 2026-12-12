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
            "artifacts_dir": home.join("artifacts"),
            "jobs_dir": home.join("jobs"),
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
            "mine"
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

fn mine_command(dir: &Path) -> Command {
    fs::write(
        dir.join("mine.toml"),
        r#"
[llm]
endpoint = "http://127.0.0.1:1/v1"
model = "offline"
api_key_env = "QFACTOR_E2E_MISSING_API_KEY"

[eval]
universe = "000300.SH"
start_date = "2024-01-01"
end_date = "2024-01-31"
"#,
    )
    .unwrap();
    let mut command = fixture_command(dir);
    command
        .env_remove("QFACTOR_E2E_MISSING_API_KEY")
        .env_remove("QSUITE_DEEPSEEK_APIKEY")
        .args(["mine", "--mine-config", "mine.toml"]);
    command
}

#[test]
fn mine_dry_run_outputs_sanitized_prompts_without_leaks() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    let name = "csi300_leak_test";
    run(
        dir,
        &[
            "create",
            "--name",
            name,
            "--desc",
            "2018-01-01 沪深300 涨跌停",
        ],
        SPEC,
        0,
    );
    run(dir, &["eval", name, "--start", "2023-12-05"], "", 0);
    run(dir, &["status", name, "accepted"], "", 0);

    let text = run_command(&mut mine_command(dir), &["--dry-run"], "", 0);
    let json = run_command(&mut mine_command(dir), &["--dry-run", "--json"], "", 0);
    let prompts: Value = serde_json::from_str(&json).unwrap();
    let system = prompts["system"].as_str().unwrap();
    let user = prompts["user"].as_str().unwrap();
    assert!(!system.is_empty());
    let (_, coverage) = user.split_once("Library coverage stats").unwrap();
    let (_, coverage) = coverage.split_once(":\n").unwrap();
    let coverage: Value = serde_json::from_str(coverage).unwrap();
    assert_eq!(coverage["accepted_count"], 1);
    assert_eq!(coverage["field_usage"]["raw_close"], 1);
    assert!(!user.contains("expr_toml"));
    assert_eq!(
        text,
        format!("=== SYSTEM PROMPT ===\n{system}\n\n=== USER PROMPT ===\n{user}\n")
    );
    for output in [&text, &json] {
        for forbidden in [
            name,
            "000300.SH",
            "2018-01-01",
            "2024-01-01",
            "2024-01-31",
            "沪深300",
            "涨跌停",
            "limit_up",
            "is_st",
        ] {
            assert!(!output.contains(forbidden), "prompt leaked {forbidden:?}");
        }
    }
}

#[test]
fn mine_missing_api_key_fails_cleanly() {
    let tmp = Temp::new();
    let error = run_command(&mut mine_command(&tmp.0), &[], "", 1);
    assert_eq!(
        error.trim(),
        "invalid mining config: API key environment variable is missing or invalid"
    );
    assert!(!tmp.0.join("db/qsuite.db").exists());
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
        &["eval", "--start", "2023-12-05", "--json", "report.json"],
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
    run_nested(&["create", "--name", "nested_factor"], SPEC);
    assert!(home.join("db/qsuite.db").is_file());
    assert!(!home.join("market").exists());
    assert!(run_nested(&["list"], "").contains("nested_factor"));
}
#[test]
fn list_timestamp_orders_and_filters() {
    let tmp = Temp::new();
    let dir = &tmp.0;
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
    run(dir, &["eval", "--start", "2023-12-01"], SPEC, 3);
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

    use sha2::{Digest, Sha256};
    let store = qsuite_factor_store::FactorStore::new(dir.join("db/qsuite.db"));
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
    assert_eq!(spec.model_artifacts.len(), exported.folds.len());
    for (artifact, fold) in spec.model_artifacts.iter().zip(&exported.folds) {
        assert_eq!(artifact.fold_index, fold.fold_index);
        assert_eq!(artifact.pred_start, fold.pred_start);
        assert_eq!(artifact.pred_end, fold.pred_end);
        assert_eq!(artifact.best_iteration, fold.best_iteration);
        assert_eq!(
            artifact.model_path,
            format!(
                "{}/fold_{}.txt",
                &exported.combo_hash[..16],
                fold.fold_index
            )
        );
        let bytes = fs::read(dir.join("artifacts/models").join(&artifact.model_path)).unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(artifact.sha256, format!("{:x}", Sha256::digest(&bytes)));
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

    let artifact = &spec.model_artifacts[0];
    fs::write(
        dir.join("artifacts/models").join(&artifact.model_path),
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
    let args = ["eval", "--start", "2023-12-05", "--json", "report.json"];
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
        &["eval", "--start", "2023-12-05", "--json", "out"],
        SPEC,
        3,
    );
    assert!(!dir.join("db/qsuite.db").exists());
}
#[test]
fn lifecycle() {
    let tmp = Temp::new();
    let dir = &tmp.0;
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
    assert_eq!(list.len(), 2);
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
fn dedup_build_skips_cached_fingerprints() {
    let tmp = Temp::new();
    let dir = &tmp.0;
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
    let store = qsuite_factor_store::FactorStore::new(dir.join("db/qsuite.db"));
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
    fixture(&dir.join("market"));
    accept_factor(dir, "baseline", SPEC);
    let initial = dedup_json(dir, "build", &[], "");
    assert_eq!(initial["built"], 1);
    let hash = initial["fp_config_hash"].as_str().unwrap();
    let store = qsuite_factor_store::FactorStore::new(dir.join("db/qsuite.db"));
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
fn mine_cli_key_model_progress_and_sigterm_work_with_a_local_provider() {
    use std::{
        io::{BufRead, BufReader},
        net::TcpListener,
        sync::mpsc,
        time::{Duration, Instant},
    };

    let tmp = Temp::new();
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let (release, respond) = mpsc::channel();
    let (arrived, request_ready) = mpsc::channel();
    let mock = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(error) => panic!("mock completion connection: {error}"),
            }
        };
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(&mut socket);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("POST /v1/chat/completions "));
        let mut length = None;
        let mut auth = None;
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("authorization") {
                auth = Some(value.trim().to_owned());
            }
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        assert_eq!(auth.as_deref(), Some("Bearer mock-cli-key"));
        let mut body = vec![0; length.unwrap()];
        reader.read_exact(&mut body).unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["model"], "override-model");
        assert!(request.get("temperature").is_none());
        assert!(request.get("response_format").is_none());
        assert_eq!(request["reasoning_effort"], "medium");

        arrived.send(()).unwrap();
        respond.recv_timeout(Duration::from_secs(5)).unwrap();
        let response = json!({
            "choices":[{"message":{"content":"{\"candidates\":[]}"}}],
            "usage":{"prompt_tokens":80,"prompt_cache_hit_tokens":30,"prompt_cache_miss_tokens":25,"completion_tokens":10},
        }).to_string();
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
    });

    let mut command = mine_command(&tmp.0);
    let config = "[llm]\ntemperature=0.5\nmodel=''\napi_key='mock-toml-key'\napi_key_env='QFACTOR_MOCK_KEY'\ntimeout_secs=5\nmax_retries=0\n\n[eval]\nstart_date='2024-01-01'\n";
    fs::write(tmp.0.join("mine.toml"), config).unwrap();
    let mut child = command
        .env("QFACTOR_MOCK_KEY", "mock-env-key")
        .env("NO_PROXY", "*")
        .args([
            "--api-key",
            "mock-cli-key",
            "--model",
            "override-model",
            "--endpoint",
            &endpoint,
            "--no-temperature",
            "--no-json-object",
            "--reasoning-effort",
            "medium",
            "--progress-json",
            "--json",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    stderr.read_line(&mut line).unwrap();
    let started: Value =
        serde_json::from_str(&line).unwrap_or_else(|error| panic!("{error}: {line}"));
    assert_eq!(started["event"], "run_started");
    assert_eq!(started["model"], "override-model");
    assert!(chrono::DateTime::parse_from_rfc3339(started["timestamp"].as_str().unwrap()).is_ok());
    request_ready.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(
        Command::new("/bin/kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    release.send(()).unwrap();
    let output = child.wait_with_output().unwrap();
    mock.join().unwrap();
    assert!(output.status.success());
    let mut remaining = String::new();
    stderr.read_to_string(&mut remaining).unwrap();
    let completed: Value = serde_json::from_str(remaining.trim()).unwrap();
    assert_eq!(completed["event"], "round_completed");
    assert_eq!(completed["run_id"], started["run_id"]);
    assert_eq!(completed["round_no"], 1);
    assert_eq!(completed["input_cache_hit_tokens"], 30);
    assert_eq!(completed["input_cache_miss_tokens"], 25);
    assert_eq!(completed["output_tokens"], 10);
    assert!(completed["timing"].is_object());
    let summary: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["status"], "stopped");
    assert_eq!(summary["stop_reason"], "stop_requested");
    let store = qsuite_factor_store::FactorStore::new(tmp.0.join("db/qsuite.db"));
    let run = store
        .get_mining_run(started["run_id"].as_i64().unwrap())
        .unwrap();
    assert!(!run.config_toml.contains("mock-toml-key"));
}
