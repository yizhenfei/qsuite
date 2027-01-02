#[path = "remote/arena_intake.rs"]
mod arena_intake;
#[path = "remote/cne5_screening.rs"]
mod cne5_screening;
#[path = "remote/factor_cne5.rs"]
mod factor_cne5;
#[path = "remote/post_neutralize.rs"]
mod post_neutralize;
#[path = "remote/scope_universe.rs"]
mod scope_universe;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::Path,
    process::{Command, Stdio},
    thread,
};
use tempfile::TempDir;

struct Mock {
    dir: TempDir,
    url: String,
    listener: TcpListener,
}
impl Mock {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("client.toml"),format!("default_profile='prod'\n[profiles.prod]\nurl='{url}/'\ntoken='secret'\n[profiles.dev]\nurl='{url}'\ntoken='dev'\n")).unwrap();
        Self { dir, url, listener }
    }
    fn path(&self, s: &str) -> std::path::PathBuf {
        self.dir.path().join(s)
    }
    fn cli(&self, args: &str) -> Command {
        let mut cmd = self.base_cli();
        cmd.arg("--json").args(args.split_whitespace());
        cmd
    }
    fn base_cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_qsuite"));
        for k in ["PROFILE", "URL", "TOKEN", "STUDY"] {
            cmd.env_remove(format!("QSUITE_{k}"));
        }
        cmd.current_dir(self.dir.path())
            .env("QSUITE_CLIENT_CONFIG", self.path("client.toml"))
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .args(["--poll-ms", "1"]);
        cmd
    }
    fn run(&self, args: &str, replies: Vec<(&str, Value)>) -> (Value, Vec<Value>) {
        self.execute(self.cli(args), replies, "secret", true)
    }
    fn execute(
        &self,
        mut cmd: Command,
        replies: Vec<(&str, Value)>,
        token: &str,
        success: bool,
    ) -> (Value, Vec<Value>) {
        let listener = self.listener.try_clone().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(b"expr='x'");
        let mut bodies = Vec::new();
        let started = std::time::Instant::now();
        let mut replies = replies.into_iter();
        loop {
            if started.elapsed().as_secs() > 20 {
                let _ = child.kill();
                panic!("timeout {cmd:?}")
            }
            match listener.accept() {
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if child.try_wait().unwrap().is_some() {
                        break;
                    }
                    thread::sleep(std::time::Duration::from_millis(2));
                }
                Err(e) => panic!("{e}"),
                Ok((mut socket, _)) => {
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                        .unwrap();
                    let mut reader = BufReader::new(&socket);
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let (expected, response) = replies
                        .next()
                        .unwrap_or_else(|| panic!("unexpected {line}"));
                    assert_eq!(
                        line.trim(),
                        format!("{} HTTP/1.1", expected.replace(" /", " /api/"))
                    );
                    let mut headers = String::new();
                    loop {
                        let mut s = String::new();
                        assert_ne!(reader.read_line(&mut s).unwrap(), 0);
                        if s == "\r\n" {
                            break;
                        }
                        headers.push_str(&s);
                    }
                    let headers = headers.to_lowercase();
                    assert!(
                        headers.contains(&format!("authorization: bearer {token}\r\n")),
                        "{headers}"
                    );
                    let len = headers
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length: "))
                        .unwrap_or("0")
                        .parse()
                        .unwrap();
                    let mut bytes = vec![0; len];
                    reader.read_exact(&mut bytes).unwrap();
                    bodies.push(if bytes.is_empty() {
                        Value::Null
                    } else {
                        serde_json::from_slice(&bytes).unwrap()
                    });
                    let status = response["http_status"].as_u64().unwrap_or(200);
                    let data = response.to_string();
                    write!(socket,"HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{data}",data.len()).unwrap();
                }
            }
        }
        let out = child.wait_with_output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            out.status.success(),
            success,
            "{cmd:?} stdout={stdout} stderr={err}"
        );
        assert_eq!(replies.len(), 0, "stdout={stdout} stderr={err}");
        (
            if success {
                serde_json::from_slice(&out.stdout).unwrap()
            } else if let Ok(v) = serde_json::from_slice::<Value>(&out.stdout) {
                if let Some(msg) = v.pointer("/error/message").and_then(Value::as_str) {
                    json!(msg)
                } else {
                    v
                }
            } else {
                json!(err)
            },
            bodies,
        )
    }
}
#[test]
fn config_init_and_auth() {
    let m = Mock::new();
    m.run("init --no-sdk --study abc --profile dev", vec![]);
    assert!(m.path("AGENTS.md").exists());
    assert!(
        !fs::read_to_string(m.path(".qsuite.toml"))
            .unwrap()
            .contains("secret")
    );
    m.execute(m.cli("init --no-sdk"), vec![], "", false);
    m.run("init --force --no-sdk --study abc --profile dev", vec![]);
    assert_eq!(
        fs::read_to_string(m.path(".gitignore")).unwrap(),
        ".qsuite/\n"
    );
    fs::create_dir_all(m.path("a/b")).unwrap();
    let mut cmd = m.cli("study show");
    cmd.current_dir(m.path("a/b"));
    m.execute(cmd, vec![("GET /studies/abc", json!({}))], "dev", true);
    let mut cmd = m.cli("study show");
    cmd.env("QSUITE_PROFILE", "prod").env("QSUITE_STUDY", "env");
    m.execute(cmd, vec![("GET /studies/env", json!({}))], "secret", true);
    let mut cmd = m.cli("auth whoami");
    cmd.env("QSUITE_TOKEN", "override")
        .env("QSUITE_URL", &m.url);
    m.execute(cmd, vec![("GET /auth/me", json!({}))], "override", true);
    let mut cmd = m.cli(&format!("capabilities --url {} --token flag", m.url));
    cmd.env("QSUITE_URL", "bad").env("QSUITE_TOKEN", "override");
    m.execute(cmd, vec![("GET /capabilities", json!({}))], "flag", true);

    // Explicit unknown profile must fail loudly even when QSUITE_URL is set.
    let (err, _) = m.execute(m.cli("--profile typo auth whoami"), vec![], "", false);
    assert!(
        err.as_str().unwrap().contains("unknown profile 'typo'"),
        "{err}"
    );
    let mut cmd = m.cli("--profile typo auth whoami");
    cmd.env("QSUITE_URL", &m.url);
    let (err, _) = m.execute(cmd, vec![], "", false);
    assert!(
        err.as_str().unwrap().contains("unknown profile 'typo'"),
        "{err}"
    );
    let mut cmd = m.cli("auth whoami");
    cmd.env("QSUITE_PROFILE", "missing_env")
        .env("QSUITE_URL", &m.url);
    let (err, _) = m.execute(cmd, vec![], "", false);
    assert!(
        err.as_str()
            .unwrap()
            .contains("unknown profile 'missing_env'"),
        "{err}"
    );
    fs::write(m.path(".qsuite.toml"), "profile = \"missing_proj\"\n").unwrap();
    let (err, _) = m.execute(m.cli("auth whoami"), vec![], "", false);
    assert!(
        err.as_str()
            .unwrap()
            .contains("unknown profile 'missing_proj'"),
        "{err}"
    );
}
fn hash(s: &str) -> String {
    format!("{:x}", Sha256::digest(s.as_bytes()))
}
fn sdk() -> Value {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/qsuite-strategy-sdk");
    let macros_root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/qsuite-strategy-sdk-macros");
    let workspace: toml::Value = toml::from_str(include_str!("../../../Cargo.toml")).unwrap();
    let files = [
        ("Cargo.toml", root.join("Cargo.toml")),
        ("macros/Cargo.toml", macros_root.join("Cargo.toml")),
        ("macros/src/lib.rs", macros_root.join("src/lib.rs")),
        ("src/lib.rs", root.join("src/lib.rs")),
        ("src/mock.rs", root.join("src/mock.rs")),
        ("src/context.rs", root.join("src/context.rs")),
        ("src/portfolio.rs", root.join("src/portfolio.rs")),
        (
            "src/portfolio/filter.rs",
            root.join("src/portfolio/filter.rs"),
        ),
        (
            "src/portfolio/allocate.rs",
            root.join("src/portfolio/allocate.rs"),
        ),
        (
            "src/portfolio/attribution.rs",
            root.join("src/portfolio/attribution.rs"),
        ),
        ("src/stats.rs", root.join("src/stats.rs")),
        ("src/types.rs", root.join("src/types.rs")),
        ("src/ffi.rs", root.join("src/ffi.rs")),
        ("src/tests.rs", root.join("src/tests.rs")),
    ]
    .map(|(path, src)| {
        let mut content = fs::read_to_string(src).unwrap();
        if path == "Cargo.toml" || path == "macros/Cargo.toml" {
            let mut manifest: toml::Value = toml::from_str(&content).unwrap();
            for key in ["edition", "version", "license", "rust-version"] {
                manifest["package"][key] = workspace["workspace"]["package"][key].clone();
            }
            if path == "Cargo.toml" {
                manifest["dependencies"]["qsuite-strategy-sdk-macros"]["path"] =
                    toml::Value::String("macros".into());
            }
            content = toml::to_string(&manifest).unwrap();
        }
        json!({"path":path,"content":content,"sha256":hash(&content)})
    });
    json!({"sdk_fingerprint":"test","files":files})
}
#[test]
fn sdk_and_strategy_check() {
    let m = Mock::new();
    let mut bad = sdk();
    bad["files"][2]["sha256"] = json!("bad");
    let (e, _) = m.execute(
        m.cli("sdk sync"),
        vec![("GET /strategy-sdk", bad)],
        "secret",
        false,
    );
    assert!(e.as_str().unwrap().contains("sha256"));
    assert!(!m.path(".qsuite").exists());
    m.run("init", vec![("GET /strategy-sdk", sdk())]);
    assert_eq!(
        fs::read_to_string(m.path(".qsuite/sdk/qsuite-strategy-sdk/.sdk-fingerprint")).unwrap(),
        "test"
    );
    let template = json!({"key":"k","name":"demo","source_code":"pub use qsuite_strategy_sdk::ABI_VERSION;","factor_slots":[{"slot":"signal","required":true}],"param_specs":[{"key":"n","default_value":"10"}]});
    m.run(
        "strategy init strategies/demo --template k",
        vec![("GET /strategy-templates", json!([template]))],
    );
    let check = Command::new(env!("CARGO"))
        .args(["check", "--offline"])
        .current_dir(m.path("strategies/demo"))
        .env_remove("CARGO_TARGET_DIR")
        .output()
        .unwrap();
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );
    m.run(
        "strategy pull demo restored",
        vec![("GET /strategies/demo", json!({"strategy":template}))],
    );
    assert_eq!(
        fs::read(m.path("strategies/demo/strategy.toml")).unwrap(),
        fs::read(m.path("restored/strategy.toml")).unwrap()
    );
}
#[test]
fn strategy_builds() {
    let m = Mock::new();
    fs::write(m.path("strategy.toml"), "name='a'\nsource='strategy.rs'").unwrap();
    fs::write(m.path("strategy.rs"), "fn demo(){}").unwrap();
    let args = "strategy push . --compile --wait";

    let detail = json!({"strategy":{"last_compile_status":"succeeded"},"latest_build":{"id":5,"source_sha256":hash("fn demo(){}")}});
    let (v, b) = m.run(
        args,
        vec![
            ("GET /strategies/a", json!({"http_status":404})),
            ("POST /strategies", json!({})),
            ("POST /strategies/a/compile", detail.clone()),
        ],
    );
    assert_eq!(b[1]["source_code"], "fn demo(){}");
    assert_eq!(v["reused"], false);

    let update = || {
        vec![
            ("GET /strategies/a", detail.clone()),
            ("PUT /strategies/a", detail.clone()),
        ]
    };
    assert_eq!(
        m.run("strategy push strategy.toml --compile", update()).0["reused"],
        true
    );
    let mut forced = update();
    forced.push(("POST /strategies/a/compile", detail.clone()));
    let force = format!("{args} --force-compile");
    assert_eq!(m.run(&force, forced.clone()).0["reused"], false);
    forced[2].1["strategy"] = json!({"last_compile_status":"failed","last_diagnostics":"diag","last_compile_output":"output"});
    let (err, _) = m.execute(m.cli(&force), forced, "secret", false);
    assert!(err.as_str().unwrap().contains("diag") && err.as_str().unwrap().contains("output"));
}
#[test]
fn factors() {
    let m = Mock::new();
    let (_, b) = m.run(
        "factor check - --param n=2",
        vec![("POST /factors/check", json!({"ok":true}))],
    );
    assert_eq!(b[0], json!({"toml":"expr='x'","params":{"n":"2"}}));
    fs::write(m.path("a.toml"), "x").unwrap();
    let (_, b) = m.run(
        "factor create a.toml --name a --parent 1",
        vec![("POST /factors", json!({"id":4}))],
    );
    assert_eq!(b[0], json!({"toml":"x","parents":["1"],"name":"a"}));
    let (_, b) = m.run(
        "factor create a.toml --name a_study --study s",
        vec![("POST /factors", json!({"id":5}))],
    );
    assert_eq!(
        b[0],
        json!({"toml":"x","parents":[],"name":"a_study","study":"s"})
    );
    let (_, b) = m.run(
        "factor attach 4 --study s",
        vec![("POST /studies/s/factors", json!({"id":4}))],
    );
    assert_eq!(b[0], json!({"factor":"4"}));
    let submit = (
        "POST /studies/s/factor-evals",
        json!({"eval_id":"job","status":"queued"}),
    );
    let path = "GET /studies/s/factor-evals/job";
    let result = json!({"status":"succeeded","report":{"daily":[{"date":"2025-01-01","ret":1}],"ic_series":[{"date":"2025-01-01","ic":2}]}});
    let (v,b)=m.run("factor eval a --study s --segment 2 --param n=1 --decay 2 --truncation 0.08 --wait --daily-csv ret.csv --ic-csv ic.csv --out out.json",vec![submit.clone(),(path,json!({"status":"running"})),(path,result.clone())]);
    assert_eq!(
        b[0],
        json!({"factor":"a","segment_seq":2,"include_series":true,"overrides":{"decay":2,"truncation":0.08},"params":{"n":"1"}})
    );
    assert_eq!(v, result);
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(m.path("out.json")).unwrap()).unwrap(),
        result
    );
    for (p, col, val) in [("ret.csv", "ret", 1), ("ic.csv", "ic", 2)] {
        assert_eq!(
            fs::read_to_string(m.path(p)).unwrap(),
            format!("date,{col}\n2025-01-01,{val}\n")
        );
    }
    let cmd = "factor eval a --study s --wait";
    m.execute(
        m.cli(cmd),
        vec![submit.clone(), (path, json!({"status":"failed"}))],
        "secret",
        false,
    );
    let (err, _) = m.execute(
        m.cli(&format!("{cmd} --wait-timeout-secs 0")),
        vec![submit],
        "secret",
        false,
    );
    assert!(err.as_str().unwrap().contains("timeout"));
}

#[test]
fn crypto_factor_eval_overrides_and_ts_report_csv() {
    let m = Mock::new();
    let submit = (
        "POST /studies/btc/factor-evals",
        json!({"eval_id":"fe_9","status":"queued"}),
    );
    let poll = "GET /studies/btc/factor-evals/fe_9";
    let result = json!({
        "status": "succeeded",
        "ts_report": {
            "expr_hash": "eh",
            "eval_config_hash": "ch",
            "interval": "1h",
            "instruments": ["BTCUSDT-PERP.BINANCE"],
            "position_mode": "long_only",
            "fee_bps": 7.5,
            "start_time_ms": 1_733_011_200_000_i64,
            "end_time_ms": 1_735_689_599_999_i64,
            "data_cutoff_time_ms": 1_735_689_600_000_i64,
            "metrics": {},
            "subperiods": [],
            "daily_curve": [
                {
                    "day_utc_ms": 1_735_603_200_000_i64,
                    "avg_position": 0.25,
                    "net_return": 0.02,
                    "gross_return": 0.021,
                    "fee_drag": 0.0005,
                    "funding_drag": 0.0005,
                    "turnover": 0.4,
                    "equity": 1.02,
                    "benchmark_equity": 1.01
                }
            ]
        }
    });
    let (v, b) = m.run(
        "factor eval mom --study btc --exec-price vwap --position-mode long_only --fee-bps 7.5 --norm-window 360 --z-max 2.5 --wait --daily-csv ts.csv --out ts.json",
        vec![submit.clone(), (poll, result.clone())],
    );
    assert_eq!(
        b[0],
        json!({
            "factor": "mom",
            "include_series": true,
            "overrides": {
                "exec_price": "vwap",
                "position_mode": "long_only",
                "fee_bps": 7.5,
                "norm_window_bars": 360,
                "z_max": 2.5
            },
            "params": {}
        })
    );
    assert_eq!(v, result);
    assert_eq!(
        fs::read_to_string(m.path("ts.csv")).unwrap(),
        "day_utc_ms,day_utc,avg_position,net_return,gross_return,fee_drag,funding_drag,turnover,equity,benchmark_equity\n1735603200000,2024-12-31,0.25,0.02,0.021,0.0005,0.0005,0.4,1.02,1.01\n"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(m.path("ts.json")).unwrap()).unwrap(),
        result
    );

    // Omitting crypto flags must not emit them in overrides.
    let (_, b_default) = m.run(
        "factor eval mom --study btc --wait",
        vec![submit.clone(), (poll, result.clone())],
    );
    assert_eq!(
        b_default[0],
        json!({"factor":"mom","include_series":false,"overrides":{},"params":{}})
    );

    // Passing --ic-csv with ts_report must fail explicitly.
    let (err, _) = m.execute(
        m.cli("factor eval mom --study btc --wait --ic-csv ic.csv"),
        vec![submit, (poll, result)],
        "secret",
        false,
    );
    assert!(
        err.as_str().unwrap().contains(
            "time-series crypto factor evaluation has no cross-sectional ic_series; remove --ic-csv"
        ),
        "unexpected error: {err}"
    );
}

#[test]
fn tasks_cancel_and_poll_ready_paused() {
    let m = Mock::new();
    let (v, _) = m.run(
        "tasks cancel 77",
        vec![
            (
                "GET /tasks/77",
                json!({"task_id":77,"kind":"backtest","status":"queued","state_version":1}),
            ),
            (
                "POST /tasks/77/cancel",
                json!({"task_id":77,"kind":"backtest","status":"cancelling","state_version":2}),
            ),
        ],
    );
    assert_eq!(v["status"], "cancelling");

    // backtest cancel is removed; task cancellation lives under `qsuite tasks cancel`
    let bad = m.cli("backtest cancel 77 --study s").output().unwrap();
    assert_eq!(bad.status.code(), Some(2));

    // Ready completes a wait. Pausing is transient, paused stops the wait with an error.
    let (v_ready, _) = m.run(
        "factor eval a --study s --wait",
        vec![
            (
                "POST /studies/s/factor-evals",
                json!({"eval_id":"fe_1","status":"queued"}),
            ),
            (
                "GET /studies/s/factor-evals/fe_1",
                json!({"status":"ready","report":{}}),
            ),
        ],
    );
    assert_eq!(v_ready["status"], "ready");

    let (v_paused, _) = m.execute(
        m.cli("factor eval a --study s --wait"),
        vec![
            (
                "POST /studies/s/factor-evals",
                json!({"eval_id":"fe_2","status":"queued"}),
            ),
            (
                "GET /studies/s/factor-evals/fe_2",
                json!({"status":"pausing"}),
            ),
            (
                "GET /studies/s/factor-evals/fe_2",
                json!({"status":"paused","report":{}}),
            ),
        ],
        "secret",
        false,
    );
    assert!(v_paused.as_str().unwrap().contains("fe_2 paused"));
}
#[test]
fn backtest() {
    let m = Mock::new();
    let (v, b) = m.run(
        "backtest run --study s --strategy a --build-id 1 --factor signal=2 --param n=3 --wait --slippage-bps 15.5 --slippage-ticks 1 --etf-slippage-bps 1.5 --etf-slippage-ticks 1 --money-market-etf-slippage-bps 0.1 --money-market-etf-slippage-ticks 0 --risk-free-rate 0.02",
        vec![
            (
                "POST /studies/s/backtest-tasks",
                json!({"status":"queued","id":7}),
            ),
            ("GET /tasks/7", json!({"task_id":7,"status":"succeeded"})),
            (
                "GET /studies/s/backtest-tasks/7",
                json!({"status":"completed","run_id":99}),
            ),
            ("GET /studies/s/backtests/99", json!({"summary":{"id":99}})),
        ],
    );
    assert_eq!(b[0]["strategy"], "a");
    assert_eq!(b[0]["strategy_build_id"], 1);
    assert_eq!(b[0]["request"]["params"]["n"], "3");
    assert_eq!(b[0]["request"]["slippage_bps"], "15.5");
    assert_eq!(b[0]["request"]["slippage_ticks"], 1);
    assert_eq!(b[0]["request"]["etf_slippage_bps"], "1.5");
    assert_eq!(b[0]["request"]["etf_slippage_ticks"], 1);
    assert_eq!(b[0]["request"]["money_market_etf_slippage_bps"], "0.1");
    assert_eq!(b[0]["request"]["money_market_etf_slippage_ticks"], 0);
    assert_eq!(b[0]["request"]["risk_free_rate"], "0.02");
    assert_eq!(
        b[0]["request"]["factor_bindings"],
        json!([{"slot":"signal","factor_id":2}])
    );
    assert_eq!(v["summary"]["id"], 99);
    assert_eq!(v["id"], 99);
    let (sweep, _) = m.run(
        "backtest sweep --study s --strategy a --build-id 1 --grid n=1,2 --etf-slippage-bps 1.5 --etf-slippage-ticks 1 --money-market-etf-slippage-bps 0.1 --money-market-etf-slippage-ticks 0 --dry-run",
        vec![
            (
                "GET /studies/s",
                json!({
                    "study": {
                        "id": 3,
                        "status": "active",
                        "current_segment_seq": 1,
                        "phases": [{"phase_kind": "strategy_backtest", "segment_seq": 1}],
                        "segments": [{"seq": 1, "start_date": "2024-01-02", "end_date": "2024-12-31"}],
                    }
                }),
            ),
            (
                "GET /strategies/a",
                json!({"strategy": {"id": 10}, "latest_build": null}),
            ),
            (
                "GET /strategies/10/builds/1",
                json!({"id": 1, "param_specs": [], "factor_slots": []}),
            ),
        ],
    );
    let req0 = &sweep["cases"][0]["request"];
    assert_eq!(req0["etf_slippage_bps"], "1.5");
    assert_eq!(req0["etf_slippage_ticks"], 1);
    assert_eq!(req0["money_market_etf_slippage_bps"], "0.1");
    assert_eq!(req0["money_market_etf_slippage_ticks"], 0);

    // Unified CFFEX futures subportfolio alias and per-product overrides in run & sweep.
    let (_, fb) = m.run(
        "backtest run --study s --strategy a --build-id 1 --no-wait --subportfolio stock:700000 --subportfolio cffex_futures:300000 --future-margin T:0.04:0.025 --future-commission TREASURY:per_lot:3.5:3.5:0",
        vec![("POST /studies/s/backtest-tasks", json!({"id": 77, "task_id": 77}))],
    );
    let freq = &fb[0]["request"];
    assert_eq!(
        freq["subportfolios"],
        json!([
            {"kind": "stock", "initial_cash": "700000"},
            {"kind": "cffex_futures", "initial_cash": "300000"},
        ])
    );
    assert_eq!(freq["future_product_overrides"]["T"]["margin_rate"], "0.04");
    assert_eq!(
        freq["future_product_overrides"]["T"]["maintenance_margin_rate"],
        "0.025"
    );
    assert_eq!(
        freq["future_product_overrides"]["T"]["commission_mode"],
        "per_lot"
    );
    assert_eq!(
        freq["future_product_overrides"]["T"]["open_commission"],
        "3.5"
    );
    assert_eq!(
        freq["future_product_overrides"]["TL"]["close_today_commission"],
        "0"
    );

    let (fsweep, _) = m.run(
        "backtest sweep --study s --strategy a --build-id 1 --grid n=1,2 --subportfolio cffex_futures:500000 --future-margin-rate 0.15 --future-maintenance-margin-rate 0.10 --future-open-commission-rate 0.00002 --future-close-yesterday-commission-rate 0.00002 --future-close-today-commission-rate 0.0002 --future-slippage-ticks 2 --future-margin EQUITY_INDEX:0.14 --future-commission TS:per_lot:3:3:0 --dry-run",
        vec![
            (
                "GET /studies/s",
                json!({
                    "study": {
                        "id": 3,
                        "status": "active",
                        "current_segment_seq": 1,
                        "phases": [{"phase_kind": "strategy_backtest", "segment_seq": 1}],
                        "segments": [{"seq": 1, "start_date": "2024-01-02", "end_date": "2024-12-31"}],
                    }
                }),
            ),
            (
                "GET /strategies/a",
                json!({"strategy": {"id": 10}, "latest_build": null}),
            ),
            (
                "GET /strategies/10/builds/1",
                json!({"id": 1, "param_specs": [], "factor_slots": []}),
            ),
        ],
    );
    let sreq = &fsweep["cases"][0]["request"];
    assert_eq!(sreq["subportfolios"][0]["kind"], "cffex_futures");
    assert_eq!(sreq["future_margin_rate"], "0.15");
    assert_eq!(sreq["future_slippage_ticks"], 2);
    assert_eq!(
        sreq["future_product_overrides"]["IF"]["margin_rate"],
        "0.14"
    );
    assert_eq!(
        sreq["future_product_overrides"]["IM"]["margin_rate"],
        "0.14"
    );
    assert_eq!(
        sreq["future_product_overrides"]["TS"]["commission_mode"],
        "per_lot"
    );

    for bad_args in [
        "backtest run --study s --strategy a --subportfolio options:100",
        "backtest run --study s --strategy a --future-margin T:0.04:0.02:0.01",
        "backtest run --study s --strategy a --future-margin T:0.04 --future-margin TREASURY:0.03",
        "backtest run --study s --strategy a --future-margin BAD:0.04",
        "backtest run --study s --strategy a --future-margin T:-0.04",
        "backtest run --study s --strategy a --future-commission T:flat:3:3:0",
        "backtest run --study s --strategy a --future-commission T:per_lot:3:3",
        "backtest run --study s --strategy a --future-commission T:per_lot:3:3:0 --future-commission TREASURY:per_lot:3:3:0",
    ] {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_qsuite"));
        cmd.env("QSUITE_HOME", m.dir.path());
        cmd.args(bad_args.split_whitespace());
        assert!(
            !cmd.output().unwrap().status.success(),
            "expected failure for {bad_args}"
        );
    }
    let export = json!({"trades":[{"id":42}]});
    m.run(
        "backtest export 99 --study s --out nested/dir",
        vec![("GET /studies/s/backtests/99/export", export.clone())],
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(m.path("nested/dir/export.json")).unwrap())
            .unwrap(),
        export
    );
}
#[test]
fn backtest_json_run_id() {
    let m = Mock::new();
    let show = "backtest show 87 --study s";
    let route = "GET /studies/s/backtests/87";
    let original = json!({"summary":{"id":87,"name":"demo"},"equity_curve":[]});
    let mut expected = original.clone();
    expected["id"] = json!(87);
    for body in [original.clone(), expected.clone()] {
        assert_eq!(m.run(show, vec![(route, body)]).0, expected);
    }
    let mut plain = m.base_cli();
    plain.args(show.split_whitespace());
    assert_eq!(
        m.execute(plain, vec![(route, original.clone())], "secret", true)
            .0,
        original
    );
    for body in [
        json!({}),
        json!({"summary":{"id":"87"}}),
        json!({"id":7,"summary":{"id":87}}),
    ] {
        let (err, _) = m.execute(m.cli(show), vec![(route, body)], "secret", false);
        assert!(err.as_str().unwrap().contains("summary.id"));
    }
    let task = json!({"id":7,"status":"queued"});
    let (queued, _) = m.run(
        "backtest run --study s --strategy a --no-wait",
        vec![("POST /studies/s/backtest-tasks", task.clone())],
    );
    assert_eq!(queued, task);
}
#[test]
fn remaining_routes() {
    let m = Mock::new();
    for (cmd, route) in [
        ("study list", "GET /studies"),
        ("study show other", "GET /studies/other"),
        (
            "factor list --segment 2 --kind expr",
            "GET /factors?kind=expr&segment_seq=2",
        ),
        (
            "factor list --segment 2 --kind gru",
            "GET /factors?kind=gru&segment_seq=2",
        ),
        ("factor show a/b", "GET /factors/a%2Fb"),
        ("factor status a accepted", "PUT /factors/a"),
        ("curate stats", "GET /curation/stats"),
        ("curate run", "POST /curation/run"),
        ("curate show 2", "GET /factors/2/curation"),
        (
            "curate override 2 --state clear",
            "PUT /factors/2/curation-override",
        ),
        ("factor-set list", "GET /studies/s/factor-sets"),
        ("factor-set show 1", "GET /studies/s/factor-sets/1"),
        (
            "mining-arena list --market cn_a",
            "GET /mining-arenas?market=cn_a",
        ),
        ("mining-arena show r1", "GET /mining-arenas/r1"),
        (
            "factor-set create --name n --factors 1,2",
            "POST /studies/s/factor-sets",
        ),
        ("factor-set preview", "POST /studies/s/factor-sets/preview"),
        ("combine list", "GET /studies/s/combine-runs"),
        ("combine show 1", "GET /studies/s/combine-runs/1"),
        ("combine cancel 1", "POST /studies/s/combine-runs/1/cancel"),
        ("strategy templates", "GET /strategy-templates"),
        ("strategy list --q x", "GET /strategies?q=x"),
        ("strategy show a", "GET /strategies/a"),
        ("strategy build a 3", "GET /strategies/a/builds/3"),
        (
            "backtest list --segment 2",
            "GET /studies/s/backtests/experiments?segment_seq=2",
        ),
        (
            "backtest list --segment 2 --expand-phases",
            "GET /studies/s/backtests?segment_seq=2",
        ),
        (
            "backtest trades 1 --side buy",
            "GET /studies/s/backtests/1/trades?side=buy",
        ),
        ("backtest logs 2", "GET /studies/s/backtests/2/logs"),
    ] {
        if cmd.starts_with("factor ") {
            m.run(cmd, vec![(route, json!({}))]);
        } else {
            m.run(&format!("{cmd} --study s"), vec![(route, json!({}))]);
        }
    }
    m.run(
        "backtest compare 1 2 --study s",
        vec![(
            "GET /studies/s/backtests/compare-targets?targets=1%2C2",
            json!({"baseline_id":"1","rows":[],"warnings":[]}),
        )],
    );
    m.run(
        "study seed s --wait",
        vec![
            ("POST /studies/s/seed", json!({"id":1,"status":"queued"})),
            ("GET /studies/s/seed-runs/1", json!({"status":"succeeded"})),
        ],
    );
    let (curated, bodies) = m.run(
        "curate run --wait --timeout 1 --wait-timeout-secs 5 --poll-ms 20",
        vec![
            (
                "POST /curation/run",
                json!({"task_id":7,"curation_run_id":null,"status":"queued"}),
            ),
            (
                "GET /curation/tasks/7",
                json!({"task_id":7,"curation_run_id":8,"status":"running"}),
            ),
            (
                "GET /curation/tasks/7",
                json!({"task_id":7,"curation_run_id":8,"status":"completed"}),
            ),
        ],
    );
    assert_eq!(bodies[0], json!({"wait": false}));
    assert_eq!(curated["status"], "completed");
    m.run(
        "combine run --study s --factor-set 3 --wait",
        vec![
            (
                "POST /studies/s/combine-runs",
                json!({"id":1,"status":"queued"}),
            ),
            ("GET /tasks/1", json!({"task_id":1,"status":"succeeded"})),
            (
                "GET /studies/s/combine-runs/1",
                json!({"status":"succeeded"}),
            ),
        ],
    );
    let (_, b) = m.run(
        "study create --name z --template x --universe abc --segment 2020-01-01:",
        vec![
            (
                "GET /study-templates",
                json!([{"key":"x","segments":[{"seq":1,"name":"research"}],"phases":[]}]),
            ),
            ("POST /studies", json!({})),
        ],
    );
    assert_eq!(b[1]["universe"], "abc");
}

#[test]
fn reject_invalid_sdk_paths_and_report_http_errors() {
    let m = Mock::new();
    let data = json!({"sdk_fingerprint":"invalid","files":[{"path":"../escaped","content":"test","sha256":hash("test")}]});
    let (err, _) = m.execute(
        m.cli("sdk sync --dir sdk"),
        vec![("GET /strategy-sdk", data)],
        "secret",
        false,
    );
    assert!(err.as_str().unwrap().contains("invalid SDK path"));
    assert!(!m.path("escaped").exists());
    let (err, _) = m.execute(m.cli("strategy push missing"), vec![], "secret", false);
    assert!(!err.as_str().unwrap().contains("secret"));
    let (err, _) = m.execute(
        m.cli("auth whoami"),
        vec![(
            "GET /auth/me",
            json!({"http_status":401,"code":"expired","message":"renew token"}),
        )],
        "secret",
        false,
    );
    assert_eq!(err.as_str().unwrap(), "renew token");
    let mut text_cmd = m.base_cli();
    text_cmd.args(["auth", "whoami"]);
    let (err_text, _) = m.execute(
        text_cmd,
        vec![(
            "GET /auth/me",
            json!({"http_status":401,"code":"expired","message":"renew token"}),
        )],
        "secret",
        false,
    );
    assert!(
        err_text
            .as_str()
            .unwrap()
            .contains("HTTP 401 expired: renew token"),
        "{err_text}"
    );
}

#[cfg(unix)]
#[test]
fn credential_permissions_and_unconfigured_init() {
    use std::os::unix::fs::PermissionsExt;
    let m = Mock::new();
    let file = m.path("client.toml");
    for mode in [0o644, 0o600] {
        fs::set_permissions(&file, fs::Permissions::from_mode(mode)).unwrap();
        let output = m.cli("init --force --no-sdk").output().unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).contains("chmod 600"),
            mode == 0o644
        );
    }
    fs::remove_file(file).unwrap();
    let out = m.cli("init --force").output().unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("sdk sync"));
}

#[test]
fn paused_and_cancelled_are_explicit_wait_errors() {
    for state in ["cancelled", "paused"] {
        let m = Mock::new();
        let (err, _) = m.execute(
            m.cli("study seed s --wait"),
            vec![(
                "POST /studies/s/seed",
                json!({"id":1,"status":state,"extra":"raw-marker"}),
            )],
            "secret",
            false,
        );
        let msg = err.as_str().unwrap();
        assert!(msg.contains(state) && !msg.contains("raw-marker"), "{msg}");
    }
}

#[test]
fn issue95_new_commands_error_envelopes_and_factor_binding() {
    let m = Mock::new();

    // New subcommands and exact routes
    m.run(
        "universes",
        vec![("GET /mining/universes", json!([{"id":"000300.SH"}]))],
    );
    m.run(
        "benchmarks",
        vec![("GET /mining/benchmarks", json!([{"id":"000300.SH"}]))],
    );

    fs::write(m.path("gru.json"), r#"{"mode":"train","device":"cpu"}"#).unwrap();
    let (_, bodies) = m.run(
        "gru start --study s --config gru.json --factor-set 9 --wait",
        vec![
            (
                "POST /studies/s/gru-combines",
                json!({"id":11,"status":"queued"}),
            ),
            ("GET /tasks/11", json!({"task_id":11,"status":"succeeded"})),
            (
                "GET /studies/s/gru-combines/11",
                json!({"id":11,"status":"completed"}),
            ),
        ],
    );
    assert_eq!(bodies[0]["factor_set_id"], 9);
    m.run(
        "gru list --study s",
        vec![("GET /studies/s/gru-combines", json!([]))],
    );
    m.run(
        "gru show 11 --study s",
        vec![("GET /studies/s/gru-combines/11", json!({"id":11}))],
    );
    m.run(
        "gru cancel 11 --study s",
        vec![(
            "POST /studies/s/gru-combines/11/cancel",
            json!({"id":11,"status":"cancelled"}),
        )],
    );

    m.run(
        "tasks list --study-id 1 --kind seed --status running --priority high --q abc --page 2 --limit 20 --offset 20 --include-short-factor-evals",
        vec![(
            "GET /tasks?include_short_factor_evals=true&kind=seed&limit=20&offset=20&page=2&priority=high&q=abc&status=running&study_id=1",
            json!({"items":[],"total":0,"page":2,"limit":20,"status_counts":{}}),
        )],
    );
    m.run(
        "tasks show 5",
        vec![(
            "GET /tasks/5",
            json!({"task_id":5,"kind":"seed","status":"queued","state_version":3}),
        )],
    );
    m.run(
        "tasks events 5 --before-event-id 99 --filter error --limit 10",
        vec![(
            "GET /tasks/5/events?before_event_id=99&filter=error&limit=10",
            json!({"items":[],"next_before_event_id":null}),
        )],
    );
    let (_, bodies) = m.run(
        "tasks cancel 5",
        vec![
            (
                "GET /tasks/5",
                json!({"task_id":5,"kind":"seed","status":"running","state_version":4}),
            ),
            (
                "POST /tasks/5/cancel",
                json!({"task_id":5,"kind":"seed","status":"cancelling","state_version":5}),
            ),
        ],
    );
    assert_eq!(bodies[1], json!({"expected_state_version":4}));

    m.run(
        "factor eval-show fe_1 --study s",
        vec![(
            "GET /studies/s/factor-evals/fe_1",
            json!({"eval_id":"fe_1"}),
        )],
    );
    m.run(
        "factor eval-cancel fe_1 --study s",
        vec![(
            "POST /studies/s/factor-evals/fe_1/cancel",
            json!({"eval_id":"fe_1","status":"cancelled"}),
        )],
    );

    m.run(
        "study list --q alpha --status active --universe 000300.SH --limit 5 --offset 10",
        vec![(
            "GET /studies?limit=5&offset=10&q=alpha&status=active&universe=000300.SH",
            json!({"items":[]}),
        )],
    );
    m.run(
        "study seed-runs list --study s",
        vec![("GET /studies/s/seed-runs", json!([]))],
    );
    m.run(
        "study seed-runs show 2 --study s",
        vec![("GET /studies/s/seed-runs/2", json!({"id":2}))],
    );
    m.run(
        "study seed-runs cancel 2 --study s",
        vec![(
            "POST /studies/s/seed-runs/2/cancel",
            json!({"id":2,"status":"cancelled"}),
        )],
    );
    m.run(
        "study seed-runs retry 2 --study s --wait",
        vec![
            (
                "POST /studies/s/seed-runs/2/retry",
                json!({"id":3,"status":"queued"}),
            ),
            (
                "GET /studies/s/seed-runs/3",
                json!({"id":3,"status":"completed"}),
            ),
        ],
    );
    let (_, bodies) = m.run(
        "study update s --description updated --exec-price vwap --min-list-days 30",
        vec![("PUT /studies/s", json!({"study":{"id":1}}))],
    );
    assert_eq!(
        bodies[0],
        json!({"description":"updated","exec_price":"vwap","min_list_days":30})
    );
    let (_, bodies) = m.run(
        "study update s --fee-bps 15",
        vec![("PUT /studies/s", json!({"study":{"id":1,"fee_bps":15.0}}))],
    );
    assert_eq!(bodies[0], json!({"fee_bps":15}));
    let (_, bodies) = m.run(
        "study update s --fee-bps 7.5",
        vec![("PUT /studies/s", json!({"study":{"id":1,"fee_bps":7.5}}))],
    );
    assert_eq!(bodies[0], json!({"fee_bps":7.5}));
    for target_status in ["completed", "voided"] {
        let (_, bodies) = m.run(
            &format!("study update s --status {target_status}"),
            vec![(
                "PUT /studies/s",
                json!({"study":{"id":1,"status":target_status}}),
            )],
        );
        assert_eq!(bodies[0], json!({"status":target_status}));
    }
    let update_help = m.cli("study update --help").output().unwrap();
    assert_eq!(update_help.status.code(), Some(0));
    let update_help_text = String::from_utf8(update_help.stdout).unwrap();
    assert!(
        update_help_text.contains("completed")
            && update_help_text.contains("voided")
            && update_help_text.contains("POST /api/studies/{target}/advance")
            && !update_help_text.contains("study advance"),
        "{update_help_text}"
    );
    m.run(
        "study single-factor-benchmark s --segment 1",
        vec![(
            "GET /studies/s/single-factor-benchmark?segment_seq=1",
            Value::Null,
        )],
    );
    let (_, bodies) = m.run(
        "study create --name z --template x --universe abc --neutralize sector_size --segment 2020-01-01: --exec-price vwap --min-list-days 20 --fee-bps 7.5",
        vec![
            ("GET /study-templates", json!([{"key":"x","segments":[{"seq":1,"name":"research"}],"phases":[]}])),
            ("POST /studies", json!({"id":2})),
        ],
    );
    assert_eq!(bodies[1]["neutralize"], "sector_size");
    assert_eq!(bodies[1]["exec_price"], "vwap");
    assert_eq!(bodies[1]["min_list_days"], 20);
    assert_eq!(bodies[1]["fee_bps"], 7.5);

    m.run(
        "factor-set cancel 7 --study s",
        vec![(
            "POST /studies/s/factor-sets/7/cancel",
            json!({"id":7,"status":"cancelled"}),
        )],
    );
    m.run(
        "factor-set retry 7 --study s --wait",
        vec![
            (
                "POST /studies/s/factor-sets/7/retry",
                json!({"id":7,"status":"queued"}),
            ),
            (
                "GET /studies/s/factor-sets/7",
                json!({"id":7,"status":"ready"}),
            ),
        ],
    );
    let (_, bodies) = m.run(
        "factor-set update 7 --study s --name renamed",
        vec![(
            "PUT /studies/s/factor-sets/7",
            json!({"id":7,"name":"renamed"}),
        )],
    );
    assert_eq!(bodies[0], json!({"name":"renamed"}));
    m.run(
        "combine list --study s --q foo --status running --limit 10 --offset 5",
        vec![(
            "GET /studies/s/combine-runs?limit=10&offset=5&q=foo&status=running",
            json!([]),
        )],
    );

    // Exit codes & --json stdout error envelope
    let help = m.cli("--help").output().unwrap();
    assert_eq!(help.status.code(), Some(0));
    let ver = m.cli("--version").output().unwrap();
    assert_eq!(ver.status.code(), Some(0));

    for bad in [
        "strategy push . --wait",
        "curate override 2 --state clear --note hi",
        "study update s",
        "study update s --fee-bps NaN",
        "study update s --fee-bps inf",
        "study create --name z --template x --universe abc --segment 2020-01-01: --fee-bps NaN",
        "study create --name z --template x --universe abc --segment 2020-01-01: --fee-bps inf",
        "factor-set update 7 --study s",
        "backtest run --study s --strategy a --factor signal=1 --factor signal=2",
        "backtest run --study s --strategy a --factor signal=",
    ] {
        let out = m.cli(bad).output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{bad}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let v: Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|_| panic!("{bad} stdout must be JSON"));
        assert_eq!(v["error"]["code"], "invalid_argument", "{bad}: {v}");
        assert!(v["error"]["status"].is_null());
    }

    // backtest run --factor name: prefix, exact name lookup, and ambiguous error
    let (_, bodies) = m.run(
        "backtest run --study s --strategy a --factor s1=name:12345 --factor s2=my_alpha --no-wait",
        vec![
            (
                "GET /studies/s",
                json!({"study":{"id":9,"current_segment_seq":2}}),
            ),
            (
                "GET /factors?limit=200&q=12345&segment_seq=2&study_id=9",
                json!({"items":[{"id":41,"name":"12345"}]}),
            ),
            (
                "GET /factors?limit=200&q=my_alpha&segment_seq=2&study_id=9",
                json!({"items":[{"id":42,"name":"my_alpha"},{"id":43,"name":"my_alpha_2"}]}),
            ),
            (
                "POST /studies/s/backtest-tasks",
                json!({"id":7,"status":"queued"}),
            ),
        ],
    );
    assert_eq!(
        bodies[3]["request"]["factor_bindings"],
        json!([{"slot":"s1","factor_id":41},{"slot":"s2","factor_id":42}])
    );

    let (ambig, _) = m.execute(
        m.cli("backtest run --study s --strategy a --factor s1=dup"),
        vec![
            (
                "GET /studies/s",
                json!({"study":{"id":9,"current_segment_seq":2}}),
            ),
            (
                "GET /factors?limit=200&q=dup&segment_seq=2&study_id=9",
                json!({"items":[{"id":1,"name":"dup"},{"id":2,"name":"dup"}]}),
            ),
        ],
        "secret",
        false,
    );
    assert!(ambig.as_str().unwrap().contains("ambiguous"), "{ambig}");

    // Non-JSON upstream HTTP error returns safe summary and exit code 1
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        let mut buf = [0u8; 1024];
        let _ = sock.read(&mut buf);
        let body = "<html>bad gateway</html>";
        write!(sock, "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    });
    let out = m
        .cli(&format!("auth whoami --url http://{addr} --token secret"))
        .output()
        .unwrap();
    server.join().unwrap();
    assert_eq!(out.status.code(), Some(1));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["error"]["status"], 502);
    assert!(!v["error"]["message"].as_str().unwrap().contains("<html>"));
}

#[test]
fn range_list_show_and_global_factor_eval_commands() {
    let m = Mock::new();
    let (out, reqs) = m.execute(
        m.cli("factor eval f1 --arena r1 --no-wait"),
        vec![(
            "POST /mining-arenas/r1/factor-evals",
            json!({"eval_id":"fe_7","status":"queued"}),
        )],
        "secret",
        true,
    );
    assert_eq!(out["eval_id"], "fe_7");
    assert_eq!(
        reqs[0],
        json!({"factor":"f1","params":{},"overrides":{},"include_series":false})
    );
    let m = Mock::new();
    let (out, reqs) = m.execute(
        m.cli("factor create - --market cn_a --watermark 2024-06-30"),
        vec![("POST /factors", json!({"id":9}))],
        "secret",
        true,
    );
    assert_eq!(out["id"], 9);
    assert_eq!(reqs[0]["market"], "cn_a");
    assert_eq!(reqs[0]["watermark"], "2024-06-30");
    assert!(reqs[0].get("study").is_none());
    assert!(reqs[0].get("mining_range").is_none());
    assert!(reqs[0].get("mining_arena").is_none());
    assert!(reqs[0].get("is_composite").is_none());

    // Removed legacy flags must fail CLI parsing.
    for removed in [
        "factor eval f1 --range r1 --no-wait",
        "factor eval f1 --arena r1 --register",
        "factor eval f1 --arena r1 --stamp-watermark",
        "factor create - --composite",
        "factor create - --arena r1",
        "factor-set create --study s --name x --factors 1 --include-composites",
    ] {
        let out = m.cli(removed).output().unwrap();
        assert!(!out.status.success(), "expected failure for: {removed}");
    }
}

#[test]
fn poll_retries_transient_errors_and_keeps_stdout_clean_json() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("client.toml"),
        format!("default_profile='p'\n[profiles.p]\nurl='{url}'\ntoken='secret'\n"),
    )
    .unwrap();
    let server = thread::spawn(move || {
        let respond = |mut sock: std::net::TcpStream, status: u16, body: &str| {
            let mut reader = BufReader::new(sock.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let _ = write!(
                sock,
                "HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            line
        };
        // 1) GET /api/tasks/7 -> 502 transient
        let (s1, _) = listener.accept().unwrap();
        assert!(
            respond(
                s1,
                502,
                r#"{"error":{"code":"bad_gateway","message":"gw"}}"#
            )
            .starts_with("GET /api/tasks/7 ")
        );
        // 2) TCP drop (peer disconnected)
        let (s2, _) = listener.accept().unwrap();
        drop(s2);
        // 3) GET /api/tasks/7 -> 503 transient
        let (s3, _) = listener.accept().unwrap();
        assert!(
            respond(
                s3,
                503,
                r#"{"error":{"code":"unavailable","message":"busy"}}"#
            )
            .starts_with("GET /api/tasks/7 ")
        );
        // 4) GET /api/tasks/7 -> running (enters poll() loop)
        let (s4, _) = listener.accept().unwrap();
        assert!(
            respond(
                s4,
                200,
                r#"{"task_id":7,"status":"running","progress_done":1,"progress_total":4}"#
            )
            .starts_with("GET /api/tasks/7 ")
        );
        // 5) GET /api/tasks/7 inside poll() -> 502 transient retry
        let (s5, _) = listener.accept().unwrap();
        assert!(
            respond(
                s5,
                502,
                r#"{"error":{"code":"bad_gateway","message":"gw2"}}"#
            )
            .starts_with("GET /api/tasks/7 ")
        );
        // 6) GET /api/tasks/7 -> succeeded
        let (s6, _) = listener.accept().unwrap();
        assert!(respond(s6, 200, r#"{"task_id":7,"status":"succeeded","detail_route":"/api/studies/s/backtest-tasks/7"}"#).starts_with("GET /api/tasks/7 "));
        // 7) Final detail fetch
        let (s7, _) = listener.accept().unwrap();
        assert!(
            respond(s7, 200, r#"{"id":7,"run_id":99,"status":"completed"}"#)
                .starts_with("GET /api/studies/s/backtest-tasks/7 ")
        );
        // 8) Run detail fetch
        let (s8, _) = listener.accept().unwrap();
        assert!(
            respond(
                s8,
                200,
                r#"{"summary":{"id":99,"metrics":{"cagr":0.25,"sharpe":1.8}}}"#
            )
            .starts_with("GET /api/studies/s/backtests/99 ")
        );
    });
    let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .current_dir(dir.path())
        .env("QSUITE_CLIENT_CONFIG", dir.path().join("client.toml"))
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .args([
            "--poll-ms",
            "1",
            "--json",
            "backtest",
            "wait",
            "7",
            "--study",
            "s",
        ])
        .output()
        .unwrap();
    server.join().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout} stderr={stderr}");
    let v: Value = serde_json::from_str(&stdout).expect("stdout must be clean JSON");
    assert_eq!(v["id"], 99);
    assert_eq!(v["summary"]["metrics"]["cagr"], 0.25);
    assert!(
        stderr.contains("retry"),
        "expected retry logs on stderr: {stderr}"
    );
}

#[test]
fn combine_overrides_file_at_prefix_dry_run_and_aliases() {
    let m = Mock::new();
    let ov_path = m.path("ov.json");
    fs::write(
        &ov_path,
        r#"{"window_mode":"expanding","lgbm":{"max_depth":3,"lambda_l2":100}}"#,
    )
    .unwrap();
    let (_, b1) = m.run(
        "combine run --study s --factor-set 5 --overrides @ov.json --dry-run",
        vec![(
            "POST /studies/s/combine-runs/dry-run",
            json!({"resolved_config":{"window_mode":"expanding","lgbm":{"max_depth":3}}}),
        )],
    );
    assert_eq!(b1[0]["factor_set_id"], 5);
    assert_eq!(b1[0]["combine_config"]["window_mode"], "expanding");
    assert_eq!(b1[0]["combine_config"]["lgbm"]["max_depth"], 3);

    let (_, b2) = m.run(
        "combine run --study s --factor-set 5 --overrides-file ov.json --dry-run",
        vec![(
            "POST /studies/s/combine-runs/dry-run",
            json!({"resolved_config":{"window_mode":"expanding"}}),
        )],
    );
    assert_eq!(b2[0]["combine_config"]["lgbm"]["lambda_l2"], 100);

    // --no-wait and wait aliases
    m.run(
        "combine run --study s --factor-set 5 --no-wait",
        vec![(
            "POST /studies/s/combine-runs",
            json!({"id":11,"task_id":11,"status":"queued"}),
        )],
    );
    m.run(
        "combine wait 11 --study s",
        vec![
            ("GET /tasks/11", json!({"task_id":11,"status":"succeeded"})),
            (
                "GET /studies/s/combine-runs/11",
                json!({"id":11,"status":"completed"}),
            ),
        ],
    );
    m.run(
        "gru wait 12 --study s",
        vec![
            ("GET /tasks/12", json!({"task_id":12,"status":"succeeded"})),
            (
                "GET /studies/s/gru-combines/12",
                json!({"id":12,"status":"completed"}),
            ),
        ],
    );
    m.run(
        "factor-set wait 13 --study s",
        vec![
            (
                "GET /studies/s/factor-sets/13",
                json!({"id":13,"status":"queued","build_task_id":44}),
            ),
            ("GET /tasks/44", json!({"task_id":44,"status":"succeeded"})),
            (
                "GET /studies/s/factor-sets/13",
                json!({"id":13,"status":"ready"}),
            ),
        ],
    );
    m.run(
        "tasks logs 14 --offset 10 --limit 100",
        vec![(
            "GET /tasks/14/logs?limit=100&offset=10",
            json!({"content":"ok","offset":10,"next_offset":12,"eof":true}),
        )],
    );
}

#[test]
fn help_enums_limits_backtest_report_group_and_factor_set_flags() {
    let m = Mock::new();
    let create_help = m.cli("factor-set create --help").output().unwrap();
    assert!(
        String::from_utf8(create_help.stdout)
            .unwrap()
            .contains("exactly one of --factors and --spec")
    );
    let help = String::from_utf8(m.cli("factor list --help").output().unwrap().stdout).unwrap();
    assert!(help.contains("rank_ic_10d"), "{help}");
    assert!(help.contains("top5_ir_10d"), "{help}");
    for bad in ["factor list --limit 0", "factor list --limit 201"] {
        let out = m.cli(bad).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{bad}");
    }

    m.run(
        "backtest report 99 --study s",
        vec![(
            "GET /studies/s/backtests/report/99",
            json!({"kind":"single","summary":{"id":"99","metrics":{"cagr":0.1,"sharpe":1.2}}}),
        )],
    );
    m.run(
        "backtest report 99 --study s --monthly --top-dd 3 --format json",
        vec![(
            "GET /studies/s/backtests/report/99?monthly=true&top_dd=3",
            json!({"kind":"single","summary":{"id":"99"},"monthly":[]}),
        )],
    );
    m.run(
        "backtest report grp_1 --study s",
        vec![(
            "GET /studies/s/backtests/report/grp_1",
            json!({"kind":"group","group_id":"grp_1","summary":{"id":"grp_1"},"phases":[]}),
        )],
    );
    m.run(
        "backtest compare grp_1 --study s",
        vec![
            (
                "GET /studies/s/backtest-groups/grp_1",
                json!({"group_id":"grp_1","completed":true,"run_ids":[1,2]}),
            ),
            (
                "GET /studies/s/backtests/compare-targets?targets=1%2C2",
                json!({"baseline_id":"1","rows":[],"warnings":[]}),
            ),
        ],
    );
    let (conflict_err, _) = m.execute(
        m.cli("backtest report 99 --study s --json --format markdown"),
        vec![],
        "secret",
        false,
    );
    assert!(
        conflict_err.as_str().unwrap().contains("conflicts"),
        "{conflict_err}"
    );

    let (_, fc) = m.run(
        "factor create - --market cn_a",
        vec![("POST /factors", json!({"id":55}))],
    );
    assert_eq!(fc[0]["market"], "cn_a");

    fs::write(
        m.path("spec.json"),
        r#"{"sort_by":"top5_ir_10d","min_rank_ic_10d":0.02,"exclude_set_ids":[3],"neutralize":"sector_size"}"#,
    )
    .unwrap();
    let (_, fs_body) = m.run(
        "factor-set create --study s --name orth --spec @spec.json --exclude-set 3,4 --no-wait",
        vec![(
            "POST /studies/s/factor-sets",
            json!({"id":18,"status":"queued","build_task_id":88}),
        )],
    );
    assert!(fs_body[0].get("include_composites").is_none());
    assert!(fs_body[0].get("factor_ids").is_none());
    assert_eq!(fs_body[0]["spec"]["exact_orthogonal"], true);
    assert!(fs_body[0]["spec"].get("include_composites").is_none());
    assert_eq!(fs_body[0]["spec"]["exclude_set_ids"], json!([3, 4]));
    assert_eq!(fs_body[0]["spec"]["sort_by"], "top5_ir_10d");
    assert_eq!(fs_body[0]["spec"]["neutralize"], "sector_size");

    // Validation & stdin edge cases
    for bad in [
        "backtest report 0 --study s",
        "backtest compare 42 --study s",
        "factor-set accept 1 --study s",
        "factor-set create --study s --name x --factors 1 --exclude-set 2",
        "factor-set create --study s --name x --factors 1 --spec {}",
        "factor-set create --study s --name x",
    ] {
        let out = m.cli(bad).output().unwrap();
        assert!(!out.status.success(), "{bad}");
    }
    fs::write(m.path("gru_nw.json"), r#"{"mode":"train","device":"cpu"}"#).unwrap();
    m.run(
        "gru start --study s --config gru_nw.json --no-wait",
        vec![(
            "POST /studies/s/gru-combines",
            json!({"id":21,"task_id":21,"status":"queued"}),
        )],
    );
    m.run(
        "backtest logs 99 --study s --offset 5 --limit 20",
        vec![(
            "GET /studies/s/backtests/99/logs?limit=20&offset=5",
            json!({"content":"hi","offset":5,"next_offset":7,"eof":true}),
        )],
    );

    // Extra CLI coverage: tasks wait (detail_route & self), factor corr, factor-set flags, backtest compare errors.
    let (tw1, _) = m.run(
        "tasks wait 15",
        vec![
            (
                "GET /tasks/15",
                json!({"task_id":15,"status":"succeeded","detail_route":"/api/studies/s/combine-runs/15"}),
            ),
            (
                "GET /studies/s/combine-runs/15",
                json!({"id":15,"status":"completed"}),
            ),
        ],
    );
    assert_eq!(tw1["id"], 15);
    let (tw2, _) = m.run(
        "tasks wait 16",
        vec![(
            "GET /tasks/16",
            json!({"task_id":16,"status":"succeeded","detail_route":"/api/tasks/16"}),
        )],
    );
    assert_eq!(tw2["task_id"], 16);

    let (fc_nw, _) = m.run(
        "factor corr --study s --factors 1,2 --no-wait",
        vec![(
            "POST /studies/s/factor-corrs",
            json!({"corr_id":"fc_5","status":"queued"}),
        )],
    );
    assert_eq!(fc_nw["corr_id"], "fc_5");
    let (fc_w, _) = m.run(
        "factor corr --study s --factors 1,2",
        vec![
            (
                "POST /studies/s/factor-corrs",
                json!({"corr_id":"fc_6","status":"queued"}),
            ),
            (
                "GET /studies/s/factor-corrs/fc_6",
                json!({"corr_id":"fc_6","status":"completed"}),
            ),
        ],
    );
    assert_eq!(fc_w["status"], "completed");

    let (_, fs_inc) = m.run(
        "factor-set create --study s --name m --factors 1,2 --no-wait",
        vec![(
            "POST /studies/s/factor-sets",
            json!({"id":31,"status":"ready"}),
        )],
    );
    assert!(fs_inc[0].get("include_composites").is_none());
    assert_eq!(
        fs_inc[0],
        json!({"name":"m","factor_ids":[1,2],"description":"","tags":[]})
    );

    let bad_exc = m
        .cli("factor-set create --study s --name m --spec {} --exclude-set 0")
        .output()
        .unwrap();
    assert!(!bad_exc.status.success());

    let (grp_err, _) = m.execute(
        m.cli("backtest compare grp_small --study s"),
        vec![(
            "GET /studies/s/backtest-groups/grp_small",
            json!({"group_id":"grp_small","completed":true,"run_ids":[1]}),
        )],
        "secret",
        false,
    );
    assert!(!grp_err.as_str().unwrap().is_empty());

    let (mixed_cmp, _) = m.run(
        "backtest compare 1 not_an_id --study s",
        vec![(
            "GET /studies/s/backtests/compare-targets?targets=1%2Cnot_an_id",
            json!({"baseline_id":"1","rows":[],"warnings":[]}),
        )],
    );
    assert_eq!(mixed_cmp["baseline_id"], "1");

    let (inc_err, _) = m.execute(
        m.cli("backtest compare grp_inc --study s"),
        vec![(
            "GET /studies/s/backtest-groups/grp_inc",
            json!({"group_id":"grp_inc","completed":false,"run_ids":[1]}),
        )],
        "secret",
        false,
    );
    assert!(
        inc_err.as_str().unwrap().contains("incomplete"),
        "{inc_err}"
    );

    let bad_zero = m.cli("backtest compare 1 0 --study s").output().unwrap();
    assert!(!bad_zero.status.success());
}

#[test]
fn strategy_check_offline_validates_params_slots_and_phase_isolation() {
    let m = Mock::new();
    m.run("init", vec![("GET /strategy-sdk", sdk())]);
    let cache_home = m.path("cache");
    let run_check = |dir: &Path| {
        Command::new(env!("CARGO_BIN_EXE_qsuite"))
            .current_dir(m.dir.path())
            .env("HOME", m.dir.path())
            .env("XDG_CACHE_HOME", &cache_home)
            .env_remove("QSUITE_URL")
            .env_remove("QSUITE_TOKEN")
            .args(["--json", "strategy", "check", dir.to_str().unwrap()])
            .output()
            .unwrap()
    };

    // 1. Valid ABI v4 strategy with #[derive(StrategyParams)] succeeds offline with MockContext smoke.
    let valid = m.path("strategies/valid");
    fs::create_dir_all(&valid).unwrap();
    fs::write(
        valid.join("strategy.toml"),
        "name = \"valid_v4\"\nsource = \"strategy.rs\"\ndescription = \"ok\"\n\n[[factor_slots]]\nslot = \"signal\"\nrequired = true\ndescription = \"alpha\"\n",
    )
    .unwrap();
    fs::write(
        valid.join("strategy.rs"),
        r#"use qsuite_strategy_sdk::*;

#[derive(StrategyParams)]
struct Params {
    #[param(default = 3, range = 1..=10, desc = "top k")]
    top_k: usize,
}

#[derive(Default)]
struct Demo { params: Params }

impl Strategy for Demo {
    type Params = Params;
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta { name: "valid_v4".into(), version: "1.0.0".into(), description: "ok".into() }
    }
    fn init(&mut self, _ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        self.params = params;
        Ok(())
    }
    fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
        let _ = ctx.factors("signal");
        let _ = self.params.top_k;
        Ok(())
    }
}
export_strategy!(Demo);
"#,
    )
    .unwrap();
    let out = run_check(&valid);
    assert!(
        out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["ok"], true);
    assert_eq!(v["param_specs"][0]["key"], "top_k");
    assert_eq!(v["param_specs"][0]["range"], "1..=10");

    // 2. Hand-written [[param_specs]] in strategy.toml is rejected.
    let bad_toml = m.path("strategies/bad_toml");
    fs::create_dir_all(&bad_toml).unwrap();
    fs::write(
        bad_toml.join("strategy.toml"),
        "name = \"bad\"\nsource = \"strategy.rs\"\n\n[[param_specs]]\nkey = \"top_k\"\ndefault_value = \"3\"\n",
    )
    .unwrap();
    fs::write(
        bad_toml.join("strategy.rs"),
        fs::read_to_string(valid.join("strategy.rs")).unwrap(),
    )
    .unwrap();
    let out = run_check(&bad_toml);
    assert!(!out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("param_specs"), "{text}");

    // 3. Undeclared factor slot queried at runtime fails slot consistency check.
    let bad_slot = m.path("strategies/bad_slot");
    fs::create_dir_all(&bad_slot).unwrap();
    fs::write(
        bad_slot.join("strategy.toml"),
        "name = \"bad_slot\"\nsource = \"strategy.rs\"\n",
    )
    .unwrap();
    fs::write(
        bad_slot.join("strategy.rs"),
        fs::read_to_string(valid.join("strategy.rs")).unwrap(),
    )
    .unwrap();
    let out = run_check(&bad_slot);
    assert!(!out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("signal"), "{text}");

    // 4. Reading bar.close inside on_before_trading fails at compile time.
    let bad_phase = m.path("strategies/bad_phase");
    fs::create_dir_all(&bad_phase).unwrap();
    fs::write(
        bad_phase.join("strategy.toml"),
        "name = \"bad_phase\"\nsource = \"strategy.rs\"\n",
    )
    .unwrap();
    fs::write(
        bad_phase.join("strategy.rs"),
        r#"use qsuite_strategy_sdk::*;
#[derive(Default)]
struct Bad;
impl Strategy for Bad {
    type Params = NoParams;
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta { name: "bad_phase".into(), version: "1.0.0".into(), description: "".into() }
    }
    fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
        if let Some(bar) = ctx.bar(Symbol::from_str("600000.SH")) {
            let _ = bar.close;
        }
        Ok(())
    }
}
export_strategy!(Bad);
"#,
    )
    .unwrap();
    let out = run_check(&bad_phase);
    assert!(!out.status.success());
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("close"), "{text}");
}

#[test]
fn experiment_assets_and_leaderboard_routes() {
    let m = Mock::new();
    m.run(
        "backtest list --study s --tag r18 --tag base --sort sharpe --include-archived --strategy strat_a --factor alpha",
        vec![(
            "GET /studies/s/backtests/experiments?factor=alpha&include_archived=true&sort=sharpe&strategy=strat_a&tag=r18%2Cbase",
            json!({"items":[],"total":0}),
        )],
    );
    m.run(
        "backtest report r18c_group --study s",
        vec![(
            "GET /studies/s/backtests/report/r18c_group",
            json!({"kind":"group","group_id":"abc","name":"r18c_group","summary":{"id":"abc","name":"r18c_group","strategy_name":"st","tags":[],"phases_completed":1,"phases_expected":1,"cagr":{},"sharpe":{},"max_drawdown":{},"calmar":{},"turnover":{}},"phases":[]}),
        )],
    );
    m.run(
        "backtest compare r18c_group solo_best --study s --baseline r18c_group --sort sharpe",
        vec![(
            "GET /studies/s/backtests/compare-targets?baseline=r18c_group&sort=sharpe&targets=r18c_group%2Csolo_best",
            json!({"baseline_id":"abc","rows":[],"warnings":[]}),
        )],
    );

    let (_, bodies) = m.run(
        "backtest tag r18c_group --study s --add winner --remove wip --note kept",
        vec![(
            "PATCH /studies/s/backtests/targets/r18c_group/meta",
            json!({"kind":"group"}),
        )],
    );
    assert_eq!(bodies[0]["add_tags"], json!(["winner"]));
    assert_eq!(bodies[0]["remove_tags"], json!(["wip"]));
    assert_eq!(bodies[0]["note"], "kept");

    let (_, bodies) = m.run(
        "backtest archive r18c_group --study s",
        vec![(
            "PATCH /studies/s/backtests/targets/r18c_group/meta",
            json!({"kind":"group"}),
        )],
    );
    assert_eq!(bodies[0]["archived"], true);

    let (_, bodies) = m.run(
        "combine tag 7 --study s --add cand",
        vec![("PATCH /studies/s/combine-runs/7/meta", json!({"id":7}))],
    );
    assert_eq!(bodies[0]["add_tags"], json!(["cand"]));

    let (_, bodies) = m.run(
        "combine archive 7 --study s",
        vec![("PATCH /studies/s/combine-runs/7/meta", json!({"id":7}))],
    );
    assert_eq!(bodies[0]["archived"], true);

    let (_, bodies) = m.run(
        "factor-set tag 9 --study s --add clean",
        vec![("PATCH /studies/s/factor-sets/9/meta", json!({"id":9}))],
    );
    assert_eq!(bodies[0]["add_tags"], json!(["clean"]));

    let (_, bodies) = m.run(
        "factor-set archive 9 --study s",
        vec![("PATCH /studies/s/factor-sets/9/meta", json!({"id":9}))],
    );
    assert_eq!(bodies[0]["archived"], true);

    let (_, bodies) = m.run(
        "factor-set unarchive 9 --study s",
        vec![("PATCH /studies/s/factor-sets/9/meta", json!({"id":9}))],
    );
    assert_eq!(bodies[0]["archived"], false);

    let (_, bodies) = m.run(
        "backtest unarchive r18c_group --study s",
        vec![(
            "PATCH /studies/s/backtests/targets/r18c_group/meta",
            json!({"kind":"group"}),
        )],
    );
    assert_eq!(bodies[0]["archived"], false);

    let (_, bodies) = m.run(
        "combine unarchive 7 --study s",
        vec![("PATCH /studies/s/combine-runs/7/meta", json!({"id":7}))],
    );
    assert_eq!(bodies[0]["archived"], false);

    let (_, bodies) = m.run(
        "combine run --factor-set 1 --study s --tag r19 --note combo_note --no-wait",
        vec![("POST /studies/s/combine-runs", json!({"id":11}))],
    );
    assert_eq!(bodies[0]["tags"], json!(["r19"]));
    assert_eq!(bodies[0]["description"], "combo_note");

    let (_, bodies) = m.run(
        "factor-set create --study s --name fs_t --tag clean --note fs_note --factors 1,2",
        vec![("POST /studies/s/factor-sets", json!({"id":12}))],
    );
    assert_eq!(bodies[0]["tags"], json!(["clean"]));
    assert_eq!(bodies[0]["description"], "fs_note");

    // Non-JSON human table output paths in main.rs
    let serve_once = |expected_path: &'static str, body: String| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(sock.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            assert!(line.contains(expected_path), "{line}");
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
        });
        (format!("http://{addr}"), handle)
    };
    for (path, body, args, expect) in [
        (
            "/api/studies/s/backtests/experiments",
            json!({"items":[],"total":0}).to_string(),
            vec!["backtest", "list", "--study", "s"],
            "No experiments found.",
        ),
        (
            "/api/studies/s/backtests/report/solo",
            json!({"kind":"single","run":{"id":1,"name":"solo","start_date":"2024-01-02","end_date":"2024-12-31","metrics":{}},"summary":{"kind":"single","id":"1","run_id":1,"name":"solo","strategy_name":"st","segment_seq":1,"start_date":"2024-01-02","end_date":"2024-12-31","tags":[],"phases_completed":1,"phases_expected":1,"cagr":{},"sharpe":{},"max_drawdown":{},"calmar":{},"turnover":{}}}).to_string(),
            vec!["backtest", "report", "solo", "--study", "s"],
            "solo",
        ),
        (
            "/api/studies/s/backtests/report/solo",
            json!({"kind":"single","run":{"id":1,"benchmark":"000852.SH"},"summary":{"kind":"single","id":"1","run_id":1,"name":"solo","strategy_name":"st","segment_seq":1,"start_date":"2024-01-02","end_date":"2024-12-31","tags":[],"phases_completed":1,"phases_expected":1,"cagr":{"mean":0.2},"sharpe":{"mean":1.5},"max_drawdown":{"mean":0.1},"calmar":{"mean":2.0},"turnover":{}},"yearly":[{"period":"2024","trading_days":10,"ret":0.1,"ann_vol":0.15,"sharpe":1.5,"max_dd":0.05,"avg_util":0.9,"benchmark_ret":0.02,"excess_ret":0.08}]}).to_string(),
            vec!["backtest", "report", "solo", "--study", "s", "--format", "markdown"],
            "### Yearly",
        ),
        (
            "/api/studies/s/backtests/compare-targets",
            json!({"baseline_id":"1","baseline_name":"a","overlap_days":10,"rows":[{"kind":"single","id":"1","name":"a","is_baseline":true,"phases_completed":1,"phases_expected":1,"cagr":{"mean":0.1},"sharpe":{"mean":1.0},"max_drawdown":{"mean":0.1}}],"correlation_matrix":{"ids":["1"],"names":["a"],"matrix":[[1.0]],"pair_overlap_days":[[10]]},"warnings":[]}).to_string(),
            vec!["backtest", "compare", "a", "b", "--study", "s", "--format", "markdown"],
            "### Daily Return Correlation",
        ),
        (
            "/api/studies/s/backtests/compare-targets",
            json!({"baseline_id":"1","baseline_name":"a","rows":[],"warnings":[]}).to_string(),
            vec!["backtest", "compare", "a", "b", "--study", "s"],
            "baseline: a",
        ),
    ] {
        let (url, srv) = serve_once(path, body);
        let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
            .current_dir(m.dir.path())
            .env("HOME", m.dir.path())
            .args(["--url", &url, "--token", "secret"])
            .args(&args)
            .output()
            .unwrap();
        srv.join().unwrap();
        assert!(out.status.success(), "args={args:?} stderr={}", String::from_utf8_lossy(&out.stderr));
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains(expect), "{text}");
    }

    // Cover backtest show by name (single -> detail, group -> resolved), compare --targets & errors, tag error
    let (_, _) = m.run(
        "backtest show solo_one --study s",
        vec![
            (
                "GET /studies/s/backtests/resolve/solo_one",
                json!({"kind":"single","run":{"id":42}}),
            ),
            ("GET /studies/s/backtests/42", json!({"summary":{"id":42}})),
        ],
    );
    m.run(
        "backtest show grp_name --study s",
        vec![(
            "GET /studies/s/backtests/resolve/grp_name",
            json!({"kind":"group","group_id":"abc"}),
        )],
    );
    m.run(
        "backtest compare --targets a,b --study s",
        vec![(
            "GET /studies/s/backtests/compare-targets?targets=a%2Cb",
            json!({"baseline_id":"a","rows":[],"warnings":[]}),
        )],
    );
    let (e, _) = m.execute(
        m.cli("backtest tag solo --study s"),
        vec![],
        "secret",
        false,
    );
    assert!(e.as_str().unwrap().contains("--add"), "{e}");
    let (e, _) = m.execute(
        m.cli("backtest compare 42 --study s"),
        vec![],
        "secret",
        false,
    );
    assert!(e.as_str().unwrap().contains("at least 2"), "{e}");
    let (e, _) = m.execute(
        m.cli("backtest compare 1 2 --sort sharpe --legacy-array --study s"),
        vec![],
        "secret",
        false,
    );
    assert!(e.as_str().unwrap().contains("legacy-array"), "{e}");
    let (e, _) = m.execute(
        m.cli("backtest compare a b --legacy-array --study s"),
        vec![],
        "secret",
        false,
    );
    assert!(e.as_str().unwrap().contains("legacy-array"), "{e}");
}

#[test]
fn data_commands_handle_no_wait_overwrite_and_errors() {
    let m = Mock::new();
    let out_ms = m.path("stats.parquet");
    let (res, bodies) = m.run(
        &format!(
            "data market-stats --study s --start 2020-01-02 --end 2026-12-31 --out {} --no-wait",
            out_ms.display()
        ),
        vec![(
            "POST /studies/s/data/market-stats",
            json!({
                "job_id": "ms_9",
                "task_id": 9,
                "study_id": 1,
                "segment_seq": 1,
                "start_date": "2020-01-02",
                "requested_end": "2026-12-31",
                "effective_end": "2024-12-31",
                "unlocked_end_date": "2024-12-31",
                "truncated_by_firewall": true,
                "format": "parquet",
                "status": "queued",
                "cache_hit": false
            }),
        )],
    );
    assert_eq!(res["job_id"], "ms_9");
    assert_eq!(res["truncated_by_firewall"], true);
    assert_eq!(bodies[0]["start_date"], "2020-01-02");
    assert_eq!(bodies[0]["end_date"], "2026-12-31");
    assert_eq!(bodies[0]["format"], "parquet");
    assert!(!out_ms.exists());

    // Format conflict rejected locally without HTTP call
    let (err, _) = m.execute(
        m.cli("data index --study s --symbols H00300.CSI --start 2020-01-02 --format csv --out x.parquet"),
        vec![],
        "secret",
        false,
    );
    assert!(err.as_str().unwrap().contains("conflicts"), "{err}");

    // Existing file rejected without --force
    let existing = m.path("exists.csv");
    fs::write(&existing, b"old").unwrap();
    let (err, _) = m.execute(
        m.cli(&format!(
            "data index --study s --symbols H00300.CSI --start 2020-01-02 --out {}",
            existing.display()
        )),
        vec![],
        "secret",
        false,
    );
    assert!(err.as_str().unwrap().contains("already exists"), "{err}");

    // SHA-256 mismatch on `data index` fails without writing output file
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad_url = format!("http://{}", listener.local_addr().unwrap());
    let srv = thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        let mut buf = [0u8; 2048];
        let _ = sock.read(&mut buf);
        let body = b"index_id,trade_date\n";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\nContent-Length: {}\r\nX-File-Sha256: 0000\r\nConnection: close\r\n\r\n",
            body.len()
        );
        sock.write_all(resp.as_bytes()).unwrap();
        sock.write_all(body).unwrap();
    });
    let mismatch_out = m.path("bad.csv");
    let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .current_dir(m.dir.path())
        .env("HOME", m.dir.path())
        .args([
            "--json",
            "--url",
            &bad_url,
            "--token",
            "secret",
            "--study",
            "s",
            "data",
            "index",
            "--symbols",
            "H00300.CSI",
            "--start",
            "2020-01-02",
            "--out",
            mismatch_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    srv.join().unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("SHA-256 mismatch"));
    assert!(!mismatch_out.exists());

    // Market-stats chunk SHA-256 mismatch fails without writing output file
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad_ms_url = format!("http://{}", listener2.local_addr().unwrap());
    let srv2 = thread::spawn(move || {
        for i in 0..2 {
            let (mut sock, _) = listener2.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf);
            if i == 0 {
                let body = json!({
                    "job_id": "ms_1",
                    "study_id": 1,
                    "cache_hit": true,
                    "start_date": "2020-01-02",
                    "requested_end": null,
                    "effective_end": "2024-12-31",
                    "unlocked_end_date": "2024-12-31",
                    "truncated_by_firewall": false,
                    "format": "csv",
                    "status": "succeeded",
                    "row_count": 1,
                    "day_count": 1,
                    "total_bytes": 5,
                    "file_sha256": "abcd",
                    "chunk_count": 1
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).unwrap();
            } else {
                let body = b"hello";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nX-Chunk-Sha256: deadbeef\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                sock.write_all(resp.as_bytes()).unwrap();
                sock.write_all(body).unwrap();
            }
        }
    });
    let bad_ms_out = m.path("bad_ms.csv");
    let out2 = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .current_dir(m.dir.path())
        .env("HOME", m.dir.path())
        .args([
            "--json",
            "--url",
            &bad_ms_url,
            "--token",
            "secret",
            "--study",
            "s",
            "data",
            "market-stats",
            "--start",
            "2020-01-02",
            "--out",
            bad_ms_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    srv2.join().unwrap();
    assert!(!out2.status.success());
    assert!(String::from_utf8_lossy(&out2.stdout).contains("chunk 0 SHA-256 mismatch"));
    assert!(!bad_ms_out.exists());
}

#[test]
fn gp_and_mining_arena_rejection_cli_commands() {
    let m = Mock::new();
    let cfg_path = m.path("gp.toml");
    fs::write(
        &cfg_path,
        "[evolution]\ngenerations = 2\npopulation_size = 6\n",
    )
    .unwrap();

    // gp list (scoped & global), show, pause, resume, cancel
    let (listed, _) = m.run(
        "gp list --arena r1 --status running",
        vec![(
            "GET /mining-arenas/r1/gp-runs?status=running",
            json!([{"task_id": 7}]),
        )],
    );
    assert_eq!(listed[0]["task_id"], 7);
    let (listed_all, _) = m.run("gp list", vec![("GET /gp-runs", json!([{"task_id": 8}]))]);
    assert_eq!(listed_all[0]["task_id"], 8);
    let (shown, _) = m.run(
        "gp show 7 --arena r1",
        vec![("GET /mining-arenas/r1/gp-runs/7", json!({"task_id": 7}))],
    );
    assert_eq!(shown["task_id"], 7);
    let (paused, _) = m.run(
        "gp pause 7 --arena r1",
        vec![(
            "POST /mining-arenas/r1/gp-runs/7/pause",
            json!({"status": "pausing"}),
        )],
    );
    assert_eq!(paused["status"], "pausing");
    let (resumed, _) = m.run(
        "gp resume 7 --arena r1",
        vec![(
            "POST /mining-arenas/r1/gp-runs/7/resume",
            json!({"status": "running"}),
        )],
    );
    assert_eq!(resumed["status"], "running");
    let (cancelled, _) = m.run(
        "gp cancel 7 --arena r1",
        vec![(
            "POST /mining-arenas/r1/gp-runs/7/cancel",
            json!({"status": "cancelled"}),
        )],
    );
    assert_eq!(cancelled["status"], "cancelled");

    // gp start with --config, --name, --seed-mode, --field-groups, --generations, --population
    let (started, bodies) = m.run(
        &format!(
            "gp start --arena r1 --config {} --name g1 --seed-mode random --field-groups price,volume --generations 3 --population 12",
            cfg_path.display()
        ),
        vec![("POST /mining-arenas/r1/gp-runs", json!({"task_id": 9}))],
    );
    assert_eq!(started["task_id"], 9);
    assert_eq!(bodies[0]["name"], "g1");
    assert_eq!(bodies[0]["config"]["evolution"]["generations"], 3);
    assert_eq!(bodies[0]["config"]["evolution"]["population_size"], 12);
    assert_eq!(bodies[0]["config"]["seed"]["mode"], "random");
    assert_eq!(
        bodies[0]["config"]["space"]["field_groups"],
        json!(["price", "volume"])
    );

    // mining-arena rejections with filters
    let (rejs, _) = m.run(
        "mining-arena rejections r1 --origin gp --reason quality_failed --limit 10 --offset 5",
        vec![(
            "GET /mining-arenas/r1/rejections?limit=10&offset=5&origin=gp&reason=quality_failed",
            json!({"total": 1, "items": [{"candidate_id": 42}]}),
        )],
    );
    assert_eq!(rejs["total"], 1);
    assert_eq!(rejs["items"][0]["candidate_id"], 42);

    let (rejs_lineage, _) = m.run(
        "mining-arena rejections r1 --proposal 12 --job 34",
        vec![(
            "GET /mining-arenas/r1/rejections?job_id=34&proposal_id=12",
            json!({"total": 1, "items": [{"candidate_id": 43, "job_id": 34, "proposal_id": 12}]}),
        )],
    );
    assert_eq!(rejs_lineage["items"][0]["job_id"], 34);
    assert_eq!(rejs_lineage["items"][0]["proposal_id"], 12);

    // mining-arena create, update (set & clear), archive, and factors
    let (created, c_bodies) = m.run(
        "mining-arena create --name cn_a_sector_size_2018_2024 --description strict --market cn_a --universe all-stock --benchmark 000300.SH --neutralize sector_size --exec-price open --min-list-days 60 --fee-bps 0 --start-date 2018-01-02 --end-date 2024-12-31 --max-turnover 0.6 --min-margin-bps 15 --min-rank-autocorr -0.1",
        vec![("POST /mining-arenas", json!({"id": 4, "name": "cn_a_sector_size_2018_2024"}))],
    );
    assert_eq!(created["id"], 4);
    assert_eq!(
        c_bodies[0],
        json!({
            "name": "cn_a_sector_size_2018_2024",
            "description": "strict",
            "market": "cn_a",
            "fee_bps": 0,
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "sector_size",
            "exec_price": "open",
            "start_date": "2018-01-02",
            "end_date": "2024-12-31",
            "max_two_sided_turnover": 0.6,
            "min_margin_bps": 15,
            "min_rank_autocorr_1d": -0.1,
        })
    );

    let (updated, u_bodies) = m.run(
        "mining-arena update 4 --description updated --clear-max-turnover --min-margin-bps 20 --clear-min-rank-autocorr",
        vec![("PUT /mining-arenas/4", json!({"arena": {"id": 4}}))],
    );
    assert_eq!(updated["arena"]["id"], 4);
    assert_eq!(
        u_bodies[0],
        json!({
            "description": "updated",
            "max_two_sided_turnover": null,
            "min_margin_bps": 20,
            "min_rank_autocorr_1d": null,
        })
    );

    let (cleared_margin, cm_bodies) = m.run(
        "mining-arena update 4 --clear-min-margin-bps",
        vec![("PUT /mining-arenas/4", json!({"arena": {"id": 4}}))],
    );
    assert_eq!(cleared_margin["arena"]["id"], 4);
    assert_eq!(cm_bodies[0], json!({"min_margin_bps": null}));

    let (archived, a_bodies) = m.run(
        "mining-arena archive 4",
        vec![(
            "PUT /mining-arenas/4",
            json!({"arena": {"id": 4, "status": "archived"}}),
        )],
    );
    assert_eq!(archived["arena"]["status"], "archived");
    assert_eq!(a_bodies[0], json!({"status": "archived"}));

    let (factors, _) = m.run(
        "mining-arena factors 4 --kind expr --status accepted --origin gp --q mom --sort fitness --order desc --limit 20 --offset 10",
        vec![(
            "GET /mining-arenas/4/factors?kind=expr&limit=20&offset=10&order=desc&origin=gp&q=mom&sort=fitness&status=accepted",
            json!({"total": 1, "accepted_count": 1, "rejected_count": 0, "items": [{"factor_id": 99}]}),
        )],
    );
    assert_eq!(factors["total"], 1);
    assert_eq!(factors["items"][0]["factor_id"], 99);

    let (arena_lineage, _) = m.run(
        "mining-arena factors 4 --proposal 12 --job 34",
        vec![(
            "GET /mining-arenas/4/factors?job_id=34&proposal_id=12",
            json!({"total": 1, "accepted_count": 1, "rejected_count": 0, "items": [{"factor_id": 100, "job_id": 34, "proposal_id": 12}]}),
        )],
    );
    assert_eq!(arena_lineage["items"][0]["proposal_id"], 12);

    let (factor_list_lineage, _) = m.run(
        "factor list --arena 4 --proposal 12 --job 34",
        vec![(
            "GET /factors?job_id=34&mining_arena_id=4&proposal_id=12",
            json!({"total": 1, "items": [{"factor": {"id": 100}, "job_id": 34, "proposal_id": 12}]}),
        )],
    );
    assert_eq!(factor_list_lineage["items"][0]["job_id"], 34);

    let (factor_list_global_proposal, _) = m.run(
        "factor list --proposal 12",
        vec![(
            "GET /factors?proposal_id=12",
            json!({"total": 1, "items": [{"factor": {"id": 100}, "job_id": 34, "proposal_id": 12}]}),
        )],
    );
    assert_eq!(factor_list_global_proposal["items"][0]["proposal_id"], 12);

    // Explicit --study cannot be silently dropped when combined with --arena / --proposal / --job.
    for bad in [
        "factor list --study s --arena 4",
        "factor list --study s --proposal 12",
        "factor list --study s --job 34",
    ] {
        let out = m.cli(bad).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{bad} must fail with exit 2");
        let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(parsed["error"]["code"], "invalid_argument");
        assert!(
            parsed["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("--study"),
            "{bad}: {parsed}"
        );
    }

    // Invalid NaN float is rejected locally by serde_json::Number parser.
    let (bad_num, _) = m.execute(
        m.cli("mining-arena create --name x --universe all-stock --benchmark 000300.SH --start-date 2020-01-02 --end-date 2024-12-31 --max-turnover NaN"),
        vec![],
        "secret",
        false,
    );
    assert!(bad_num.as_str().is_some(), "{bad_num}");

    // factor eval rejects mutually exclusive --arena and --segment locally
    let (err, _) = m.execute(
        m.cli("factor eval 1 --arena r1 --segment 1"),
        vec![],
        "secret",
        false,
    );
    assert!(
        err.as_str().unwrap().contains("mutually exclusive"),
        "{err}"
    );

    // mining-arena --help and create --help document research/admin for create, admin-only for update/archive, and no deletion
    let help = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args(["mining-arena", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8(help.stdout).unwrap();
    assert!(
        help_text.contains("Create a new mining arena (research / admin)"),
        "{help_text}"
    );
    assert!(
        help_text.contains(
            "Update an existing mining arena, including admission gates or status (admin-only)"
        ),
        "{help_text}"
    );
    assert!(
        help_text.contains("Archive an existing mining arena (admin-only)"),
        "{help_text}"
    );
    assert!(
        help_text.contains("PUT /api/mining-arenas/{target}")
            && help_text.contains("deletion")
            && help_text.contains("not supported"),
        "{help_text}"
    );

    let create_help = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args(["mining-arena", "create", "--help"])
        .output()
        .unwrap();
    assert!(create_help.status.success());
    let create_help_text = String::from_utf8(create_help.stdout).unwrap();
    assert!(
        create_help_text.contains("research")
            && create_help_text.contains("admin")
            && create_help_text.contains("PUT /api/mining-arenas/{target}")
            && create_help_text.contains("arena deletion is not supported"),
        "{create_help_text}"
    );
}

#[test]
fn combine_run_name_flag_forwarding_and_validation() {
    let m = Mock::new();
    let (_, b1) = m.run(
        "combine run --study s --factor-set 5 --name my_ridge_v1 --model-type ridge --no-wait",
        vec![(
            "POST /studies/s/combine-runs",
            json!({"id": 21, "task_id": 21, "status": "queued", "target_name": "my_ridge_v1"}),
        )],
    );
    assert_eq!(b1[0]["factor_set_id"], 5);
    assert_eq!(b1[0]["target_name"], "my_ridge_v1");
    assert!(b1[0]["combine_config"].get("target_name").is_none());
    assert_eq!(b1[0]["combine_config"]["linear"]["method"], "regularized");

    let (_, b2) = m.run(
        "combine run --study s --factor-set 5 --name my_eq_dry --model-type equal_rank --dry-run",
        vec![(
            "POST /studies/s/combine-runs/dry-run",
            json!({"valid": true, "resolved_config": {"linear": {"method": "equal_rank"}}}),
        )],
    );
    assert_eq!(b2[0]["target_name"], "my_eq_dry");
    assert_eq!(b2[0]["combine_config"]["linear"]["method"], "equal_rank");

    let mut trimmed_cmd = m.base_cli();
    trimmed_cmd.args([
        "--json",
        "combine",
        "run",
        "--study",
        "s",
        "--factor-set",
        "5",
        "--name",
        "  trimmed_combo  ",
        "--overrides",
        r#"{"target_name":null}"#,
        "--no-wait",
    ]);
    let (_, b3) = m.execute(
        trimmed_cmd,
        vec![(
            "POST /studies/s/combine-runs",
            json!({"id": 22, "task_id": 22, "status": "queued", "target_name": "trimmed_combo"}),
        )],
        "secret",
        true,
    );
    assert_eq!(b3[0]["target_name"], "trimmed_combo");

    let mut empty_cmd = m.base_cli();
    empty_cmd.args([
        "--json",
        "combine",
        "run",
        "--study",
        "s",
        "--factor-set",
        "5",
        "--name",
        "   ",
        "--no-wait",
    ]);
    let (err_empty, _) = m.execute(empty_cmd, vec![], "secret", false);
    assert!(
        err_empty.to_string().contains("--name cannot be empty"),
        "{err_empty}"
    );

    let mut conflict_cmd = m.base_cli();
    conflict_cmd.args([
        "--json",
        "combine",
        "run",
        "--study",
        "s",
        "--factor-set",
        "5",
        "--name",
        "foo",
        "--overrides",
        r#"{"target_name":"bar"}"#,
        "--no-wait",
    ]);
    let (err_conflict, _) = m.execute(conflict_cmd, vec![], "secret", false);
    assert!(
        err_conflict
            .to_string()
            .contains("cannot specify both --name and overrides.target_name"),
        "{err_conflict}"
    );
}

#[test]
fn cli_factor_field_group_list_show_and_factor_set_quotas() {
    let m = Mock::new();
    // 1. qsuite factor list --field-group intraday sends field_group=intraday.
    let mut list_cmd = m.base_cli();
    list_cmd.args([
        "--json",
        "factor",
        "list",
        "--market",
        "cn_a",
        "--field-group",
        "intraday",
    ]);
    let (out, _) = m.execute(
        list_cmd,
        vec![(
            "GET /factors?field_group=intraday&market=cn_a",
            json!({"items": [], "total": 0, "universes": [], "status_counts": {"total": 0, "draft": 0, "evaluated": 0, "accepted": 0, "rejected": 0}}),
        )],
        "secret",
        true,
    );
    assert_eq!(out["total"], 0);

    // 2. qsuite factor show returns factor.field_groups even when curation is null.
    let mut show_cmd = m.base_cli();
    show_cmd.args(["--json", "factor", "show", "42"]);
    let (shown, _) = m.execute(
        show_cmd,
        vec![(
            "GET /factors/42",
            json!({
                "curation": null,
                "factor": {"id": 42, "kind": "expr", "field_groups": ["ohlcv", "intraday"]}
            }),
        )],
        "secret",
        true,
    );
    assert!(shown["curation"].is_null());
    assert_eq!(
        shown["factor"]["field_groups"],
        json!(["ohlcv", "intraday"])
    );

    // 3. qsuite factor-set preview & create --spec pass include/exclude/field_group_quotas.
    let spec_json = r#"{"exclude_sources":["manual"],"max_discovery_end_date":"2024-12-31","max_factors":35,"include_field_groups":["intraday","ohlcv"],"field_group_quotas":{"intraday":{"min":10,"max_ratio":0.6}}}"#;
    let mut prev_cmd = m.base_cli();
    prev_cmd.args([
        "--json",
        "factor-set",
        "preview",
        "--study",
        "s",
        "--filter",
        spec_json,
    ]);
    let (prev_out, prev_bodies) = m.execute(
        prev_cmd,
        vec![(
            "POST /studies/s/factor-sets/preview",
            json!({"selected_count": 12, "field_group_counts": {"intraday": 10, "ohlcv": 12}, "items": []}),
        )],
        "secret",
        true,
    );
    assert_eq!(prev_out["field_group_counts"]["intraday"], 10);
    assert_eq!(
        prev_bodies[0]["field_group_quotas"]["intraday"]["min"],
        json!(10)
    );

    let mut create_cmd = m.base_cli();
    create_cmd.args([
        "--json",
        "factor-set",
        "create",
        "--study",
        "s",
        "--name",
        "quota_set",
        "--spec",
        spec_json,
    ]);
    let (created_out, create_bodies) = m.execute(
        create_cmd,
        vec![(
            "POST /studies/s/factor-sets",
            json!({"id": 7, "status": "ready", "factor_ids": [42], "field_group_counts": {"intraday": 1}, "quota_shortfalls": []}),
        )],
        "secret",
        true,
    );
    assert_eq!(created_out["id"], 7);
    assert_eq!(create_bodies[0]["spec"]["exact_orthogonal"], json!(true));
    assert_eq!(create_bodies[0]["spec"]["max_factors"], json!(35));
    assert_eq!(
        create_bodies[0]["spec"]["field_group_quotas"]["intraday"]["max_ratio"],
        json!(0.6)
    );
}

#[test]
fn cli_factor_list_server_filters_encoding_and_validation() {
    let m = Mock::new();
    let empty_page = json!({
        "items": [],
        "total": 0,
        "universes": [],
        "status_counts": {"total": 0, "draft": 0, "evaluated": 0, "accepted": 0, "rejected": 0}
    });

    // 1. Repeatable --exclude-source & --field-group (deduped) + --max-discovery-end-date + --filter.
    let mut cmd = m.base_cli();
    cmd.args([
        "--json",
        "factor",
        "list",
        "--market",
        "cn_a",
        "--exclude-source",
        "manual",
        "--exclude-source",
        "gp",
        "--exclude-source",
        "manual",
        "--field-group",
        "fundamental",
        "--field-group",
        "event",
        "--field-group",
        "fundamental",
        "--max-discovery-end-date",
        "2024-12-31",
        "--filter",
        r#"{"min_abs_rank_ic_5d":0.04}"#,
    ]);
    let (out, _) = m.execute(
        cmd,
        vec![(
            "GET /factors?exclude_source=manual%2Cgp&field_group=fundamental%2Cevent&filter=%7B%22min_abs_rank_ic_5d%22%3A0.04%7D&market=cn_a&max_discovery_end_date=2024-12-31",
            empty_page.clone(),
        )],
        "secret",
        true,
    );
    assert_eq!(out["total"], 0);

    // 2. Comma-separated values & combine source variant + study-scoped mode.
    let mut study_cmd = m.base_cli();
    study_cmd.args([
        "--json",
        "factor",
        "list",
        "--study",
        "s",
        "--exclude-source",
        "manual,combine",
        "--field-group",
        "ohlcv,intraday",
        "--max-discovery-end-date",
        "2024-06-30",
    ]);
    let (out2, _) = m.execute(
        study_cmd,
        vec![
            ("GET /studies/s", json!({"study": {"id": 9}})),
            (
                "GET /factors?exclude_source=manual%2Ccombine&field_group=ohlcv%2Cintraday&max_discovery_end_date=2024-06-30&study_id=9",
                empty_page,
            ),
        ],
        "secret",
        true,
    );
    assert_eq!(out2["total"], 0);

    // 3. CLI rejects empty --max-discovery-end-date and invalid enum values client-side.
    for bad_args in [
        vec![
            "factor",
            "list",
            "--market",
            "cn_a",
            "--max-discovery-end-date",
            "",
        ],
        vec![
            "factor",
            "list",
            "--market",
            "cn_a",
            "--max-discovery-end-date",
            "   ",
        ],
        vec![
            "factor",
            "list",
            "--market",
            "cn_a",
            "--exclude-source",
            "seed",
        ],
        vec![
            "factor",
            "list",
            "--market",
            "cn_a",
            "--field-group",
            "OHLCV",
        ],
    ] {
        let mut bad_cmd = m.base_cli();
        bad_cmd.args(&bad_args);
        let output = bad_cmd.output().unwrap();
        assert!(
            !output.status.success(),
            "expected failure for args {bad_args:?}"
        );
    }
}

#[test]
fn llm_mine_cli_commands() {
    let m = Mock::new();

    // models subcommand reads GET /api/capabilities and returns llm_mining.models (JSON & table)
    let cap_reply = json!({
        "llm_mining": {
            "models": [
                {
                    "id": 2,
                    "provider_id": "deepseek",
                    "provider_name": "DeepSeek 官方",
                    "api_model": "deepseek-reasoner",
                    "display_name": "DeepSeek Reasoner",
                    "is_default": true,
                    "requires_approval": true,
                    "supports_temperature": false,
                    "default_temperature": null,
                    "reasoning_efforts": ["low", "medium", "high"],
                    "default_reasoning_effort": "medium",
                    "default_batch_size": 8,
                    "currency": "CNY",
                    "reference_rates": {
                        "input_cache_hit_per_1m": "0.5",
                        "input_cache_miss_per_1m": "4",
                        "output_per_1m": "16"
                    }
                },
                {
                    "id": 3,
                    "provider_id": "codex",
                    "provider_name": "Codex",
                    "api_model": "gpt-5-codex",
                    "display_name": "GPT-5 Codex",
                    "is_default": false,
                    "requires_approval": false,
                    "supports_temperature": false,
                    "default_temperature": null,
                    "reasoning_efforts": ["medium", "high"],
                    "default_reasoning_effort": "medium",
                    "default_batch_size": 8,
                    "currency": "USD",
                    "reference_rates": {
                        "input_cache_hit_per_1m": "0",
                        "input_cache_miss_per_1m": "0",
                        "output_per_1m": "0"
                    }
                }
            ]
        }
    });
    let (models_json, _) = m.run(
        "llm-mine models",
        vec![("GET /capabilities", cap_reply.clone())],
    );
    assert_eq!(models_json[0]["id"], 2);
    assert_eq!(models_json[0]["api_model"], "deepseek-reasoner");
    assert_eq!(models_json[0]["requires_approval"], true);
    assert_eq!(models_json[1]["id"], 3);
    assert_eq!(models_json[1]["requires_approval"], false);

    // Table formatting without --json
    let run_models_table = |reply: Value| -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let body = reply.to_string();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(sock.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            assert!(line.starts_with("GET /api/capabilities"), "{line}");
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            write!(
                sock,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        let mut cmd = m.base_cli();
        cmd.args(["--url", &url, "--token", "secret", "llm-mine", "models"]);
        let out = cmd.output().unwrap();
        server.join().unwrap();
        assert!(
            out.status.success(),
            "stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    let tbl_text = run_models_table(cap_reply);
    assert!(tbl_text.contains("APPROVAL"), "{tbl_text}");
    assert!(tbl_text.contains("required"), "{tbl_text}");
    assert!(tbl_text.contains("auto"), "{tbl_text}");
    assert!(tbl_text.contains("DeepSeek Reasoner"), "{tbl_text}");
    assert!(tbl_text.contains("deepseek-reasoner"), "{tbl_text}");
    assert!(tbl_text.contains("low,medium,high"), "{tbl_text}");

    // Empty models table message
    let empty_text = run_models_table(json!({ "llm_mining": { "models": [] } }));
    assert!(
        empty_text.contains("No available LLM models configured"),
        "{empty_text}"
    );

    // --help assertions verify USD unit note and one-click approve help
    for (args, expected_substrings) in [
        (
            vec!["llm-mine", "propose", "--help"],
            vec![
                "--model-id",
                "--reasoning-effort",
                "--temperature",
                "--batch-size",
                "USD",
            ],
        ),
        (
            vec!["llm-mine", "approve", "--help"],
            vec!["Approve a pending proposal as-is", "--note"],
        ),
        (
            vec!["llm-mine", "models", "--help"],
            vec!["available for targeted mining proposals"],
        ),
    ] {
        let out = m.base_cli().args(&args).output().unwrap();
        assert!(out.status.success(), "{args:?}");
        let stdout = String::from_utf8_lossy(&out.stdout);
        for needle in expected_substrings {
            assert!(
                stdout.contains(needle),
                "{args:?} missing {needle:?}: {stdout}"
            );
        }
        if args[1] == "approve" {
            for removed in [
                "--model-id",
                "--batch-size",
                "--max-candidates",
                "--max-total-cost",
            ] {
                assert!(
                    !stdout.contains(removed),
                    "approve --help must not expose {removed}: {stdout}"
                );
            }
        }
    }

    // propose missing required --model-id rejected at CLI parse time (exit code 2)
    let missing_model = m
        .cli("llm-mine propose --arena r1 --topic missing_model")
        .output()
        .unwrap();
    assert_eq!(missing_model.status.code(), Some(2));

    // propose with full typed flags (exact decimal string preserved without f64 truncation)
    let (created, bodies) = m.run(
        "llm-mine propose --arena r1 --topic low_turnover_growth --model-id 2 --title t1 --prefer-groups fundamental,event --guidance focus_earnings --reasoning-effort high --temperature 0.4 --batch-size 6 --max-candidates 50 --max-rounds 6 --max-turnover 0.65 --max-ast-nodes 32 --max-ast-depth 6 --max-total-cost 5.00 --max-output-tokens 100000",
        vec![(
            "POST /mining-arenas/r1/llm-proposals",
            json!({"id": 11, "status": "pending", "max_candidates": 50}),
        )],
    );
    assert_eq!(created["id"], 11);
    assert_eq!(bodies[0]["topic"], "low_turnover_growth");
    assert_eq!(bodies[0]["title"], "t1");
    assert_eq!(
        bodies[0]["preferred_field_groups"],
        json!(["fundamental", "event"])
    );
    assert_eq!(bodies[0]["guidance_notes"], "focus_earnings");
    assert_eq!(bodies[0]["requested_model_id"], 2);
    assert_eq!(bodies[0]["reasoning_effort"], "high");
    assert_eq!(bodies[0]["temperature"], 0.4);
    assert_eq!(bodies[0]["batch_size"], 6);
    assert_eq!(bodies[0]["max_candidates"], 50);
    assert_eq!(bodies[0]["max_rounds"], 6);
    assert_eq!(bodies[0]["max_two_sided_turnover"], 0.65);
    assert_eq!(bodies[0]["max_ast_nodes"], 32);
    assert_eq!(bodies[0]["max_ast_depth"], 6);
    assert_eq!(bodies[0]["max_total_cost"], "5.00");
    assert_eq!(bodies[0]["max_total_output_tokens"], 100000);

    // High-precision decimal string must pass verbatim without binary64 rounding
    let (_, hp_bodies) = m.run(
        "llm-mine propose --arena r1 --topic precision --model-id 2 --max-total-cost 12.3456789012345678",
        vec![(
            "POST /mining-arenas/r1/llm-proposals",
            json!({"id": 19, "status": "pending"}),
        )],
    );
    assert_eq!(hp_bodies[0]["max_total_cost"], "12.3456789012345678");

    // Non-positive or malformed decimals rejected at CLI parse time
    for bad in ["0", "0.00", "-1.5", "NaN", "1e2", ".5", "5."] {
        let (err_cost, _) = m.execute(
            m.cli(&format!(
                "llm-mine propose --arena r1 --topic x --model-id 2 --max-total-cost {bad}"
            )),
            vec![],
            "secret",
            false,
        );
        assert!(
            !err_cost.to_string().is_empty(),
            "expected error for --max-total-cost {bad}"
        );
    }

    // NaN and overflowing float (1e999) rejected at CLI parse time (exit code 2, zero HTTP calls)
    for bad_float in ["NaN", "1e999", "-1e999"] {
        for flag in ["--max-turnover", "--temperature"] {
            let out = m
                .cli(&format!(
                    "llm-mine propose --arena r1 --topic x --model-id 2 {flag} {bad_float}"
                ))
                .output()
                .unwrap();
            assert_eq!(
                out.status.code(),
                Some(2),
                "expected clap exit code 2 for {flag} {bad_float}"
            );
        }
    }

    // Out-of-range --batch-size rejected at CLI parse time (exit code 2)
    for bad_bs in ["0", "129"] {
        let out = m
            .cli(&format!(
                "llm-mine propose --arena r1 --topic x --model-id 2 --batch-size {bad_bs}"
            ))
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
    }

    // list, show, cancel, approve (zero-override), reject
    let (listed, _) = m.run(
        "llm-mine list --status pending --arena r1 --limit 20",
        vec![(
            "GET /llm-proposals?arena=r1&limit=20&status=pending",
            json!([{"id": 11, "status": "pending"}]),
        )],
    );
    assert_eq!(listed[0]["id"], 11);

    let (shown, _) = m.run(
        "llm-mine show 11",
        vec![(
            "GET /llm-proposals/11",
            json!({"id": 11, "status": "pending"}),
        )],
    );
    assert_eq!(shown["id"], 11);

    // Approve with optional --note only; legacy override flags rejected by clap
    let (approved, approve_bodies) = m.run(
        "llm-mine approve 11 --note approved_ok",
        vec![(
            "POST /llm-proposals/11/approve",
            json!({"id": 11, "status": "approved", "job_id": 99}),
        )],
    );
    assert_eq!(approved["job_id"], 99);
    assert_eq!(approve_bodies[0], json!({"review_note": "approved_ok"}));

    let (approved_bare, bare_bodies) = m.run(
        "llm-mine approve 11",
        vec![(
            "POST /llm-proposals/11/approve",
            json!({"id": 11, "status": "approved", "job_id": 100}),
        )],
    );
    assert_eq!(approved_bare["job_id"], 100);
    assert_eq!(bare_bodies[0], json!({}));

    let bad_approve_flag = m.cli("llm-mine approve 11 --model-id 3").output().unwrap();
    assert_eq!(bad_approve_flag.status.code(), Some(2));

    let (rejected, reject_bodies) = m.run(
        "llm-mine reject 12 --note out_of_scope",
        vec![(
            "POST /llm-proposals/12/reject",
            json!({"id": 12, "status": "rejected"}),
        )],
    );
    assert_eq!(rejected["status"], "rejected");
    assert_eq!(reject_bodies[0]["review_note"], "out_of_scope");

    let (cancelled, _) = m.run(
        "llm-mine cancel 11",
        vec![(
            "POST /llm-proposals/11/cancel",
            json!({"id": 11, "status": "cancelled"}),
        )],
    );
    assert_eq!(cancelled["status"], "cancelled");

    // wait polls pending -> approved/running -> approved/completed
    let (waited, _) = m.run(
        "llm-mine wait 11",
        vec![
            ("GET /llm-proposals/11", json!({"id": 11, "status": "pending"})),
            (
                "GET /llm-proposals/11",
                json!({
                    "id": 11,
                    "status": "approved",
                    "job_progress": {"job_status": "running", "generated_candidates": 8, "accepted_count": 1}
                }),
            ),
            (
                "GET /llm-proposals/11",
                json!({
                    "id": 11,
                    "status": "approved",
                    "job_progress": {"job_status": "completed", "generated_candidates": 40, "accepted_count": 5}
                }),
            ),
        ],
    );
    assert_eq!(waited["job_progress"]["job_status"], "completed");

    // wait exits non-zero when rejected or cancelled
    let (err_rej, _) = m.execute(
        m.cli("llm-mine wait 12"),
        vec![(
            "GET /llm-proposals/12",
            json!({"id": 12, "status": "rejected", "review_note": "nope"}),
        )],
        "secret",
        false,
    );
    assert!(err_rej.to_string().contains("rejected"), "{err_rej}");

    let (err_can, _) = m.execute(
        m.cli("llm-mine wait 13"),
        vec![(
            "GET /llm-proposals/13",
            json!({"id": 13, "status": "cancelled"}),
        )],
        "secret",
        false,
    );
    assert!(err_can.to_string().contains("cancelled"), "{err_can}");

    // wait exits non-zero when approved job fails, including linked task_id in message and JSON
    let mut fail_cmd = m.base_cli();
    fail_cmd.args(["--json", "llm-mine", "wait", "14"]);
    let (err_job_fail, _) = m.execute(
        fail_cmd,
        vec![(
            "GET /llm-proposals/14",
            json!({
                "id": 14,
                "status": "approved",
                "job_id": 420,
                "task_id": "420",
                "job_progress": {"job_status": "failed"}
            }),
        )],
        "secret",
        false,
    );
    assert!(
        err_job_fail
            .as_str()
            .unwrap()
            .contains("mining job failed (task_id=420)"),
        "{err_job_fail}"
    );

    let mut can_cmd = m.base_cli();
    can_cmd.args(["--json", "llm-mine", "wait", "15"]);
    let (err_job_can, _) = m.execute(
        can_cmd,
        vec![(
            "GET /llm-proposals/15",
            json!({
                "id": 15,
                "status": "approved",
                "job_id": 421,
                "task_id": "421",
                "job_progress": {"job_status": "cancelled"}
            }),
        )],
        "secret",
        false,
    );
    assert!(
        err_job_can
            .as_str()
            .unwrap()
            .contains("mining job cancelled (task_id=421)"),
        "{err_job_can}"
    );

    let (err_unknown, _) = m.execute(
        m.cli("llm-mine wait 16"),
        vec![(
            "GET /llm-proposals/16",
            json!({"id": 16, "status": "mystery"}),
        )],
        "secret",
        false,
    );
    assert!(
        err_unknown.to_string().contains("unexpected status"),
        "{err_unknown}"
    );

    let mut timeout_cmd = m.base_cli();
    timeout_cmd.args([
        "--json",
        "--wait-timeout-secs",
        "1",
        "llm-mine",
        "wait",
        "17",
        "--interval",
        "1",
    ]);
    let (err_timeout, _) = m.execute(
        timeout_cmd,
        vec![(
            "GET /llm-proposals/17",
            json!({"id": 17, "status": "pending"}),
        )],
        "secret",
        false,
    );
    assert!(
        err_timeout.to_string().contains("wait timeout"),
        "{err_timeout}"
    );
}

#[test]
fn llm_mine_wait_retries_502_503_504_and_keeps_stdout_clean_json() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("client.toml"),
        format!("default_profile='p'\n[profiles.p]\nurl='{url}'\ntoken='secret'\n"),
    )
    .unwrap();
    let server = thread::spawn(move || {
        let respond = |mut sock: std::net::TcpStream, status: u16, body: &str| {
            let mut reader = BufReader::new(sock.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let _ = write!(
                sock,
                "HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            line
        };
        for status in [502u16, 503, 504] {
            let (sock, _) = listener.accept().unwrap();
            assert!(
                respond(
                    sock,
                    status,
                    r#"{"error":{"code":"transient","message":"retry"}}"#
                )
                .starts_with("GET /api/llm-proposals/88 ")
            );
        }
        let (sock, _) = listener.accept().unwrap();
        assert!(
            respond(
                sock,
                200,
                r#"{"id":88,"status":"approved","job_id":901,"task_id":"901","job_progress":{"job_status":"completed","generated_candidates":16,"accepted_count":3}}"#
            )
            .starts_with("GET /api/llm-proposals/88 ")
        );
    });
    let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .current_dir(dir.path())
        .env("QSUITE_CLIENT_CONFIG", dir.path().join("client.toml"))
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .args(["--json", "llm-mine", "wait", "88", "--interval", "1"])
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(parsed["id"], 88);
    assert_eq!(parsed["job_progress"]["job_status"], "completed");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("retry 1/10"), "{stderr}");
    assert!(stderr.contains("retry 3/10"), "{stderr}");

    // Verify raw JSON error envelope carries linked task_id on job failure.
    let fail_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fail_url = format!("http://{}", fail_listener.local_addr().unwrap());
    fs::write(
        dir.path().join("client.toml"),
        format!("default_profile='p'\n[profiles.p]\nurl='{fail_url}'\ntoken='secret'\n"),
    )
    .unwrap();
    let fail_server = thread::spawn(move || {
        let (mut sock, _) = fail_listener.accept().unwrap();
        let mut reader = BufReader::new(sock.try_clone().unwrap());
        let mut line = String::new();
        let _ = reader.read_line(&mut line);
        loop {
            let mut h = String::new();
            if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                break;
            }
        }
        let body = r#"{"id":89,"status":"approved","job_id":902,"task_id":"902","job_progress":{"job_status":"failed"}}"#;
        let _ = write!(
            sock,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
    });
    let fail_out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .current_dir(dir.path())
        .env("QSUITE_CLIENT_CONFIG", dir.path().join("client.toml"))
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .args(["--json", "llm-mine", "wait", "89", "--interval", "1"])
        .output()
        .unwrap();
    fail_server.join().unwrap();
    assert!(!fail_out.status.success());
    let fail_json: Value = serde_json::from_slice(&fail_out.stdout).unwrap();
    assert_eq!(fail_json["error"]["code"], "task_failed");
    assert_eq!(fail_json["error"]["task_id"], "902");
    assert!(
        fail_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("task_id=902"),
        "{fail_json}"
    );

    // Pre-approval rejected/cancelled proposals must NOT fabricate task_id from proposal_id.
    for (status, reply_body, expected_code) in [
        (
            "rejected",
            r#"{"id":90,"status":"rejected","review_note":"out of budget"}"#,
            "proposal_rejected",
        ),
        (
            "cancelled",
            r#"{"id":91,"status":"cancelled"}"#,
            "task_cancelled",
        ),
    ] {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let u = format!("http://{}", l.local_addr().unwrap());
        fs::write(
            dir.path().join("client.toml"),
            format!("default_profile='p'\n[profiles.p]\nurl='{u}'\ntoken='secret'\n"),
        )
        .unwrap();
        let body = reply_body.to_owned();
        let srv = thread::spawn(move || {
            let (mut sock, _) = l.accept().unwrap();
            let mut reader = BufReader::new(sock.try_clone().unwrap());
            let mut line = String::new();
            let _ = reader.read_line(&mut line);
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let _ = write!(
                sock,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
        });
        let pid_str = if status == "rejected" { "90" } else { "91" };
        let res = Command::new(env!("CARGO_BIN_EXE_qsuite"))
            .current_dir(dir.path())
            .env("QSUITE_CLIENT_CONFIG", dir.path().join("client.toml"))
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .args(["--json", "llm-mine", "wait", pid_str, "--interval", "1"])
            .output()
            .unwrap();
        srv.join().unwrap();
        assert!(!res.status.success());
        let env: Value = serde_json::from_slice(&res.stdout).unwrap();
        assert_eq!(env["error"]["code"], expected_code);
        assert!(
            env["error"].get("task_id").is_none() || env["error"]["task_id"].is_null(),
            "pre-approval {status} must omit task_id: {env}"
        );
        assert!(
            env["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&format!("proposal #{pid_str}")),
            "{env}"
        );
    }
}
