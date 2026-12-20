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
        assert_eq!(out.status.success(), success, "{cmd:?} {err}");
        assert_eq!(replies.len(), 0, "{err}");
        (
            if success {
                serde_json::from_slice(&out.stdout).unwrap()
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
    let files = [
        "Cargo.toml",
        "src/lib.rs",
        "src/context.rs",
        "src/stats.rs",
        "src/types.rs",
        "src/ffi.rs",
        "src/tests.rs",
    ]
    .map(|path| {
        let mut content = fs::read_to_string(root.join(path)).unwrap();
        if path == "Cargo.toml" {
            let mut manifest: toml::Value = toml::from_str(&content).unwrap();
            let workspace: toml::Value =
                toml::from_str(include_str!("../../../Cargo.toml")).unwrap();
            for key in ["edition", "version", "license", "rust-version"] {
                manifest["package"][key] = workspace["workspace"]["package"][key].clone();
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
        "factor create a.toml --name a --study s --parent 1 --source llm",
        vec![("POST /factors", json!({"id":4}))],
    );
    assert_eq!(
        b[0],
        json!({"toml":"x","study":"s","parents":["1"],"source":"llm","name":"a"})
    );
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
fn backtest_cancel_and_poll_ready_paused() {
    let m = Mock::new();
    let (v, _) = m.run(
        "backtest cancel 77 --study s",
        vec![(
            "POST /studies/s/backtest-tasks/77/cancel",
            json!({"id":77,"status":"cancelling"}),
        )],
    );
    assert_eq!(v["status"], "cancelling");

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
        "backtest run --study s --strategy a --build-id 1 --factor signal=2 --param n=3 --wait --slippage-bps 15.5 --slippage-ticks 1 --risk-free-rate 0.02",
        vec![
            (
                "POST /studies/s/backtest-tasks",
                json!({"status":"queued","id":7}),
            ),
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
    assert_eq!(b[0]["request"]["risk_free_rate"], "0.02");
    assert_eq!(
        b[0]["request"]["factor_bindings"],
        json!([{"slot":"signal","factor_id":2}])
    );
    assert_eq!(v["summary"]["id"], 99);
    assert_eq!(v["id"], 99);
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
        "backtest run --study s --strategy a",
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
            "factor-set accept 1",
            "POST /studies/s/factor-sets/1/accept",
        ),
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
            "GET /studies/s/backtests?segment_seq=2",
        ),
        (
            "backtest compare 1 2 --legacy-array",
            "GET /studies/s/backtests/compare?ids=1,2",
        ),
        (
            "backtest trades 1 --side buy",
            "GET /studies/s/backtests/1/trades?side=buy",
        ),
        ("backtest logs 2", "GET /studies/s/backtest-tasks/2/logs"),
    ] {
        if cmd.starts_with("factor ") {
            m.run(cmd, vec![(route, json!({}))]);
        } else {
            m.run(&format!("{cmd} --study s"), vec![(route, json!({}))]);
        }
    }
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
    assert!(
        err.as_str()
            .unwrap()
            .contains("HTTP 401 expired: renew token")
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
