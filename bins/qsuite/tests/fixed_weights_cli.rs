use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    thread,
};
use tempfile::TempDir;

struct Mock {
    dir: TempDir,
    listener: TcpListener,
}

impl Mock {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("client.toml"),
            format!("default_profile='prod'\n[profiles.prod]\nurl='{url}/'\ntoken='secret'\n"),
        )
        .unwrap();
        Self { dir, listener }
    }

    fn base_cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_qsuite"));
        for k in ["PROFILE", "URL", "TOKEN", "STUDY"] {
            cmd.env_remove(format!("QSUITE_{k}"));
        }
        cmd.current_dir(self.dir.path())
            .env("QSUITE_CLIENT_CONFIG", self.dir.path().join("client.toml"))
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .args(["--poll-ms", "1", "--json"]);
        cmd
    }

    fn run_ok(&self, args: &[&str], replies: Vec<(&str, Value)>) -> (Value, Vec<Value>) {
        let listener = self.listener.try_clone().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut cmd = self.base_cli();
        cmd.args(args);
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut bodies = Vec::new();
        let started = std::time::Instant::now();
        let mut replies = replies.into_iter();
        loop {
            assert!(started.elapsed().as_secs() < 20, "timeout {args:?}");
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
                    let mut reader = BufReader::new(&socket);
                    let mut req_line = String::new();
                    reader.read_line(&mut req_line).unwrap();
                    let mut content_len = 0usize;
                    loop {
                        let mut hdr = String::new();
                        reader.read_line(&mut hdr).unwrap();
                        if hdr.trim().is_empty() {
                            break;
                        }
                        if let Some((k, v)) = hdr.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut raw_body = vec![0u8; content_len];
                    if content_len > 0 {
                        reader.read_exact(&mut raw_body).unwrap();
                        bodies.push(serde_json::from_slice(&raw_body).unwrap());
                    }
                    let (expected, reply) = replies
                        .next()
                        .unwrap_or_else(|| panic!("unexpected request: {req_line}"));
                    assert!(
                        req_line.starts_with(expected),
                        "expected {expected:?}, got {req_line:?}"
                    );
                    let payload = serde_json::to_vec(&reply).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload.len()
                    );
                    socket.write_all(resp.as_bytes()).unwrap();
                    socket.write_all(&payload).unwrap();
                }
            }
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "CLI failed for {args:?}: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(replies.next().is_none(), "unconsumed mock replies");
        (serde_json::from_slice(&out.stdout).unwrap(), bodies)
    }

    fn run_err(&self, args: &[&str], expected_substr: &str) {
        let mut cmd = self.base_cli();
        cmd.args(args);
        let out = cmd.output().unwrap();
        assert!(
            !out.status.success(),
            "expected CLI error for {args:?}, got success: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        let combined = format!("{stderr}\n{stdout}");
        assert!(
            combined.contains(expected_substr),
            "expected {expected_substr:?} in output for {args:?}, got: {combined}"
        );
    }
}

#[test]
fn combine_run_help_and_fixed_weights_flag_validation() {
    let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args(["combine", "run", "--help"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(
        help.contains("fixed_weights"),
        "help missing fixed_weights: {help}"
    );
    assert!(help.contains("--factors"), "help missing --factors: {help}");
    assert!(help.contains("--weights"), "help missing --weights: {help}");
    assert!(
        help.contains("--preprocess"),
        "help missing --preprocess: {help}"
    );
    assert!(
        help.contains("--missing-policy"),
        "help missing --missing-policy: {help}"
    );

    // --factor-set and --factors are mutually exclusive at clap parse time.
    let conflict = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args([
            "combine",
            "run",
            "--factor-set",
            "1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
        ])
        .output()
        .unwrap();
    assert!(!conflict.status.success());

    // --weights requires --factors.
    let weights_only = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args(["combine", "run", "--weights", "0.5,0.5"])
        .output()
        .unwrap();
    assert!(!weights_only.status.success());
}

#[test]
fn combine_run_fixed_weights_payload_construction_and_all_error_branches() {
    let mock = Mock::new();

    // 1. Happy path: --factors + --weights + --preprocess + --missing-policy + --dry-run
    let (_, bodies) = mock.run_ok(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.7,0.3",
            "--preprocess",
            "cs_rank",
            "--missing-policy",
            "renormalize",
            "--dry-run",
        ],
        vec![(
            "POST /api/studies/s1/combine-runs/dry-run ",
            json!({"valid": true}),
        )],
    );
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0]["input_factor_ids"], json!([10, 20]));
    assert_eq!(bodies[0]["combine_config"]["preprocess"], "cs_rank");
    assert_eq!(
        bodies[0]["combine_config"]["linear"]["method"],
        "fixed_weights"
    );
    assert_eq!(
        bodies[0]["combine_config"]["linear"]["missing_policy"],
        "renormalize"
    );
    assert_eq!(bodies[0]["combine_config"]["linear"]["weights"]["10"], 0.7);
    assert_eq!(bodies[0]["combine_config"]["linear"]["weights"]["20"], 0.3);

    // 2. Happy path: --overrides '{"linear":null}' normalizes null linear to object.
    let (_, bodies) = mock.run_ok(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--overrides",
            r#"{"linear":null}"#,
            "--dry-run",
        ],
        vec![(
            "POST /api/studies/s1/combine-runs/dry-run ",
            json!({"valid": true}),
        )],
    );
    assert_eq!(
        bodies[0]["combine_config"]["linear"]["method"],
        "fixed_weights"
    );

    // 3. Happy path: fixed_weights via --overrides without --factors, submitted with --no-wait.
    let (_, bodies) = mock.run_ok(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--overrides",
            r#"{"linear":{"method":"fixed_weights","weights":{"10":0.6,"20":0.4}}}"#,
            "--no-wait",
        ],
        vec![(
            "POST /api/studies/s1/combine-runs ",
            json!({"id": 7, "task_id": 7, "status": "queued"}),
        )],
    );
    assert_eq!(
        bodies[0]["combine_config"]["linear"]["method"],
        "fixed_weights"
    );

    // 4. Exhaustive CLI validation error branches in research.rs:1755-1904.
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--model-type",
            "ridge",
        ],
        "--factors is only valid with --model-type fixed_weights",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--model-type",
            "fixed_weights",
            "--factor-set",
            "1",
        ],
        "--factor-set cannot be used with fixed_weights",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10",
            "--weights",
            "1.0",
        ],
        "--factors requires at least 2 factor IDs",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "1.0",
        ],
        "--weights length (1) must equal --factors length (2)",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "0,20",
            "--weights",
            "0.5,0.5",
        ],
        "--factors must contain only positive factor IDs",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,10",
            "--weights",
            "0.5,0.5",
        ],
        "duplicate factor id 10",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.0,0.5",
        ],
        "weight for factor #10 must be finite and positive",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--overrides",
            r#"{"input_factor_ids":[10,20]}"#,
        ],
        "cannot specify both --factors and overrides.input_factor_ids",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--overrides",
            r#"{"linear":{"weights":{"10":0.5,"20":0.5}}}"#,
        ],
        "cannot specify both --weights and overrides.linear.weights",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--overrides",
            r#"{"linear":123}"#,
        ],
        "combine_config.linear must be an object",
    );
    mock.run_err(
        &["combine", "run", "--study", "s1", "--model-type", "ridge"],
        "--factor-set is required unless using --model-type fixed_weights",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--preprocess",
            "cs_rank",
            "--overrides",
            r#"{"preprocess":"cs_zscore"}"#,
        ],
        "cannot specify both --preprocess and overrides.preprocess",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factor-set",
            "1",
            "--model-type",
            "ridge",
            "--missing-policy",
            "renormalize",
        ],
        "--missing-policy is only valid with --model-type fixed_weights",
    );
    mock.run_err(
        &[
            "combine",
            "run",
            "--study",
            "s1",
            "--factors",
            "10,20",
            "--weights",
            "0.5,0.5",
            "--missing-policy",
            "renormalize",
            "--overrides",
            r#"{"linear":{"missing_policy":"zero_fill"}}"#,
        ],
        "cannot specify both --missing-policy and overrides.linear.missing_policy",
    );
}
