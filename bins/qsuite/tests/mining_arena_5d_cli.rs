#[path = "mining_arena_5d_cli/period_gates.rs"]
mod period_gates;
#[path = "mining_arena_5d_cli/style_gate.rs"]
mod style_gate;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    thread,
};
use tempfile::TempDir;

struct MockServer {
    dir: TempDir,
    listener: TcpListener,
}

impl MockServer {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("client.toml"),
            format!("default_profile='prod'\n[profiles.prod]\nurl='{url}'\ntoken='secret'\n"),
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
            .args(["--poll-ms", "1"]);
        cmd
    }

    fn run_ok(&self, args: &[&str], expected_req: &str, reply: Value) -> (Value, Value) {
        let listener = self.listener.try_clone().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut cmd = self.base_cli();
        cmd.arg("--json").args(args);
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        let mut captured_body = Value::Null;
        loop {
            if started.elapsed().as_secs() > 20 {
                let _ = child.kill();
                panic!("timeout waiting for CLI request");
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
                    let mut reader = BufReader::new(&socket);
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    assert_eq!(
                        line.trim(),
                        format!("{} HTTP/1.1", expected_req.replace(" /", " /api/"))
                    );
                    let mut content_len = 0usize;
                    loop {
                        let mut hdr = String::new();
                        reader.read_line(&mut hdr).unwrap();
                        if hdr == "\r\n" {
                            break;
                        }
                        if let Some((k, v)) = hdr.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap();
                        }
                    }
                    if content_len > 0 {
                        let mut buf = vec![0u8; content_len];
                        reader.read_exact(&mut buf).unwrap();
                        captured_body = serde_json::from_slice(&buf).unwrap();
                    }
                    let body = reply.to_string();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    socket.write_all(resp.as_bytes()).unwrap();
                }
            }
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "CLI failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
        (parsed, captured_body)
    }
}

#[test]
fn mining_arena_5d_cli_create_update_help_and_invalid_horizon() {
    let mock = MockServer::new();

    // 1. --help documents annualized RankIC IR formula unambiguously.
    let help = mock
        .base_cli()
        .args(["mining-arena", "create", "--help"])
        .output()
        .unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(help_text.contains("--ic-horizon"), "{help_text}");
    assert!(help_text.contains("--min-rank-ic"), "{help_text}");
    assert!(help_text.contains("--min-rank-ic-ann-ir"), "{help_text}");
    assert!(
        help_text.contains("sqrt(242 / ic_horizon)"),
        "expected annualized ICIR formula in --help: {help_text}"
    );

    // 2. create with --ic-horizon 5d and Arena 5 calibrated parameters.
    let (_, req_5d) = mock.run_ok(
        &[
            "mining-arena",
            "create",
            "--name",
            "arena5",
            "--universe",
            "all-stock",
            "--benchmark",
            "000300.SH",
            "--start-date",
            "2019-01-02",
            "--end-date",
            "2022-12-30",
            "--fee-bps",
            "15.0",
            "--ic-horizon",
            "5d",
            "--max-turnover",
            "0.25",
            "--min-margin-bps",
            "15.0",
            "--min-rank-autocorr",
            "0.80",
            "--min-rank-ic",
            "0.009",
            "--min-rank-ic-ann-ir",
            "1.531",
        ],
        "POST /mining-arenas",
        json!({ "id": 5, "ic_horizon": 5 }),
    );
    assert_eq!(req_5d["ic_horizon"], 5);
    assert_eq!(req_5d["min_rank_ic"], 0.009);
    assert_eq!(req_5d["min_rank_ic_ann_ir"], 1.531);
    assert_eq!(req_5d["min_margin_bps"], 15.0);
    assert_eq!(req_5d["max_two_sided_turnover"], 0.25);
    assert_eq!(req_5d["min_rank_autocorr_1d"], 0.8);

    // 3. create also accepts numeric alias --ic-horizon 5.
    let (_, req_num) = mock.run_ok(
        &[
            "mining-arena",
            "create",
            "--name",
            "arena5_num",
            "--universe",
            "all-stock",
            "--benchmark",
            "000300.SH",
            "--start-date",
            "2019-01-02",
            "--end-date",
            "2022-12-30",
            "--ic-horizon",
            "5",
        ],
        "POST /mining-arenas",
        json!({ "id": 6, "ic_horizon": 5 }),
    );
    assert_eq!(req_num["ic_horizon"], 5);

    // 4. update with --ic-horizon 1d and --clear-min-rank-ic / --clear-min-rank-ic-ann-ir.
    let (_, req_upd) = mock.run_ok(
        &[
            "mining-arena",
            "update",
            "5",
            "--ic-horizon",
            "1d",
            "--clear-min-rank-ic",
            "--clear-min-rank-ic-ann-ir",
        ],
        "PUT /mining-arenas/5",
        json!({ "arena": { "id": 5, "ic_horizon": 1 } }),
    );
    assert_eq!(req_upd["ic_horizon"], 1);
    assert_eq!(req_upd["min_rank_ic"], Value::Null);
    assert_eq!(req_upd["min_rank_ic_ann_ir"], Value::Null);

    // 5. Invalid --ic-horizon 3d and conflicting --min-rank-ic + --clear-min-rank-ic exit non-zero.
    let bad_h = mock
        .base_cli()
        .args([
            "mining-arena",
            "create",
            "--name",
            "bad",
            "--universe",
            "all-stock",
            "--benchmark",
            "000300.SH",
            "--start-date",
            "2019-01-02",
            "--end-date",
            "2022-12-30",
            "--ic-horizon",
            "3d",
        ])
        .output()
        .unwrap();
    assert!(!bad_h.status.success());

    let conflict = mock
        .base_cli()
        .args([
            "mining-arena",
            "update",
            "5",
            "--min-rank-ic",
            "0.009",
            "--clear-min-rank-ic",
        ])
        .output()
        .unwrap();
    assert!(!conflict.status.success());
}
