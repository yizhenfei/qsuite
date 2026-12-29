//! CLI regression tests for `qsuite gp start --field-groups` blank-entry validation and
//! canonical/legacy alias forwarding.
#[path = "gp_field_groups_cli/style_gate.rs"]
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
            format!("default_profile='prod'\n[profiles.prod]\nurl='{url}/'\ntoken='secret'\n"),
        )
        .unwrap();
        Self { dir, listener }
    }

    fn base_cmd(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_qsuite"));
        for k in ["PROFILE", "URL", "TOKEN", "STUDY"] {
            cmd.env_remove(format!("QSUITE_{k}"));
        }
        cmd.current_dir(self.dir.path())
            .env("QSUITE_CLIENT_CONFIG", self.dir.path().join("client.toml"))
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .args(["--json", "--poll-ms", "1"]);
        cmd
    }

    fn post_once(&self, args: &[&str], reply: Value) -> (i32, Value, Option<Value>) {
        let listener = self.listener.try_clone().unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut cmd = self.base_cmd();
        cmd.args(args);
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut captured_body = None;
        let started = std::time::Instant::now();
        loop {
            if started.elapsed().as_secs() > 15 {
                let _ = child.kill();
                panic!("timeout waiting for qsuite CLI");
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
                    let mut req_line = String::new();
                    reader.read_line(&mut req_line).unwrap();
                    assert_eq!(
                        req_line.trim(),
                        "POST /api/mining-arenas/1/gp-runs HTTP/1.1"
                    );
                    let mut content_len = 0usize;
                    loop {
                        let mut line = String::new();
                        reader.read_line(&mut line).unwrap();
                        if line == "\r\n" {
                            break;
                        }
                        if let Some(v) = line.to_lowercase().strip_prefix("content-length: ") {
                            content_len = v.trim().parse().unwrap();
                        }
                    }
                    let mut buf = vec![0u8; content_len];
                    reader.read_exact(&mut buf).unwrap();
                    captured_body = Some(serde_json::from_slice(&buf).unwrap());
                    let body = serde_json::to_vec(&reply).unwrap();
                    write!(
                        socket,
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .unwrap();
                    socket.write_all(&body).unwrap();
                    socket.flush().unwrap();
                }
            }
        }
        let out = child.wait_with_output().unwrap();
        let code = out.status.code().unwrap_or(-1);
        let stdout_val: Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|_| serde_json::from_slice(&out.stderr).unwrap_or(Value::Null));
        (code, stdout_val, captured_body)
    }
}

#[test]
fn gp_start_field_groups_rejects_blank_entries_with_exit_code_2_and_accepts_valid_lists() {
    let mock = MockServer::new();

    // Blank middle, empty, trailing, and leading entries must ALL fail locally with exit code 2
    // (sending zero HTTP requests to the server).
    for invalid in ["ohlcv, ,fundamental", "", "   ", "ohlcv,", ",ohlcv"] {
        let out = mock
            .base_cmd()
            .args(["gp", "start", "--arena", "1", "--field-groups", invalid])
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit code 2 for --field-groups {invalid:?}, stdout={}, stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr),
        );
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            combined.contains("--field-groups"),
            "error output should mention --field-groups for {invalid:?}: {combined}"
        );
    }

    // Valid canonical comma-separated list forwards cleanly with exit code 0.
    let (code_canon, _, body_canon) = mock.post_once(
        &[
            "gp",
            "start",
            "--arena",
            "1",
            "--field-groups",
            "ohlcv, fundamental",
        ],
        json!({ "task_id": 101, "status": "queued" }),
    );
    assert_eq!(code_canon, 0);
    assert_eq!(
        body_canon.unwrap()["config"]["space"]["field_groups"],
        json!(["ohlcv", "fundamental"])
    );

    // Valid legacy alias list remains 100% backward compatible.
    let (code_legacy, _, body_legacy) = mock.post_once(
        &[
            "gp",
            "start",
            "--arena",
            "1",
            "--field-groups",
            "price_volume,financial_report",
        ],
        json!({ "task_id": 102, "status": "queued" }),
    );
    assert_eq!(code_legacy, 0);
    assert_eq!(
        body_legacy.unwrap()["config"]["space"]["field_groups"],
        json!(["price_volume", "financial_report"])
    );
}
