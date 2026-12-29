#[path = "llm_mine_guards/style_limits.rs"]
mod style_limits;

use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    thread,
};
use tempfile::TempDir;

fn spawn_capture_server(response_body: Value) -> (String, thread::JoinHandle<(String, Value)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut req_line = String::new();
        reader.read_line(&mut req_line).unwrap();
        let mut content_len = 0usize;
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).unwrap();
            if header.trim().is_empty() {
                break;
            }
            if let Some((k, v)) = header.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-length")
            {
                content_len = v.trim().parse().unwrap_or(0);
            }
        }
        let mut buf = vec![0u8; content_len];
        reader.read_exact(&mut buf).unwrap();
        let parsed: Value = serde_json::from_slice(&buf).unwrap();
        let body_str = response_body.to_string();
        let reply = format!(
            "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body_str.len(),
            body_str
        );
        stream.write_all(reply.as_bytes()).unwrap();
        stream.flush().unwrap();
        (req_line, parsed)
    });
    (url, handle)
}

fn cli_cmd(dir: &TempDir, url: &str) -> Command {
    let cfg = dir.path().join("client.toml");
    fs::write(
        &cfg,
        format!("default_profile='prod'\n[profiles.prod]\nurl='{url}'\ntoken='secret'\n"),
    )
    .unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_qsuite"));
    for k in ["PROFILE", "URL", "TOKEN", "STUDY"] {
        cmd.env_remove(format!("QSUITE_{k}"));
    }
    cmd.current_dir(dir.path())
        .env("QSUITE_CLIENT_CONFIG", cfg)
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .arg("--json");
    cmd
}

#[test]
fn llm_mine_propose_serializes_hard_guard_flags_including_negative_corr_floors() {
    let dir = TempDir::new().unwrap();
    let (url, server) = spawn_capture_server(json!({ "id": 101, "status": "pending" }));
    let out = cli_cmd(&dir, &url)
        .args([
            "llm-mine",
            "propose",
            "--arena",
            "stock_arena",
            "--topic",
            "pure price volume",
            "--model-id",
            "2",
            "--prefer-groups",
            "ohlcv",
            "--exclude-groups",
            "fundamental,ownership",
            "--no-auto-flip",
            "--min-corr-vol",
            "-0.15",
            "--min-corr-size",
            "-0.25",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (req_line, body) = server.join().unwrap();
    assert!(
        req_line.starts_with("POST /api/mining-arenas/stock_arena/llm-proposals "),
        "{req_line}"
    );
    assert_eq!(body["preferred_field_groups"], json!(["ohlcv"]));
    assert_eq!(
        body["excluded_field_groups"],
        json!(["fundamental", "ownership"])
    );
    assert_eq!(body["auto_flip_sign"], json!(false));
    assert_eq!(body["min_corr_vol"], json!(-0.15));
    assert_eq!(body["min_corr_size"], json!(-0.25));

    // Omitting guard flags omits them cleanly from JSON body.
    let (url2, server2) = spawn_capture_server(json!({ "id": 102, "status": "pending" }));
    let out2 = cli_cmd(&dir, &url2)
        .args([
            "llm-mine",
            "propose",
            "--arena",
            "stock_arena",
            "--topic",
            "baseline",
            "--model-id",
            "2",
        ])
        .output()
        .unwrap();
    assert!(out2.status.success());
    let (_, body2) = server2.join().unwrap();
    let obj2 = body2.as_object().unwrap();
    assert!(!obj2.contains_key("excluded_field_groups"));
    assert!(!obj2.contains_key("auto_flip_sign"));
    assert!(!obj2.contains_key("min_corr_vol"));
    assert!(!obj2.contains_key("min_corr_size"));

    // Non-finite numbers are rejected locally by clap before any HTTP request.
    let bad = cli_cmd(&dir, "http://127.0.0.1:1")
        .args([
            "llm-mine",
            "propose",
            "--arena",
            "stock_arena",
            "--topic",
            "bad",
            "--model-id",
            "2",
            "--min-corr-vol",
            "NaN",
        ])
        .output()
        .unwrap();
    assert!(!bad.status.success());

    // Explicit blank / delimiter-only / trailing-empty --exclude-groups and --prefer-groups MUST
    // fail locally with non-zero exit before sending any HTTP request (never silently omitted).
    for (flag, value) in [
        ("--exclude-groups", " "),
        ("--exclude-groups", ",,"),
        ("--exclude-groups", ""),
        ("--exclude-groups", "fundamental,"),
        ("--exclude-groups", "fundamental, ,ownership"),
        ("--prefer-groups", " "),
        ("--prefer-groups", ",,"),
        ("--prefer-groups", ""),
    ] {
        let out = cli_cmd(&dir, "http://127.0.0.1:1")
            .args([
                "llm-mine",
                "propose",
                "--arena",
                "stock_arena",
                "--topic",
                "explicit blank groups",
                "--model-id",
                "2",
                flag,
                value,
            ])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "expected non-zero exit for {flag} {value:?}, stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stdout.contains(flag) || stderr.contains(flag),
            "expected error output to mention {flag} for {value:?}, stdout={stdout} stderr={stderr}"
        );
    }
}
