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

    fn run_sequence(
        &self,
        args: &[&str],
        expectations: Vec<(&str, u16, Value)>,
    ) -> (Value, Vec<Value>) {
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
        let mut bodies = Vec::new();
        let mut idx = 0usize;
        loop {
            if started.elapsed().as_secs() > 20 {
                let _ = child.kill();
                panic!("timeout waiting for CLI request #{idx}");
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
                    let (expected_req, status, reply) = &expectations[idx];
                    idx += 1;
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
                    let mut body_val = Value::Null;
                    if content_len > 0 {
                        let mut buf = vec![0u8; content_len];
                        reader.read_exact(&mut buf).unwrap();
                        body_val = serde_json::from_slice(&buf).unwrap();
                    }
                    bodies.push(body_val);
                    let body = reply.to_string();
                    let reason = match *status {
                        200 => "OK",
                        202 => "Accepted",
                        _ => "Status",
                    };
                    let resp = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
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
            "CLI failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(idx, expectations.len(), "not all expected HTTP calls fired");
        let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
        (parsed, bodies)
    }
}

fn sample_run(status: &str, phase: &str) -> Value {
    json!({
        "run_id": 77,
        "task_id": 77,
        "arena_id": 5,
        "ic_horizon": 5,
        "status": status,
        "phase": phase,
        "options": {
            "kinds": ["expr"],
            "exclude_sources": ["manual"],
            "exclude_field_groups": ["ownership"],
            "recheck_rejected": false,
            "record_rejections": true
        },
        "total_candidates": 4,
        "firewall_blocked_count": 1,
        "skipped_existing_count": 1,
        "eval_cache_hit_count": 1,
        "evaluated_count": 1,
        "eval_failed_count": 0,
        "quality_failed_count": 0,
        "corr_rejected_count": 0,
        "accepted_count": 2,
        "error_message": null,
        "created_at": "2026-01-01T00:00:00Z",
        "started_at": null,
        "updated_at": "2026-01-01T00:00:01Z",
        "finished_at": null
    })
}

#[test]
fn mining_arena_import_cli_dry_run_no_wait_wait_and_subcommands() {
    let server = MockServer::new();

    // 1. --dry-run with all filter flags.
    let (out, bodies) = server.run_sequence(
        &[
            "mining-arena",
            "import",
            "5",
            "--source-arena",
            "1",
            "--source-arena",
            "2",
            "--source-study",
            "s1",
            "--factors",
            "10,11",
            "--kinds",
            "expr",
            "--exclude-sources",
            "manual",
            "--exclude-groups",
            "ownership,etf",
            "--max-discovery-end-date",
            "2023-12-31",
            "--max-abs-rank-corr",
            "0.6",
            "--recheck-rejected",
            "--no-record-rejections",
            "--dry-run",
        ],
        vec![(
            "POST /mining-arenas/5/imports",
            200,
            json!({
                "dry_run": true,
                "arena_id": 5,
                "arena_name": "a5",
                "market": "cn_a",
                "ic_horizon": 5,
                "watermark_cutoff": "2023-12-31",
                "total_candidates": 2,
                "firewall_blocked_count": 0,
                "skipped_existing_count": 0,
                "eval_cache_hit_count": 1,
                "to_evaluate_count": 1
            }),
        )],
    );
    assert_eq!(out["dry_run"], true);
    assert_eq!(
        bodies[0],
        json!({
            "dry_run": true,
            "source_arena_ids": ["1", "2"],
            "source_study_id": "s1",
            "factor_ids": [10, 11],
            "kinds": ["expr"],
            "exclude_sources": ["manual"],
            "exclude_field_groups": ["ownership", "etf"],
            "max_discovery_end_date": "2023-12-31",
            "recheck_rejected": true,
            "record_rejections": false,
            "max_abs_rank_corr": 0.6
        })
    );

    // 2. --no-wait returns 202 run directly.
    let (out, bodies) = server.run_sequence(
        &["mining-arena", "import", "5", "--no-wait"],
        vec![(
            "POST /mining-arenas/5/imports",
            202,
            sample_run("queued", "queued"),
        )],
    );
    assert_eq!(out["run_id"], 77);
    assert_eq!(bodies[0]["dry_run"], false);

    // 3. --wait polls /api/tasks/77 until completed and fetches detail.
    let (out, _) = server.run_sequence(
        &["mining-arena", "import", "5", "--wait"],
        vec![
            (
                "POST /mining-arenas/5/imports",
                202,
                sample_run("queued", "queued"),
            ),
            (
                "GET /tasks/77",
                200,
                json!({
                    "task_id": 77,
                    "kind": "arena_import",
                    "status": "running",
                    "stage": "evaluating",
                    "progress_done": 1,
                    "progress_total": 4,
                    "progress_unit": "因子",
                    "state_version": 2,
                    "run_epoch": 1,
                    "priority": 100
                }),
            ),
            (
                "GET /tasks/77",
                200,
                json!({
                    "task_id": 77,
                    "kind": "arena_import",
                    "status": "completed",
                    "stage": "completed",
                    "progress_done": 4,
                    "progress_total": 4,
                    "progress_unit": "因子",
                    "state_version": 3,
                    "run_epoch": 1,
                    "priority": 100
                }),
            ),
            (
                "GET /mining-arenas/5/imports/77",
                200,
                json!({
                    "run": sample_run("completed", "completed"),
                    "items": [],
                    "items_total": 0,
                    "items_limit": 50,
                    "items_offset": 0
                }),
            ),
        ],
    );
    assert_eq!(out["run"]["status"], "completed");

    // 4. imports / import-show / import-cancel.
    let (out, _) = server.run_sequence(
        &[
            "mining-arena",
            "imports",
            "5",
            "--limit",
            "20",
            "--offset",
            "5",
        ],
        vec![(
            "GET /mining-arenas/5/imports?limit=20&offset=5",
            200,
            json!({"items": [sample_run("completed", "completed")], "total": 1}),
        )],
    );
    assert_eq!(out["total"], 1);

    let (out, _) = server.run_sequence(
        &[
            "mining-arena",
            "import-show",
            "5",
            "77",
            "--outcome",
            "accepted",
            "--items-limit",
            "10",
            "--items-offset",
            "2",
        ],
        vec![(
            "GET /mining-arenas/5/imports/77?items_limit=10&items_offset=2&outcome=accepted",
            200,
            json!({
                "run": sample_run("completed", "completed"),
                "items": [],
                "items_total": 0,
                "items_limit": 10,
                "items_offset": 2
            }),
        )],
    );
    assert_eq!(out["items_limit"], 10);

    let (out, _) = server.run_sequence(
        &["mining-arena", "import-cancel", "5", "77"],
        vec![(
            "POST /mining-arenas/5/imports/77/cancel",
            200,
            sample_run("cancelled", "cancelled"),
        )],
    );
    assert_eq!(out["status"], "cancelled");

    // 5. factors --origin import & rejections --origin import.
    let (out, _) = server.run_sequence(
        &["mining-arena", "factors", "5", "--origin", "import"],
        vec![(
            "GET /mining-arenas/5/factors?origin=import",
            200,
            json!({"items": [], "total": 0}),
        )],
    );
    assert_eq!(out["total"], 0);

    let (out, _) = server.run_sequence(
        &["mining-arena", "rejections", "5", "--origin", "import"],
        vec![(
            "GET /mining-arenas/5/rejections?origin=import",
            200,
            json!({"items": [], "total": 0}),
        )],
    );
    assert_eq!(out["total"], 0);
}
