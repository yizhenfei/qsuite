use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;

fn serve_sequence(
    responses: Vec<(&'static str, u16, Value)>,
) -> (String, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        for (expected_prefix, status, body) in responses {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(
                req.starts_with(expected_prefix),
                "expected request starting with {expected_prefix:?}, got: {req:?}"
            );
            let reason = match status {
                200 => "OK",
                403 => "Forbidden",
                500 => "Internal Server Error",
                _ => "Error",
            };
            let payload = body.to_string();
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                payload.len(),
                payload
            );
            stream.write_all(resp.as_bytes()).unwrap();
            stream.flush().unwrap();
        }
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn tasks_wait_falls_back_to_task_summary_on_403_detail_route_for_research_role() {
    let (url, server) = serve_sequence(vec![
        (
            "GET /api/tasks/71 ",
            200,
            json!({
                "task_id": 71,
                "kind": "mining",
                "title": "exempt mining task",
                "status": "completed",
                "detail_route": "/api/jobs/71",
                "state_version": 3
            }),
        ),
        (
            "GET /api/jobs/71 ",
            403,
            json!({
                "error": {
                    "code": "forbidden_role",
                    "message": "role is not permitted to read this resource"
                }
            }),
        ),
    ]);

    let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args([
            "--url",
            &url,
            "--token",
            "research-tok",
            "--json",
            "tasks",
            "wait",
            "71",
        ])
        .output()
        .unwrap();
    server.join().unwrap();

    assert!(
        out.status.success(),
        "research tasks wait must exit 0 on 403 detail_route fallback; stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let json: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["task_id"], 71);
    assert_eq!(json["status"], "completed");
    assert_eq!(json["detail_route"], "/api/jobs/71");
}

#[test]
fn tasks_wait_returns_job_detail_for_admin_and_propagates_non_403_errors() {
    // Admin receives 200 on /api/jobs/72 and gets full job payload.
    let (url_ok, server_ok) = serve_sequence(vec![
        (
            "GET /api/tasks/72 ",
            200,
            json!({
                "task_id": 72,
                "kind": "mining",
                "status": "completed",
                "detail_route": "/api/jobs/72"
            }),
        ),
        (
            "GET /api/jobs/72 ",
            200,
            json!({
                "id": 72,
                "status": "completed",
                "total_cost": "1.25"
            }),
        ),
    ]);
    let out_ok = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args([
            "--url",
            &url_ok,
            "--token",
            "admin-tok",
            "--json",
            "tasks",
            "wait",
            "72",
        ])
        .output()
        .unwrap();
    server_ok.join().unwrap();
    assert!(out_ok.status.success());
    let json_ok: Value = serde_json::from_slice(&out_ok.stdout).unwrap();
    assert_eq!(json_ok["id"], 72);
    assert_eq!(json_ok["total_cost"], "1.25");

    // Non-403 error (e.g. 500) must still fail loudly.
    let (url_err, server_err) = serve_sequence(vec![
        (
            "GET /api/tasks/73 ",
            200,
            json!({
                "task_id": 73,
                "kind": "mining",
                "status": "completed",
                "detail_route": "/api/jobs/73"
            }),
        ),
        (
            "GET /api/jobs/73 ",
            500,
            json!({
                "error": {
                    "code": "internal_error",
                    "message": "boom"
                }
            }),
        ),
    ]);
    let out_err = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .args([
            "--url",
            &url_err,
            "--token",
            "research-tok",
            "--json",
            "tasks",
            "wait",
            "73",
        ])
        .output()
        .unwrap();
    server_err.join().unwrap();
    assert!(
        !out_err.status.success(),
        "500 detail fetch must not be swallowed"
    );
}

#[test]
fn tasks_wait_does_not_swallow_403_for_non_mining_or_mismatched_detail_routes() {
    let cases = [
        (
            "74",
            "combine",
            "/api/studies/s1/combine-runs/74",
            "GET /api/studies/s1/combine-runs/74 ",
        ),
        (
            "75",
            "backtest",
            "/api/studies/s1/backtests/75",
            "GET /api/studies/s1/backtests/75 ",
        ),
        (
            "76",
            "gp",
            "/api/mining-arenas/r1/gp-runs/76",
            "GET /api/mining-arenas/r1/gp-runs/76 ",
        ),
        ("77", "combine", "/api/jobs/77", "GET /api/jobs/77 "),
        ("78", "mining", "/api/jobs/999", "GET /api/jobs/999 "),
        (
            "79",
            "mining",
            "/api/studies/s1/factor-sets/79",
            "GET /api/studies/s1/factor-sets/79 ",
        ),
    ];
    for (task_id, kind, detail_route, expected_detail_req) in cases {
        let task_req: &'static str =
            Box::leak(format!("GET /api/tasks/{task_id} ").into_boxed_str());
        let (url, server) = serve_sequence(vec![
            (
                task_req,
                200,
                json!({
                    "task_id": task_id.parse::<i64>().unwrap(),
                    "kind": kind,
                    "status": "completed",
                    "detail_route": detail_route
                }),
            ),
            (
                expected_detail_req,
                403,
                json!({
                    "error": {
                        "code": "forbidden_role",
                        "message": "forbidden"
                    }
                }),
            ),
        ]);
        let out = Command::new(env!("CARGO_BIN_EXE_qsuite"))
            .args([
                "--url",
                &url,
                "--token",
                "research-tok",
                "--json",
                "tasks",
                "wait",
                task_id,
            ])
            .output()
            .unwrap();
        server.join().unwrap();
        assert!(
            !out.status.success(),
            "403 must fail loudly for kind={kind} detail_route={detail_route}; stdout={}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}
