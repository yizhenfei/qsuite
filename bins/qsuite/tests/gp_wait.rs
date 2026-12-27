use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const START: &str = "gp start --arena a+b";
const WAIT: &str = "gp start --arena a+b --wait";
const POST: &str = "POST /api/mining-arenas/a%2Bb/gp-runs";
const GET: &str = "GET /api/mining-arenas/a%2Bb/gp-runs/4";
type Reply = (&'static str, u16, Value);

fn submitted() -> Reply {
    (POST, 202, json!({"task_id":4,"status":"queued"}))
}

fn detail(run: Value) -> Reply {
    (GET, 200, json!({"run":run,"generations":[],"elites":[]}))
}

// Check every request, including any unexpected resubmission. Stop accepting
// when the CLI exits so a premature wait failure cannot hang the test.
fn execute(args: &str, replies: Vec<Reply>, exit: i32) -> (Value, String) {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_qsuite"))
        .current_dir(dir.path())
        .env("QSUITE_CLIENT_CONFIG", dir.path().join("client.toml"))
        .env_remove("QSUITE_PROFILE")
        .env_remove("QSUITE_TOKEN")
        .env_remove("QSUITE_STUDY")
        .env(
            "QSUITE_URL",
            format!("http://{}", listener.local_addr().unwrap()),
        )
        .env("NO_PROXY", "*")
        .env("no_proxy", "*")
        .args(["--json", "--poll-ms", "1"])
        .args(args.split_whitespace())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    let mut replies = replies.into_iter();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > Duration::from_secs(15) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("timed out running {args}");
        }
        let mut socket = match listener.accept() {
            Ok((socket, _)) => socket,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(2));
                continue;
            }
            Err(e) => panic!("{e}"),
        };
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(&socket);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let (request, status, body) = replies
            .next()
            .unwrap_or_else(|| panic!("unexpected {line}"));
        assert_eq!(line.trim(), format!("{request} HTTP/1.1"));
        let mut len = 0;
        for header in reader.by_ref().lines() {
            let header = header.unwrap();
            if header.is_empty() {
                break;
            }
            if let Some(n) = header.to_ascii_lowercase().strip_prefix("content-length: ") {
                len = n.parse().unwrap();
            }
        }
        let mut payload = vec![0; len];
        reader.read_exact(&mut payload).unwrap();
        if request == POST {
            assert_eq!(
                serde_json::from_slice::<Value>(&payload).unwrap(),
                json!({"config":{}})
            );
        }
        let body = body.to_string();
        write!(socket, "HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    assert_eq!(replies.len(), 0, "{output:?}");
    let stdout = serde_json::from_slice(&output.stdout).unwrap();
    (stdout, String::from_utf8(output.stderr).unwrap())
}

#[test]
fn gp_start_returns_the_submission_by_default_and_the_final_run_on_wait() {
    let (receipt, _) = execute(START, vec![submitted()], 0);
    assert_eq!(receipt, submitted().2);

    let done = json!({"task_id":4,"status":"completed","total_accepted":1,"progress_done":2});
    let (result, stderr) = execute(
        WAIT,
        vec![
            submitted(),
            detail(json!({"task_id":4,"status":"running","progress_done":1})),
            (GET, 503, json!({"error":{"message":"busy"}})),
            detail(done.clone()),
        ],
        0,
    );
    assert_eq!(result, done);
    assert!(stderr.contains("[task 4] poll error"));
    let (shown, _) = execute("gp show 4 --arena a+b", vec![detail(done.clone())], 0);
    assert_eq!(shown, detail(done).2);
}

#[test]
fn gp_wait_reports_terminal_errors_from_the_run() {
    for (status, code, message) in [
        ("failed", "task_failed", "solver failed"),
        ("cancelled", "task_cancelled", "cancelled"),
        ("paused", "task_paused", "paused"),
    ] {
        let (result, _) = execute(
            WAIT,
            vec![
                submitted(),
                detail(json!({"task_id":4,"status":status,"error_message":"solver failed"})),
            ],
            1,
        );
        let error = &result["error"];
        assert_eq!(error["code"], code);
        assert_eq!(error["task_id"], "4");
        assert_eq!(error["task_status"], status);
        assert!(error["message"].as_str().unwrap().contains(message));
    }
}

#[test]
fn gp_wait_requires_the_submitted_task_id_before_polling() {
    for run in [
        json!({"id":4,"status":"queued"}),
        json!({"task_id":0,"status":"queued"}),
    ] {
        let (result, _) = execute(WAIT, vec![(POST, 202, run)], 1);
        assert_eq!(result["error"]["code"], "invalid_response");
        assert!(result["error"].get("task_id").is_none());
    }
}

#[test]
fn gp_wait_rejects_missing_or_unrelated_runs_and_unknown_status() {
    for response in [
        (GET, 200, json!({"status":"completed","task_id":4})),
        detail(json!({"task_id":5,"status":"completed"})),
        detail(json!({"status":"completed"})),
        detail(json!({"task_id":4})),
        detail(json!({"task_id":4,"status":"unknown"})),
    ] {
        let (result, _) = execute(WAIT, vec![submitted(), response], 1);
        assert_eq!(result["error"]["code"], "invalid_response");
        assert_eq!(result["error"]["task_id"], "4");
    }
}

#[test]
fn gp_wait_preserves_http_errors_and_does_not_retry_submission() {
    let (result, _) = execute(
        WAIT,
        vec![(POST, 502, json!({"error":{"code":"gateway"}}))],
        1,
    );
    assert_eq!(result["error"]["status"], 502);
    assert_eq!(result["error"]["code"], "gateway");
    assert!(result["error"].get("task_id").is_none());

    let (result, _) = execute(
        WAIT,
        vec![
            submitted(),
            (
                GET,
                403,
                json!({"error":{"code":"forbidden_role","message":"denied"}}),
            ),
        ],
        1,
    );
    assert_eq!(
        result["error"],
        json!({"status":403,"code":"forbidden_role","message":"denied","task_id":"4"})
    );
}

#[test]
fn gp_wait_timeout_keeps_the_receipt_without_cancelling() {
    let (result, _) = execute(
        &format!("{WAIT} --wait-timeout-secs 0"),
        vec![submitted()],
        1,
    );
    let error = &result["error"];
    assert_eq!(error["code"], "timeout");
    assert_eq!(error["task_id"], "4");
    assert_eq!(error["task_status"], "queued");
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .contains("qsuite tasks wait 4")
    );
}

#[test]
fn ordinary_task_polling_does_not_follow_nested_run_status() {
    let path = "GET /api/tasks/4";
    let (result, _) = execute(
        "tasks wait 4",
        vec![
            (path, 200, json!({"task_id":4,"status":"running"})),
            (path, 200, json!({"run":{"task_id":4,"status":"completed"}})),
        ],
        1,
    );
    assert_eq!(result["error"]["code"], "invalid_response");
}
