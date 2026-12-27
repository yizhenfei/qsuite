use super::*;
use std::process::Command;

fn child(name: &str) -> Command {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.args([
        "--exact",
        &format!("observe::tests::boundaries::{name}"),
        "--nocapture",
    ])
    .env("QSUITE_TEST_TAIL_BOUNDARY", "1")
    .env("QSUITE_TAIL_EVERY", "1");
    cmd
}

#[test]
fn deadline_cuts_inflight_and_kernel_end_is_single_sourced() {
    if std::env::var_os("QSUITE_TEST_TAIL_BOUNDARY").is_some() {
        let s = sink().unwrap();
        let screen = ComputeRequest::ScreenTop5(crate::ScreenTop5Batch {
            eval: qsuite_eval::EvalConfig::new("2024-01-01".parse().unwrap()),
            warmup_days: 0,
            horizon: 5,
            items: vec![],
        });
        for (i, (status, reply)) in [
            ("ok", ReplyState::Submitted),
            ("cancelled", ReplyState::Submitted),
            ("ok", ReplyState::CasFailed),
            ("ok", ReplyState::Fallback),
            ("ok", ReplyState::SendFailed),
            ("ok", ReplyState::Submitted),
        ]
        .into_iter()
        .enumerate()
        {
            let queued = Instant::now();
            std::thread::sleep(Duration::from_millis(5));
            let sample = WorkerSample::begin(
                "private-session",
                i as u64 + 1,
                &screen,
                queued,
                Instant::now(),
            )
            .unwrap();
            let end = Instant::now();
            if i == 5 {
                std::thread::sleep(
                    s.ttl.saturating_sub(s.start.elapsed()) + Duration::from_millis(5),
                );
            } else {
                std::thread::sleep(Duration::from_millis(5));
            }
            sample.finish(end, status, reply, &Default::default());
        }
        assert!(!enabled());
        event("expired", || panic!("expired events must not build fields"));
        assert_eq!(SAMPLED.load(Relaxed), 6);
        return;
    }
    let out = child("deadline_cuts_inflight_and_kernel_end_is_single_sourced")
        .env("QSUITE_TAIL_SECS", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");
    assert!(!stderr.contains("private-session"));
    let rows: Vec<Value> = stderr
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    assert_eq!(rows.len(), 5);
    for (i, row) in rows.iter().enumerate() {
        let d = &row["data"];
        let f = &d["fields"];
        assert_eq!(f["key"]["req_id"], i + 1);
        assert_eq!(
            f["reply"],
            [
                "submitted",
                "submitted",
                "cas_failed",
                "fallback",
                "send_failed"
            ][i]
        );
        assert_eq!(f["kernel_status"], if i == 1 { "cancelled" } else { "ok" });
        assert_eq!(
            f["status"],
            ["ok", "cancelled", "error", "error", "error"][i]
        );
        let end = d["at_us"].as_u64().unwrap();
        assert_eq!(f["elapsed_us"], end - f["start_us"].as_u64().unwrap());
        assert!(f["queue_us"].as_u64().unwrap() >= 4_999);
        let report = f["report_us"].as_u64().unwrap();
        assert!(report >= end + 4_999 && d["built_us"].as_u64().unwrap() >= report);
    }
}

#[cfg(unix)]
#[test]
fn blocked_stderr_drops_rows_and_does_not_hold_process_exit() {
    if std::env::var_os("QSUITE_TEST_TAIL_BOUNDARY").is_some() {
        let payload = "x".repeat(4096);
        for _ in 0..2048 {
            event("filled", || json!({"test":payload}));
        }
        assert!(DROPPED.load(Relaxed) > 0);
        println!("returned under backpressure");
        return;
    }
    // Never read the pipe. Even a blocked writer must not delay process exit.
    let mut p = child("blocked_stderr_drops_rows_and_does_not_hold_process_exit")
        .env("QSUITE_TAIL_SECS", "300")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    loop {
        if let Some(status) = p.try_wait().unwrap() {
            assert!(status.success());
            let output = std::io::read_to_string(p.stdout.take().unwrap()).unwrap();
            assert!(output.contains("returned under backpressure"));
            break;
        }
        if start.elapsed() > Duration::from_secs(15) {
            let _ = p.kill();
            let _ = p.wait();
            panic!("blocked stderr prevented process exit");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}
