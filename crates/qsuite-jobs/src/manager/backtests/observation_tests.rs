use super::*;
use qsuite_backtest_store::{CreateStrategyInput, RecordBuildSuccessInput};
use qsuite_factor_service::{
    CreateStudyInput, HoldoutCombinePolicy, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_storage::{PathSource, StorageLayout, tasks::TaskStore};
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, BufReader, Read},
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

const CHILD_FAILURE_ENV: &str = "QSUITE_TEST_ARCHIVE_FAILURE";
const CHILD_SUCCESS_ENV: &str = "QSUITE_TEST_BACKTEST_SUCCESS_CONTROL";
const FLUSH_TOKEN_ENV: &str = "QSUITE_TEST_OBSERVE_FLUSH_TOKEN";
const FLUSH_EVENT_NAME: &str = "test_observation_flush";
const FLUSH_TIMEOUT: Duration = Duration::from_secs(10);
const EXIT_TIMEOUT: Duration = Duration::from_secs(5);
const TEST_SESSION_SECRET: &str = "private";
const TEST_REQ_ID: u64 = 9;
const TEST_BATCH_ID: u64 = 7;
const TEST_ATTEMPT_ID: u64 = 8;
const TEST_WORKER_ID: u64 = 2;

#[derive(Debug, Default)]
struct CollectedTail {
    rows: Vec<Value>,
    raw_stderr_has_backtest_commit: bool,
    total_lines: usize,
    non_tail_lines: usize,
    panic_lines: Vec<String>,
    sentinel_seen: bool,
    timed_out: bool,
    read_error: Option<io::ErrorKind>,
}

fn accepted_result(task_id: i64, run_epoch: i64, with_archive: bool) -> BacktestResult {
    let date = "2024-01-02";
    let run = serde_json::from_value(json!({
        "strategy_name":"local", "strategy_version":"1", "strategy_description":"",
        "start_date":date, "end_date":date, "data_latest_date":date,
        "initial_cash":"1", "config_json":{}, "params":{}, "equity_curve":[], "trades":[],
        "metrics":{
            "trading_days":1, "start_date":date, "end_date":date, "initial_cash":"1",
            "final_equity":"1", "max_drawdown":0, "max_drawdown_days":0, "total_fills":0,
            "closed_trades":0, "total_commission":"0", "total_stamp_duty":"0",
            "total_transfer_fee":"0", "total_slippage_cost":"0", "yearly":[],
            "reject_stats":qsuite_backtest_types::RejectStats::default()
        }
    }))
    .unwrap();
    let block = flate2::write::GzEncoder::new(Vec::new(), Default::default())
        .finish()
        .unwrap();
    let chunks = if with_archive {
        vec![block.len() as u32]
    } else {
        vec![]
    };
    BacktestResult {
        hash: "0".repeat(64),
        output: Box::new(RunBacktestOutput {
            run,
            panel_scope: String::new(),
            log_chunks: chunks.clone(),
            position_chunks: chunks,
            archive: block.repeat(2),
        }),
        winner: Some(observe::Winner {
            scope: observe::Scope::task(task_id, run_epoch),
            key: observe::Key::new(TEST_SESSION_SECRET, TEST_REQ_ID),
            batch_id: TEST_BATCH_ID,
            attempt_id: TEST_ATTEMPT_ID,
            worker_id: TEST_WORKER_ID,
        }),
    }
}

fn is_flush_sentinel(row: &Value, expected_token: &str) -> bool {
    row["qsuite_tail"] == 1
        && row["data"]["event"] == FLUSH_EVENT_NAME
        && row["data"]["fields"]["token"].as_str() == Some(expected_token)
}

fn emit_flush_sentinel_and_wait_release(scope: observe::Scope, extra: Value) {
    let Ok(token) = std::env::var(FLUSH_TOKEN_ENV) else {
        return;
    };
    // Enqueue a sentinel into the same FIFO channel as spans/events, then wait
    // for the parent to observe it and close stdin (or for a bounded timeout).
    observe::event(FLUSH_EVENT_NAME, || {
        json!({
            "scope": scope,
            "token": token,
            "extra": extra,
        })
    });
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut stdin = io::stdin().lock();
        let mut buf = [0u8; 64];
        loop {
            match stdin.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
        let _ = done_tx.send(());
    });
    let _ = done_rx.recv_timeout(FLUSH_TIMEOUT);
}

fn redact_paths(line: &str) -> String {
    let redacted = line.replace(TEST_SESSION_SECRET, "<redacted>");
    redacted
        .split_whitespace()
        .map(|tok| {
            let trimmed = tok.trim_matches(|c| matches!(c, '\'' | '"' | ',' | ';' | '(' | ')'));
            if (trimmed.starts_with('/') || trimmed.contains(":\\"))
                && !trimmed.starts_with("crates/")
                && !trimmed.starts_with("bins/")
            {
                "<path>"
            } else {
                tok
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn collect_tail_stream(
    rx: &mpsc::Receiver<io::Result<String>>,
    expected_token: &str,
    timeout: Duration,
    mut on_sentinel: impl FnMut(),
) -> CollectedTail {
    let mut collected = CollectedTail::default();
    let deadline = Instant::now() + timeout;
    loop {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            collected.timed_out = true;
            break;
        };
        match rx.recv_timeout(remaining) {
            Ok(Ok(raw_line)) => {
                let line = raw_line.trim_end_matches(['\r', '\n']);
                if line.is_empty() {
                    continue;
                }
                collected.total_lines += 1;
                if line.contains("backtest_commit") {
                    collected.raw_stderr_has_backtest_commit = true;
                }
                match serde_json::from_str::<Value>(line) {
                    Ok(row) if row["qsuite_tail"] == 1 => {
                        let matched = is_flush_sentinel(&row, expected_token);
                        collected.rows.push(row);
                        if matched && !collected.sentinel_seen {
                            collected.sentinel_seen = true;
                            on_sentinel();
                        }
                    }
                    _ => {
                        collected.non_tail_lines += 1;
                        if collected.panic_lines.len() < 4
                            && (line.contains("thread '")
                                || line.contains("panicked at")
                                || line.contains("assertion"))
                        {
                            collected.panic_lines.push(redact_paths(line));
                        }
                    }
                }
            }
            Ok(Err(err)) => {
                collected.read_error = Some(err.kind());
                break;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                collected.timed_out = true;
                break;
            }
        }
    }
    collected
}

fn wait_child_bounded(child: &mut Child, force_kill: bool) -> Option<ExitStatus> {
    if force_kill {
        let _ = child.kill();
        return child.wait().ok();
    }
    let deadline = Instant::now() + EXIT_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    return child.wait().ok();
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => {
                let _ = child.kill();
                return child.wait().ok();
            }
        }
    }
}

fn run_observed_child(
    exact_test_path: &str,
    mode_env: &str,
    other_mode_env: &str,
    token: &str,
) -> (Option<ExitStatus>, CollectedTail) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", exact_test_path, "--nocapture"])
        .env(mode_env, "1")
        .env_remove(other_mode_env)
        .env(FLUSH_TOKEN_ENV, token)
        .env("QSUITE_TAIL_SECS", "60")
        .env("QSUITE_TAIL_EVERY", "1")
        .env_remove("QSUITE_TAIL_GRU")
        .env_remove("QSUITE_TAIL_RANK")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut child_stdin = child.stdin.take();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();

    let stdout_reader = std::thread::spawn(move || {
        let mut sink = io::sink();
        let _ = io::copy(&mut BufReader::new(stdout), &mut sink);
    });

    let (line_tx, line_rx) = mpsc::channel();
    let stderr_reader = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut buf = Vec::new();
        loop {
            buf.clear();
            match reader.read_until(b'\n', &mut buf) {
                Ok(0) => break,
                Ok(_) => {
                    let line = String::from_utf8_lossy(&buf).into_owned();
                    if line_tx.send(Ok(line)).is_err() {
                        break;
                    }
                }
                Err(err) => {
                    let _ = line_tx.send(Err(err));
                    break;
                }
            }
        }
    });

    let collected = collect_tail_stream(&line_rx, token, FLUSH_TIMEOUT, || {
        drop(child_stdin.take());
    });
    drop(child_stdin);

    let status = wait_child_bounded(&mut child, collected.timed_out);
    // Child is reaped and pipes are closed, so joining cannot deadlock.
    let _ = stdout_reader.join();
    let _ = stderr_reader.join();
    (status, collected)
}

fn compact_row(row: &Value) -> String {
    let data = &row["data"];
    let fields = &data["fields"];
    format!(
        "(event={}, stage={}, status={}, task_id={}, run_epoch={}, run_id={}, emitted={}, dropped={}, rate_dropped={})",
        data["event"].as_str().unwrap_or("-"),
        fields["stage"].as_str().unwrap_or("-"),
        fields["status"].as_str().unwrap_or("-"),
        fields["scope"]["task_id"]
            .as_i64()
            .or_else(|| fields["winner"]["scope"]["task_id"].as_i64())
            .map_or("-".to_owned(), |v| v.to_string()),
        fields["scope"]["run_epoch"]
            .as_i64()
            .or_else(|| fields["winner"]["scope"]["run_epoch"].as_i64())
            .map_or("-".to_owned(), |v| v.to_string()),
        fields["run_id"]
            .as_i64()
            .map_or("-".to_owned(), |v| v.to_string()),
        row["emitted"]
            .as_u64()
            .map_or("-".to_owned(), |v| v.to_string()),
        row["dropped"]
            .as_u64()
            .map_or("-".to_owned(), |v| v.to_string()),
        row["rate_dropped"]
            .as_u64()
            .map_or("-".to_owned(), |v| v.to_string()),
    )
}

fn sanitized_diagnostic(collected: &CollectedTail, status: Option<ExitStatus>) -> String {
    let rows = collected
        .rows
        .iter()
        .map(compact_row)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "exit_status={status:?} sentinel_seen={} timed_out={} read_error={:?} total_lines={} tail_rows={} non_tail_lines={} raw_has_backtest_commit={} panic_lines={:?} rows=[{rows}]",
        collected.sentinel_seen,
        collected.timed_out,
        collected.read_error,
        collected.total_lines,
        collected.rows.len(),
        collected.non_tail_lines,
        collected.raw_stderr_has_backtest_commit,
        collected.panic_lines,
    )
}

fn verify_tail_boundary(
    collected: &CollectedTail,
    expected_token: &str,
) -> std::result::Result<(String, Value), String> {
    if let Some(kind) = collected.read_error {
        return Err(format!("stderr read error: {kind:?}"));
    }
    if collected.timed_out {
        return Err("timed out waiting for flush sentinel or stderr EOF".into());
    }
    if !collected.sentinel_seen {
        return Err("missing flush sentinel before stderr EOF".into());
    }
    let mut process_id: Option<String> = None;
    let mut sentinels = Vec::new();
    for (idx, row) in collected.rows.iter().enumerate() {
        if row.to_string().contains(TEST_SESSION_SECRET) {
            return Err(format!("row {idx} leaked raw session secret"));
        }
        let proc_val = row["process"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| format!("row {idx} missing non-empty process id"))?;
        match &process_id {
            None => process_id = Some(proc_val.to_owned()),
            Some(existing) if existing != proc_val => {
                return Err(format!("row {idx} belongs to a different process id"));
            }
            Some(_) => {}
        }
        let emitted = row["emitted"]
            .as_u64()
            .ok_or_else(|| format!("row {idx} missing emitted counter"))?;
        if emitted != idx as u64 {
            return Err(format!(
                "row {idx} emitted counter mismatch: expected {idx}, got {emitted}"
            ));
        }
        let dropped = row["dropped"]
            .as_u64()
            .ok_or_else(|| format!("row {idx} missing dropped counter"))?;
        let rate_dropped = row["rate_dropped"]
            .as_u64()
            .ok_or_else(|| format!("row {idx} missing rate_dropped counter"))?;
        if dropped != 0 || rate_dropped != 0 {
            return Err(format!(
                "row {idx} recorded dropped diagnostics (dropped={dropped}, rate_dropped={rate_dropped})"
            ));
        }
        if is_flush_sentinel(row, expected_token) {
            sentinels.push(row["data"]["fields"]["extra"].clone());
        }
    }
    if sentinels.len() != 1 {
        return Err(format!(
            "expected exactly 1 matching flush sentinel, got {}",
            sentinels.len()
        ));
    }
    let process = process_id.ok_or_else(|| "no tail rows collected".to_owned())?;
    Ok((process, sentinels.pop().unwrap()))
}

fn verify_spans(
    rows: &[Value],
    task_id: i64,
    run_epoch: i64,
    expected: &[(&str, &str)],
) -> std::result::Result<(), String> {
    let mut actual = Vec::new();
    for (idx, row) in rows.iter().enumerate() {
        let data = &row["data"];
        if data["event"] != "span" {
            continue;
        }
        let fields = &data["fields"];
        let got_task = fields["scope"]["task_id"].as_i64();
        let got_epoch = fields["scope"]["run_epoch"].as_i64();
        if got_task != Some(task_id) || got_epoch != Some(run_epoch) {
            return Err(format!(
                "span row {idx} scope mismatch: expected ({task_id}, {run_epoch}), got ({got_task:?}, {got_epoch:?})"
            ));
        }
        let start_us = fields["start_us"]
            .as_u64()
            .ok_or_else(|| format!("span row {idx} missing start_us"))?;
        let at_us = data["at_us"]
            .as_u64()
            .ok_or_else(|| format!("span row {idx} missing at_us"))?;
        let built_us = data["built_us"]
            .as_u64()
            .ok_or_else(|| format!("span row {idx} missing built_us"))?;
        if !(start_us <= at_us && at_us <= built_us) {
            return Err(format!(
                "span row {idx} non-monotonic timestamps: start_us={start_us}, at_us={at_us}, built_us={built_us}"
            ));
        }
        let stage = fields["stage"]
            .as_str()
            .ok_or_else(|| format!("span row {idx} missing stage"))?;
        let status = fields["status"]
            .as_str()
            .ok_or_else(|| format!("span row {idx} missing status"))?;
        actual.push((stage, status));
    }
    if actual.as_slice() != expected {
        return Err(format!(
            "span sequence mismatch: expected {expected:?}, got {actual:?}"
        ));
    }
    Ok(())
}

fn verify_failure_case_rows(
    collected: &CollectedTail,
    expected_token: &str,
    task_id: i64,
    run_epoch: i64,
) -> std::result::Result<(), String> {
    let _ = verify_tail_boundary(collected, expected_token)?;
    verify_spans(
        &collected.rows,
        task_id,
        run_epoch,
        &[
            ("archive", "interrupted"),
            ("archive", "stored"),
            ("backtest_tx", "interrupted"),
        ],
    )?;
    if collected
        .rows
        .iter()
        .any(|row| row["data"]["event"] == "backtest_commit")
    {
        return Err("unexpected backtest_commit event in failure case".into());
    }
    if collected.raw_stderr_has_backtest_commit {
        return Err("unexpected backtest_commit marker in raw stderr".into());
    }
    Ok(())
}

fn verify_success_case_rows(
    collected: &CollectedTail,
    expected_token: &str,
    task_id: i64,
    run_epoch: i64,
    expected_run_id: i64,
) -> std::result::Result<(), String> {
    let _ = verify_tail_boundary(collected, expected_token)?;
    verify_spans(
        &collected.rows,
        task_id,
        run_epoch,
        &[("archive", "stored"), ("backtest_tx", "committed")],
    )?;
    let commits: Vec<&Value> = collected
        .rows
        .iter()
        .filter(|row| row["data"]["event"] == "backtest_commit")
        .collect();
    if commits.len() != 1 {
        return Err(format!(
            "expected exactly 1 backtest_commit event, got {}",
            commits.len()
        ));
    }
    let fields = &commits[0]["data"]["fields"];
    let winner = &fields["winner"];
    let expected_session = observe::Key::new(TEST_SESSION_SECRET, TEST_REQ_ID).session;
    let got_session = winner["key"]["session"].as_str();
    if got_session != Some(expected_session.as_str())
        || got_session.is_none_or(|s| s.is_empty() || s == TEST_SESSION_SECRET)
    {
        return Err(format!("winner session mismatch: got {got_session:?}"));
    }
    if winner["scope"]["task_id"].as_i64() != Some(task_id)
        || winner["scope"]["run_epoch"].as_i64() != Some(run_epoch)
        || winner["key"]["req_id"].as_u64() != Some(TEST_REQ_ID)
        || winner["batch_id"].as_u64() != Some(TEST_BATCH_ID)
        || winner["attempt_id"].as_u64() != Some(TEST_ATTEMPT_ID)
        || winner["worker_id"].as_u64() != Some(TEST_WORKER_ID)
    {
        return Err(format!(
            "winner identity mismatch: task_id={:?} run_epoch={:?} req_id={:?} batch_id={:?} attempt_id={:?} worker_id={:?}",
            winner["scope"]["task_id"].as_i64(),
            winner["scope"]["run_epoch"].as_i64(),
            winner["key"]["req_id"].as_u64(),
            winner["batch_id"].as_u64(),
            winner["attempt_id"].as_u64(),
            winner["worker_id"].as_u64(),
        ));
    }
    if fields["run_id"].as_i64() != Some(expected_run_id) {
        return Err(format!(
            "backtest_commit run_id mismatch: expected {expected_run_id}, got {:?}",
            fields["run_id"].as_i64()
        ));
    }
    if fields["cn_a"].as_bool() != Some(true)
        || !fields["n"].is_null()
        || !fields["hits"].is_null()
        || !fields["coalesced"].is_null()
    {
        return Err(format!(
            "backtest_commit metadata mismatch: cn_a={:?} n={} hits={} coalesced={}",
            fields["cn_a"].as_bool(),
            fields["n"],
            fields["hits"],
            fields["coalesced"],
        ));
    }
    Ok(())
}

fn synthetic_span_row(
    emitted: u64,
    dropped: u64,
    task_id: i64,
    run_epoch: i64,
    stage: &str,
    status: &str,
) -> String {
    json!({
        "qsuite_tail": 1,
        "process": "proc-a",
        "build": "build-a",
        "eligible": 0,
        "sampled": 0,
        "emitted": emitted,
        "dropped": dropped,
        "rate_dropped": 0,
        "data": {
            "event": "span",
            "at_us": 20 + emitted,
            "utc_us": 1000 + emitted,
            "built_us": 25 + emitted,
            "fields": {
                "scope": { "task_id": task_id, "run_epoch": run_epoch },
                "stage": stage,
                "start_us": 10 + emitted,
                "status": status,
            }
        }
    })
    .to_string()
}

fn synthetic_sentinel_row(emitted: u64, token: &str) -> String {
    json!({
        "qsuite_tail": 1,
        "process": "proc-a",
        "build": "build-a",
        "eligible": 0,
        "sampled": 0,
        "emitted": emitted,
        "dropped": 0,
        "rate_dropped": 0,
        "data": {
            "event": FLUSH_EVENT_NAME,
            "at_us": 100 + emitted,
            "utc_us": 2000 + emitted,
            "built_us": 105 + emitted,
            "fields": {
                "scope": { "task_id": 5, "run_epoch": 3 },
                "token": token,
                "extra": Value::Null,
            }
        }
    })
    .to_string()
}

fn legacy_raw_predicate(raw_stderr: &str) -> bool {
    raw_stderr.contains("\"stage\":\"archive\"")
        && raw_stderr.contains("\"status\":\"interrupted\"")
        && raw_stderr.contains("\"stage\":\"backtest_tx\"")
        && raw_stderr.contains("\"status\":\"stored\"")
        && !raw_stderr.contains("backtest_commit")
}

fn collect_lines(lines: Vec<String>, token: &str) -> CollectedTail {
    let (tx, rx) = mpsc::channel();
    for line in lines {
        tx.send(Ok(format!("{line}\n"))).unwrap();
    }
    drop(tx);
    collect_tail_stream(&rx, token, Duration::from_secs(1), || {})
}

#[test]
fn failed_archive_and_rejected_store_never_publish_a_winner() {
    if std::env::var_os(CHILD_FAILURE_ENV).is_some() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
        let m = JobManager::new(crate::JobsConfig::new(layout)).unwrap();
        // The first archive has no chunks. The second has both real gzip
        // chunks but no running task, so complete_with_archive must reject.
        for valid in [false, true] {
            let err = m
                .finish_backtest(5, 3, Ok(Some(accepted_result(5, 3, valid))))
                .unwrap_err();
            assert_eq!(err.to_string().contains("missing archive"), !valid);
            let runs: i64 = m
                .db_pool()
                .read()
                .query_row("SELECT COUNT(*) FROM backtest_runs", [], |r| r.get(0))
                .unwrap();
            assert_eq!(runs, 0);
        }
        emit_flush_sentinel_and_wait_release(observe::Scope::task(5, 3), Value::Null);
        return;
    }
    let token = format!("fail-{}", std::process::id());
    let (status, collected) = run_observed_child(
        "manager::backtests::observation_tests::failed_archive_and_rejected_store_never_publish_a_winner",
        CHILD_FAILURE_ENV,
        CHILD_SUCCESS_ENV,
        &token,
    );
    let diag = sanitized_diagnostic(&collected, status);
    assert!(status.is_some_and(|s| s.success()), "child failed: {diag}");
    assert_eq!(
        verify_failure_case_rows(&collected, &token, 5, 3),
        Ok(()),
        "failure verification failed: {diag}"
    );
}

#[test]
fn successful_finish_backtest_publishes_committed_spans_and_winner() {
    if std::env::var_os(CHILD_SUCCESS_ENV).is_some() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
        let m = JobManager::new(crate::JobsConfig::new(layout)).unwrap();
        let study = m
            .factor_service()
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "bt-obs-success",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                ignore_discovery_watermark: true,
                holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
                set_default: false,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-01-02".into()),
                }],
                phases: &[StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
            })
            .unwrap();
        let store = m.backtest_store();
        let strategy = store
            .create_strategy(&CreateStrategyInput {
                name: "bt-obs-strategy".into(),
                market: "cn_a".into(),
                source_code: "pub struct S;".into(),
                ..Default::default()
            })
            .unwrap()
            .strategy;
        store.mark_strategy_building(strategy.id).unwrap();
        let build = store
            .record_strategy_build_success(
                strategy.id,
                &RecordBuildSuccessInput {
                    source_code: "pub struct S;".into(),
                    source_sha256: "a".repeat(64),
                    ..Default::default()
                },
            )
            .unwrap();
        let created = store
            .create_backtest_task(
                study.id,
                1,
                None,
                strategy.id,
                build.id,
                &BacktestTaskRequest::default(),
            )
            .unwrap();
        let claimed = m
            .db_pool()
            .write_tx(|tx| TaskStore::claim_next_task_in(tx, 32, "2026-01-01T00:00:00Z"))
            .unwrap()
            .unwrap();
        assert_eq!(claimed.task_id, created.id);
        let task_id = claimed.task_id;
        let run_epoch = claimed.run_epoch;
        m.finish_backtest(
            task_id,
            run_epoch,
            Ok(Some(accepted_result(task_id, run_epoch, true))),
        )
        .unwrap();
        let (runs, run_id): (i64, i64) = m
            .db_pool()
            .read()
            .query_row(
                "SELECT (SELECT COUNT(*) FROM backtest_runs), run_id FROM backtest_tasks WHERE task_id=?1",
                [task_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(runs, 1);
        emit_flush_sentinel_and_wait_release(
            observe::Scope::task(task_id, run_epoch),
            json!({
                "task_id": task_id,
                "run_epoch": run_epoch,
                "run_id": run_id,
            }),
        );
        return;
    }
    let token = format!("ok-{}", std::process::id());
    let (status, collected) = run_observed_child(
        "manager::backtests::observation_tests::successful_finish_backtest_publishes_committed_spans_and_winner",
        CHILD_SUCCESS_ENV,
        CHILD_FAILURE_ENV,
        &token,
    );
    let diag = sanitized_diagnostic(&collected, status);
    assert!(status.is_some_and(|s| s.success()), "child failed: {diag}");
    let (_, extra) = verify_tail_boundary(&collected, &token).unwrap_or_else(|e| {
        panic!("success boundary verification failed: {e}; {diag}");
    });
    let task_id = extra["task_id"].as_i64().unwrap();
    let run_epoch = extra["run_epoch"].as_i64().unwrap();
    let run_id = extra["run_id"].as_i64().unwrap();
    assert_eq!(
        verify_success_case_rows(&collected, &token, task_id, run_epoch, run_id),
        Ok(()),
        "success verification failed: {diag}"
    );
}

#[test]
fn verifier_rejects_cross_event_stitching_and_handles_delayed_or_truncated_logs() {
    // Touch the process-wide OnceLock in-process to verify sibling subprocess
    // tests remain isolated even under multi-threaded `cargo test`.
    let _ = observe::enabled();
    let token = "tok-unit";

    // 1. Missing iter-1 archive/interrupted passes the legacy raw check via
    //    cross-event substring stitching, but fails structured verification.
    let missing_first = vec![
        synthetic_span_row(0, 0, 5, 3, "archive", "stored"),
        synthetic_span_row(1, 0, 5, 3, "backtest_tx", "interrupted"),
        synthetic_sentinel_row(2, token),
    ];
    assert!(legacy_raw_predicate(&missing_first.join("\n")));
    assert!(verify_failure_case_rows(&collect_lines(missing_first, token), token, 5, 3).is_err());

    // 2. Wrong backtest_tx status ("committed") still passes the legacy check.
    let wrong_tx_status = vec![
        synthetic_span_row(0, 0, 5, 3, "archive", "interrupted"),
        synthetic_span_row(1, 0, 5, 3, "archive", "stored"),
        synthetic_span_row(2, 0, 5, 3, "backtest_tx", "committed"),
        synthetic_sentinel_row(3, token),
    ];
    assert!(legacy_raw_predicate(&wrong_tx_status.join("\n")));
    assert!(verify_failure_case_rows(&collect_lines(wrong_tx_status, token), token, 5, 3).is_err());

    // 3. Mismatched task scope passes the legacy check, fails structured check.
    let wrong_scope = vec![
        synthetic_span_row(0, 0, 99, 3, "archive", "interrupted"),
        synthetic_span_row(1, 0, 99, 3, "archive", "stored"),
        synthetic_span_row(2, 0, 99, 3, "backtest_tx", "interrupted"),
        synthetic_sentinel_row(3, token),
    ];
    assert!(legacy_raw_predicate(&wrong_scope.join("\n")));
    assert!(verify_failure_case_rows(&collect_lines(wrong_scope, token), token, 5, 3).is_err());

    // 4. Exit-flush truncation (CI line 81 mechanism): early rows arrive, late
    //    rows and flush sentinel are absent.
    let truncated_after_stored = vec![
        synthetic_span_row(0, 0, 5, 3, "archive", "interrupted"),
        synthetic_span_row(1, 0, 5, 3, "archive", "stored"),
    ];
    assert!(!legacy_raw_predicate(&truncated_after_stored.join("\n")));
    let err = verify_failure_case_rows(&collect_lines(truncated_after_stored, token), token, 5, 3)
        .unwrap_err();
    assert!(err.contains("missing flush sentinel"), "{err}");

    let truncated_after_first = vec![synthetic_span_row(0, 0, 5, 3, "archive", "interrupted")];
    assert!(!legacy_raw_predicate(&truncated_after_first.join("\n")));
    let err = verify_failure_case_rows(&collect_lines(truncated_after_first, token), token, 5, 3)
        .unwrap_err();
    assert!(err.contains("missing flush sentinel"), "{err}");

    // 5. Dropped diagnostics and emitted-counter gaps reject even with sentinel.
    let dropped_row = vec![
        synthetic_span_row(0, 0, 5, 3, "archive", "interrupted"),
        synthetic_span_row(1, 0, 5, 3, "archive", "stored"),
        synthetic_span_row(2, 1, 5, 3, "backtest_tx", "interrupted"),
        synthetic_sentinel_row(3, token),
    ];
    let err =
        verify_failure_case_rows(&collect_lines(dropped_row, token), token, 5, 3).unwrap_err();
    assert!(err.contains("dropped diagnostics"), "{err}");

    let emitted_gap = vec![
        synthetic_span_row(0, 0, 5, 3, "archive", "interrupted"),
        synthetic_span_row(2, 0, 5, 3, "archive", "stored"),
        synthetic_span_row(3, 0, 5, 3, "backtest_tx", "interrupted"),
        synthetic_sentinel_row(4, token),
    ];
    let err =
        verify_failure_case_rows(&collect_lines(emitted_gap, token), token, 5, 3).unwrap_err();
    assert!(err.contains("emitted counter mismatch"), "{err}");

    // 6. Controlled delayed arrival: collector waits for sentinel, releases
    //    producer via callback, drains to EOF, and passes.
    let (tx, rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let delayed_producer = std::thread::spawn(move || {
        tx.send(Ok(format!(
            "{}\n",
            synthetic_span_row(0, 0, 5, 3, "archive", "interrupted")
        )))
        .unwrap();
        std::thread::sleep(Duration::from_millis(40));
        tx.send(Ok(format!(
            "{}\n",
            synthetic_span_row(1, 0, 5, 3, "archive", "stored")
        )))
        .unwrap();
        tx.send(Ok(format!(
            "{}\n",
            synthetic_span_row(2, 0, 5, 3, "backtest_tx", "interrupted")
        )))
        .unwrap();
        std::thread::sleep(Duration::from_millis(40));
        tx.send(Ok(format!("{}\n", synthetic_sentinel_row(3, token))))
            .unwrap();
        release_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    });
    let mut released = false;
    let delayed = collect_tail_stream(&rx, token, Duration::from_secs(2), || {
        released = true;
        release_tx.send(()).unwrap();
    });
    delayed_producer.join().unwrap();
    assert!(released);
    assert_eq!(verify_failure_case_rows(&delayed, token, 5, 3), Ok(()));

    // 7. Post-sentinel backtest_commit emitted before EOF is still captured
    //    and rejected.
    let (tx, rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let post_sentinel_producer = std::thread::spawn(move || {
        for line in [
            synthetic_span_row(0, 0, 5, 3, "archive", "interrupted"),
            synthetic_span_row(1, 0, 5, 3, "archive", "stored"),
            synthetic_span_row(2, 0, 5, 3, "backtest_tx", "interrupted"),
            synthetic_sentinel_row(3, token),
        ] {
            tx.send(Ok(format!("{line}\n"))).unwrap();
        }
        release_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        tx.send(Ok(json!({
            "qsuite_tail": 1,
            "process": "proc-a",
            "build": "build-a",
            "eligible": 0,
            "sampled": 0,
            "emitted": 4,
            "dropped": 0,
            "rate_dropped": 0,
            "data": {
                "event": "backtest_commit",
                "at_us": 200,
                "utc_us": 3000,
                "built_us": 205,
                "fields": { "run_id": 1 }
            }
        })
        .to_string()
            + "\n"))
            .unwrap();
    });
    let leaked = collect_tail_stream(&rx, token, Duration::from_secs(2), || {
        release_tx.send(()).unwrap();
    });
    post_sentinel_producer.join().unwrap();
    let err = verify_failure_case_rows(&leaked, token, 5, 3).unwrap_err();
    assert!(err.contains("backtest_commit"), "{err}");

    // 8. Bounded timeout returns promptly and redacts sensitive fields and
    //    absolute paths in diagnostics.
    let (_tx, rx) = mpsc::channel::<io::Result<String>>();
    let started = Instant::now();
    let stalled = collect_tail_stream(&rx, token, Duration::from_millis(50), || {});
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(stalled.timed_out);
    assert!(!stalled.sentinel_seen);
    let err = verify_failure_case_rows(&stalled, token, 5, 3).unwrap_err();
    assert!(err.contains("timed out"), "{err}");
    let redacted = redact_paths("thread 'x' panicked at /tmp/secret/private/dir/file.rs:1:1");
    assert!(!redacted.contains(TEST_SESSION_SECRET));
    assert!(!redacted.contains("/tmp/"));
    let diag = sanitized_diagnostic(&stalled, None);
    assert!(!diag.contains(TEST_SESSION_SECRET));
    assert!(diag.contains("timed_out=true"));
}
