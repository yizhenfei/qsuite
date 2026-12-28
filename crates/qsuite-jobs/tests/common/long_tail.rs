use super::*;
use qsuite_storage::tasks::TaskStatus;
use serde_json::Value;

#[path = "long_tail/study.rs"]
mod study;

// Receive and join are distinct handoffs. Check the real transport by key,
// without ordering the receiver against the sender's return from send().
fn verify_handoffs(attempt: &Value, wire: &[&Value]) {
    let wire_for = |status: &str| {
        let rows: Vec<_> = wire
            .iter()
            .filter(|row| row["key"] == attempt["key"] && row["status"] == status)
            .collect();
        assert_eq!(rows.len(), 1);
        *rows[0]
    };
    let written = wire_for("written");
    let delivered = wire_for("delivered");
    let a = &attempt["handoff"];
    let w = &written["handoff"];
    let d = &delivered["handoff"];
    let ordered = |values: &[&Value]| {
        assert!(
            values.iter().map(|v| v.as_u64().unwrap()).is_sorted(),
            "{values:?}"
        );
    };
    ordered(&[
        &attempt["encoded_us"],
        &a["submit_us"],
        &w["dequeued_us"],
        &w["locked_us"],
        &w["checked_us"],
        &written["start_us"],
    ]);
    ordered(&[&a["submit_us"], &attempt["enqueued_us"], &w["locked_us"]]);
    ordered(&[&delivered["decoded_us"], &d["send_us"], &d["sent_us"]]);
    ordered(&[
        &d["send_us"],
        &a["received_us"],
        &attempt["resumed_us"],
        &a["ready_us"],
        &a["taken_us"],
        &attempt["joined_us"],
    ]);
    ordered(&[&attempt["enqueued_us"], &a["poll_us"], &a["received_us"]]);
    if !a["last_pending_us"].is_null() {
        ordered(&[&a["last_pending_us"], &a["poll_us"]]);
    }
    let branch = a["branch"].as_str().unwrap();
    if attempt["request"]["kind"] == "RankCorrelation" {
        assert!(matches!(branch, "ordered_try" | "ordered_select"));
    } else if attempt["request"]["kind"] == "EvalSingleFactor" {
        assert!(matches!(branch, "try" | "select"));
    }
}

// A fresh process gives the controller and its real child the same opt-in
// settings without mutating environment variables in a multithreaded test.
#[tokio::test]
async fn local_round_trip() {
    if std::env::var_os("QSUITE_TEST_TAIL_CHILD").is_some() {
        let (server, _market) = rolling_server().await;
        let cluster = Cluster::start(&server, 1).await;
        let manager = &cluster.manager;
        let store = manager.factor_service();
        let study = store.resolve_study(Some("default")).unwrap();
        let factor = __test_create_in_study(
            &store,
            study.id,
            Some("sensitive_factor_name"),
            None,
            "[steps]\noutput='ts_rank(close,2)'",
            &[],
        );
        let mut input = rolling_input(&store);
        // Exercise sparse g=5 independently of the evaluation horizon h=1.
        input.spec.research.min_top5_ir_5d = Some(0.0);
        let submitted = manager
            .create_study_factor_set("default".into(), input)
            .await
            .unwrap();
        let task = submitted.set.build_task_id.unwrap();
        let done = wait_background(manager, task, |t| t.status == TaskStatus::Completed).await;
        assert_eq!(done.progress_done, 8);
        let driver_start = qsuite_worker_proto::observe::now();
        let eval = manager
            .submit_factor_eval(
                "default",
                qsuite_jobs::SubmitFactorEval {
                    factor: factor.id.to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        let driver_submitted = qsuite_worker_proto::observe::now();
        let done =
            wait_background(manager, eval.task_id, |t| t.status == TaskStatus::Completed).await;
        qsuite_worker_proto::observe::event("test_driver", || {
            serde_json::json!({
                "task_id":eval.task_id,"start_us":driver_start,"submitted_us":driver_submitted
            })
        });
        assert!(done.total_core_secs > 0.);
        // A wide retraining interval keeps this run on the unsharded
        // ordered-source path even when several workers are available.
        let arena = store
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name: "local-train",
                description: "",
                fee_bps: 0.,
                start_date: "2024-01-12",
                end_date: "2024-01-24",
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "market",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();
        let input = serde_json::from_value(serde_json::json!({
            "mode":"train","name":"small_cpu","device":"cpu",
            "train_config":{
                "feature_set":"ohlcv_basic","train_window":3,"valid_window":0,
                "label_horizon":1,"retrain_every":6,"seq_len":2,
                "gru":{"hidden_size":4,"epochs":1,"early_stopping_patience":1,
                       "days_per_batch":2,"seeds":[42]}
            }
        }))
        .unwrap();
        let run = manager
            .start_range_gru_run(arena.name, input)
            .await
            .unwrap();
        let done = wait_background(manager, run.id, |t| t.status == TaskStatus::Completed).await;
        assert!(done.total_core_secs > 0.);
        cluster.finish().await;
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "long_tail::local_round_trip", "--nocapture"])
        .env("QSUITE_TEST_TAIL_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "300")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .env("QSUITE_TAIL_GRU", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(
        child.status.success(),
        "{}",
        stderr
            .lines()
            .filter(|s| !s.contains("qsuite_tail"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(!String::from_utf8_lossy(&child.stdout).contains("qsuite_tail"));
    let rows: Vec<Value> = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["qsuite_tail"] == 1)
        .collect();
    let records = |event: &str| {
        rows.iter()
            .filter(|r| r["data"]["event"] == event)
            .map(|r| &r["data"]["fields"])
            .collect::<Vec<_>>()
    };
    for row in &rows {
        let text = row.to_string();
        for secret in [
            "sensitive_factor_name",
            "ts_rank(",
            "127.0.0.1",
            "secret",
            "/tmp/",
        ] {
            assert!(!text.contains(secret));
        }
    }
    let attempts = records("attempt");
    let wire = records("wire");
    for a in attempts.iter().filter(|a| a["disposition"] == "inserted") {
        verify_handoffs(a, &wire);
    }
    let workers = records("worker");
    let train = workers
        .iter()
        .find(|w| w["request"]["action"] == "train")
        .unwrap();
    assert_eq!(train["status"], "ok");
    assert_eq!(train["train"]["device"], "cpu");
    assert!(train["lease"]["granted"].as_u64().is_some_and(|n| n > 0));
    assert_eq!(
        train["lease"]["granted"],
        train["train"]["plan"]["compute_threads"]
    );
    assert!(attempts.iter().any(|a| a["key"] == train["key"]
        && a["request"] == train["request"]
        && a["scope"]["model"] == 0
        && a["disposition"] == "inserted"));
    let single = attempts
        .iter()
        .find(|r| r["request"]["kind"] == "EvalSingleFactor" && r["disposition"] == "inserted")
        .unwrap();
    assert_eq!(single["settled"], true);
    assert_eq!(single["identifiable"], true);
    assert_eq!(records("test_driver").len(), 1);
    let path = [
        "grant_us",
        "allocated_us",
        "cleared_us",
        "rtt_start_us",
        "encoded_us",
        "enqueued_us",
        "resumed_us",
        "joined_us",
        "accept_us",
        "validated_us",
        "settle_return_us",
        "inserted_us",
    ];
    assert!(path.map(|k| single[k].as_u64().unwrap()).is_sorted());
    assert!(
        records("dispatch")
            .iter()
            .any(|r| r["key"] == train["key"] && r["scope"]["model"] == 0)
    );
    assert!(
        records("span")
            .iter()
            .any(|r| r["stage"] == "gru_save" && r["status"] == "committed")
    );
    assert_eq!(
        workers
            .iter()
            .filter(|w| w["key"] == single["key"] && w["request"] == single["request"])
            .count(),
        1
    );
    let task = &single["scope"]["task_id"];
    assert!(
        records("finish")
            .iter()
            .any(|r| r["scope"]["task_id"] == *task
                && r["committed"] == true
                && r["status"] == "completed")
    );
    assert!(
        records("span")
            .iter()
            .any(|r| r["stage"] == "result_tx" && r["status"] == "committed")
    );
    assert!(
        records("wire")
            .iter()
            .any(|r| r["key"] == single["key"] && r["status"] == "delivered")
    );
    assert!(
        workers
            .iter()
            .any(|w| w["rank"]["ranks"].as_u64().is_some_and(|n| n > 0)
                && w["rank"]["expressions"] == w["request"]["expressions"]
                && w["request"]["g"] == 5
                && w["rank"]["eligible"] == 1
                && w["rank"]["skippable"].as_u64().is_some_and(|n| n > 0))
    );
    assert!(
        records("checkpoint")
            .iter()
            .any(|r| r["phase"] == "window" && r["completed"] == 8)
    );
    assert!(
        records("span")
            .iter()
            .any(|r| r["stage"] == "publish" && r["status"] == "committed")
    );
    assert!(
        records("batch")
            .iter()
            .any(|r| !r["grant_us"].is_null() && !r["candidate_us"].is_null())
    );
    assert!(
        records("corr")
            .iter()
            .any(|r| r["status"] == "complete" && !r["last"].is_null())
    );
}
