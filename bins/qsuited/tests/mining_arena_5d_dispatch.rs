mod common;

use axum::http::{Method, StatusCode};
use common::api;
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{PathSource, StorageLayout, tasks::TaskStatus};
use qsuited::http::build_router;
use serde_json::json;
use std::time::Duration;
use tokio::time::{interval, timeout};

#[tokio::test]
async fn auto_dispatched_5d_gp_cancels_and_drains_before_runtime_exit() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    let mut cfg = JobsConfig::new(layout);
    // Keep automatic dispatch active, with no worker to finish the batch before cancellation.
    cfg.worker.local_enabled = false;
    let manager = JobManager::new(cfg).unwrap();
    let router = build_router(manager.clone(), tmp.path().join("web"));
    let arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name": "gp_dispatch_5d", "universe": "all-stock", "benchmark": "000300.SH",
            "start_date": "2019-01-02", "end_date": "2022-12-30", "ic_horizon": 5
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(arena["ic_horizon"], 5);
    let runs = format!("/api/mining-arenas/{}/gp-runs", arena["id"]);
    let run = api(
        &router,
        Method::POST,
        &runs,
        Some(json!({"config": {"name": "gp_wait_5d"}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = run["task_id"].as_i64().unwrap();
    let mut poll = interval(Duration::from_millis(10));
    timeout(Duration::from_secs(10), async {
        loop {
            let task = manager.task(id).unwrap();
            if task.wait_reason.as_deref() == Some("worker") {
                assert_eq!(task.status, TaskStatus::Running, "{task:?}");
                assert!(manager.gp_live_progress(id).is_some());
                break;
            }
            assert!(
                matches!(task.status, TaskStatus::Queued | TaskStatus::Running),
                "{task:?}"
            );
            poll.tick().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("GP did not reach worker wait: {:?}", manager.task(id)));

    api(
        &router,
        Method::POST,
        &format!("{runs}/{id}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    // The HTTP response can precede finalization and listener shutdown. This
    // test owns its runtime and its root future is outside the spawned task count.
    let metrics = tokio::runtime::Handle::current().metrics();
    timeout(Duration::from_secs(10), async {
        while metrics.num_alive_tasks() != 0 {
            poll.tick().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("GP dispatch did not drain: {:?}", manager.task(id)));
    let task = manager.task(id).unwrap();
    assert_eq!(task.status, TaskStatus::Cancelled, "{task:?}");
    assert_eq!(task.run_epoch, 1, "{task:?}");
    assert_eq!(task.error_message, None);
    assert_eq!(task.wait_reason, None);
    assert_eq!(task.wait_started_at, None);
    assert!(manager.gp_live_progress(id).is_none());
    drop((router, manager));
    tmp.close().unwrap();
}
