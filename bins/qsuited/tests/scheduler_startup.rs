mod common;

use axum::http::{Method, StatusCode};
use common::api;
use qsuite_factor_service::CurationRunMode;
use qsuite_jobs::{BackgroundTaskStatus, JobManager, JobsConfig, JobsError};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::WorkerServerConfig,
    tasks::{TaskStatus, TaskStore},
};
use qsuited::http::build_router;
use serde_json::json;
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    process::Command,
    task::{Context, Waker},
    time::Duration,
};
use tokio::{
    sync::{oneshot, watch},
    time::{sleep, timeout},
};

#[test]
fn worker_listener_failure_never_announces_http_readiness() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("qsuited.toml");
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    fs::write(
        &config,
        format!(
            "[paths]\nhome_dir='home'\n[server]\nbind='127.0.0.1:0'\n\
             [worker_server]\nbind='{}'\nauth_token='test-token'\n[storage]\nbackup_enabled=false\n",
            occupied.local_addr().unwrap()
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .arg("--config")
        .arg(config)
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("Address already in use"), "{stderr}");
    assert!(!stderr.contains("qsuited listening"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
}

fn manager_with_worker_server(bind: SocketAddr, local: bool) -> (tempfile::TempDir, JobManager) {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    let mut config = JobsConfig::new(layout);
    config.worker.local_enabled = local;
    if local {
        config.qworker_bin = common::worker::binary();
        config.worker.compute_threads = Some(2);
    }
    config.worker_server = Some(WorkerServerConfig {
        bind: Some(bind),
        auth_token: Some("test-token".into()),
        ..Default::default()
    });
    (dir, JobManager::new(config).unwrap())
}

#[tokio::test]
async fn failed_start_releases_ownership_for_standalone_dispatch() {
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let (_dir, manager) = manager_with_worker_server(occupied.local_addr().unwrap(), true);
    let (_stop, shutdown) = watch::channel(false);
    let (notify, ready) = oneshot::channel();
    let error = manager
        .run_scheduler_with_ready(shutdown, Some(notify))
        .await
        .unwrap_err();
    assert!(matches!(error, JobsError::Io(e) if e.kind() == std::io::ErrorKind::AddrInUse));
    assert!(ready.await.is_err());
    assert!(!manager.is_scheduler_running());
    drop(occupied);
    let task = timeout(
        Duration::from_secs(30),
        manager.trigger_curation(CurationRunMode::Incremental, true),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(task.status, BackgroundTaskStatus::Completed);
    assert_eq!(manager.task(task.task_id).unwrap().run_epoch, 1);
}

#[tokio::test]
async fn readiness_follows_recovery_and_the_daemon_drains_the_reclaimed_gp() {
    let (dir, manager) = manager_with_worker_server("127.0.0.1:0".parse().unwrap(), false);
    manager.disable_auto_dispatch();
    let router = build_router(manager.clone(), dir.path().join("web"));
    let arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name": "startup", "universe": "all-stock", "benchmark": "000300.SH",
            "start_date": "2019-01-02", "end_date": "2022-12-30", "ic_horizon": 5
        })),
        StatusCode::CREATED,
    )
    .await;
    let gp = api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{}/gp-runs", arena["id"]),
        Some(json!({"name":"interrupted","config":{"name":"interrupted"}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = gp["task_id"].as_i64().unwrap();

    let (stop, shutdown) = watch::channel(false);
    let (notify, mut ready) = oneshot::channel();
    let owner = manager.clone();
    let mut scheduler =
        Box::pin(async move { owner.run_scheduler_with_ready(shutdown, Some(notify)).await });
    // Poll once while the interrupted claim still holds the write transaction.
    // The scheduler owns the lock, but recovery cannot have committed yet.
    manager
        .db_pool()
        .write_tx(|tx| {
            let task =
                TaskStore::claim_next_task_in(tx, 1, &chrono::Utc::now().to_rfc3339())?.unwrap();
            assert_eq!((task.task_id, task.run_epoch), (id, 1));
            assert!(
                scheduler
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(manager.is_scheduler_running());
            assert_eq!(ready.try_recv(), Err(oneshot::error::TryRecvError::Empty));
            Ok::<_, qsuite_storage::StorageError>(())
        })
        .unwrap();

    let scheduler = tokio::spawn(scheduler);
    ready.await.unwrap();
    assert!(manager.cluster_status().worker_server_addr.is_some());
    assert!(matches!(
        manager.run_scheduler(stop.subscribe()).await,
        Err(JobsError::Conflict(message)) if message == "scheduler already running"
    ));
    let waiting = timeout(Duration::from_secs(30), async {
        loop {
            let task = manager.task(id).unwrap();
            if task.wait_reason.as_deref() == Some("worker") {
                break task;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    // One epoch fences the interrupted owner, one claims its task.
    let waiting = waiting.unwrap();
    assert_eq!(
        (waiting.status, waiting.run_epoch),
        (TaskStatus::Running, 3)
    );
    let task = manager.task(id).unwrap();
    assert_eq!((task.status, task.run_epoch), (TaskStatus::Queued, 3));
    assert_eq!((task.wait_reason, task.wait_started_at), (None, None));
    assert!(!manager.is_scheduler_running());
}
