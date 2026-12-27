use super::*;
use qsuite_factor_service::CurationRunMode;
use qsuite_jobs::JobsConfig;
use qsuite_storage::{PathSource, StorageLayout, tasks::TaskStatus};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};

fn fixture() -> (tempfile::TempDir, JobManager, StorageMaintenanceWorker) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = JobsConfig::new(StorageLayout::new(dir.path().join("home"), PathSource::Cli));
    cfg.worker.local_enabled = false;
    cfg.storage.backup_enabled = false;
    let manager = JobManager::new(cfg).unwrap();
    let maintenance =
        StorageMaintenanceWorker::new(manager.clone(), manager.storage_settings().clone());
    (dir, manager, maintenance)
}

#[tokio::test]
async fn request_already_on_the_socket_is_served_after_startup() {
    let (dir, manager, maintenance) = fixture();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    client
        .write_all(b"GET /api/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let signal = async {
        let mut response = String::new();
        client.read_to_string(&mut response).await?;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(manager.is_scheduler_running());
        Ok(())
    };
    timeout(
        Duration::from_secs(30),
        serve(
            listener,
            manager.clone(),
            maintenance,
            dir.path().join("web"),
            AuthService::disabled(),
            signal,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!manager.is_scheduler_running());
}

#[tokio::test]
async fn shutdown_before_scheduler_poll_leaves_queued_work_unclaimed() {
    let (dir, manager, maintenance) = fixture();
    manager.disable_auto_dispatch();
    let task = manager
        .trigger_curation(CurationRunMode::Incremental, false)
        .await
        .unwrap();
    serve(
        TcpListener::bind("127.0.0.1:0").await.unwrap(),
        manager.clone(),
        maintenance,
        dir.path().join("web"),
        AuthService::disabled(),
        std::future::ready(Ok(())),
    )
    .await
    .unwrap();
    let task = manager.task(task.task_id).unwrap();
    assert_eq!((task.status, task.run_epoch), (TaskStatus::Queued, 0));
    assert!(!manager.is_scheduler_running());
}
