use qsuite_jobs::{JobManager, TaskActor, UpdateSiteSettingsInput};
use qsuite_storage::tasks::{TaskKind, TaskStatus};
use std::time::Duration;
use tokio::time::{error::Elapsed, interval, timeout};

// Keep automatic dispatch active. These submission tests have no market data,
// so hold the builds at worker admission until the test cancels them.
pub fn hold_for_worker(manager: &JobManager) {
    manager
        .update_site_settings(UpdateSiteSettingsInput {
            local_enabled: Some(false),
            ..Default::default()
        })
        .unwrap();
}

pub async fn finish_local_task<T>(
    manager: &JobManager,
    id: i64,
    terminal: Result<T, Elapsed>,
) -> T {
    // On timeout, cancel the task before draining. The original timeout must
    // still fail the test, even if the task completed concurrently.
    let cancellation = terminal
        .as_ref()
        .err()
        .map(|_| manager.cancel_for_actor(&TaskActor::Admin, id, None, None, None));
    wait_for_local_worker_exit(manager, id).await;
    terminal
        .unwrap_or_else(|err| panic!("task {id} timed out: {err}, cancellation: {cancellation:?}"))
}

// A terminal task can still be shutting down its local qworker. The cluster
// removes its config and restores local_enabled after joining the child.
// A separate grace timer can outlive the worker on this runtime.
pub async fn wait_for_local_worker_exit(manager: &JobManager, id: i64) {
    let config = manager.layout().local_worker_config_path();
    let mut poll = interval(Duration::from_millis(10));
    timeout(Duration::from_secs(5), async {
        loop {
            let cluster = manager.cluster_status();
            if cluster.local_enabled
                && cluster.workers.is_empty()
                && !config.try_exists().unwrap()
                && matches!(
                    manager.task(id).unwrap().status,
                    TaskStatus::Completed | TaskStatus::Cancelled | TaskStatus::Failed
                )
            {
                break;
            }
            poll.tick().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "local worker did not exit for task {id}: {:?}",
            manager.task(id)
        )
    });
}

pub async fn cancel_and_drain(manager: &JobManager, ids: &[i64]) {
    let metrics = tokio::runtime::Handle::current().metrics();
    let mut poll = interval(Duration::from_millis(10));
    timeout(Duration::from_secs(5), async {
        for &id in ids {
            loop {
                let task = manager.task(id).unwrap();
                if task.wait_reason.as_deref() == Some("worker") {
                    assert_eq!(task.kind, TaskKind::FactorSet);
                    assert_eq!(task.status, TaskStatus::Running, "{task:?}");
                    manager.cancel(id, task.state_version).unwrap();
                    break;
                }
                assert!(
                    matches!(task.status, TaskStatus::Queued | TaskStatus::Running),
                    "{task:?}"
                );
                poll.tick().await;
            }
        }
        // These tests own their runtimes and have no worker grace timers.
        // Wait for finalization and for the standalone listeners to close.
        while metrics.num_alive_tasks() != 0 {
            poll.tick().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "factor set builds did not drain ({} live tasks): {:?}",
            metrics.num_alive_tasks(),
            ids.iter().map(|&id| manager.task(id)).collect::<Vec<_>>()
        )
    });
    for &id in ids {
        let task = manager.task(id).unwrap();
        assert_eq!(task.status, TaskStatus::Cancelled, "{task:?}");
        assert_eq!(task.run_epoch, 1);
        assert_eq!(task.error_message, None);
        assert_eq!(task.wait_reason, None);
        assert_eq!(task.wait_started_at, None);
    }
}
