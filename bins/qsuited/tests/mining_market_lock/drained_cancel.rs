//! HTTP is still open while daily GC finishes after the scheduler has drained.
use super::*;
use qsuite_jobs::JobStatus;
use std::sync::mpsc as sync;

// The coordinator releases its pin guard immediately after taking the GC lock.
struct PinGuard(sync::Sender<()>, sync::Receiver<()>);
impl Drop for PinGuard {
    fn drop(&mut self) {
        let _ = self.0.send(());
        let _ = self.1.recv_timeout(LIMIT);
    }
}

fn maintenance(m: &JobManager) -> impl FnOnce() {
    let (locked, acquired) = sync::channel();
    let (release, resume) = sync::channel();
    let root = m.layout().market_dir();
    let thread = std::thread::spawn(move || {
        qsuite_store::execute_market_gc_coordinated(
            &root,
            Default::default(),
            std::time::SystemTime::now(),
            || Ok::<_, qsuite_store::StoreError>((Default::default(), PinGuard(locked, resume))),
        )
        .unwrap()
    });
    acquired.recv_timeout(LIMIT).unwrap();
    move || {
        release.send(()).unwrap();
        assert!(thread.join().unwrap().warnings.is_empty());
    }
}

#[derive(Debug, Clone, Copy)]
enum Cancel {
    Archive,
    Batch,
    Task,
    Job,
    Proposal,
}

async fn after_drain(action: Cancel) -> TaskStatus {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(true);
    let (id, arena, proposal) = submit(&router).await;
    let scheduler = start(&m).await;
    let response = f.request().await;
    let release = maintenance(&m);
    response.send(()).unwrap();
    let run = waiting(&m, id, "backoff").await;
    shutdown(scheduler).await;
    let drained = m.task(id).unwrap();
    assert_eq!(drained.status, TaskStatus::Running);
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);

    if matches!(action, Cancel::Batch) {
        let jobs = m.cancel_arena_jobs(arena).unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].status, JobStatus::Cancelled);
    } else {
        let (method, path, body) = match action {
            Cancel::Archive => (
                Method::PUT,
                format!("/api/mining-arenas/{arena}"),
                Some(json!({"status":"archived"})),
            ),
            Cancel::Task => (
                Method::POST,
                format!("/api/tasks/{id}/cancel"),
                Some(json!({"expected_state_version":drained.state_version})),
            ),
            Cancel::Job => (Method::POST, format!("/api/jobs/{id}/cancel"), None),
            Cancel::Proposal => (
                Method::POST,
                format!("/api/llm-proposals/{proposal}/cancel"),
                Some(json!({})),
            ),
            Cancel::Batch => unreachable!(),
        };
        api(&router, method, &path, body, StatusCode::OK).await;
    }
    assert!(matches!(
        f.store.with_market_read_lock(|| Ok(())),
        Err(qsuite_store::StoreError::LockBusy(_))
    ));
    let cancelled = m.task(id).unwrap();
    assert_eq!(cancelled.status, TaskStatus::Cancelled, "{action:?}");
    assert_eq!(cancelled.run_epoch, drained.run_epoch);
    assert_eq!(m.store().get_job(id).unwrap().status, JobStatus::Cancelled);
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);
    release();
    drop((router, m));
    let (m, _) = f.open(true);
    let scheduler = start(&m).await;
    shutdown(scheduler).await;
    let reopened = m.task(id).unwrap();
    assert_eq!(reopened.run_epoch, cancelled.run_epoch);
    assert_eq!(reopened.state_version, cancelled.state_version);
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);
    f.assert_calls(1);
    reopened.status
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn archive_after_drain_finishes_before_gc_unlocks() {
    assert_eq!(after_drain(Cancel::Archive).await, TaskStatus::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn arena_batch_after_drain_returns_terminal_job() {
    assert_eq!(after_drain(Cancel::Batch).await, TaskStatus::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn single_cancels_after_drain_do_not_wait_for_recovery() {
    for action in [Cancel::Job, Cancel::Task, Cancel::Proposal] {
        assert_eq!(after_drain(action).await, TaskStatus::Cancelled);
    }
}
