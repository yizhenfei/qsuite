use super::*;
use qsuite_storage::{PathSource, StorageLayout};

fn fixture() -> (tempfile::TempDir, JobManager) {
    let dir = tempfile::tempdir().unwrap();
    let m = JobManager::new(JobsConfig::new(StorageLayout::new(
        dir.path().into(),
        PathSource::Cli,
    )))
    .unwrap();
    m.disable_auto_dispatch();
    m.db_pool().write_tx(|tx|{
        tx.execute_batch(
            "INSERT INTO mining_arenas(id,name,universe,benchmark,neutralize,exec_price,
                start_date,end_date,created_at,updated_at)
             VALUES(1,'mixed','all-stock','000300.SH','none','open','2024-01-05','2024-01-24','t','t');
             INSERT INTO tasks(task_id,kind,title,priority,status,created_at,enqueued_at,updated_at)
             VALUES (1,'mining','retiring',2,'queued','t','t','t'),(2,'mining','executing',2,'queued','t','t','t'),
                    (3,'mining','queued',2,'queued','t','t','t'),(4,'mining','completed',2,'queued','t','t','t'),
                    (5,'mining','failed',2,'queued','t','t','t');
             INSERT INTO jobs(task_id,mining_arena_id,model_id,pricing_model,currency,
                max_cost_per_factor,window_secs,max_total_cost,max_total_output_tokens)
             SELECT task_id,1,1,'mock','CNY','',3600,'10.00',20 FROM tasks;
             UPDATE tasks SET status='running',run_epoch=1 WHERE task_id!=3;"
        )
    }).unwrap();
    m.finish(&m.task(4).unwrap(), TaskOutcome::Completed, 7)
        .unwrap();
    m.finish(
        &m.task(5).unwrap(),
        TaskOutcome::Failed("prior failure".into()),
        9,
    )
    .unwrap();
    (dir, m)
}

fn register(m: &JobManager, id: i64) -> watch::Sender<ControlSignal> {
    let (send, _) = watch::channel(ControlSignal::Run);
    m.inner.active.lock().unwrap().insert(id, send.clone());
    send
}

#[tokio::test]
async fn mixed_archive_between_finish_and_unregister_closes_each_epoch_once() {
    let (_dir, m) = fixture();
    let prior = [4, 5].map(|id| m.task(id).unwrap());
    let retired = register(&m, 1);
    let active = register(&m, 2);
    let first = m.task(1).unwrap();
    let second = m.task(2).unwrap();
    m.finish(&first, TaskOutcome::Interrupted, 12).unwrap();
    assert_eq!(m.task(1).unwrap().status, Running);
    let archive = || {
        m.update_mining_arena(
            "mixed",
            UpdateMiningArenaInput {
                status: Some(MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap()
    };
    archive();
    assert_eq!(*retired.borrow(), ControlSignal::Cancel);
    assert_eq!(*active.borrow(), ControlSignal::Cancel);
    assert_eq!(m.task(1).unwrap().status, Cancelling);
    assert_eq!(m.task(2).unwrap().status, Cancelling);
    assert_eq!(m.task(3).unwrap().status, Cancelled);
    m.unregister(1, first.run_epoch, &retired, true)
        .await
        .unwrap();
    assert_eq!(m.task(1).unwrap().status, Cancelled);
    assert_eq!(m.task(2).unwrap().status, Cancelling);
    m.finish(&second, TaskOutcome::Completed, 19).unwrap();
    m.unregister(2, second.run_epoch, &active, false)
        .await
        .unwrap();
    let states = [1, 2, 3].map(|id| m.task(id).unwrap());
    assert!(states.iter().all(|task| task.status == Cancelled));
    archive();
    assert!(m.cancel_arena_jobs(1).unwrap().is_empty());
    assert_eq!([1, 2, 3].map(|id| m.task(id).unwrap()), states);
    assert_eq!([4, 5].map(|id| m.task(id).unwrap()), prior);
    let elapsed: i64 = m
        .db_pool()
        .read()
        .query_row("SELECT sum(total_wall_ms) FROM task_stats", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(elapsed, 7 + 9 + 12 + 19);
    assert!(m.inner.active.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delayed_signal_and_unregister_cannot_target_a_new_executor() {
    let (_dir, m) = fixture();
    let old = register(&m, 1);
    let task = m
        .db_pool()
        .write_tx(|tx| TaskStore::cancel_task_in(tx, 1, None, None, None, "t"))
        .unwrap();
    old.send_replace(ControlSignal::Cancel);
    m.db_pool()
        .write_tx(|tx| tx.execute("UPDATE tasks SET run_epoch=run_epoch+1 WHERE task_id=1", []))
        .unwrap();
    let new = register(&m, 1);
    assert!(m.signal_cancel_and_finalize_inactive(&task).is_err());
    m.unregister(1, task.run_epoch, &old, true).await.unwrap();
    assert_eq!(*new.borrow(), ControlSignal::Run);
    assert!(m.inner.active.lock().unwrap()[&1].same_channel(&new));
    assert_eq!(m.task(1).unwrap().status, Cancelling);
    new.send_replace(ControlSignal::Cancel);
    m.unregister(1, task.run_epoch + 1, &new, true)
        .await
        .unwrap();
    assert_eq!(m.task(1).unwrap().status, Cancelled);
}
