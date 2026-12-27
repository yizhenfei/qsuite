use super::*;
use qsuite_storage::PathSource;

fn claim(manager: &TaskManager, prior: i64) -> TaskRecord {
    manager
        .db_pool()
        .write_tx(|tx| {
            let id = TaskStore::create_task_in(
                tx,
                TaskKind::FactorSet,
                "build",
                None,
                TaskPriority::Normal,
                None,
                &now(),
            )?;
            let task = TaskStore::claim_next_task_in(tx, 1, &now())?.unwrap();
            assert_eq!(id, task.task_id);
            tx.execute(
                "UPDATE task_stats SET total_wall_ms=?,total_core_secs=3.25 WHERE task_id=?",
                [prior, id],
            )?;
            Ok::<_, JobsError>(task)
        })
        .unwrap()
}

fn stats(manager: &TaskManager, id: i64) -> (i64, f64, bool, i64) {
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT total_wall_ms,total_core_secs,is_finalized,
         (SELECT count(*) FROM task_events WHERE task_id=?1 AND to_status='completed')
         FROM task_stats WHERE task_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
}

#[test]
fn completed_build_settles_only_the_return_tail_and_preserves_zero() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
    let manager = TaskManager::new(crate::JobsConfig::new(layout.clone())).unwrap();
    for (prior, at_publication, elapsed) in [(0, 0, 0), (53, 0, 5), (231, 37, 37), (73, 900, 907)] {
        let task = claim(&manager, prior);
        let id = task.task_id;
        let epoch = task.run_epoch;
        assert_eq!(
            manager.claimed_status(id, epoch - 1).unwrap(),
            (Running, None)
        );
        let (status, base) = manager.claimed_status(id, epoch).unwrap();
        assert_eq!((status, base), (Running, Some(prior)));
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE task_stats SET total_wall_ms=total_wall_ms+? WHERE task_id=?",
                    [at_publication, id],
                )?;
                TaskStore::transition_task_state_in(tx, id, task.state_version, Completed, &now())?;
                Ok::<_, JobsError>(())
            })
            .unwrap();
        let committed = (prior + at_publication, 3.25, true, 1);
        assert_eq!(stats(&manager, id), committed);
        manager.recover_tasks().unwrap();
        assert_eq!(stats(&manager, id), committed);
        let mut old = task.clone();
        old.run_epoch -= 1;
        assert!(
            manager
                .finish_measured(&old, TaskOutcome::Completed, 9999, base)
                .is_err()
        );
        assert_eq!(stats(&manager, id), committed);
        for outcome in [
            TaskOutcome::Completed,
            TaskOutcome::Interrupted,
            TaskOutcome::Failed("after publication".into()),
        ] {
            manager
                .finish_measured(&task, outcome, elapsed, base)
                .unwrap();
            assert_eq!(stats(&manager, id), (prior + elapsed, 3.25, true, 1));
        }
        assert_eq!(manager.task(id).unwrap().status, Completed);
    }
    drop(manager);
    let reopened = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
    reopened.recover_tasks().unwrap();
    assert!(
        reopened
            .db_pool()
            .read()
            .prepare("SELECT 1 FROM tasks WHERE status<>'completed'")
            .unwrap()
            .exists([])
            .is_ok_and(|exists| !exists)
    );
    assert_eq!(
        reopened
            .db_pool()
            .read()
            .query_row("SELECT SUM(total_wall_ms) FROM task_stats", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        58 + 268 + 980
    );
}

#[test]
fn scheduler_owned_completion_and_interruption_charge_the_current_epoch_once() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
    let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
    let first = claim(&manager, 29);
    let id = first.task_id;
    manager
        .finish_measured(&first, TaskOutcome::Interrupted, 43, Some(29))
        .unwrap();
    assert_eq!(stats(&manager, id), (72, 3.25, false, 0));
    manager.recover_tasks().unwrap();
    let second = manager
        .db_pool()
        .write_tx(|tx| TaskStore::claim_next_task_in(tx, 1, &now()))
        .unwrap()
        .unwrap();
    assert_eq!(second.task_id, id);
    assert!(second.run_epoch > first.run_epoch);
    let (_, base) = manager.claimed_status(id, second.run_epoch).unwrap();
    assert_eq!(base, Some(72));
    assert!(
        manager
            .finish_measured(&first, TaskOutcome::Completed, 200, Some(29))
            .is_err()
    );
    manager
        .finish_measured(&second, TaskOutcome::Completed, 48, base)
        .unwrap();
    manager
        .finish_measured(&second, TaskOutcome::Completed, 48, base)
        .unwrap();
    assert_eq!(stats(&manager, id), (120, 3.25, true, 1));
}
