use super::*;

#[test]
fn failed_prerequisite_only_finishes_its_still_waiting_seeds_once() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
    let manager = TaskManager::new(JobsConfig::new(layout)).unwrap();
    let factors = manager.factor_service();
    let seed = |name: &str| {
        create_test_study(&factors, name, false);
        factors
            .create_study_seed_run(Some(name), &StudySeedOptions { auto_curate: true })
            .unwrap()
            .id
    };
    let waiting = seed("waiting");
    let cancelled = seed("cancelled");
    let rebound = seed("rebound");
    manager
        .db_pool()
        .write_tx(|tx| {
            let stamp = now();
            let create = || {
                TaskStore::create_task_with_submitter_in(
                    tx,
                    TaskKind::Curation,
                    "curation",
                    None,
                    TaskPriority::Normal,
                    None,
                    None,
                    &stamp,
                )
            };
            let first = create()?;
            tx.execute(
                "UPDATE study_seed_runs SET curation_task_id=?1, curation_target_max_factor_id=1",
                [first],
            )?;
            let claimed = TaskStore::claim_next_task_in(tx, 1, &stamp)?.unwrap();
            assert_eq!(claimed.task_id, first);
            let failed = TaskStore::transition_task_state_in(
                tx,
                first,
                claimed.state_version,
                Failed,
                &stamp,
            )?;
            let next = create()?;
            let before_cancel = current(tx, cancelled)?;
            let before_rebind = current(tx, rebound)?;
            TaskStore::transition_task_state_in(
                tx,
                cancelled,
                before_cancel.state_version,
                Cancelled,
                &stamp,
            )?;
            tx.execute(
                "UPDATE study_seed_runs SET curation_task_id=? WHERE task_id=?",
                params![next, rebound],
            )?;

            fail_waiting_seed_in(tx, &before_cancel, &failed, &stamp)?;
            fail_waiting_seed_in(tx, &before_rebind, &failed, &stamp)?;
            let original = current(tx, waiting)?;
            let mut stale = failed.clone();
            stale.run_epoch -= 1;
            fail_waiting_seed_in(tx, &original, &stale, &stamp)?;
            let mut stale_seed = original.clone();
            stale_seed.run_epoch += 1;
            fail_waiting_seed_in(tx, &stale_seed, &failed, &stamp)?;
            assert_eq!(current(tx, waiting)?.status, Queued);

            reconcile_seed_curation_prereqs_in(tx)?;
            reconcile_seed_curation_prereqs_in(tx)?;
            let task = current(tx, waiting)?;
            assert_eq!(
                (task.status, task.run_epoch, task.state_version),
                (Failed, 0, original.state_version + 1)
            );
            assert!(task.finished_at.is_some() && task.started_at.is_none());
            assert!(
                task.error_message
                    .unwrap()
                    .contains(&format!("curation task #{first}"))
            );
            assert_eq!(current(tx, cancelled)?.status, Cancelled);
            assert_eq!(current(tx, rebound)?.status, Queued);
            assert_eq!(
                tx.query_row(
                    "SELECT count(*) FROM task_events WHERE task_id=? AND to_status='failed'",
                    [waiting],
                    |r| r.get::<_, i64>(0)
                )?,
                1
            );
            assert_eq!(
                TaskStore::claim_next_task_in(tx, 1, &stamp)?
                    .unwrap()
                    .task_id,
                next
            );
            Ok::<_, JobsError>(())
        })
        .unwrap();
}
