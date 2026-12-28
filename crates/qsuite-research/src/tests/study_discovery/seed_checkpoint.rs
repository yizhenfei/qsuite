use super::*;
use qsuite_storage::tasks::TaskCheckpoint;

fn start(store: &FactorService, data: &DataEngine, name: &str) -> i64 {
    let run = store
        .create_study_seed_run(Some(name), &StudySeedOptions { auto_curate: false })
        .unwrap();
    store.mark_study_seed_run_running(run.id, false).unwrap();
    let manifest = data.verify_pinned_manifest().unwrap();
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET stage='selecting' WHERE task_id=?",
                [run.id],
            )?;
            let cursor = FactorService::seed_checkpoint_cursor_in(tx, run.id)?;
            TaskStore::bind_task_snapshot_in(tx, run.id, 1, manifest.as_str(), &cursor, NOW)?;
            Ok(())
        })
        .unwrap();
    run.id
}

fn checkpoint(db: &Connection, id: i64) -> TaskCheckpoint {
    db.query_row(
        "SELECT * FROM task_checkpoints WHERE task_id=?",
        [id],
        TaskCheckpoint::from_row,
    )
    .unwrap()
}

fn restart(store: &FactorService, id: i64) {
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='queued',run_epoch=run_epoch+1 WHERE task_id=?",
                [id],
            )?;
            let task = TaskStore::claim_next_task_in(tx, 1, NOW)?.unwrap();
            assert_eq!((task.task_id, task.run_epoch), (id, 3));
            Ok(())
        })
        .unwrap();
}

#[test]
fn seed_checkpoint_failure_rolls_back_evaluations_and_progress() {
    let (f, mut data) = unseeded();
    let store = &f.store;
    let id = start(store, &data, STUDY);
    let db = Connection::open(store.path()).unwrap();
    let first = checkpoint(&db, id);
    db.execute_batch(
        "CREATE TRIGGER reject_progress BEFORE UPDATE ON task_checkpoints
        WHEN json_extract(NEW.cursor_json,'$.evaluated')>0
        BEGIN SELECT RAISE(ABORT, 'seed progress failure'); END;",
    )
    .unwrap();
    let run = |data: &mut DataEngine| {
        store.execute_study_seed_run(id, data, Some(&ComputePool::new(2)), None)
    };
    let e = run(&mut data).unwrap_err();
    assert!(e.to_string().contains("seed progress failure"), "{e}");
    let cp = checkpoint(&db, id);
    assert_eq!(cp.commit_seq, 2);
    assert_eq!(cp.snapshot_ref, first.snapshot_ref);
    assert_eq!(
        cp.cursor_json,
        FactorService::seed_checkpoint_cursor_in(&db, id).unwrap()
    );
    assert_eq!(
        serde_json::from_str::<Value>(&cp.cursor_json).unwrap(),
        json!({"segment":1,"phase":"evaluating","evaluated":0,"total":4})
    );
    assert_eq!(counts(&db).3, 0);
    assert_eq!(store.get_study_seed_run(id).unwrap().evaluated_count, 0);
    db.execute_batch("DROP TRIGGER reject_progress").unwrap();
    restart(store, id);
    for proof in [&first, &cp] {
        FactorService::validate_seed_checkpoint_in(&db, id, proof).unwrap();
    }
    let mut corrupt = cp.clone();
    corrupt.snapshot_ref = None;
    assert!(FactorService::validate_seed_checkpoint_in(&db, id, &corrupt).is_err());
    corrupt = cp.clone();
    corrupt.cursor_json = first.cursor_json;
    assert!(FactorService::validate_seed_checkpoint_in(&db, id, &corrupt).is_err());
    store.mark_study_seed_run_running(id, true).unwrap();
    run(&mut data).unwrap();
    let finished = checkpoint(&db, id);
    assert_eq!(finished.snapshot_ref, cp.snapshot_ref);
    assert_eq!(
        finished.cursor_json,
        FactorService::seed_checkpoint_cursor_in(&db, id).unwrap()
    );
    assert!(finished.commit_seq > cp.commit_seq);
    assert_eq!(store.get_study_seed_run(id).unwrap().evaluated_count, 4);
}

#[test]
fn legacy_hot_recovery_requires_complete_committed_evidence() {
    let (f, mut data) = seeded();
    let store = &f.store;
    add_study(store, "hot");
    let id = start(store, &data, "hot");
    let db = Connection::open(store.path()).unwrap();
    let old = checkpoint(&db, id);
    db.execute_batch(
        "CREATE TRIGGER hold_completion BEFORE UPDATE OF status ON tasks
        WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT, 'stop after batch'); END;",
    )
    .unwrap();
    let run = |data: &mut DataEngine| {
        store.execute_study_seed_run(id, data, Some(&ComputePool::new(2)), None)
    };
    let e = run(&mut data).unwrap_err();
    assert!(e.to_string().contains("stop after batch"), "{e}");
    db.execute_batch("DROP TRIGGER hold_completion").unwrap();
    assert_eq!(store.get_study_seed_run(id).unwrap().eval_cache_hits, 4);
    let latest = checkpoint(&db, id);
    assert_eq!(latest.commit_seq, 3);
    assert!(FactorService::validate_seed_checkpoint_in(&db, id, &old).is_err());
    restart(store, id);
    let check = || FactorService::validate_seed_checkpoint_in(&db, id, &old);
    check().unwrap();
    FactorService::validate_seed_checkpoint_in(&db, id, &latest).unwrap();
    for statement in [
        "UPDATE tasks SET stage='unknown' WHERE task_id=?",
        "UPDATE study_seed_inputs SET candidate_ids_json='[1,1,3,4]' WHERE task_id=?",
        "UPDATE study_seed_inputs SET candidate_ids_json='[1,2,3,9]' WHERE task_id=?",
        "UPDATE study_seed_runs SET report_json=NULL WHERE task_id=?",
        "UPDATE study_seed_runs SET report_json=json_set(report_json,'$.eval_cache_hits',0) WHERE task_id=?",
        "UPDATE study_seed_runs SET eval_cache_hits=0 WHERE task_id=?",
        "UPDATE study_seed_runs SET synced_count=0 WHERE task_id=?",
        "DELETE FROM study_seed_run_items WHERE run_id=? AND factor_id=2",
        "DELETE FROM study_seed_inputs WHERE task_id=?",
        "DELETE FROM task_events WHERE task_id=? AND event_kind='snapshot_bound'",
    ] {
        let tx = db.unchecked_transaction().unwrap();
        assert_ne!(tx.execute(statement, [id]).unwrap(), 0);
        assert!(check().is_err(), "{statement}");
        tx.rollback().unwrap();
    }
    check().unwrap();
    store.mark_study_seed_run_running(id, true).unwrap();
    run(&mut data).unwrap();
    let saved = store.get_study_seed_run(id).unwrap();
    assert_eq!(saved.status, StudySeedRunStatus::Completed);
    assert_eq!((saved.eval_cache_hits, saved.evaluated_count), (4, 4));
    assert_eq!(counts(&db).3, 4);
}
