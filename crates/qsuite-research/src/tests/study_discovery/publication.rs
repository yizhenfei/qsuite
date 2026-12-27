use super::*;
use qsuite_storage::tasks::TaskStatus;

fn running_build(store: &FactorService, data: &DataEngine, spec: Value) -> (i64, i64, i64) {
    let set = create(store, json!({"name":"publish","spec":spec})).unwrap();
    let task = claim(store, data, &set);
    let plan = store.prepare_factor_set_build(task).unwrap();
    (task, plan.study.id, plan.set_id)
}

fn state(db: &Connection, task: i64) -> (TaskStatus, i64, i64, i64) {
    db.query_row(
        "SELECT t.status,s.factor_count, (SELECT count(*) FROM study_factor_set_items WHERE set_id=s.id),
        (SELECT count(*) FROM task_events WHERE task_id=t.task_id AND to_status='completed')
        FROM tasks t JOIN study_factor_set_tasks b USING(task_id) JOIN study_factor_sets s ON s.id=b.set_id WHERE t.task_id=?",
        [task], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))
    ).unwrap()
}

#[test]
fn terminal_failure_rolls_back_members_and_retry_completes_once() {
    let (f, mut data) = seeded();
    let store = &f.store;
    let (task, study, set) = running_build(store, &data, json!({"eval_end":PIT}));
    let db = Connection::open(store.path()).unwrap();
    assert!(!store.finish_saved_static_factor_set(task, 1).unwrap());
    assert!(matches!(
        store.complete_factor_set_build(task,1,study,1,set,&[],None,&[]),
        Err(FactorServiceError::InvalidInput(s)) if s.contains("at least one factor")
    ));
    assert!(
        !store
            .complete_factor_set_build(task, 2, study, 1, set, &[(3, 0)], None, &[])
            .unwrap()
    );
    db.execute_batch(
        "CREATE TRIGGER abort_publication BEFORE UPDATE OF status ON tasks
         WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT, 'stop finalization'); END;",
    )
    .unwrap();
    let run = |data: &mut DataEngine| {
        store.execute_study_factor_set_build(task, data, Some(&ComputePool::new(2)), None)
    };
    let error = run(&mut data).unwrap_err();
    assert!(error.to_string().contains("stop finalization"), "{error}");
    assert_eq!(state(&db, task), (TaskStatus::Running, 0, 0, 0));
    assert!(
        db.query_row(
            "SELECT eval_config_hash IS NULL FROM study_factor_sets WHERE id=?",
            [set],
            |r| r.get::<_, bool>(0)
        )
        .unwrap()
    );
    let reports = counts(&db).3;
    db.execute_batch("DROP TRIGGER abort_publication").unwrap();
    let saved = run(&mut data).unwrap().unwrap();
    assert_eq!(sorted(saved.factor_ids), [1, 2, 3, 4]);
    assert_eq!(counts(&db).3, reports);
    assert_eq!(state(&db, task), (TaskStatus::Completed, 4, 4, 1));
    tighten(store);
    assert!(
        !store
            .complete_factor_set_build(task, 1, study, 1, set, &[(1, 0)], None, &[])
            .unwrap()
    );
    assert_eq!(state(&db, task), (TaskStatus::Completed, 4, 4, 1));
}

#[test]
fn recovered_static_publication_needs_matching_claim_checkpoint_and_members() {
    let (f, mut data) = seeded();
    let store = &f.store;
    let (task, _, set) = running_build(
        store,
        &data,
        json!({"max_abs_rank_corr":0.95,"sources":["gp"],"field_group_quotas":{"ohlcv":{"min":2}}}),
    );
    let db = Connection::open(store.path()).unwrap();
    let guard = store.study_dispatch_guard(task, 1).unwrap().unwrap();
    assert!(guard.allowed_in(&db, false).unwrap());
    // Keep the real screening checkpoint but simulate the pre-upgrade split
    // after publication. The HTTP upgrade probe uses the original binary.
    db.execute_batch(
        "CREATE TRIGGER stop_at_completion BEFORE UPDATE OF status ON tasks
         WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT, 'stop at completion'); END;",
    )
    .unwrap();
    let err = store
        .execute_study_factor_set_build(task, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap_err();
    assert!(err.to_string().contains("stop at completion"), "{err}");
    db.execute_batch("DROP TRIGGER stop_at_completion").unwrap();
    db.execute(
        "INSERT INTO study_factor_set_items(set_id,factor_id,folded_count) VALUES(?,3,0)",
        [set],
    )
    .unwrap();
    assert!(store.finish_saved_static_factor_set(task, 1).is_err());
    db.execute(
        "UPDATE study_factor_sets SET factor_count=1 WHERE id=?",
        [set],
    )
    .unwrap();
    assert!(store.finish_saved_static_factor_set(task, 1).is_err());
    db.execute(
        "UPDATE tasks SET status='queued', run_epoch=run_epoch+1 WHERE task_id=?",
        [task],
    )
    .unwrap();
    assert!(matches!(
        guard.allowed_in(&db, false),
        Err(FactorServiceError::Interrupted(_))
    ));
    let epoch = store
        .write_tx(|tx| {
            Ok(TaskStore::claim_next_task_in(tx, 1, NOW)?
                .unwrap()
                .run_epoch)
        })
        .unwrap();
    assert!(store.study_dispatch_guard(task, 1).is_err());
    assert!(guard.allowed_in(&db, false).is_err());
    assert!(store.finish_saved_static_factor_set(task, 1).is_err());
    tighten(store);
    let guard = store.study_dispatch_guard(task, epoch).unwrap().unwrap();
    assert!(!guard.allowed_in(&db, false).unwrap());
    assert!(matches!(
        guard.check_frozen_in(&db),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    db.execute(
        "UPDATE study_factor_set_inputs SET factor_id=999 WHERE task_id=? AND factor_id=3",
        [task],
    )
    .unwrap();
    assert!(store.finish_saved_static_factor_set(task, epoch).is_err());
    db.execute(
        "UPDATE study_factor_set_inputs SET factor_id=3 WHERE task_id=? AND factor_id=999",
        [task],
    )
    .unwrap();
    db.execute(
        "UPDATE task_checkpoints SET schema_version=5 WHERE task_id=?",
        [task],
    )
    .unwrap();
    assert!(store.finish_saved_static_factor_set(task, epoch).is_err());
    db.execute(
        "UPDATE task_checkpoints SET schema_version=1 WHERE task_id=?",
        [task],
    )
    .unwrap();
    assert!(store.finish_saved_static_factor_set(task, epoch).is_err());
    let shortfall = json!([{"field_group":"ohlcv","required_min":2,"actual_count":1}]);
    db.execute(
        "UPDATE study_factor_sets SET quota_shortfalls_json=? WHERE id=?",
        rusqlite::params![shortfall.to_string(), set],
    )
    .unwrap();
    db.execute(
        "UPDATE study_factor_set_items SET folded_count=7 WHERE set_id=?",
        [set],
    )
    .unwrap();
    assert!(store.finish_saved_static_factor_set(task, epoch).is_err());
    db.execute(
        "UPDATE study_factor_set_items SET folded_count=0 WHERE set_id=?",
        [set],
    )
    .unwrap();
    assert_eq!(state(&db, task), (TaskStatus::Running, 1, 1, 0));
    assert!(store.finish_saved_static_factor_set(task, epoch).unwrap());
    assert_eq!(state(&db, task), (TaskStatus::Completed, 1, 1, 1));
    assert!(store.finish_saved_static_factor_set(task, epoch).is_err());
}

#[test]
fn strict_dispatch_requires_current_claim_even_with_checked_inputs() {
    let (f, data) = seeded();
    let store = &f.store;
    tighten(store);
    let (task, study, set) = running_build(store, &data, json!({"eval_end":PIT}));
    let db = Connection::open(store.path()).unwrap();
    let guard = store.study_dispatch_guard(task, 1).unwrap().unwrap();
    assert!(!guard.allowed_in(&db, true).unwrap());
    guard.check_frozen_in(&db).unwrap();
    assert!(guard.allowed_in(&db, false).unwrap());
    store
        .write_tx(|tx| {
            TaskStore::cancel_task_in(tx, task, None, None, None, NOW)?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        guard.allowed_in(&db, false),
        Err(FactorServiceError::Interrupted(_))
    ));
    assert!(
        !store
            .complete_factor_set_build(task, 1, study, 1, set, &[(1, 0)], None, &[])
            .unwrap()
    );
    assert_eq!(state(&db, task), (TaskStatus::Cancelling, 0, 0, 0));
}
