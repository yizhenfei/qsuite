use super::*;
use qsuite_storage::tasks::TaskStatus;
use std::time::{Duration, Instant};

fn stats(db: &Connection, task: i64) -> (TaskStatus, i64, f64, bool, i64, i64) {
    db.query_row(
        "SELECT t.status,s.total_wall_ms,s.total_core_secs,s.is_finalized,
         (SELECT count(*) FROM task_events WHERE task_id=t.task_id AND to_status='completed'),
         (SELECT count(*) FROM study_factor_set_items WHERE set_id=b.set_id)
         FROM tasks t JOIN task_stats s USING(task_id) JOIN study_factor_set_tasks b USING(task_id)
         WHERE t.task_id=?",
        [task],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )
    .unwrap()
}

#[test]
fn all_static_exits_commit_wall_with_members_and_rollback_together() {
    for spec in [
        json!({"eval_end":PIT}),
        json!({"eval_end":PIT,"max_abs_rank_corr":0.95}),
        json!({"eval_end":PIT,"max_abs_rank_corr":0.95,"exact_orthogonal":true}),
    ] {
        let (f, mut data) = seeded();
        let set = create(&f.store, json!({"name":"elapsed","spec":spec})).unwrap();
        let id = claim(&f.store, &data, &set);
        let db = Connection::open(f.store.path()).unwrap();
        db.execute(
            "UPDATE task_stats SET total_wall_ms=73,total_core_secs=1.25 WHERE task_id=?",
            [id],
        )
        .unwrap();
        let start = Instant::now() - Duration::from_millis(1200);
        let store = f.store.clone().with_factor_set_clock(id, 1, start);
        let run = |store: &FactorService, data: &mut DataEngine| {
            store.execute_study_factor_set_build(id, data, Some(&ComputePool::new(2)), None)
        };
        db.execute_batch(
            "CREATE TRIGGER interrupt_completion BEFORE UPDATE OF status ON tasks
            WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT,'stop before commit'); END;",
        )
        .unwrap();
        let err = run(&store, &mut data).unwrap_err();
        assert!(err.to_string().contains("stop before commit"), "{err}");
        assert_eq!(stats(&db, id), (TaskStatus::Running, 73, 1.25, false, 0, 0));
        db.execute_batch("DROP TRIGGER interrupt_completion")
            .unwrap();
        let stale = f.store.clone().with_factor_set_clock(id, 2, start);
        assert!(matches!(
            run(&stale, &mut data),
            Err(FactorServiceError::Conflict(_))
        ));
        assert_eq!(stats(&db, id), (TaskStatus::Running, 73, 1.25, false, 0, 0));
        let lower = start.elapsed().as_millis() as i64;
        let saved = run(&store, &mut data).unwrap().unwrap();
        let upper = start.elapsed().as_millis() as i64;
        let before = stats(&db, id);
        assert!(
            (lower..=upper).contains(&(before.1 - 73)),
            "{before:?} {lower}..={upper}"
        );
        assert!(!saved.factor_ids.is_empty());
        assert_eq!(
            before,
            (
                TaskStatus::Completed,
                before.1,
                1.25,
                true,
                1,
                saved.factor_ids.len() as i64
            )
        );
        drop(db);
        drop(store);
        drop(stale);
        // Open another handle without ever running the scheduler's outer finish.
        let reopened = FactorService::open_pool_default(f.store.path()).unwrap();
        let db = Connection::open(reopened.path()).unwrap();
        assert_eq!(stats(&db, id), before);
        assert!(
            !reopened
                .complete_factor_set_build(
                    id,
                    1,
                    saved.set.study_id,
                    1,
                    saved.set.id,
                    &[(1, 0)],
                    None,
                    &[]
                )
                .unwrap()
        );
        assert_eq!(stats(&db, id), before);
    }
}

#[test]
fn verified_legacy_completion_charges_only_the_new_claim() {
    let (f, mut data) = seeded();
    let store = &f.store;
    let set = create(
        store,
        json!({"name":"legacy","spec":{"max_abs_rank_corr":0.95,"sources":["gp"],
        "field_group_quotas":{"ohlcv":{"min":2}}}}),
    )
    .unwrap();
    let id = claim(store, &data, &set);
    let db = Connection::open(store.path()).unwrap();
    // Preserve a real snapshot, progress and quota evidence, simulating a
    // pre-upgrade daemon that had no status transition in its result commit.
    db.execute_batch(
        "CREATE TRIGGER legacy BEFORE UPDATE OF status ON tasks
        WHEN NEW.status='completed' BEGIN SELECT RAISE(ABORT,'legacy split'); END;",
    )
    .unwrap();
    let error = store
        .execute_study_factor_set_build(id, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap_err();
    assert!(error.to_string().contains("legacy split"));
    db.execute_batch("DROP TRIGGER legacy").unwrap();
    db.execute(
        "INSERT INTO study_factor_set_items(set_id,factor_id,folded_count) VALUES(?,3,0)",
        [set.set.id],
    )
    .unwrap();
    db.execute(
        "UPDATE study_factor_sets SET factor_count=1 WHERE id=?",
        [set.set.id],
    )
    .unwrap();
    db.execute(
        "UPDATE task_stats SET total_wall_ms=51,total_core_secs=2.5 WHERE task_id=?",
        [id],
    )
    .unwrap();
    db.execute(
        "UPDATE tasks SET status='queued',run_epoch=run_epoch+1 WHERE task_id=?",
        [id],
    )
    .unwrap();
    let epoch = store
        .write_tx(|tx| {
            Ok(TaskStore::claim_next_task_in(tx, 1, NOW)?
                .unwrap()
                .run_epoch)
        })
        .unwrap();
    let start = Instant::now() - Duration::from_millis(900);
    let resumed = store.clone().with_factor_set_clock(id, epoch, start);
    assert!(resumed.finish_saved_static_factor_set(id, epoch).is_err());
    assert_eq!(stats(&db, id), (TaskStatus::Running, 51, 2.5, false, 0, 1));
    let quota = json!([{"field_group":"ohlcv","required_min":2,"actual_count":1}]).to_string();
    db.execute(
        "UPDATE study_factor_sets SET quota_shortfalls_json=? WHERE id=?",
        rusqlite::params![quota, set.set.id],
    )
    .unwrap();
    tighten(store);
    let lower = start.elapsed().as_millis() as i64;
    assert!(resumed.finish_saved_static_factor_set(id, epoch).unwrap());
    let upper = start.elapsed().as_millis() as i64;
    let result = stats(&db, id);
    assert!((lower..=upper).contains(&(result.1 - 51)));
    assert_eq!(result, (TaskStatus::Completed, result.1, 2.5, true, 1, 1));
    assert!(resumed.finish_saved_static_factor_set(id, epoch).is_err());
    assert_eq!(stats(&db, id), result);
    assert_eq!(
        db.query_row(
            "SELECT quota_shortfalls_json FROM study_factor_sets WHERE id=?",
            [set.set.id],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        quota
    );
}
