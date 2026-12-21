use super::{Connection, result, sqlite};
use crate::*;

#[test]
fn migrate_populated_v2() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("old.db");
    let mut conn = Connection::open(&db).unwrap();
    sqlite::migrate(&mut conn, "backtest", &BACKTEST_MIGRATIONS[..2]).unwrap();
    conn.execute("INSERT INTO backtest_runs (name,strategy_name,strategy_version,strategy_description,plugin_sha256,start_date,end_date,data_latest_date,initial_cash,final_equity,config_json,params_json,metrics_json,created_at,study_id,segment_seq)
        VALUES ('old','example','1','','hash','2024-01-02','2024-01-03','2024-02-01','1000000','999995.0001','{}','{}',?1,'2024-02-01',2,1)",[serde_json::to_string(&result().metrics).unwrap()]).unwrap();
    drop(conn);
    let store = BacktestStore::open_cli(&db).unwrap();
    let old = store.get_run("old").unwrap().summary;
    assert_eq!((old.study_id, old.segment_seq), (Some(2), Some(1)));
    assert_eq!(old.metrics, result().metrics);
    assert_eq!((old.strategy_id, old.strategy_build_id), (None, None));
    assert!(old.factor_bindings.is_empty());
}

#[test]
fn v4_preserves_build_source_and_records_runtime_plugin_hash() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("v3.db");
    let mut conn = Connection::open(&path).unwrap();
    sqlite::migrate(&mut conn, "backtest", &BACKTEST_MIGRATIONS[..3]).unwrap();
    conn.execute_batch(
        "INSERT INTO strategies(id,name,source_code,created_at,updated_at)
         VALUES (1,'sample','draft','d','d');
         INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,
             plugin_sha256,artifact_rel_path,abi_version,meta_name,meta_version,
             meta_description,compile_duration_ms,created_at)
         VALUES (7,1,1,'frozen','source','old','old.so',1,'sample','1','',1,'d');
         UPDATE strategies SET latest_build_id=7 WHERE id=1;",
    )
    .unwrap();
    let db = BacktestStore::open_cli(&path).unwrap();
    let build = db.get_strategy_build("sample", 7).unwrap();
    assert_eq!(build.source_code, "frozen");
    assert_eq!(build.source_sha256, "source");
    assert!(
        !conn
            .prepare(
                "SELECT 1 FROM pragma_table_info('strategy_builds')
                 WHERE name IN ('artifact_rel_path','plugin_sha256','abi_version')",
            )
            .unwrap()
            .exists([])
            .unwrap()
    );
    let save = |id| {
        db.save_run_with_lineage(
            None,
            None,
            None,
            "rebuilt",
            Some(id),
            Some(7),
            &[],
            result(),
        )
    };
    assert!(matches!(save(2), Err(BacktestStoreError::InvalidInput(_))));
    assert_eq!(save(1).unwrap().plugin_sha256, "rebuilt");
}

fn draft() -> CreateStrategyInput {
    CreateStrategyInput {
        name: " sample ".into(),
        source_code: "original".into(),
        factor_slots: vec![StrategyFactorSlot {
            slot: "signal".into(),
            description: String::new(),
            required: true,
        }],
        param_specs: vec![StrategyParamSpec {
            key: "size".into(),
            default_value: "5".into(),
            description: String::new(),
        }],
        ..Default::default()
    }
}

#[test]
fn reject_ambiguous_or_invalid_drafts() {
    let tmp = tempfile::tempdir().unwrap();
    let db = BacktestStore::open_cli(tmp.path().join("workbench.db")).unwrap();
    for name in ["123", "  ", " 42 ", &"字".repeat(129)] {
        assert!(matches!(
            db.create_strategy(&CreateStrategyInput {
                name: name.into(),
                ..draft()
            }),
            Err(BacktestStoreError::InvalidInput(_))
        ));
    }
    for source in ["  ", &"字".repeat(90000)] {
        assert!(
            db.create_strategy(&CreateStrategyInput {
                source_code: source.into(),
                ..draft()
            })
            .is_err()
        );
    }
    let mut d = draft();
    d.factor_slots.push(d.factor_slots[0].clone());
    assert!(db.create_strategy(&d).is_err());
    d.factor_slots[1].slot = "3x".into();
    assert!(db.create_strategy(&d).is_err());
    d.factor_slots.clear();
    d.param_specs.push(d.param_specs[0].clone());
    assert!(db.create_strategy(&d).is_err());
    d.param_specs[1].key = " ".into();
    assert!(db.create_strategy(&d).is_err());
}

fn build(db: &BacktestStore, id: i64) -> StrategyBuildRecord {
    let draft = db.get_strategy_detail(&id.to_string()).unwrap().strategy;
    db.mark_strategy_building(id).unwrap();
    db.record_strategy_build_success(
        id,
        &RecordBuildSuccessInput {
            source_code: draft.source_code,
            source_sha256: "a".repeat(64),
            factor_slots: draft.factor_slots,
            param_specs: draft.param_specs,
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
fn builds_survive_draft_edits_and_failures() {
    let tmp = tempfile::tempdir().unwrap();
    let db = BacktestStore::open_cli(tmp.path().join("workbench.db")).unwrap();
    let d = db.create_strategy(&draft()).unwrap();
    let id = d.strategy.id;
    assert_eq!(d.strategy.name, "sample");
    assert!(matches!(
        db.create_strategy(&draft()),
        Err(BacktestStoreError::DuplicateName(_))
    ));
    assert_eq!(
        db.list_strategies(&Default::default())
            .unwrap()
            .counts
            .never,
        1
    );
    let first = build(&db, id);
    db.update_strategy(
        "sample",
        &UpdateStrategyInput {
            source_code: Some("new".into()),
            factor_slots: Some(vec![]),
            ..Default::default()
        },
    )
    .unwrap();
    let second = build(&db, id);
    assert_eq!((first.build_seq, second.build_seq), (1, 2));
    assert_eq!(db.get_strategy_build("sample", first.id).unwrap(), first);
    assert_eq!(first.source_code, "original");
    assert_eq!(first.factor_slots.len(), 1);
    assert_eq!(second.source_code, "new");
    assert!(second.factor_slots.is_empty());
    db.record_strategy_build_failure(
        id,
        &RecordBuildFailureInput {
            compiler_output: "oops".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let detail = db.get_strategy_detail("sample").unwrap();
    assert_eq!(detail.latest_build, Some(second));
    assert_eq!(detail.builds.len(), 2);
    assert_eq!(detail.strategy.last_compile_output, "oops");
    for status in [StrategyFilterStatus::Ready, StrategyFilterStatus::Failed] {
        let p = db
            .list_strategies(&ListStrategiesQuery {
                status: Some(status),
                query: Some("AMP".into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            (p.total, p.counts.failed, p.counts.ready, p.items.len()),
            (1, 1, 1, 1)
        );
    }
    assert_eq!(
        db.active_strategy_source_hashes().unwrap(),
        std::collections::BTreeSet::from(["a".repeat(64)])
    );
    db.delete_strategy("sample").unwrap();
    assert!(db.active_strategy_source_hashes().unwrap().is_empty());
    assert!(db.get_strategy_detail("sample").is_err());
}

fn seeded() -> (tempfile::TempDir, BacktestStore, StrategyBuildRecord) {
    let tmp = tempfile::tempdir().unwrap();
    let db = BacktestStore::open_cli(tmp.path().join("workbench.db")).unwrap();
    let id = db.create_strategy(&draft()).unwrap().strategy.id;
    let b = build(&db, id);
    (tmp, db, b)
}
fn save(db: &BacktestStore, b: &StrategyBuildRecord, study: i64, seq: i32) -> i64 {
    db.save_run_with_lineage(
        Some(study),
        Some(seq),
        None,
        "sha",
        Some(b.strategy_id),
        Some(b.id),
        &[],
        result(),
    )
    .unwrap()
    .id
}
#[test]
fn run_queries_obey_visibility_and_preserve_order() {
    let (_tmp, db, b) = seeded();
    let a = save(&db, &b, 1, 1);
    let next = save(&db, &b, 1, 2);
    let foreign = save(&db, &b, 2, 1);
    assert!(matches!(
        db.delete_strategy("sample"),
        Err(BacktestStoreError::Conflict(_))
    ));
    let page = db
        .list_runs_page_in_study(1, 2, None, Some("STRAT"), 1, 1)
        .unwrap();
    assert_eq!((page.total, page.items[0].id), (2, a));
    assert_eq!(
        db.list_runs_page_in_study(1, 1, Some(2), None, 10, 0)
            .unwrap()
            .total,
        0
    );
    let detail = db.get_run_detail_in_study(1, 1, a).unwrap();
    assert_eq!(detail.trade_count, 1);
    assert_eq!(detail.summary.plugin_sha256, "sha");
    assert_eq!(detail.frozen_source_code.as_deref(), Some("original"));
    assert_eq!(detail.equity_curve, result().equity_curve);
    let trades = |id, side, offset| {
        db.list_run_trades_in_study(1, 1, id, Some("0300.sh"), Some(side), 1, offset)
    };
    assert_eq!(trades(a, "buy", 0).unwrap().items.len(), 1);
    assert_eq!(trades(a, "sell", 0).unwrap().total, 0);
    assert!(trades(a, "BUY", 1).unwrap().items.is_empty());
    for hidden in [next, foreign] {
        assert!(db.get_run_detail_in_study(1, 1, hidden).is_err());
        assert!(trades(hidden, "buy", 0).is_err());
        assert!(db.compare_runs_in_study(1, 1, &[a, hidden]).is_err());
    }
    for ids in [vec![a], vec![a, a], vec![1, 2, 3, 4, 5]] {
        assert!(matches!(
            db.compare_runs_in_study(1, 2, &ids),
            Err(BacktestStoreError::InvalidInput(_))
        ));
    }
    let compared = db.compare_runs_in_study(1, 2, &[next, a]).unwrap();
    assert_eq!((compared[0].summary.id, compared[1].summary.id), (next, a));
    assert!(matches!(
        db.delete_run_in_study(1, 2, a),
        Err(BacktestStoreError::Conflict(_))
    ));
    assert!(db.delete_run_in_study(1, 1, foreign).is_err());
    assert_eq!(db.delete_run_in_study(1, 2, next).unwrap().id, next);
}

#[test]
fn tasks_converged_lifecycle_rejects_late_results_after_cancel() {
    use BacktestTaskStatus::*;
    use qsuite_storage::tasks::{TaskStatus, TaskStore};
    let (tmp, db, b) = seeded();
    let db_path = tmp.path().join("workbench.db");
    let queue = |study, seq| {
        db.create_backtest_task(study, seq, None, b.strategy_id, b.id, &Default::default())
            .unwrap()
            .id
    };
    let claim = || {
        let mut conn = Connection::open(&db_path).unwrap();
        let tx = conn.transaction().unwrap();
        let t = TaskStore::claim_next_task_in(&tx, 4, "2026-01-01T00:00:00Z")
            .unwrap()
            .unwrap();
        tx.commit().unwrap();
        db.get_backtest_task(t.task_id).unwrap()
    };
    let cancel = |id| {
        let mut conn = Connection::open(&db_path).unwrap();
        let tx = conn.transaction().unwrap();
        let t = TaskStore::cancel_task_in(
            &tx,
            id,
            None,
            Some("cancelled"),
            Some("cancelled"),
            "2026-01-01T00:00:01Z",
        )
        .unwrap();
        tx.commit().unwrap();
        t
    };
    let first = queue(1, 1);
    assert!(matches!(
        db.delete_strategy("sample"),
        Err(BacktestStoreError::Conflict(_))
    ));
    let second = queue(1, 2);
    assert!(db.get_backtest_task_in_study(1, 1, second).is_err());
    assert!(db.get_backtest_task_in_study(2, 1, first).is_err());
    assert_eq!(
        db.list_backtest_tasks_in_study(1, 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    let running = claim();
    assert_eq!((running.id, running.status), (first, Running));
    assert!(running.started_at.is_some());
    assert_eq!(running.build_source_sha256, b.source_sha256);
    assert_eq!(db.count_active_backtest_tasks_in_study(1).unwrap(), 2);
    assert_eq!(db.count_active_backtest_tasks().unwrap(), 2);
    // Cancel queued task directly transitions to Cancelled.
    assert_eq!(cancel(second).status, TaskStatus::Cancelled);
    assert!(db.get_backtest_task(second).unwrap().finished_at.is_some());
    // Cancel running task enters Cancelling and rejects late save_and_complete_backtest_task.
    assert_eq!(cancel(first).status, TaskStatus::Cancelling);
    assert!(
        db.save_and_complete_backtest_task(first, "sha", result())
            .is_err()
    );
    assert_eq!(db.list_runs(None).unwrap().len(), 0);
}

#[test]
fn archive_matches_run_visibility_commits_atomically_and_releases_references() {
    use qsuite_storage::tasks::TaskStore;
    let (tmp, db, b) = seeded();
    let other = save(&db, &b, 1, 1);
    assert_eq!(
        db.archive_chunk_in_study(1, 1, other, "positions", 0)
            .unwrap(),
        None
    );
    let task = db
        .create_backtest_task(1, 2, None, b.strategy_id, b.id, &Default::default())
        .unwrap();
    {
        let mut conn = Connection::open(tmp.path().join("workbench.db")).unwrap();
        let tx = conn.transaction().unwrap();
        TaskStore::claim_next_task_in(&tx, 4, "2026-01-01T00:00:00Z")
            .unwrap()
            .unwrap();
        tx.commit().unwrap();
    }
    let mut refs = BacktestArchive {
        positions: vec!["a".repeat(64), "b".repeat(64)],
        logs: vec!["bad".into()],
    };
    assert!(
        db.complete_with_archive(task.id, "sha", result(), Some(&refs))
            .is_err()
    );
    assert_eq!(db.list_runs(None).unwrap().len(), 1);
    let conn = rusqlite::Connection::open(tmp.path().join("workbench.db")).unwrap();
    assert!(
        BacktestStore::active_archive_hashes_in(&conn)
            .unwrap()
            .is_empty()
    );
    refs.logs[0] = "c".repeat(64);
    let id = db
        .complete_with_archive(task.id, "sha", result(), Some(&refs))
        .unwrap()
        .run_id
        .unwrap();
    assert_eq!(
        BacktestStore::active_archive_hashes_in(&conn)
            .unwrap()
            .len(),
        3
    );
    assert!(db.archive_chunk_in_study(1, 1, id, "positions", 0).is_err());
    assert!(db.archive_chunk_in_study(2, 2, id, "logs", 0).is_err());
    assert!(db.archive_chunk_in_study(1, 2, id, "positions", 2).is_err());
    assert_eq!(
        db.archive_chunk_in_study(1, 2, id, "logs", 0).unwrap(),
        Some(("c".repeat(64), 1))
    );
    assert_eq!(
        db.archive_chunk_in_study(1, 2, id, "positions", 1).unwrap(),
        Some(("b".repeat(64), 2))
    );
    conn.execute(
        "DELETE FROM backtest_archive_chunks WHERE run_id=? AND part=0",
        [id],
    )
    .unwrap();
    assert!(db.archive_chunk_in_study(1, 2, id, "positions", 0).is_err());
    db.delete_run_in_study(1, 2, id).unwrap();
    assert!(
        BacktestStore::active_archive_hashes_in(&conn)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn v6_to_v7_converges_backtest_tasks_losslessly_and_rejects_partial_shared_db() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("v6.db");
    let mut conn = Connection::open(&path).unwrap();
    sqlite::migrate(&mut conn, "backtest", &BACKTEST_MIGRATIONS[..6]).unwrap();
    conn.execute_batch(
        "INSERT INTO strategies(id,name,source_code,created_at,updated_at)
         VALUES (1,'s','fn main(){}', '2026-01-01','2026-01-01');
         INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,
             meta_name,meta_version,meta_description,compile_duration_ms,created_at)
         VALUES (10,1,1,'fn main(){}','sha','s','1','',5,'2026-01-01');
         INSERT INTO backtest_tasks(id,study_id,segment_seq,name,strategy_id,strategy_build_id,
             status,request_json,run_id,error_message,created_at,started_at,finished_at,updated_at)
         VALUES (7,2,3,'bt-7',1,10,'queued','{}',NULL,NULL,'2026-01-01',NULL,NULL,'2026-01-02');",
    )
    .unwrap();
    drop(conn);
    let store = BacktestStore::open_cli(&path).unwrap();
    let rec = store.get_backtest_task(1).unwrap();
    assert_eq!(rec.id, 1);
    assert_eq!(rec.study_id, 2);
    assert_eq!(rec.segment_seq, 3);
    assert_eq!(rec.name.as_deref(), Some("bt-7"));
    assert_eq!(rec.status, BacktestTaskStatus::Queued);
    // Reopening already-v7 DB is idempotent.
    let store2 = BacktestStore::open_cli(&path).unwrap();
    assert_eq!(
        store2.get_backtest_task(1).unwrap().name.as_deref(),
        Some("bt-7")
    );
    // Legacy redundant columns are gone.
    let conn = Connection::open(&path).unwrap();
    let legacy_cols: i64 = conn
        .query_row(
            "SELECT count(*) FROM pragma_table_info('backtest_tasks')
             WHERE name IN ('id','status','error_message','created_at','started_at','finished_at','updated_at')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(legacy_cols, 0);
    // Standalone migration rejects shared DB containing jobs before jobs v16.
    let mut shared = Connection::open_in_memory().unwrap();
    shared
        .execute_batch("CREATE TABLE jobs(id INTEGER PRIMARY KEY);")
        .unwrap();
    assert!(matches!(
        migrate_backtest_schema(&mut shared),
        Err(BacktestStoreError::Conflict(_))
    ));
}

#[test]
fn save_draft_and_begin_compile_and_version_checked_commit() {
    let (_tmp, db, _b) = seeded();
    let started = db
        .save_draft_and_begin_compile(
            "sample",
            Some(&UpdateStrategyInput {
                source_code: Some("v2".into()),
                ..Default::default()
            }),
        )
        .unwrap();
    assert_eq!(started.source_code, "v2");
    assert_eq!(started.last_compile_status, StrategyCompileStatus::Building);
    // Stale version token is rejected.
    let stale = db
        .record_strategy_build_failure_if_version(
            started.id,
            "1999-01-01T00:00:00Z",
            &RecordBuildFailureInput {
                compiler_output: "stale".into(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(!stale);
    // Matching version token succeeds.
    let built = db
        .record_strategy_build_success_if_version(
            started.id,
            &started.updated_at,
            &RecordBuildSuccessInput {
                source_sha256: "v2sha".into(),
                meta_name: "sample".into(),
                meta_version: "2".into(),
                meta_description: String::new(),
                factor_slots: vec![],
                param_specs: vec![],
                compile_duration_ms: 42,
                source_code: "v2".into(),
                compiler_output: "ok".into(),
                diagnostics: vec![],
            },
        )
        .unwrap();
    assert!(built.is_some());
    assert_eq!(
        db.get_strategy_detail("sample")
            .unwrap()
            .strategy
            .last_compile_status,
        StrategyCompileStatus::Succeeded
    );
}

#[test]
fn task_summary_filters_redaction_and_run_lineage_index() {
    use rusqlite::params;

    let (_tmp, db, build) = seeded();
    let db_path = _tmp.path().join("workbench.db");
    let exec_sql = |sql: &str, params: &[&dyn rusqlite::ToSql]| {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute(sql, params).unwrap();
    };

    // 1. Verify v8 partial index exists and EXPLAIN QUERY PLAN uses it.
    let plan: String = Connection::open(&db_path)
        .unwrap()
        .prepare(
            "EXPLAIN QUERY PLAN
             SELECT bt.task_id
             FROM backtest_tasks bt
             INNER JOIN tasks tk ON tk.task_id = bt.task_id
             WHERE bt.run_id = ?1
               AND bt.study_id = ?2
               AND bt.segment_seq = ?3
               AND tk.kind = 'backtest'
               AND tk.study_id = ?2
             ORDER BY bt.task_id
             LIMIT 2",
        )
        .unwrap()
        .query_map(params![1i64, 1i64, 1i32], |r| r.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
        .join(" | ");
    assert!(
        plan.contains("idx_backtest_tasks_run_lookup"),
        "expected covering partial index in query plan, got: {plan}"
    );

    // 2. Insert 1 early failed task (with secret & host path in error + stale wait_reason),
    //    1 paused task (maps to running, wait_reason cleared), 1 running task (wait_reason kept),
    //    1 cross-study task, 1 unlocked-segment task, and 60 completed tasks.
    let failed = db
        .create_backtest_task(
            1,
            1,
            Some("early-fail"),
            build.strategy_id,
            build.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    exec_sql(
        "UPDATE tasks
         SET status='failed', wait_reason='worker',
             error_message='Authorization: Bearer s3cr3t token=abc QSUITE_TOKEN=xyz api_key=k9 path=/Users/alice/secret.toml'
         WHERE task_id=?1",
        &[&failed.id],
    );
    let paused = db
        .create_backtest_task(
            1,
            1,
            Some("paused-task"),
            build.strategy_id,
            build.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    exec_sql(
        "UPDATE tasks SET status='paused', wait_reason='memory' WHERE task_id=?1",
        &[&paused.id],
    );
    let running = db
        .create_backtest_task(
            1,
            1,
            Some("running-task"),
            build.strategy_id,
            build.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    exec_sql(
        "UPDATE tasks SET status='running' WHERE task_id=?1",
        &[&running.id],
    );
    exec_sql(
        "UPDATE tasks SET wait_reason='worker' WHERE task_id=?1",
        &[&running.id],
    );
    let other_study = db
        .create_backtest_task(
            2,
            1,
            Some("other-study"),
            build.strategy_id,
            build.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    let locked_seg = db
        .create_backtest_task(
            1,
            2,
            Some("locked-seg"),
            build.strategy_id,
            build.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    for i in 0..60 {
        let t = db
            .create_backtest_task(
                1,
                1,
                Some(&format!("done-{i}")),
                build.strategy_id,
                build.id,
                &BacktestTaskRequest::default(),
            )
            .unwrap();
        exec_sql(
            "UPDATE tasks SET status='completed' WHERE task_id=?1",
            &[&t.id],
        );
    }

    // Limit validation
    assert!(matches!(
        db.list_backtest_task_summaries_in_study(1, 1, None, &[], 0),
        Err(BacktestStoreError::InvalidInput(_))
    ));
    assert!(matches!(
        db.list_backtest_task_summaries_in_study(1, 1, None, &[], 201),
        Err(BacktestStoreError::InvalidInput(_))
    ));

    // Filtering happens BEFORE LIMIT: 1 failed task behind 60 completed tasks is found.
    let fails = db
        .list_backtest_task_summaries_in_study(1, 1, None, &[BacktestTaskStatus::Failed], 1)
        .unwrap();
    assert_eq!(fails.len(), 1);
    assert_eq!(fails[0].task_id, failed.id);
    assert_eq!(fails[0].run_id, None);
    assert_eq!(fails[0].wait_reason, None);
    let err = fails[0].error_message.as_deref().unwrap();
    assert!(!err.contains("s3cr3t"), "bearer leaked: {err}");
    assert!(!err.contains("abc"), "token leaked: {err}");
    assert!(!err.contains("xyz"), "QSUITE_TOKEN leaked: {err}");
    assert!(!err.contains("k9"), "api_key leaked: {err}");
    assert!(!err.contains("/Users/alice"), "host path leaked: {err}");

    // Multi-status + wait_reason clearing + cross-study/unlocked exclusion
    let active = db
        .list_backtest_task_summaries_in_study(
            1,
            1,
            None,
            &[BacktestTaskStatus::Queued, BacktestTaskStatus::Running],
            50,
        )
        .unwrap();
    let ids: Vec<i64> = active.iter().map(|t| t.task_id).collect();
    assert_eq!(ids, vec![running.id, paused.id]);
    assert!(!ids.contains(&other_study.id));
    assert!(!ids.contains(&locked_seg.id));
    assert_eq!(active[0].wait_reason.as_deref(), Some("worker"));
    assert_eq!(active[1].status, "paused");
    assert_eq!(active[1].wait_reason, None);

    // Unfiltered query preserves transitional status verbatim.
    let all = db
        .list_backtest_task_summaries_in_study(1, 1, None, &[], 200)
        .unwrap();
    let paused_row = all.iter().find(|t| t.task_id == paused.id).unwrap();
    assert_eq!(paused_row.status, "paused");
    assert_eq!(paused_row.wait_reason, None);

    // 3. Run <-> task lineage where task_id != run_id
    let run_linked = save(&db, &build, 1, 1);
    let run_orphan = save(&db, &build, 1, 1);
    assert_ne!(running.id, run_linked);
    exec_sql(
        "UPDATE backtest_tasks SET run_id=?1 WHERE task_id=?2",
        &[&run_linked, &running.id],
    );
    // Ensure orphan has a same-numbered task_id? Check no fallback regardless:
    assert_eq!(
        db.resolve_run_task_id_in_study(1, 1, run_linked).unwrap(),
        running.id
    );
    assert_eq!(
        db.get_run_summary_in_study(1, 1, run_linked)
            .unwrap()
            .task_id,
        Some(running.id)
    );
    let detail = db.get_run_detail_in_study(1, 1, run_linked).unwrap();
    assert_eq!(detail.task_id, Some(running.id));
    assert_eq!(detail.summary.task_id, Some(running.id));
    assert!(matches!(
        db.resolve_run_task_id_in_study(1, 1, run_orphan),
        Err(BacktestStoreError::NotFound(_))
    ));
    let page = db.list_runs_page_in_study(1, 1, None, None, 20, 0).unwrap();
    let orphan_row = page.items.iter().find(|r| r.id == run_orphan).unwrap();
    assert_eq!(orphan_row.task_id, None);
    let orphan_json = serde_json::to_value(orphan_row).unwrap();
    assert!(orphan_json.as_object().unwrap().contains_key("task_id"));

    // Cross-study & unlocked run access rejected
    assert!(matches!(
        db.resolve_run_task_id_in_study(2, 1, run_linked),
        Err(BacktestStoreError::NotFound(_))
    ));
    let locked_run = save(&db, &build, 1, 2);
    assert!(matches!(
        db.resolve_run_task_id_in_study(1, 1, locked_run),
        Err(BacktestStoreError::NotFound(_))
    ));

    // Multiple tasks linked to the same run -> Conflict
    exec_sql(
        "UPDATE backtest_tasks SET run_id=?1 WHERE task_id=?2",
        &[&run_linked, &paused.id],
    );
    assert!(matches!(
        db.resolve_run_task_id_in_study(1, 1, run_linked),
        Err(BacktestStoreError::Conflict(_))
    ));
    assert!(matches!(
        db.get_run_summary_in_study(1, 1, run_linked),
        Err(BacktestStoreError::Conflict(_))
    ));
    assert!(matches!(
        db.get_run_detail_in_study(1, 1, run_linked),
        Err(BacktestStoreError::Conflict(_))
    ));
    assert!(matches!(
        db.list_runs_page_in_study(1, 1, None, None, 20, 0),
        Err(BacktestStoreError::Conflict(_))
    ));
}

#[test]
fn list_run_summaries_by_ids_preserves_order_and_checks_bounds() {
    let (_tmp, db, build) = seeded();
    let r1 = save(&db, &build, 1, 1);
    let r2 = save(&db, &build, 1, 1);
    let r3 = save(&db, &build, 1, 1);
    let other = save(&db, &build, 2, 1);
    let locked = save(&db, &build, 1, 2);

    let ordered = db
        .list_run_summaries_by_ids_in_study(1, 1, &[r3, r1, r2])
        .unwrap();
    let ids: Vec<i64> = ordered.iter().map(|s| s.id).collect();
    assert_eq!(ids, vec![r3, r1, r2]);
    let single = db.list_run_summaries_by_ids_in_study(1, 1, &[r2]).unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].id, r2);

    assert!(matches!(
        db.list_run_summaries_by_ids_in_study(1, 1, &[]),
        Err(BacktestStoreError::InvalidInput(_))
    ));
    assert!(matches!(
        db.list_run_summaries_by_ids_in_study(1, 1, &[r1, r1]),
        Err(BacktestStoreError::InvalidInput(_))
    ));
    let too_many: Vec<i64> = (1..=258).collect();
    assert!(matches!(
        db.list_run_summaries_by_ids_in_study(1, 1, &too_many),
        Err(BacktestStoreError::InvalidInput(_))
    ));
    assert!(matches!(
        db.list_run_summaries_by_ids_in_study(1, 1, &[r1, other]),
        Err(BacktestStoreError::NotFound(_))
    ));
    assert!(matches!(
        db.list_run_summaries_by_ids_in_study(1, 1, &[r1, locked]),
        Err(BacktestStoreError::NotFound(_))
    ));
}

#[test]
fn list_runs_with_options_sorts_filters_and_handles_nulls_last() {
    let (_tmp, db, build_a) = seeded();
    let strat_b = db
        .create_strategy(&CreateStrategyInput {
            name: "beta_strategy".into(),
            ..draft()
        })
        .unwrap()
        .strategy
        .id;
    let build_b = build(&db, strat_b);

    let save_custom = |b: &StrategyBuildRecord,
                       name: Option<&str>,
                       sharpe: Option<f64>,
                       ann_ret: Option<f64>,
                       max_dd: f64,
                       fills: usize,
                       top_n: &str,
                       factor_name: &str| {
        let mut res = result();
        res.strategy_name = if b.strategy_id == strat_b {
            "beta_strategy".into()
        } else {
            "alpha_strategy".into()
        };
        res.metrics.sharpe_ratio = sharpe;
        res.metrics.annualized_return = ann_ret;
        res.metrics.max_drawdown = max_dd;
        res.metrics.total_fills = fills;
        res.params.insert("top_n".into(), top_n.into());
        db.save_run_with_lineage(
            Some(1),
            Some(1),
            name,
            "sha",
            Some(b.strategy_id),
            Some(b.id),
            &[BacktestFactorBinding {
                slot: "signal".into(),
                factor_id: 42,
                factor_name: Some(factor_name.into()),
                factor_kind: "expr".into(),
            }],
            res,
        )
        .unwrap()
        .id
    };

    let r_low = save_custom(
        &build_a,
        Some("alpha_low"),
        Some(0.4),
        Some(0.05),
        -0.25,
        300,
        "50",
        "mom_20d",
    );
    let r_null = save_custom(
        &build_a,
        Some("alpha_null"),
        None,
        None,
        -0.10,
        100,
        "30",
        "rev_10d",
    );
    let r_high = save_custom(
        &build_b,
        Some("beta_high"),
        Some(1.8),
        Some(0.22),
        -0.08,
        500,
        "20",
        "lgbm_v3",
    );

    // Sort by sharpe_ratio DESC -> r_high (1.8), r_low (0.4), r_null (NULL LAST)
    let page = db
        .list_runs_page_in_study_with_options(
            1,
            1,
            &BacktestRunListQuery {
                segment: Some(1),
                strategy_id: None,
                query: None,
                sort: BacktestRunSort::SharpeRatio,
                order: SortOrder::Desc,
                limit: 20,
                offset: 0,
            },
        )
        .unwrap();
    let ids: Vec<i64> = page.items.iter().map(|r| r.id).collect();
    assert_eq!(ids, vec![r_high, r_low, r_null]);
    assert_eq!(page.strategies.len(), 2);
    assert_eq!(page.strategies[0].name, "alpha_strategy");
    assert_eq!(page.strategies[1].name, "beta_strategy");

    // Sort by sharpe_ratio ASC -> r_low (0.4), r_high (1.8), r_null (NULL LAST)
    let page_asc = db
        .list_runs_page_in_study_with_options(
            1,
            1,
            &BacktestRunListQuery {
                segment: Some(1),
                strategy_id: None,
                query: None,
                sort: BacktestRunSort::SharpeRatio,
                order: SortOrder::Asc,
                limit: 20,
                offset: 0,
            },
        )
        .unwrap();
    let ids_asc: Vec<i64> = page_asc.items.iter().map(|r| r.id).collect();
    assert_eq!(ids_asc, vec![r_low, r_high, r_null]);

    // Filter by strategy_id
    let by_strat = db
        .list_runs_page_in_study_with_options(
            1,
            1,
            &BacktestRunListQuery {
                segment: Some(1),
                strategy_id: Some(strat_b),
                query: None,
                sort: BacktestRunSort::Id,
                order: SortOrder::Desc,
                limit: 20,
                offset: 0,
            },
        )
        .unwrap();
    assert_eq!(by_strat.total, 1);
    assert_eq!(by_strat.items[0].id, r_high);

    // Search matches factor_name and params_json
    let by_factor = db
        .list_runs_page_in_study_with_options(
            1,
            1,
            &BacktestRunListQuery {
                segment: Some(1),
                strategy_id: None,
                query: Some("lgbm_v3"),
                sort: BacktestRunSort::Id,
                order: SortOrder::Desc,
                limit: 20,
                offset: 0,
            },
        )
        .unwrap();
    assert_eq!(
        by_factor.items.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![r_high]
    );

    let by_param = db
        .list_runs_page_in_study_with_options(
            1,
            1,
            &BacktestRunListQuery {
                segment: Some(1),
                strategy_id: None,
                query: Some("rev_10d"),
                sort: BacktestRunSort::Id,
                order: SortOrder::Desc,
                limit: 20,
                offset: 0,
            },
        )
        .unwrap();
    assert_eq!(
        by_param.items.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![r_null]
    );
}

#[test]
fn list_backtest_tasks_page_filters_by_tab_counts_and_wait_reason() {
    let (tmp, db, b) = seeded();
    let t_q = db
        .create_backtest_task(
            1,
            1,
            Some("queued_job"),
            b.strategy_id,
            b.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap()
        .id;
    let t_r = db
        .create_backtest_task(
            1,
            1,
            Some("running_job"),
            b.strategy_id,
            b.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap()
        .id;
    let t_f = db
        .create_backtest_task(
            1,
            1,
            Some("failed_job"),
            b.strategy_id,
            b.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap()
        .id;

    let conn = Connection::open(tmp.path().join("workbench.db")).unwrap();
    conn.execute("UPDATE tasks SET status='running' WHERE task_id=?1", [t_r])
        .unwrap();
    conn.execute(
        "UPDATE tasks SET wait_reason='worker' WHERE task_id=?1",
        [t_r],
    )
    .unwrap();
    conn.execute(
        "UPDATE tasks SET status='failed', error_message='boom' WHERE task_id=?1",
        [t_f],
    )
    .unwrap();

    let running = db
        .list_backtest_tasks_page_in_study(1, 1, None, Some(BacktestTaskTab::Running), None, 20, 0)
        .unwrap();
    assert_eq!(running.counts.total, 3);
    assert_eq!(running.counts.running, 1);
    assert_eq!(running.counts.queued, 1);
    assert_eq!(running.counts.ended, 1);
    assert_eq!(running.items.len(), 1);
    assert_eq!(running.items[0].id, t_r);
    assert_eq!(running.items[0].wait_reason.as_deref(), Some("worker"));

    let queued = db
        .list_backtest_tasks_page_in_study(1, 1, None, Some(BacktestTaskTab::Queued), None, 20, 0)
        .unwrap();
    assert_eq!(
        queued.items.iter().map(|t| t.id).collect::<Vec<_>>(),
        vec![t_q]
    );

    let ended = db
        .list_backtest_tasks_page_in_study(
            1,
            1,
            None,
            Some(BacktestTaskTab::Ended),
            Some("failed"),
            20,
            0,
        )
        .unwrap();
    assert_eq!(ended.total, 1);
    assert_eq!(ended.items[0].id, t_f);
    assert_eq!(ended.items[0].wait_reason, None);
}
