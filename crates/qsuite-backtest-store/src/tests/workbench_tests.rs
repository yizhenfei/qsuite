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
fn tasks_claim_finish_cancel_and_recover() {
    use BacktestTaskStatus::*;
    let (_tmp, db, b) = seeded();
    let queue = |study, seq| {
        db.create_backtest_task(study, seq, None, b.strategy_id, b.id, &Default::default())
            .unwrap()
            .id
    };
    let claim = || db.claim_next_queued_backtest_task().unwrap().unwrap();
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
    let run = save(&db, &b, 1, 1);
    assert_eq!(
        db.complete_backtest_task(first, run).unwrap().status,
        Completed
    );
    assert!(db.cancel_backtest_task(first).is_err());
    assert_eq!(
        db.cancel_backtest_task(second).unwrap().unwrap().status,
        Cancelled
    );
    assert!(
        db.cancel_backtest_task(second)
            .unwrap()
            .unwrap()
            .finished_at
            .is_some()
    );
    let third = queue(1, 1);
    let fourth = queue(1, 1);
    let fifth = queue(2, 1);
    assert_eq!(claim().id, third);
    assert_eq!(db.count_active_backtest_tasks_in_study(1).unwrap(), 2);
    assert_eq!(db.count_active_backtest_tasks().unwrap(), 3);
    assert_eq!(
        db.cancel_active_backtest_tasks_in_study(1, "advance")
            .unwrap(),
        [third, fourth]
    );
    assert!(db.fail_backtest_task(third, "late").is_err());
    assert!(
        db.save_and_complete_backtest_task(third, "sha", result())
            .is_err()
    );
    assert_eq!(db.list_runs(None).unwrap().len(), 1);
    assert_eq!(claim().id, fifth);
    let last = queue(2, 1);
    assert_eq!(db.recover_interrupted_backtest_tasks("restart").unwrap(), 1);
    assert_eq!(db.get_backtest_task(fifth).unwrap().status, Failed);
    assert_eq!(claim().id, last);
    assert_eq!(db.fail_backtest_task(last, "error").unwrap().status, Failed);
    assert!(db.claim_next_queued_backtest_task().unwrap().is_none());
}

#[test]
fn archive_matches_run_visibility_commits_atomically_and_releases_references() {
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
    db.claim_next_queued_backtest_task().unwrap().unwrap();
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
