use super::*;
use qsuite_storage::{
    PathSource,
    tasks::{TaskStats, TaskStore},
};

fn stats(db: &Connection, id: i64) -> TaskStats {
    db.query_row(
        "SELECT * FROM task_stats WHERE task_id=?1",
        [id],
        TaskStats::from_row,
    )
    .unwrap()
}

fn trigger(db: &Connection) -> Option<String> {
    db.query_row(
        "SELECT sql FROM sqlite_schema WHERE type='trigger' AND tbl_name='mining_round_metrics' AND name='mining_stats'",
        [], |r| r.get(0),
    ).optional().unwrap()
}

fn seed_jobs(db: &Connection) {
    db.execute_batch(
        "INSERT INTO mining_arenas(id, name, universe, benchmark, neutralize, exec_price,
             start_date, end_date, created_at, updated_at)
         VALUES (1,'test','all-stock','000300.SH','none','open','2024-01-05','2024-01-24','t','t');
         INSERT INTO tasks(task_id, kind, title, priority, status, created_at, enqueued_at, updated_at)
         VALUES (1,'mining','first',2,'queued','t','t','t'), (2,'mining','second',2,'queued','t','t','t');
         INSERT INTO jobs(task_id, mining_arena_id, model_id, pricing_model, currency,
             max_cost_per_factor, window_secs, max_total_cost, max_total_output_tokens)
         SELECT task_id, 1, 1, 'mock', 'CNY', '', 3600, '10.00', 20 FROM tasks;
         UPDATE tasks SET status='running', run_epoch=1;"
    ).unwrap();
}

fn start_run(tx: &Transaction<'_>, id: i64, run: i64) -> Result<()> {
    let task = TaskStore::get_task_in(tx, id)?.expect("seeded mining task");
    let job = find_job(tx, id)?;
    tx.execute(
        "INSERT INTO mining_runs(id,mining_arena_id,model,endpoint,config_hash,config_toml,status,
             rounds_completed,started_at,updated_at)
         VALUES(?1,?2,'mock','http://localhost','hash',?3,'running',0,'t','t')",
        params![run, job.mining_arena_id, job.config_toml],
    )?;
    Store::set_run_in(tx, &task, &job, run, false)
}

fn settle(store: &Store, id: i64, run: i64, round: u64) -> Result<Option<String>> {
    store.scoped(id, 1).record_round(
        RoundMetrics {
            id: 0,
            job_id: id,
            run_id: run,
            wave_no: 1,
            round_no: round,
            recorded_at: now(),
            generated: 1,
            accepted: 0,
            quality_failed: 1,
            too_correlated: 0,
            hash_dup: 0,
            rejected_syntax: 0,
            input_cache_hit_tokens: 3,
            input_cache_miss_tokens: 11,
            output_tokens: 10,
            pricing_tier: "provider_reported".into(),
            round_cost: Decimal::new(125, 2),
            currency: "CNY".into(),
            active_ms: 10,
            timing: serde_json::json!({}),
        },
        |_, _| Ok(()),
    )
}

#[test]
fn upgrade_counts_only_new_rounds_with_either_legacy_foreign_key() {
    let mut definitions = Vec::new();
    for global_ids in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().into(), PathSource::Cli);
        layout.ensure_dirs().unwrap();
        let path = layout.db_path();
        let legacy = Store::open_at_version(&path, 15).unwrap();
        if global_ids {
            // The old task runtime had already renamed jobs.id and its child FK.
            legacy
                .execute_batch("ALTER TABLE jobs RENAME COLUMN id TO task_id;")
                .unwrap();
        }
        drop(legacy);
        let mut db = Store::open_at_version(&path, 26).unwrap();
        assert_eq!(trigger(&db).is_some(), global_ids);
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        seed_jobs(&tx);
        start_run(&tx, 1, 1).unwrap();
        start_run(&tx, 2, 2).unwrap();
        tx.execute_batch(
            "INSERT INTO mining_round_metrics(job_id, wave_no, run_id, round_no, recorded_at,
                 generated, accepted, quality_failed, too_correlated, hash_dup, rejected_syntax,
                 input_cache_hit_tokens, input_cache_miss_tokens, output_tokens, pricing_tier,
                 round_cost, currency, active_ms, timing_json)
             SELECT task_id,1,current_run_id,1,'t',1,0,1,0,0,0,5,7,4,'provider_reported','1.25','CNY',10,'{}' FROM jobs;
             UPDATE mining_runs SET rounds_completed=1, status=CASE id WHEN 1 THEN 'completed' ELSE 'running' END;
             UPDATE jobs SET total_cost='1.25', total_rounds=1, total_output_tokens=4;
             UPDATE task_stats SET llm_cost_usd='0.18712575';
             UPDATE tasks SET status='completed' WHERE task_id=1;"
        ).unwrap();
        tx.commit().unwrap();
        let history = [stats(&db, 1), stats(&db, 2)];
        let prior = if global_ids { (12, 4) } else { (0, 0) };
        assert_eq!(
            (history[0].llm_input_tokens, history[0].llm_output_tokens),
            prior
        );
        drop(db);

        let open = || Store::open(&layout, &StorageSettings::default(), true).unwrap();
        let store = open();
        let db = store.pool().read();
        definitions.push(trigger(&db).expect("missing usage trigger after upgrade"));
        assert_eq!([stats(&db, 1), stats(&db, 2)], history);
        assert_eq!(find_job(&db, 2).unwrap().current_run_id, Some(2));
        drop(db);
        settle(&store, 2, 2, 1).unwrap(); // replay of an already billed round
        settle(&store, 2, 2, 2).unwrap();
        drop(store);

        let store = open();
        let db = store.pool().read();
        assert_eq!(stats(&db, 1), history[0]);
        let s = stats(&db, 2);
        assert_eq!(
            (s.llm_input_tokens, s.llm_output_tokens),
            (prior.0 + 14, prior.1 + 10)
        );
        drop(db);
        for (id, rounds, tokens, cost) in [(1, 1, 4, "1.25"), (2, 2, 14, "2.50")] {
            let job = store.get_job(id).unwrap();
            assert_eq!(
                (job.total_rounds, job.total_output_tokens),
                (rounds, tokens)
            );
            assert_eq!(job.total_cost.to_string(), cost);
            assert_eq!(job.cost_policy.max_total_output_tokens, Some(20));
            assert_eq!(job.cost_policy.max_total_cost, Some(Decimal::TEN));
        }
    }
    assert_eq!(definitions[0], definitions[1]);
}

#[test]
fn round_rollback_concurrent_replay_and_cancellation_keep_usage_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().into(), PathSource::Cli);
    let store = Store::open(&layout, &StorageSettings::default(), true).unwrap();
    store
        .pool()
        .write_tx(|tx| {
            seed_jobs(tx);
            tx.execute_batch(
                "CREATE TRIGGER interrupt_settlement BEFORE UPDATE OF llm_cost_usd ON task_stats
             BEGIN SELECT RAISE(ABORT, 'interrupted settlement'); END;",
            )
        })
        .unwrap();
    let initial = stats(&store.pool().read(), 1);
    let assert_rejected = |run, current| {
        assert!(matches!(
            settle(&store, 1, run, 1),
            Err(JobsError::Storage(StorageError::TaskConflict(1)))
        ));
        let job = store.get_job(1).unwrap();
        assert_eq!(job.current_run_id, current);
        assert_eq!(
            (
                job.total_rounds,
                job.total_generated,
                job.total_output_tokens,
                job.total_cost
            ),
            (0, 0, 0, Decimal::ZERO)
        );
        assert_eq!(stats(&store.pool().read(), 1), initial);
        assert!(store.metrics(1, None, None, 10, 0).unwrap().is_empty());
    };
    assert_rejected(41, None);
    store
        .pool()
        .write_tx(|tx| {
            start_run(tx, 1, 41)?;
            start_run(tx, 2, 42)
        })
        .unwrap();
    assert_rejected(42, Some(41));
    assert!(
        settle(&store, 1, 41, 1)
            .unwrap_err()
            .to_string()
            .contains("interrupted settlement")
    );
    assert_eq!(stats(&store.pool().read(), 1), initial);
    assert_eq!(store.get_job(1).unwrap().total_rounds, 0);
    assert!(store.metrics(1, None, None, 10, 0).unwrap().is_empty());
    store
        .pool()
        .write_tx(|tx| tx.execute_batch("DROP TRIGGER interrupt_settlement"))
        .unwrap();

    let start = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for (id, run, round) in [(1, 41, 1), (1, 41, 1), (1, 41, 2), (2, 42, 1)] {
            let (start, store) = (&start, &store);
            scope.spawn(move || {
                start.wait();
                settle(store, id, run, round).unwrap();
            });
        }
    });
    store
        .pool()
        .write_tx(|tx| TaskStore::cancel_task_in(tx, 2, None, None, None, &now()))
        .unwrap();
    assert!(matches!(
        settle(&store, 2, 42, 2),
        Err(JobsError::Database(rusqlite::Error::QueryReturnedNoRows))
    ));
    store.stop_job(2, None).unwrap();
    for (id, count) in [(1, 2), (2, 1)] {
        let s = stats(&store.pool().read(), id);
        assert_eq!(
            (s.llm_input_tokens, s.llm_output_tokens),
            (14 * count, 10 * count)
        );
        assert_eq!(s.is_finalized, id == 2);
        let seq: i64 = store
            .pool()
            .read()
            .query_row(
                "SELECT commit_seq FROM task_checkpoints WHERE task_id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(seq, count);
        let job = store.get_job(id).unwrap();
        assert_eq!(job.total_cost, Decimal::new(125 * count, 2));
        assert_eq!(job.total_rounds, count as u64);
        assert_eq!(job.total_output_tokens, 10 * count as u64);
    }
    assert_eq!(
        store.get_job(1).unwrap().stop_reason.as_deref(),
        Some("total_output_tokens_exceeded")
    );
    assert_eq!(store.get_job(2).unwrap().status, JobStatus::Cancelled);
}

#[tokio::test]
async fn restart_only_bills_the_completed_round_missing_from_the_ledger() {
    use crate::{JobManager, JobsConfig};
    use tokio::{
        sync::watch,
        time::{Duration, sleep, timeout},
    };

    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().into(), PathSource::Cli);
    let store = Store::open(&layout, &StorageSettings::default(), true).unwrap();
    store
        .pool()
        .write_tx(|tx| -> Result<()> {
            seed_jobs(tx);
            tx.execute("UPDATE jobs SET config_toml='[llm]'", [])?;
            start_run(tx, 1, 41)?;
            tx.execute_batch(
                "UPDATE tasks SET status='cancelling' WHERE task_id=2;
                 UPDATE mining_runs SET rounds_completed=2 WHERE id=41;",
            )?;
            Ok(())
        })
        .unwrap();
    settle(&store, 1, 41, 1).unwrap();
    // Crash boundary: both summaries committed, only the first callback reached record_round.
    let response = serde_json::json!({"content":"{}", "usage":{
        "prompt_tokens": 26, "cached_tokens": 7, "prompt_cache_miss_tokens": 19,
        "completion_tokens": 10, "reported_cost":"0.75"
    }});
    store.pool().write_tx(|tx| tx.execute(
        "INSERT INTO mining_requests(task_id,run_id,round_no,digest,response_json,reconcile_status,updated_at)
         VALUES(1,41,2,'test',?1,'confirmed','2026-01-01T00:00:00Z')", [response.to_string()]
    )).unwrap();
    drop(store);

    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys.insert("deepseek".into(), "mock".into());
    cfg.wave_hook = Some(std::sync::Arc::new(|_| panic!("already at output limit")));
    let manager = JobManager::new(cfg.clone()).unwrap();
    let (stop, rx) = watch::channel(false);
    let scheduler = tokio::spawn(async move { manager.run_scheduler(rx).await });
    let observer = sqlite::open_read_only(&cfg.layout.db_path(), &SqliteConfig::default()).unwrap();
    let result = timeout(Duration::from_secs(15), async {
        while !stats(&observer, 1).is_finalized {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    result.unwrap();
    let reopened = JobManager::new(cfg).unwrap();
    let job = reopened.store().get_job(1).unwrap();
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(
        job.stop_reason.as_deref(),
        Some("total_output_tokens_exceeded")
    );
    assert_eq!(
        (job.total_rounds, job.total_output_tokens, job.total_cost),
        (2, 20, Decimal::TWO)
    );
    let task = reopened.task_view(1).unwrap();
    assert_eq!(
        (task.llm_input_tokens, task.llm_output_tokens),
        (Some(40), Some(20))
    );
    assert_eq!(
        reopened.store().get_job(2).unwrap().status,
        JobStatus::Cancelled
    );
    assert_eq!(stats(&observer, 2).llm_output_tokens, 0);
}
