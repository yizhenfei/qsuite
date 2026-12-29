use super::*;
use qsuite_factor_service::{CreateMiningArenaInput, CreateMiningRunInput, FactorService};
use qsuite_storage::{
    PathSource,
    tasks::{TaskCheckpoint, TaskRecord},
};
use serde_json::{Value, json};

struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    arena: i64,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
        let store = Store::open(&layout, &StorageSettings::default(), true).unwrap();
        let arena = Self::arena(&store, "cursor", "2024-01-24");
        Self {
            _dir: dir,
            store,
            arena,
        }
    }

    fn arena(store: &Store, name: &str, end_date: &str) -> i64 {
        FactorService::from_pool(store.pool().clone())
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name,
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "none",
                exec_price: "open",
                start_date: "2024-01-05",
                end_date,
                ..Default::default()
            })
            .unwrap()
            .id
    }

    fn claim(&self) -> (Store, TaskRecord, Job) {
        let job = self
            .store
            .submit(
                &SubmitMiningJobRequest {
                    mining_arena_id: self.arena,
                    model_id: 1,
                    title: None,
                    config_toml: None,
                    config_path: None,
                    extra_prompt: None,
                    cost_policy: CostPolicy {
                        max_cost_per_factor: None,
                        window_secs: 3600,
                        max_total_cost: None,
                        max_total_output_tokens: Some(20),
                    },
                },
                "",
                None,
                &self.store.mining_defaults().unwrap(),
                &FactorService::from_pool(self.store.pool().clone())
                    .get_mining_arena(&self.arena.to_string())
                    .unwrap()
                    .arena,
            )
            .unwrap();
        let task = self
            .store
            .pool()
            .write_tx(|tx| {
                tx.query_row(
                    "UPDATE tasks SET status='running',run_epoch=1 WHERE task_id=? RETURNING *",
                    [job.id],
                    TaskRecord::from_row,
                )
            })
            .unwrap();
        (
            self.store.scoped(job.id, task.run_epoch),
            task,
            self.store.get_job(job.id).unwrap(),
        )
    }

    fn new_run(&self) -> i64 {
        FactorService::from_pool(self.store.pool().clone())
            .create_mining_run_in_arena(
                self.arena,
                CreateMiningRunInput {
                    model: "offline",
                    endpoint: "mock",
                    config_hash: "fixture",
                    config_toml: "",
                },
            )
            .unwrap()
            .id
    }

    fn checkpoint(&self, id: i64) -> Option<TaskCheckpoint> {
        self.store
            .pool()
            .read()
            .query_row(
                "SELECT * FROM task_checkpoints WHERE task_id=?",
                [id],
                TaskCheckpoint::from_row,
            )
            .optional()
            .unwrap()
    }
}

fn settle(store: &Store, job: &Job, run_id: i64) -> Result<Option<String>> {
    store.record_round(
        RoundMetrics {
            id: 0,
            job_id: job.id,
            wave_no: job.waves_completed + 1,
            run_id,
            round_no: 1,
            recorded_at: now(),
            generated: 4,
            accepted: 0,
            quality_failed: 0,
            too_correlated: 0,
            hash_dup: 0,
            rejected_syntax: 4,
            input_cache_hit_tokens: 5,
            input_cache_miss_tokens: 50,
            output_tokens: 10,
            pricing_tier: "mock".into(),
            round_cost: Decimal::ONE,
            currency: job.currency.clone(),
            active_ms: 100,
            timing: json!({}),
        },
        |_, _| Ok(()),
    )
}

#[test]
fn wave_switch_is_atomic_and_replayed_events_cannot_move_the_cursor_twice() {
    let f = Fixture::new();
    let (s, task, first) = f.claim();
    let id = first.id;
    let a = f.new_run();
    s.set_run(&task, &first, a, false).unwrap();
    assert!(f.checkpoint(id).is_none());
    assert_eq!(settle(&s, &first, a).unwrap(), None);
    let end = s.get_job(id).unwrap();
    let settled = f.checkpoint(id).unwrap();
    s.set_run(&task, &first, a, false).unwrap();
    assert_eq!(f.checkpoint(id).unwrap(), settled);
    assert!(!s.complete_wave(&end, None).unwrap());
    let next = s.get_job(id).unwrap();
    let b = f.new_run();
    f.store.pool().write_tx(|tx| {
        tx.execute("UPDATE task_checkpoints SET snapshot_ref=?,artifact_refs='[\"keep\"]' WHERE task_id=?",
                   params!["a".repeat(64),id])?;
        tx.execute_batch("CREATE TEMP TRIGGER refuse_switch BEFORE UPDATE OF cursor_json ON task_checkpoints
                           BEGIN SELECT RAISE(ABORT,'injected cursor failure'); END;")
    }).unwrap();
    let prior = f.checkpoint(id).unwrap();
    assert!(
        s.set_run(&task, &next, b, false)
            .unwrap_err()
            .to_string()
            .contains("injected cursor failure")
    );
    assert_eq!(s.get_job(id).unwrap().current_run_id, None);
    assert_eq!(f.checkpoint(id).unwrap(), prior);
    f.store
        .pool()
        .write_tx(|tx| tx.execute_batch("DROP TRIGGER refuse_switch"))
        .unwrap();
    s.set_run(&task, &next, b, false).unwrap();
    let switched = f.checkpoint(id).unwrap();
    assert_eq!(switched.commit_seq, prior.commit_seq + 1);
    assert_eq!(switched.snapshot_ref, prior.snapshot_ref);
    assert_eq!(switched.artifact_refs, prior.artifact_refs);
    assert_eq!(
        serde_json::from_str::<Value>(&switched.cursor_json).unwrap(),
        json!({"run":b,"rounds":1,"waves":1})
    );
    s.set_run(&task, &next, b, false).unwrap();
    s.set_run(&task, &s.get_job(id).unwrap(), b, false).unwrap();
    assert!(s.set_run(&task, &first, a, false).is_err());
    assert!(s.complete_wave(&end, None).is_err());
    assert!(settle(&s, &first, a).is_err());
    assert_eq!(f.checkpoint(id).unwrap(), switched);
    let job = s.get_job(id).unwrap();
    assert_eq!(
        (
            job.total_rounds,
            job.total_generated,
            job.total_output_tokens,
            job.total_cost
        ),
        (1, 4, 10, Decimal::ONE)
    );
    let reason = settle(&s, &next, b).unwrap();
    assert_eq!(reason.as_deref(), Some("total_output_tokens_exceeded"));
    assert_eq!(settle(&s, &next, b).unwrap(), reason);
    assert_eq!(
        f.checkpoint(id).unwrap().commit_seq,
        switched.commit_seq + 1
    );
    let end = s.get_job(id).unwrap();
    assert_eq!(
        (
            end.total_rounds,
            end.total_generated,
            end.total_output_tokens,
            end.total_cost
        ),
        (2, 8, 20, Decimal::from(2))
    );
}

#[test]
fn stale_epoch_wrong_owner_and_mismatched_checkpoint_cannot_claim_a_run() {
    let f = Fixture::new();
    let (a, task, job) = f.claim();
    let (b, other, second) = f.claim();
    let run = f.new_run();
    assert!(a.set_run(&task, &second, run, false).is_err());
    a.set_run(&task, &job, run, false).unwrap();
    assert!(b.set_run(&other, &second, run, false).is_err());
    assert_eq!(b.get_job(second.id).unwrap().current_run_id, None);
    let next = f.new_run();
    assert!(a.set_run(&task, &job, next, false).is_err());
    let active = a.get_job(job.id).unwrap();
    assert!(a.set_run(&task, &active, next, false).is_err());
    f.store.pool().write_tx(|tx| {
        tx.execute("UPDATE tasks SET run_epoch=2 WHERE task_id=?",[job.id])?;
        tx.execute("INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
                    VALUES(?,1,3,json_object('run',NULL,'rounds',0,'waves',0),'old')",[job.id])
    }).unwrap();
    let prior = f.checkpoint(job.id).unwrap();
    assert!(a.set_run(&task, &active, run, false).is_err());
    assert!(settle(&a, &active, run).is_err());
    assert!(a.complete_wave(&active, None).is_err());
    let fresh = f.store.scoped(job.id, 2);
    let mut renewed = task;
    assert!(fresh.set_run(&renewed, &active, run, false).is_err());
    renewed.run_epoch = 2;
    assert!(fresh.set_run(&renewed, &active, run, false).is_err());
    assert_eq!(f.checkpoint(job.id).unwrap(), prior);
    assert_eq!(fresh.get_job(job.id).unwrap().current_run_id, Some(run));
    assert_eq!(fresh.get_job(job.id).unwrap().total_rounds, 0);
}

#[test]
fn run_started_requires_an_unclaimed_fresh_run_in_the_same_arena() {
    let mut f = Fixture::new();
    let (s, task, job) = f.claim();
    let run = f.new_run();
    assert!(s.set_run(&task, &job, run + 1, false).is_err());
    f.arena = Fixture::arena(&s, "other", "2024-01-25");
    let other = f.new_run();
    assert!(s.set_run(&task, &job, other, false).is_err());
    for (status, rounds) in [("completed", 0), ("running", 1)] {
        f.store
            .pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE mining_runs SET status=?,rounds_completed=? WHERE id=?",
                    params![status, rounds, run],
                )
            })
            .unwrap();
        assert!(s.set_run(&task, &job, run, false).is_err());
    }
    assert_eq!(s.get_job(job.id).unwrap().current_run_id, None);
    assert_eq!(f.checkpoint(job.id), None);
}

#[test]
fn outer_transaction_can_publish_or_roll_back_the_run_and_cursor_together() {
    let f = Fixture::new();
    let (s, task, job) = f.claim();
    let a = f.new_run();
    s.set_run(&task, &job, a, false).unwrap();
    settle(&s, &job, a).unwrap();
    s.complete_wave(&s.get_job(job.id).unwrap(), None).unwrap();
    let next = s.get_job(job.id).unwrap();
    let prior = f.checkpoint(job.id).unwrap();
    let b = f.new_run();
    let aborted: Result<()> = f.store.pool().write_tx(|tx| {
        Store::set_run_in(tx, &task, &next, b, false)?;
        let pair: (i64, i64) = tx.query_row(
            "SELECT current_run_id,json_extract(cursor_json,'$.run')
             FROM jobs JOIN task_checkpoints USING(task_id) WHERE task_id=?",
            [job.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert_eq!(pair, (b, b));
        Err(JobsError::Invalid("abort outer write".into()))
    });
    assert!(matches!(aborted, Err(JobsError::Invalid(ref msg)) if msg == "abort outer write"));
    assert_eq!(s.get_job(job.id).unwrap().current_run_id, None);
    assert_eq!(f.checkpoint(job.id).unwrap(), prior);
    f.store
        .pool()
        .write_tx(|tx| Store::set_run_in(tx, &task, &next, b, false))
        .unwrap();
    s.set_run(&task, &next, b, false).unwrap();
    assert_eq!(s.get_job(job.id).unwrap().current_run_id, Some(b));
    assert_eq!(
        f.checkpoint(job.id).unwrap().commit_seq,
        prior.commit_seq + 1
    );
}
