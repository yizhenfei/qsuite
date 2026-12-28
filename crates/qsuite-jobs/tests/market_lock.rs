#![cfg(unix)]

#[path = "common/market.rs"]
mod market;
#[path = "common/worker.rs"]
mod worker;

use qsuite_backtest_store::CreateStrategyInput;
use qsuite_core::MarketDomain;
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateStudyInput, DuplicatePolicy, FactorCreateOrigin,
    FactorDefinition, PhaseKind, StudyFactorOrigin, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_jobs::{JobManager, JobsConfig, SubmitFactorEval};
use qsuite_storage::{PathSource, StorageLayout, tasks::TaskStatus};
use std::{fs::File, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

struct Fixture {
    _dir: tempfile::TempDir,
    cfg: JobsConfig,
    manager: JobManager,
    study: String,
    factor: String,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().into(), PathSource::Cli);
        market::fixture(&layout.market_dir, 10);
        let mut cfg = JobsConfig::new(layout);
        cfg.qworker_bin = worker::binary();
        cfg.worker.compute_threads = Some(2);
        let manager = JobManager::new(cfg.clone()).unwrap();
        manager.disable_auto_dispatch();
        let service = manager.factor_service();
        let study = service
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "lock_test",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[StudySegmentInput {
                    name: "screening".into(),
                    start_date: "2024-01-05".into(),
                    end_date: Some("2024-01-24".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::StrategyBacktest,
                        segment_seq: 1,
                    },
                ],
                ignore_discovery_watermark: false,
                holdout_policy: Default::default(),
                set_default: true,
            })
            .unwrap();
        let checked =
            qsuite_factor::compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
        let outcome = service
            .create_factor(CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("lock_volume"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap();
        let CreateFactorOutcome::Created { factor } = outcome else {
            panic!("expected new factor")
        };
        service
            .attach_factor_to_study(study.id, factor.id, StudyFactorOrigin::Manual)
            .unwrap();
        Self {
            _dir: dir,
            cfg,
            manager,
            study: study.id.to_string(),
            factor: factor.id.to_string(),
        }
    }
    fn lock(&self) -> File {
        let lock = File::options()
            .read(true)
            .write(true)
            .open(self.cfg.layout.market_dir.join(".lock"))
            .unwrap();
        lock.try_lock().unwrap();
        lock
    }
    fn eval(&self) -> i64 {
        self.manager
            .submit_factor_eval(
                &self.study,
                SubmitFactorEval {
                    factor: self.factor.clone(),
                    include_series: true,
                    ..Default::default()
                },
            )
            .unwrap()
            .task_id
    }
    async fn strategy(&self) -> String {
        let strategy = self.manager.backtest_store().create_strategy(&CreateStrategyInput {
            name: "lock_strategy".into(),
            source_code: r#"
use qsuite_strategy_sdk::*;
#[derive(Default)]
struct LockStrategy;
impl Strategy for LockStrategy {
    type Params = NoParams;
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta { name: "lock_strategy".into(), version: "1".into(), description: String::new() }
    }
}
qsuite_strategy_sdk::export_strategy!(LockStrategy);
"#.into(),
            ..Default::default()
        }).unwrap().strategy.id.to_string();
        let result = self
            .manager
            .compile_strategy(strategy.clone(), None)
            .await
            .unwrap();
        assert!(
            result.latest_build.is_some(),
            "{}",
            result.strategy.last_compile_output
        );
        strategy
    }
    async fn backtest(&self, strategy: &str) -> i64 {
        self.manager
            .submit_backtest_tasks(
                self.study.clone(),
                None,
                strategy.into(),
                None,
                Default::default(),
                None,
            )
            .await
            .unwrap()[0]
            .id
    }
    fn start(&self) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
        let (tx, rx) = watch::channel(false);
        let m = self.manager.clone();
        (
            tx,
            tokio::spawn(async move { m.run_scheduler(rx).await.unwrap() }),
        )
    }
}

impl Fixture {
    fn count(&self, id: i64, sql: &str) -> i64 {
        self.manager
            .db_pool()
            .read()
            .query_row(sql, [id], |r| r.get(0))
            .unwrap()
    }
    fn waits(&self, id: i64) -> i64 {
        self.count(id,"SELECT count(*) FROM task_events WHERE task_id=? AND event_kind='wait' AND wait_reason='backoff'")
    }
    fn assert_unstarted(&self, id: i64) {
        let task = self.manager.task(id).unwrap();
        assert_eq!(task.status, TaskStatus::Queued, "{task:?}");
        assert!(task.started_at.is_none() && task.run_epoch == 0);
        assert_eq!(self.waits(id), 1);
        self.assert_no_execution(id);
    }
    fn assert_no_execution(&self, id: i64) {
        assert_eq!(
            self.count(
                id,
                "SELECT count(*) FROM task_events WHERE task_id=? AND event_kind='snapshot_bound'"
            ),
            0
        );
        assert_eq!(self.count(id,"SELECT count(*) FROM task_stats WHERE task_id=? AND (total_core_secs<>0 OR llm_input_tokens<>0 OR llm_output_tokens<>0 OR biz_counters_json<>'{}')"),0);
        assert_eq!(self.count(id,"SELECT count(*) FROM factor_eval_tasks WHERE task_id=? AND result_summary_json IS NOT NULL"),0);
        assert_eq!(
            self.count(
                id,
                "SELECT count(*) FROM backtest_tasks WHERE task_id=? AND run_id IS NOT NULL"
            ),
            0
        );
    }
    fn assert_once(&self, id: i64) {
        let task = self.manager.task(id).unwrap();
        assert_eq!(task.status, TaskStatus::Completed, "{task:?}");
        assert!(task.wait_reason.is_none() && task.error_message.is_none());
        assert_eq!(
            self.count(
                id,
                "SELECT count(*) FROM task_events WHERE task_id=? AND event_kind='snapshot_bound'"
            ),
            1
        );
        assert_eq!(
            self.count(
                id,
                "SELECT count(*) FROM task_events WHERE task_id=? AND to_status='running'"
            ),
            1
        );
        assert_eq!(self.count(id,"SELECT sum(json_extract(x.value,'$.attempts')) FROM task_stats, json_each(biz_counters_json,'$.compute') x WHERE task_id=? AND is_finalized AND llm_input_tokens=0 AND llm_output_tokens=0"),1);
        assert_eq!(
            self.count(
                id,
                "SELECT count(*) FROM task_resource_waits WHERE task_id=?"
            ),
            0
        );
    }
    fn result(&self, id: i64) -> String {
        self.manager.db_pool().read().query_row("SELECT result_summary_json FROM factor_eval_tasks WHERE task_id=?1
             UNION ALL SELECT metrics_json FROM backtest_tasks t JOIN backtest_runs r ON r.id=t.run_id WHERE t.task_id=?1",[id],|r|r.get(0)).unwrap()
    }
    fn equity(&self, id: i64) -> Vec<Vec<rusqlite::types::Value>> {
        use rusqlite::types::Value;
        let db = self.manager.db_pool().read();
        let mut stmt = db
            .prepare(
                "SELECT e.* FROM backtest_equity e JOIN backtest_tasks t USING(run_id)
             WHERE t.task_id=? ORDER BY e.trade_date",
            )
            .unwrap();
        stmt.query_map([id], |row| {
            // Exclude the run ID and preserve every stored bit, including signed zero.
            (1..row.as_ref().column_count())
                .map(|i| {
                    row.get(i).map(|v| match v {
                        Value::Real(x) => Value::Blob(x.to_bits().to_le_bytes().to_vec()),
                        other => other,
                    })
                })
                .collect()
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }
    fn manifest(&self, id: i64) -> String {
        self.manager
            .db_pool()
            .read()
            .query_row(
                "SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?",
                [id],
                |r| r.get(0),
            )
            .unwrap()
    }
    async fn wait(&self, id: i64, status: TaskStatus) {
        timeout(Duration::from_secs(40), async {
            loop {
                let task = self.manager.task(id).unwrap();
                if task.status == status {
                    break;
                }
                assert!(
                    !matches!(
                        task.status,
                        TaskStatus::Failed | TaskStatus::Cancelled | TaskStatus::Completed
                    ),
                    "{task:?}"
                );
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timeout {:?}", self.manager.task(id)));
    }
    async fn blocked(&self, id: i64) {
        timeout(Duration::from_secs(10), async {
            while self.waits(id) == 0 {
                assert_eq!(self.manager.task(id).unwrap().status, TaskStatus::Queued);
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}

async fn shutdown((stop, join): (watch::Sender<bool>, tokio::task::JoinHandle<()>)) {
    stop.send_replace(true);
    timeout(Duration::from_secs(10), join)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn exclusive_publish_then_concurrent_backtests_and_evals_match_unlocked_results() {
    let f = Fixture::new();
    let strategy = f.strategy().await;
    let baseline = [f.backtest(&strategy).await, f.eval()];
    let scheduler = f.start();
    for id in baseline {
        f.wait(id, TaskStatus::Completed).await;
        f.assert_once(id);
    }
    let equity = f.equity(baseline[0]);
    assert!(!equity.is_empty());
    // Use the same inode for repeated acquisitions. A leftover file is normal.
    for _ in 0..2 {
        let lock = f.lock();
        let mut batch = vec![];
        for _ in 0..3 {
            batch.push([f.backtest(&strategy).await, f.eval()]);
        }
        f.blocked(batch.last().unwrap()[1]).await;
        for &id in batch.iter().flatten() {
            f.assert_unstarted(id);
        }
        assert!(
            f.manager
                .cluster_status()
                .workers
                .iter()
                .all(|w| w.active_task_ids.is_empty())
        );
        drop(lock);
        for pair in batch {
            for (id, reference) in pair.into_iter().zip(baseline) {
                f.wait(id, TaskStatus::Completed).await;
                f.assert_once(id);
                assert_eq!(f.manifest(id), f.manifest(reference));
                assert_eq!(f.result(id), f.result(reference));
                if reference == baseline[0] {
                    assert_eq!(f.equity(id), equity);
                }
            }
        }
    }
    assert_eq!(f.count(0, "SELECT count(*) FROM tasks WHERE task_id>?"), 14);
    assert_eq!(
        f.count(0, "SELECT count(*) FROM backtest_runs WHERE id>?"),
        7
    );
    shutdown(scheduler).await;
    let _exclusive = f.lock();
}

#[tokio::test]
async fn restart_cancel_timeout_and_idempotent_manual_retry() {
    let mut f = Fixture::new();
    let lock = f.lock();
    let cancelled = f.eval();
    let expired = f.eval();
    let recover = f.eval();
    let scheduler = f.start();
    f.blocked(recover).await;
    f.manager
        .cancel(cancelled, f.manager.task(cancelled).unwrap().state_version)
        .unwrap();
    f.wait(cancelled, TaskStatus::Cancelled).await;
    shutdown(scheduler).await;
    f.assert_unstarted(recover);
    // Advance the durable wait clock, not the scheduler's compute deadlines.
    f.manager.db_pool().write_tx(|tx| {
        tx.execute("UPDATE task_events SET created_at='2000-01-01T00:00:00Z' WHERE task_id=? AND wait_reason='backoff'",[expired])
    }).unwrap();
    drop(f.manager);
    f.manager = JobManager::new(f.cfg.clone()).unwrap();
    let scheduler = f.start();
    f.wait(expired, TaskStatus::Failed).await;
    let failure = f.manager.task(expired).unwrap().error_message.unwrap();
    assert!(
        failure.contains("market snapshot binding timed out") && failure.contains("1800s"),
        "{failure}"
    );
    assert!(!failure.contains('/') && !failure.contains(".lock"));
    f.assert_no_execution(expired);
    f.assert_no_execution(cancelled);
    f.assert_unstarted(recover);
    shutdown(scheduler).await;
    drop(lock);
    drop(f.manager);
    f.manager = JobManager::new(f.cfg.clone()).unwrap();
    let scheduler = f.start();
    f.wait(recover, TaskStatus::Completed).await;
    f.assert_once(recover);
    assert_eq!(f.count(0, "SELECT count(*) FROM tasks WHERE task_id>?"), 3);
    let retry = f.manager.retry(expired, "retry-lock").unwrap().task_id;
    assert_eq!(
        f.manager.retry(expired, "retry-lock").unwrap().task_id,
        retry
    );
    f.wait(retry, TaskStatus::Completed).await;
    f.assert_once(retry);
    assert_eq!(f.manager.task(expired).unwrap().status, TaskStatus::Failed);
    assert_eq!(
        f.manager.task(cancelled).unwrap().status,
        TaskStatus::Cancelled
    );
    shutdown(scheduler).await;
}

#[tokio::test]
async fn pinned_recovery_bypasses_blocked_queue_at_one_slot_and_never_switches_snapshot() {
    let f = Fixture::new();
    f.manager
        .update_site_settings(qsuite_jobs::UpdateSiteSettingsInput {
            max_active_tasks: Some(1),
            ..Default::default()
        })
        .unwrap();
    let store = qsuite_store::DataStore::new(&f.cfg.layout.market_dir);
    let previous = store.current_manifest_id().unwrap().unwrap();
    let fresh = f.eval();
    let pinned = f.eval();
    let missing = f.eval();
    f.manager.db_pool().write_tx(|tx| {
        for (id,manifest) in [(pinned,previous.clone()),(missing,"f".repeat(64))] {
            tx.execute("INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,updated_at)
                SELECT task_id,1,1,?2,json_object('segment',segment_seq,'factor_id',factor_id,'target_kind',target_kind),updated_at
                  FROM factor_eval_tasks WHERE task_id=?1",rusqlite::params![id,manifest])?;
            tx.execute("UPDATE tasks SET status='running',run_epoch=1 WHERE task_id=?",[id])?;
        }
        Ok::<_,rusqlite::Error>(())
    }).unwrap();
    let mut manifest = store.read_manifest().unwrap();
    manifest.generated_at = "2024-01-02T12:00:00Z".into();
    store.begin_publish().unwrap().commit(manifest).unwrap();
    let lock = f.lock();
    let current = store.current_manifest_id().unwrap().unwrap();
    assert_ne!(previous, current);
    let scheduler = f.start();
    f.blocked(fresh).await;
    f.wait(pinned, TaskStatus::Completed).await;
    f.wait(missing, TaskStatus::Failed).await;
    assert_eq!(f.manifest(pinned), previous);
    assert_eq!(f.waits(pinned), 0);
    assert_eq!(f.manifest(missing), "f".repeat(64));
    assert!(
        f.manager
            .task(missing)
            .unwrap()
            .error_message
            .unwrap()
            .contains("missing or corrupt pinned")
    );
    f.assert_no_execution(missing);
    f.assert_unstarted(fresh);
    drop(lock);
    f.wait(fresh, TaskStatus::Completed).await;
    assert_eq!(f.manifest(fresh), current);
    assert_ne!(f.result(pinned), f.result(fresh));
    f.assert_once(fresh);
    shutdown(scheduler).await;
}

#[tokio::test]
async fn invalid_manifest_and_denied_lock_are_not_contention() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new();
    let first = f.eval();
    let path = f.cfg.layout.market_dir.join(".lock");
    let initial = path.metadata().unwrap().permissions();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    let scheduler = f.start();
    if File::open(&path).is_err() {
        f.wait(first, TaskStatus::Failed).await;
        assert!(
            f.manager
                .task(first)
                .unwrap()
                .error_message
                .unwrap()
                .contains("Permission denied")
        );
        assert_eq!(f.waits(first), 0);
        f.assert_no_execution(first);
    } else {
        // Root may bypass the permission bits.
        f.wait(first, TaskStatus::Completed).await;
    }
    std::fs::set_permissions(&path, initial).unwrap();
    let lock = f.lock();
    let corrupt = f.eval();
    f.blocked(corrupt).await;
    std::fs::write(f.cfg.layout.market_dir.join("manifest.json"), b"{").unwrap();
    drop(lock);
    f.wait(corrupt, TaskStatus::Failed).await;
    assert!(
        f.manager
            .task(corrupt)
            .unwrap()
            .error_message
            .unwrap()
            .contains("manifest json error")
    );
    assert_eq!(f.waits(corrupt), 1);
    f.assert_no_execution(corrupt);
    shutdown(scheduler).await;
}

// GC acquires the exclusive file lock before it drops its pin coordination
// guard. Stop at that boundary to exercise the real maintenance window.
struct GcBarrier {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl Drop for GcBarrier {
    fn drop(&mut self) {
        let _ = self.entered.send(());
        let _ = self.release.recv_timeout(Duration::from_secs(400));
    }
}

#[tokio::test]
async fn gc_holds_exclusive_lock_until_verification_finishes() {
    let (hold, count) = if std::env::var_os("QSUITE_TEST_EXTENDED_MARKET_GC").is_some() {
        (Duration::from_secs(330), 23)
    } else {
        (Duration::from_millis(300), 2)
    };
    let f = Fixture::new();
    let strategy = f.strategy().await;
    let (entered, ready) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let root = f.cfg.layout.market_dir.clone();
    let gc = std::thread::spawn(move || {
        qsuite_store::execute_market_gc_coordinated(
            &root,
            Default::default(),
            std::time::SystemTime::now(),
            || {
                Ok::<_, qsuite_store::StoreError>((
                    Default::default(),
                    GcBarrier {
                        entered,
                        release: resume,
                    },
                ))
            },
        )
        .unwrap()
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    let start = std::time::Instant::now();
    let mut ids = vec![];
    for _ in 0..count {
        ids.push(f.backtest(&strategy).await);
    }
    let scheduler = f.start();
    f.blocked(ids[0]).await;
    sleep(hold).await;
    for &id in &ids {
        f.assert_unstarted(id);
    }
    assert!(f.manager.cluster_status().workers.is_empty());
    release.send(()).unwrap();
    let waited = start.elapsed();
    let summary = gc.join().unwrap();
    assert!(summary.warnings.is_empty());
    for &id in &ids {
        f.wait(id, TaskStatus::Completed).await;
        f.assert_once(id);
        assert_eq!(f.result(id), f.result(ids[0]));
    }
    shutdown(scheduler).await;
    eprintln!(
        "GC exclusive lock held for {waited:?}, {} backtests completed once in {:?}",
        ids.len(),
        start.elapsed()
    );
}

#[tokio::test]
async fn phase_batch_and_derived_export_reject_changed_requested_manifest() {
    use qsuite_jobs::{SubmitMarketStatsExport, TaskActor};
    use qsuite_worker_proto::ExportScoreFormat;
    let f = Fixture::new();
    let strategy = f.strategy().await;
    let store = qsuite_store::DataStore::new(&f.cfg.layout.market_dir);
    let mut manifest = store.read_manifest().unwrap();
    let old = store.current_manifest_id().unwrap().unwrap();
    let phases = f
        .manager
        .submit_backtest_tasks(
            f.study.clone(),
            None,
            strategy,
            None,
            Default::default(),
            Some(2),
        )
        .await
        .unwrap();
    assert_eq!(phases.len(), 2);
    let export = || {
        f.manager
            .submit_market_stats_export_for_actor(
                &TaskActor::Admin,
                &f.study,
                SubmitMarketStatsExport {
                    start_date: "2024-01-05".into(),
                    end_date: Some("2024-01-24".into()),
                    format: ExportScoreFormat::Parquet,
                },
            )
            .unwrap()
    };
    let stats = export();
    assert!(!stats.cache_hit);
    let ids = [phases[0].id, phases[1].id, stats.task_id];
    let publish = store.begin_publish().unwrap();
    let scheduler = f.start();
    f.blocked(stats.task_id).await;
    for id in ids {
        f.assert_unstarted(id);
    }
    manifest.generated_at = "2024-01-02T12:00:00Z".into();
    publish.commit(manifest).unwrap();
    let new = store.current_manifest_id().unwrap().unwrap();
    assert_ne!(old, new);
    for id in ids {
        f.wait(id, TaskStatus::Failed).await;
        let error = f.manager.task(id).unwrap().error_message.unwrap();
        let expected = if id == stats.task_id {
            "expected market manifest"
        } else {
            "backtest market snapshot changed"
        };
        assert!(error.contains(expected), "{error}");
        assert_eq!(f.manifest(id), new);
    }
    assert_eq!(
        f.count(0, "SELECT count(*) FROM backtest_runs WHERE id>?"),
        0
    );
    assert_eq!(f.count(stats.task_id,"SELECT count(*) FROM factor_eval_tasks WHERE task_id=? AND result_summary_json IS NOT NULL"),0);
    let fresh = export();
    assert!(!fresh.cache_hit);
    f.wait(fresh.task_id, TaskStatus::Completed).await;
    f.assert_once(fresh.task_id);
    let cached = export();
    assert!(cached.cache_hit && cached.file_sha256.is_some());
    assert_eq!(f.waits(cached.task_id), 0);
    shutdown(scheduler).await;
}
