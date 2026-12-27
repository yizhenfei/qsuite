use super::*;
use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
use qsuite_storage::{
    PathSource, StorageLayout,
    tasks::{TaskCheckpoint, TaskKind},
};
use qsuite_store::DataStore;

struct Fixture {
    _dir: tempfile::TempDir,
    cluster: Arc<WorkerCluster>,
    data: DataStore,
    task_id: i64,
    stop: Arc<AtomicBool>,
    drain: Arc<AtomicBool>,
    cancel: watch::Sender<bool>,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Cli));
        let pool = SqlitePool::open_with_init(
            dir.path().join("db"),
            &Default::default(),
            2,
            qsuite_storage::tasks::migrate_task_schema,
        )
        .unwrap();
        let cluster = WorkerCluster::new(&cfg, pool, Arc::default()).unwrap();
        let data = DataStore::new(&cluster.root);
        data.publish_trading_calendar(
            &TradingCalendar::new(vec![CALENDAR_START_DATE, "1990-12-20".parse().unwrap()])
                .unwrap(),
        )
        .unwrap();
        let task_id = cluster
            .pool
            .write_tx(|tx| {
                let id = TaskStore::create_task_in(
                    tx,
                    TaskKind::Seed,
                    "seed",
                    None,
                    TaskPriority::Normal,
                    None,
                    "1",
                )?;
                let task = TaskStore::claim_next_task_with_quotas_in(tx, 1, 1, "2")?.unwrap();
                assert!(TaskStore::upsert_checkpoint_in(
                    tx,
                    task.run_epoch,
                    &TaskCheckpoint {
                        task_id: id,
                        schema_version: 1,
                        commit_seq: 1,
                        snapshot_ref: None,
                        artifact_refs: None,
                        cursor_json: r#"{"evaluated":5}"#.into(),
                        updated_at: "3".into(),
                    }
                )?);
                Ok::<_, qsuite_storage::StorageError>(id)
            })
            .unwrap();
        Self {
            _dir: dir,
            cluster,
            data,
            task_id,
            stop: Arc::default(),
            drain: Arc::default(),
            cancel: watch::channel(false).0,
        }
    }
    fn bind(&self) -> tokio::task::JoinHandle<Result<String, ProtoError>> {
        let mut backend = ClusterComputeBackend::new(
            self.cluster.clone(),
            WorkloadId::SeedRun(self.task_id),
            self.cancel.subscribe(),
            self.drain.clone(),
        );
        KernelBackend::report_supply(&mut backend, ComputeKind::EvalSeeds, 8, 2);
        let stop = self.stop.clone();
        tokio::task::spawn_blocking(move || {
            backend.ensure_manifest_pinned(&stop)?;
            backend.ensure_manifest_pinned(&stop)?;
            Ok(backend.dispatch.manifest.clone().unwrap())
        })
    }
    fn waiting(&self) -> bool {
        self.cluster
            .pool
            .read()
            .query_row(
                "SELECT wait_reason IS 'backoff' FROM tasks WHERE task_id=?",
                [self.task_id],
                |r| r.get(0),
            )
            .unwrap()
    }
    async fn blocked(&self) {
        timeout(Duration::from_secs(5), async {
            while !self.waiting() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(self.cluster.market_pin_coord.try_lock().is_ok());
        assert_eq!(self.cluster.demand_snapshot().forecast_parallelism, 0);
        let scheduler = self.cluster.scheduler.lock().unwrap();
        assert!(scheduler.leases.is_empty() && scheduler.batches.is_empty());
        assert!(self.cluster.active_pinned_manifests().is_empty());
    }
    fn verify(&self, expected: Option<&str>) {
        assert!(!self.waiting());
        assert!(
            self.cluster
                .scheduler
                .lock()
                .unwrap()
                .market_waits
                .is_empty()
        );
        assert!(self.cluster.active_pinned_manifests().is_empty());
        let db = self.cluster.pool.read();
        let cp = db
            .query_row(
                "SELECT * FROM task_checkpoints WHERE task_id=?",
                [self.task_id],
                TaskCheckpoint::from_row,
            )
            .unwrap();
        assert_eq!(cp.snapshot_ref.as_deref(), expected);
        assert_eq!(cp.cursor_json, r#"{"evaluated":5}"#);
        assert_eq!(cp.commit_seq, 1);
        let n: i64 = db
            .query_row(
                "SELECT count(*) FROM task_events WHERE task_id=? AND event_kind='snapshot_bound'",
                [self.task_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, i64::from(expected.is_some()));
    }
}

#[tokio::test]
async fn publisher_starts_after_claim_and_concurrent_binders_agree() {
    let f = Fixture::new();
    let mut manifest = f.data.read_manifest().unwrap();
    let original = f.data.current_manifest_id().unwrap().unwrap();
    let publish = f.data.begin_publish().unwrap();
    let a = f.bind();
    let b = f.bind();
    f.blocked().await;
    f.cluster
        .pool
        .write_tx(|tx| tx.execute("UPDATE tasks SET priority=4 WHERE task_id=?", [f.task_id]))
        .unwrap();
    manifest.generated_at = "2024-01-02T12:00:00Z".into();
    publish.commit(manifest).unwrap();
    let current = f.data.current_manifest_id().unwrap().unwrap();
    assert_ne!(current, original);
    for join in [a, b] {
        assert_eq!(
            timeout(Duration::from_secs(5), join)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            current
        );
    }
    f.verify(Some(&current));
    assert_eq!(f.cluster.demand_snapshot().forecast_parallelism, 2);
    let _publish = f.data.begin_publish().unwrap();
    assert_eq!(f.bind().await.unwrap().unwrap(), current);
    f.verify(Some(&current));
}

#[tokio::test]
async fn binding_wait_honors_control_shutdown_and_epoch_without_releasing_writer() {
    for reason in ["cancel", "stop", "drain", "shutdown", "epoch", "pause"] {
        let f = Fixture::new();
        let _publish = f.data.begin_publish().unwrap();
        let join = f.bind();
        f.blocked().await;
        match reason {
            "cancel" => {
                f.cancel.send_replace(true);
            }
            "stop" => f.stop.store(true, Ordering::Release),
            "drain" => f.drain.store(true, Ordering::Release),
            "shutdown" => {
                f.cluster.closing.send_replace(true);
            }
            "epoch" | "pause" => {
                f.cluster
                    .pool
                    .write_tx(|tx| {
                        tx.execute(
                            "UPDATE tasks SET run_epoch=run_epoch+(?1='epoch'),
                     status=CASE WHEN ?1='pause' THEN 'pausing' ELSE status END,
                     wait_reason=NULL,wait_started_at=NULL WHERE task_id=?2",
                            rusqlite::params![reason, f.task_id],
                        )
                    })
                    .unwrap();
            }
            _ => unreachable!(),
        }
        let result = timeout(Duration::from_secs(3), join)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(result, Err(ProtoError::Cancelled)),
            "{reason} {result:?}"
        );
        f.verify(None);
        assert!(matches!(
            f.data.begin_publish(),
            Err(qsuite_store::StoreError::LockBusy(_))
        ));
    }
}

#[tokio::test]
async fn invalid_lock_path_fails_before_wait_or_binding() {
    let f = Fixture::new();
    let root = f.cluster.root.join("invalid");
    std::fs::create_dir_all(root.join(qsuite_store::LOCK_FILE)).unwrap();
    let mut cfg = JobsConfig::new(StorageLayout::new(root.clone(), PathSource::Cli));
    cfg.layout.market_dir = root;
    let c = WorkerCluster::new(&cfg, f.cluster.pool.clone(), Arc::default()).unwrap();
    let result = Fixture { cluster: c, ..f }.bind().await.unwrap();
    assert!(
        matches!(result,Err(ProtoError::Storage(e)) if e.contains("lock must be a regular file"))
    );
}

#[tokio::test]
async fn resumed_binding_observes_the_original_wait_deadline() {
    let f = Fixture::new();
    let _publish = f.data.begin_publish().unwrap();
    f.cluster
        .pool
        .write_tx(|tx| {
            tx.execute(
        "INSERT INTO task_events(task_id,run_epoch,event_kind,wait_reason,detail_json,created_at)
         VALUES(?1,0,'wait','backoff',?2,'2000-01-01T00:00:00Z')",
        rusqlite::params![f.task_id, qsuite_storage::tasks::MARKET_LOCK_WAIT],
    )
        })
        .unwrap();
    f.drain.store(true, Ordering::Release);
    let result = timeout(Duration::from_secs(2), f.bind())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ProtoError::Cancelled)));
    f.verify(None);
    f.drain.store(false, Ordering::Release);
    let result = timeout(Duration::from_secs(2), f.bind())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ProtoError::MarketLockTimeout(1800))));
    f.verify(None);
}
