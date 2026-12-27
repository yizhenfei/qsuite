use super::*;
use qsuite_storage::{PathSource, StorageLayout};
use serde_json::{Value, json};

mod handoff;

fn setup() -> (tempfile::TempDir, ClusterComputeBackend) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    let pool = SqlitePool::open_with_init(
        dir.path().join("accounting.db"),
        &Default::default(),
        2,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    pool.write_tx(|tx| tx.execute(
        "INSERT INTO tasks(task_id,kind,title,priority,status,run_epoch,created_at,enqueued_at,updated_at)
         VALUES(1,'mining','job',2,'running',3,'1','1','1')", []
    )).unwrap();
    let cluster = WorkerCluster::new(&cfg, pool, Arc::default()).unwrap();
    let mut backend = ClusterComputeBackend::new(
        cluster,
        WorkloadId::MiningJob(1),
        watch::channel(false).1,
        Arc::default(),
    );
    backend.dispatch.epoch = Some(3);
    (dir, backend)
}

fn read(pool: &SqlitePool) -> (Value, Value, Value) {
    pool.read().query_row(
        "SELECT stage_durations_json, biz_counters_json, total_core_secs FROM task_stats WHERE task_id=1", [],
        |row| Ok((serde_json::from_str(&row.get::<_,String>(0)?).unwrap(),
            serde_json::from_str(&row.get::<_,String>(1)?).unwrap(), json!(row.get::<_, f64>(2)?)))
    ).unwrap()
}

fn request(kind: ComputeKind, ms: u64) -> RequestMetrics<'static> {
    RequestMetrics {
        kind,
        ..RequestMetrics::finalize(7, "session", 29, 400, Duration::from_millis(ms))
    }
}

#[test]
fn log_levels_and_fields_distinguish_worker_replies_from_timeouts() {
    use tracing::{Event, Level, Metadata, Subscriber, field::Field, span};

    type Fields = BTreeMap<String, String>;
    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<(Level, Fields)>>>);
    impl Subscriber for Capture {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut fields = Fields::new();
            event.record(&mut |field: &Field, value: &dyn std::fmt::Debug| {
                fields.insert(field.name().to_owned(), format!("{value:?}"));
            });
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields));
        }
    }
    let log = Capture::default();
    let task = TaskMetrics::new((9, 3));
    tracing::subscriber::with_default(log.clone(), || {
        let stats = ChunkExecStats {
            compute_core_secs: 1.25,
            worker_elapsed_ms: 19,
            ..Default::default()
        };
        let mut small = request(ComputeKind::CurateScreen, 999);
        small.range = Some(&(2..6));
        small.log(
            Some(&task),
            Outcome::Worker(ErrorKind::InsufficientMemory),
            Some(stats),
        );
        request(ComputeKind::CurateScreen, 1000).log(Some(&task), Outcome::Success, Some(stats));
        request(ComputeKind::EvalSeeds, 5000).log(Some(&task), Outcome::Timeout, None);
    });
    let entries = log.0.lock().unwrap();
    assert_eq!(
        entries.iter().map(|e| e.0).collect::<Vec<_>>(),
        [Level::DEBUG, Level::INFO, Level::INFO]
    );
    let fields = &entries[0].1;
    assert_eq!(fields["task_id"], "9");
    assert_eq!(fields["run_epoch"], "3");
    assert_eq!(fields["worker"], "7");
    assert_eq!(fields["session_id"], r#""session""#);
    assert_eq!(fields["req_id"], "29");
    assert_eq!(fields["range"], "Some(2..6)");
    assert_eq!(fields["kind"], "CurateScreen");
    assert_eq!(fields["outcome"], "Worker(InsufficientMemory)");
    assert_eq!(fields["is_cpu_time_exact"], "false");
    assert_eq!(fields["compute_core_secs"], "1.25");
    assert_eq!(entries[1].1["worker_elapsed_ms"], "19");
    assert_eq!(entries[2].1["outcome"], "Timeout");
    assert!(!entries[2].1.contains_key("worker_elapsed_ms"));
}

#[test]
fn per_kind_metrics_accumulate_across_flushes_and_preserve_existing_stats() {
    let (_dir, backend) = setup();
    let pool = &backend.dispatch.cluster.pool;
    pool.write_tx(|tx| tx.execute(
        r#"INSERT INTO task_stats(task_id,last_run_epoch,updated_at,stage_durations_json,biz_counters_json,total_core_secs)
           VALUES(1,2,'old','{"engine_exec_ms":42,"compute":{"RunBacktest":{"round_trip_ms":10}}}',
                  '{"market_cache_status":"hit","compute":{"RunBacktest":{"attempts":1,"other":null}}}',3)"#, []
    )).unwrap();
    let mut batch = backend.dispatch.accounting(ComputeKind::RunBacktest);
    let stats = ChunkExecStats {
        worker_elapsed_ms: 95,
        compute_core_secs: 2.5,
        peak_reserved_bytes: 4096,
        memory_wait_ms: 6,
        data_fetch_ms: 8,
        queue_wait_ms: 192,
        ..Default::default()
    };
    batch.add(
        request(ComputeKind::RunBacktest, 120),
        Outcome::Success,
        Some(stats),
    );
    batch.flush();
    batch.add(
        request(ComputeKind::RunBacktest, 130),
        Outcome::Worker(ErrorKind::ResourceBusy),
        Some(ChunkExecStats {
            is_cpu_time_exact: true,
            peak_reserved_bytes: 512,
            ..stats
        }),
    );
    batch.add(
        request(ComputeKind::RunBacktest, 17),
        Outcome::Disconnected,
        None,
    );
    batch.add(
        request(ComputeKind::RankCorrelation, 20),
        Outcome::Worker(ErrorKind::Transient),
        Some(ChunkExecStats {
            compute_core_secs: f64::NAN,
            ..stats
        }),
    );
    batch.flush();
    drop(batch);
    let (times, counts, total) = read(pool);
    assert_eq!(total, json!(8.0));
    assert_eq!(times["engine_exec_ms"], 42);
    assert_eq!(counts["market_cache_status"], "hit");
    assert_eq!(
        times["compute"]["RunBacktest"],
        json!({
            "round_trip_ms": 277, "worker_elapsed_ms":190, "memory_wait_ms":12, "data_fetch_ms":16, "queue_wait_ms":384
        })
    );
    assert_eq!(
        counts["compute"]["RunBacktest"],
        json!({
            "attempts":4,"resource_rejections":1,"failures":1,"peak_reserved_bytes":4096,
            "request_bytes":1200,"compute_core_secs":5.0,"estimated_core_secs":2.5,"other":null
        })
    );
    assert_eq!(times["compute"]["RankCorrelation"]["round_trip_ms"], 20);
    assert_eq!(counts["compute"]["RankCorrelation"]["failures"], 1);
    assert_eq!(
        counts["compute"]["RankCorrelation"]["compute_core_secs"],
        json!(0.0)
    );
}

#[test]
fn zero_core_rejections_are_coalesced_and_stale_or_stopped_epochs_cannot_write() {
    let (_dir, backend) = setup();
    let pool = &backend.dispatch.cluster.pool;
    let mut batch = backend.dispatch.accounting(ComputeKind::CurateScreen);
    for kind in [
        ErrorKind::InsufficientMemory,
        ErrorKind::ResourceLimitExceeded,
        ErrorKind::InsufficientTemporaryDisk,
        ErrorKind::ResourceBusy,
        ErrorKind::DrainingRejected,
    ] {
        batch.add(
            request(ComputeKind::CurateScreen, 1),
            Outcome::Worker(kind),
            Some(Default::default()),
        );
        batch.flush();
    }
    assert!(
        !pool
            .read()
            .prepare("SELECT 1 FROM task_stats")
            .unwrap()
            .exists([])
            .unwrap()
    );
    batch.task.as_mut().unwrap().last_flush -= Duration::from_secs(2);
    batch.flush();
    let expected = read(pool);
    assert_eq!(
        expected.1["compute"]["CurateScreen"]["resource_rejections"],
        4
    );
    // ResourceLimitExceeded is a fixed output cap. A larger worker cannot help.
    assert_eq!(expected.1["compute"]["CurateScreen"]["failures"], 1);
    assert_eq!(expected.2, json!(0.0));
    for sql in [
        "UPDATE tasks SET run_epoch=4",
        "UPDATE tasks SET run_epoch=3,status='pausing'",
        "UPDATE tasks SET status='completed'",
    ] {
        pool.write_tx(|tx| tx.execute(sql, [])).unwrap();
        batch.add(
            request(ComputeKind::CurateScreen, 9),
            Outcome::Success,
            Some(ChunkExecStats {
                compute_core_secs: 4.,
                ..Default::default()
            }),
        );
        batch.flush();
        assert_eq!(read(pool), expected);
    }
}

#[tokio::test]
async fn finalize_accounts_for_failures_and_preserves_pinning_semantics() {
    let (_dir, backend) = setup();
    let pool = &backend.dispatch.cluster.pool;
    let mut batch = backend.dispatch.accounting(ComputeKind::FinalizeRound);
    let req = || request(ComputeKind::FinalizeRound, 1);
    for pinned in [true, false] {
        let (tx, rx) = oneshot::channel();
        drop(tx);
        assert_eq!(
            batch.finalize_reply(req(), Ok(rx.await), pinned).is_err(),
            pinned
        );
    }
    let expired = timeout(Duration::ZERO, std::future::pending()).await;
    assert!(matches!(
        batch.finalize_reply(req(), expired, false),
        Err(ProtoError::Storage(_))
    ));
    assert!(matches!(
        batch.finalize_reply(
            req(),
            Ok(Ok((
                Err(ProtoError::DrainingRejected.into()),
                Default::default()
            ))),
            false
        ),
        Err(ProtoError::DrainingRejected)
    ));
    drop(batch);
    let (time, counts, _) = read(pool);
    assert_eq!(time["compute"]["FinalizeRound"]["round_trip_ms"], 4);
    assert_eq!(counts["compute"]["FinalizeRound"]["failures"], 3);
    assert_eq!(counts["compute"]["FinalizeRound"]["resource_rejections"], 1);
}

fn attach(cluster: &WorkerCluster) -> mpsc::UnboundedReceiver<Outbound> {
    let (tx, rx) = mpsc::unbounded_channel();
    cluster.nodes.lock().unwrap().insert(
        7,
        Node {
            state_version: 1,
            hello: WorkerHello {
                worker_id: "7".into(),
                session_id: "session".into(),
                name: "node".into(),
                kind: WorkerKind::Remote,
                memory_limit_mb: 8192,
                capabilities: WorkerCapabilities::new(true),
                build_id: QSUITE_BUILD_ID.into(),
                protocol_version: PROTOCOL_VERSION,
                pid: 1,
                cpu_cores: 2,
                compute_threads: 2,
                total_memory_mb: 8192,
                field_cache_limit_mb: 128,
                dedup_cache_limit_mb: 128,
                cas_disk_limit_mb: 0,
                combine_slots: 1,
                scratch_volume_id: None,
                scratch_total_bytes: 0,
                scratch_reserve_bytes: 0,
            },
            control: tx.clone(),
            tx,
            peer: "127.0.0.1:1".parse().unwrap(),
            connected_at: Utc::now(),
            state: WorkerState::Active,
            manual: false,
            drain_requested: false,
            drain_flushed_at: None,
            drain_acknowledged: false,
            refilling: true,
            telemetry: Default::default(),
            pending: Default::default(),
        },
    );
    rx
}

#[tokio::test]
async fn dispatch_counts_encoded_bytes_and_failed_validation_without_sampling_bad_replies() {
    let (_dir, mut backend) = setup();
    let cluster = backend.dispatch.cluster.clone();
    let mut rx = attach(&cluster);
    let screen = || {
        ComputeRequest::CurateScreen(CurateScreenBatch {
            bucket_key: None,
            include_intra_candidates: false,
            scope: ScreenScope::Frame,
            fp_config_hash: "h".into(),
            threshold: 0.8,
            signed: false,
            fp: Default::default(),
            base_revision: 0,
            new_revision: 0,
            representative_count: 0,
            added_reps: vec![],
            removed_rep_ids: vec![],
            candidates: vec![],
            blobs: vec![7; 2048],
        })
    };
    let mut screen_bytes = 0;
    let mut final_bytes = 0;
    for (req, reply, success) in [
        (
            screen(),
            Some(Err(ProtoError::ResourceBusy("busy".into()).into())),
            false,
        ),
        (screen(), Some(Ok(ComputeResponse::RoundFinalized)), false),
        (screen(), None, false),
        (
            screen(),
            Some(Ok(ComputeResponse::CurationScreened(
                CurateScreenOutput::Screened {
                    comparisons: 1,
                    matches: vec![],
                },
            ))),
            true,
        ),
        (
            ComputeRequest::FinalizeRound(Default::default()),
            Some(Ok(ComputeResponse::RoundFinalized)),
            true,
        ),
    ] {
        let kind = req.kind();
        let serve = async {
            let Some((_, WsMessage::Binary(data))) = rx.recv().await else {
                panic!()
            };
            let MasterToWorker::Request {
                req_id, payload, ..
            } = MasterToWorker::decode(&data).unwrap()
            else {
                panic!()
            };
            assert_eq!(payload.kind(), kind);
            let pending = cluster
                .nodes
                .lock()
                .unwrap()
                .get_mut(&7)
                .unwrap()
                .complete(req_id, 1)
                .unwrap();
            if let Some(result) = reply {
                pending
                    .reply
                    .send((
                        result,
                        ChunkExecStats {
                            compute_core_secs: 0.5,
                            completed_units: 1,
                            worker_elapsed_ms: 17,
                            ..Default::default()
                        },
                    ))
                    .unwrap();
            }
            data.len()
        };
        let (out, bytes) = timeout(Duration::from_secs(3), async {
            tokio::join!(backend.compute_on(req, Some(7), None), serve)
        })
        .await
        .unwrap();
        assert_eq!(out.is_ok(), success);
        if kind == ComputeKind::CurateScreen {
            screen_bytes += bytes;
        } else {
            final_bytes += bytes;
        }
    }
    let (time, counts, total) = read(&cluster.pool);
    let c = &counts["compute"]["CurateScreen"];
    assert_eq!(c["attempts"], 4);
    assert_eq!(c["failures"], 2);
    assert_eq!(c["resource_rejections"], 1);
    assert_eq!(c["request_bytes"], screen_bytes);
    assert_eq!(
        counts["compute"]["FinalizeRound"]["request_bytes"],
        final_bytes
    );
    assert_eq!(time["compute"]["CurateScreen"]["worker_elapsed_ms"], 51);
    assert_eq!(total, json!(2.0));
    assert_eq!(
        cluster
            .pool
            .read()
            .query_row(
                "SELECT sample_count FROM compute_cost_stats WHERE compute_kind='CurateScreen'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}
