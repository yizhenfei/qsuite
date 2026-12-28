use super::*;
use qsuite_factor_service::{
    CreateFactorCmd, CreateStudyInput, DuplicatePolicy, FactorCreateOrigin, FactorDefinition,
    FactorService, PhaseKind, StudyPhaseBinding, StudySeedOptions, StudySegmentInput,
    UpdateStudyInput, migrate_factor_schema,
};

fn guarded(c: &Arc<WorkerCluster>) -> (FactorService, i64, ClusterComputeBackend) {
    c.pool.with_writer(migrate_factor_schema).unwrap();
    let store = FactorService::from_pool(c.pool.clone());
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "target",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-01".into(),
                end_date: Some("2024-12-31".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: true,
            holdout_policy: Default::default(),
            set_default: false,
        })
        .unwrap();
    let market = qsuite_core::MarketDomain::CnA;
    let checked = qsuite_factor::compile_expr(market, "[steps]\noutput='close'").unwrap();
    store
        .create_factor(CreateFactorCmd {
            market,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some("2025-01-01".parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let id = store
        .create_study_seed_run(Some("target"), &StudySeedOptions { auto_curate: false })
        .unwrap()
        .id;
    store.mark_study_seed_run_running(id, false).unwrap();
    store.write_tx(|tx| {
        tx.execute("INSERT INTO study_seed_inputs(task_id,candidate_ids_json,end_date) VALUES(?, '[1]', '2024-12-31')",[id])?;
        Ok(())
    }).unwrap();
    let backend = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::SeedRun(id),
        watch::channel(false).1,
        Arc::default(),
    )
    .with_study_dispatch(store.study_dispatch_guard(id, 1).unwrap());
    (store, id, backend)
}

fn released(c: &WorkerCluster) {
    let s = c.scheduler.lock().unwrap();
    assert!(s.batches.is_empty() && s.leases.is_empty());
    assert!(
        c.nodes
            .lock()
            .unwrap()
            .values()
            .all(|n| n.pending.is_empty())
    );
}

#[tokio::test]
async fn tightening_stops_new_allocations_and_accounts_for_already_sent_work() {
    let (_dir, c) = cluster();
    let (store, id, mut backend) = guarded(&c);
    let mut first = attach(&c, 1);
    let serve = async {
        let (req, items) = request(&mut first).await;
        assert!(items.len() < 65);
        store
            .update_study(
                "target",
                UpdateStudyInput {
                    ignore_discovery_watermark: Some(false),
                    ..Default::default()
                },
            )
            .unwrap();
        let second = attach(&c, 2);
        c.changed();
        timeout(Duration::from_secs(3), async {
            while !c
                .scheduler
                .lock()
                .unwrap()
                .batches
                .values()
                .any(|b| b.backpressure_paused)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(second.is_empty());
        reply(&c, 1, req, &items, None);
        (items.len(), second)
    };
    let ((count, second), result) = tokio::join!(biased;serve,backend.compute(seeds(65),None));
    assert!(matches!(result,Err(ProtoError::Config(msg)) if msg.contains("discovery_end_date")));
    assert!(second.is_empty() && first.is_empty());
    released(&c);
    let (attempts,secs):(usize,f64)=c.pool.read().query_row(
        "SELECT json_extract(biz_counters_json,'$.compute.EvalSeeds.attempts'),total_core_secs FROM task_stats WHERE task_id=?",
        [id],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(attempts, 1);
    assert_eq!(secs, count as f64);
}

#[tokio::test]
async fn stale_claim_cannot_submit_or_leave_a_reservation() {
    let (_dir, c) = cluster();
    let (store, id, mut backend) = guarded(&c);
    let wire = attach(&c, 1);
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET run_epoch=run_epoch+1 WHERE task_id=?",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        backend.compute(seeds(2), None).await,
        Err(ProtoError::Cancelled)
    ));
    assert!(wire.is_empty());
    released(&c);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn policy_commit_between_reservation_and_send_is_visible_and_takes_no_node_lock() {
    let (_dir, c) = cluster();
    let (store, id, mut backend) = guarded(&c);
    let wire = attach(&c, 1);
    let run = store
        .write_tx(|tx| {
            // Block this handoff at the writer. The scheduler and nodes must
            // remain available to cancellation and already issued replies.
            let run = tokio::spawn(async move { backend.compute(seeds(2), None).await });
            let start = Instant::now();
            loop {
                if c.nodes
                    .try_lock()
                    .is_ok_and(|nodes| !nodes[&1].pending.is_empty())
                    && c.scheduler.try_lock().is_ok_and(|s| !s.leases.is_empty())
                {
                    break;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(4),
                    "reservation blocked"
                );
                std::thread::yield_now();
            }
            assert!(wire.is_empty());
            FactorService::update_study_in(
                tx,
                "target",
                UpdateStudyInput {
                    ignore_discovery_watermark: Some(false),
                    ..Default::default()
                },
            )?;
            Ok(run)
        })
        .unwrap();
    assert!(
        matches!(run.await.unwrap(),Err(ProtoError::Config(msg)) if msg.contains("discovery_end_date"))
    );
    assert!(wire.is_empty());
    released(&c);
    let secs: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(secs, 0.0);
}

#[tokio::test]
async fn archive_refusal_settles_the_other_in_flight_shard_without_a_second_callback() {
    let (_dir, c) = cluster();
    let (_store, id, mut backend) = guarded(&c);
    let mut a = attach(&c, 1);
    let mut b = attach(&c, 2);
    let run = tokio::task::spawn_blocking(move || {
        let mut calls = 0;
        let result = backend.execute_request_stream(
            RequestStream::Request {
                req: seeds(2),
                max_chunk_items: Some(1),
            },
            &AtomicBool::new(false),
            &mut |_, range, out| {
                out?;
                assert_eq!(range, 0..1);
                calls += 1;
                Err(ProtoError::Config("study boundary".into()))
            },
        );
        (calls, result)
    });
    let (left, first) = request(&mut a).await;
    let (right, second) = request(&mut b).await;
    assert_eq!(first, [0]);
    assert_eq!(second, [1]);
    reply(&c, 1, left, &first, None);
    timeout(Duration::from_secs(3), async {
        while !c
            .scheduler
            .lock()
            .unwrap()
            .batches
            .values()
            .any(|b| b.backpressure_paused)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    reply(&c, 2, right, &second, None);
    let (calls, result) = run.await.unwrap();
    assert_eq!(calls, 1);
    assert!(matches!(result, Err(ProtoError::Config(_))));
    released(&c);
    let secs: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(secs, 2.0);
}
