use super::autoscaler_demand::{prod_reconcile_fixture, set_unit, start_loopback_ecs};
use super::*;

fn gp(items: usize) -> ComputeRequest {
    ComputeRequest::EvalGpBatch(EvalGpBatchRequest {
        eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        fp: None,
        warmup_days: 5,
        extra_fields: vec![],
        subperiod_count: 3,
        min_coverage_ratio: 0.7,
        max_tie_ratio: 0.4,
        min_ic_periods: 60,
        min_rank_autocorr: 0.5,
        style_gate: Default::default(),
        auto_flip_sign: true,
        items: (0..items)
            .map(|key_id| EvalGpBatchItem {
                key_id,
                expr_toml: "[steps]\noutput='cs_rank(close)'".into(),
            })
            .collect(),
    })
}

fn submit(c: &WorkerCluster, id: u64, items: usize) {
    submit_input(c, id, Input::new(gp(items), None).unwrap());
}

fn submit_input(c: &WorkerCluster, id: u64, input: Input) {
    let mut b = batch(id as i64, id, Arc::new(input));
    b.task_id = WorkloadId::GpRun(id as i64);
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
}

fn report(c: &WorkerCluster, a: &Attempt, ms: u64) {
    let mut nodes = c.nodes.lock().unwrap();
    let t = &mut nodes.get_mut(&a.worker).unwrap().telemetry;
    t.report_seq += 1;
    t.request_running_ms.insert(a.req_id, ms);
}

fn remove_pending(c: &WorkerCluster, a: &Attempt) -> Pending {
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&a.worker)
        .unwrap()
        .complete(a.req_id, c.grace)
        .unwrap()
}

fn assert_held(c: &WorkerCluster) {
    let (d, status, _) = c.scaling_snapshot();
    assert_eq!(d.scalable_core_secs(), 0., "{d:?}");
    assert!(d.work.is_empty());
    assert_eq!(d.available_threads, 0);
    let [(threads, secs)] = &d.releases[&1][..] else {
        panic!("{:?}", d.releases)
    };
    assert_eq!(*threads, 4);
    assert!((*secs - 7.2).abs() < 1e-8);
    let [host] = &d.host_budgets[&1].releases[..] else {
        panic!("expected a single release")
    };
    assert_eq!((host.threads, host.ready_secs), (*threads, *secs));
    assert_eq!(status.workers[0].active_batches, 0);
    assert!(status.workers[0].active_task_ids.is_empty());
    assert_eq!(c.demand_snapshot().releases, d.releases);
}

fn assert_cancel_at_boundary(release_first: bool, running: bool) {
    let (_dir, c) = cluster();
    let (n, mut control) = node(1, 4);
    c.nodes.lock().unwrap().insert(1, n);
    submit(&c, 1, 192);
    let (a, rx) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(a.chunk.range, 0..192);
    if running {
        report(&c, &a, 0);
    }
    let before = c.demand_snapshot();
    assert_eq!(before.available_threads, 4);
    assert_eq!(before.work.len(), 1);
    assert_eq!(before.work[0].in_flight, running);
    assert!((before.scalable_core_secs() - 28.8).abs() < 1e-8);
    if release_first {
        c.release_batch(1);
        assert!(
            !c.nodes.lock().unwrap()[&1].pending[&a.req_id]
                .reply
                .is_closed()
        );
        assert_held(&c);
        drop(rx);
    } else {
        drop(rx);
        assert!(c.scheduler.lock().unwrap().batches.contains_key(&1));
        assert_held(&c);
        c.release_batch(1);
    }
    c.release_batch(1);
    assert_held(&c);
    let (_, WsMessage::Binary(frame)) = control.try_recv().unwrap() else {
        panic!()
    };
    assert!(
        matches!(MasterToWorker::decode(&frame).unwrap(), MasterToWorker::Cancel { req_id } if req_id == a.req_id)
    );
    assert!(control.try_recv().is_err());
    assert!(c.allocate(1, None).unwrap().is_none());

    // The server drops the node lock before releasing the lease.
    let old = remove_pending(&c, &a);
    assert!(c.scheduler.lock().unwrap().leases[&a.attempt_id].cancelled);
    let after = c.demand_snapshot();
    assert_eq!(after.available_threads, 4);
    assert!(after.releases.is_empty() && after.host_budgets[&1].releases.is_empty());
    c.release_lease_by_req(1, &a.session_id, a.req_id);
    assert!(
        old.reply
            .send((Err(ProtoError::Cancelled.into()), Default::default()))
            .is_err()
    );
    let mut s = c.scheduler.lock().unwrap();
    assert!(s.leases.is_empty());
    assert!(!s.settle(&a, Default::default(), true, true));
    assert_eq!(s.stats.compute_core_secs, 0.);
}

#[test]
fn receiver_first_before_running_report() {
    assert_cancel_at_boundary(false, false);
}

#[test]
fn receiver_first_after_running_report() {
    assert_cancel_at_boundary(false, true);
}

#[test]
fn batch_first_before_running_report() {
    assert_cancel_at_boundary(true, false);
}

#[test]
fn batch_first_after_running_report() {
    assert_cancel_at_boundary(true, true);
}

#[test]
fn closing_mid_snapshot_only_changes_the_next_sample() {
    let (_dir, c) = cluster();
    let (n, _control) = node(1, 4);
    c.nodes.lock().unwrap().insert(1, n);
    submit(&c, 1, 192);
    let (a, rx) = c.allocate(1, None).unwrap().unwrap();
    report(&c, &a, 0);
    {
        let s = c.scheduler.lock().unwrap();
        let nodes = c.nodes.lock().unwrap();
        let cancelled = cancelled_requests(&nodes);
        drop(rx);
        let d = s.snapshot_with_cancellations(&nodes, true, Instant::now(), &cancelled);
        let status = c.worker_status(&nodes, &cancelled);
        assert_eq!(d.available_threads, 4);
        assert!(d.releases.is_empty());
        assert!((d.in_flight_remaining - 28.8).abs() < 1e-8);
        assert_eq!(status.workers[0].active_task_ids, HashSet::from([1]));
    }
    assert_held(&c);
}

#[test]
fn reply_before_batch_release_cannot_leave_a_reservation_or_reissue_cancel() {
    let (_dir, c) = cluster();
    let (n, mut control) = node(1, 4);
    c.nodes.lock().unwrap().insert(1, n);
    submit(&c, 1, 192);
    let (a, rx) = c.allocate(1, None).unwrap().unwrap();
    drop(rx);
    assert_held(&c);
    let late = remove_pending(&c, &a);
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .leases
            .contains_key(&a.attempt_id)
    );
    let d = c.demand_snapshot();
    assert_eq!(d.available_threads, 4);
    assert!(d.work.is_empty() && d.releases.is_empty());
    c.release_batch(1);
    c.release_lease_by_req(1, &a.session_id, a.req_id);
    assert!(control.try_recv().is_err());
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
    assert!(
        late.reply
            .send((Err(ProtoError::Cancelled.into()), Default::default()))
            .is_err()
    );
    assert_eq!(c.demand_snapshot().available_threads, 4);
}

#[test]
fn one_closed_chunk_leaves_its_sibling_and_a_control_request_alone() {
    let (_dir, c) = cluster();
    let (n, mut control) = node(1, 4);
    c.nodes.lock().unwrap().insert(1, n);
    let input = Input::with_max_chunk_items(gp(8), None, Some(4)).unwrap();
    submit_input(&c, 1, input);
    let (a, rx) = c.allocate(1, None).unwrap().unwrap();
    let (b, _other_rx) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(a.chunk.range, 0..4);
    assert_eq!(b.chunk.range, 4..8);
    report(&c, &b, 0);
    drop(rx);
    let (d, status, _) = c.scaling_snapshot();
    assert_eq!(d.work.len(), 1);
    assert_eq!(d.worker_queued, 0.);
    assert!((d.in_flight_remaining - 0.6).abs() < 1e-8);
    assert_eq!(status.workers[0].active_batches, 1);
    assert_eq!(d.available_threads, 0);
    assert_eq!(d.releases[&1].len(), 1);

    let (reply, _control_rx) = oneshot::channel();
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.insert(
            99,
            Pending {
                cancel_requested: false,
                sampled: false,
                workload: WorkloadId::MiningJob(99),
                progress_tx: None,
                reply,
                load: None,
            },
        );
        assert!(!n.cancel_pending(&a.session_id, 99));
        assert!(n.cancel_pending(&a.session_id, a.req_id));
        assert!(n.cancel_pending(&a.session_id, a.req_id));
    }
    assert!(control.try_recv().is_ok());
    assert!(control.try_recv().is_err());
    c.release_batch(1);
    assert_eq!(c.demand_snapshot().releases[&1].len(), 1);
    remove_pending(&c, &a);
    assert_eq!(c.demand_snapshot().available_threads, 0);
    remove_pending(&c, &b);
    assert_eq!(c.demand_snapshot().available_threads, 4);
    assert!(!c.nodes.lock().unwrap()[&1].pending[&99].cancel_requested);
}

#[test]
fn closed_memory_waiter_preserves_other_work_and_forecast() {
    let (_dir, c) = cluster();
    let (n, _control) = node(1, 4);
    c.nodes.lock().unwrap().insert(1, n);
    c.forecast(SupplyForecast {
        task_id: 1,
        run_epoch: 1,
        stage: "EvalGpBatch".into(),
        spec: ComputeDemandSpec::for_kind(ComputeKind::EvalGpBatch),
        seq: 1,
        units: 384,
        max_parallelism: 192,
        expires_at: Instant::now() + Duration::from_secs(60),
    });
    submit(&c, 1, 192);
    let (a, rx) = c.allocate(1, None).unwrap().unwrap();
    submit(&c, 2, 4);
    report(&c, &a, 0);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.wait_reason = Some("memory".into());
        t.memory_waiters = vec![a.req_id];
    }
    assert!((c.demand_snapshot().memory_wait_core_secs - 28.8).abs() < 1e-8);
    drop(rx);
    let d = c.demand_snapshot();
    assert_eq!(d.memory_wait_core_secs, 0.);
    assert_eq!(d.work.len(), 2);
    assert!((d.unassigned - 0.6).abs() < 1e-8);
    assert!((d.forecast_core_secs - 28.8).abs() < 1e-8);
    assert_eq!(d.available_threads, 0);
    assert!(c.allocate(2, None).unwrap().is_none());
    c.release_batch(1);
    assert_eq!(c.demand_snapshot().forecast_core_secs, d.forecast_core_secs);
    c.end_epoch(1, 1);
    assert_eq!(c.demand_snapshot().work[0].task_id, Some(2));
}

#[test]
fn cancellation_keeps_only_the_original_window_charge_until_reply() {
    for size in [24, 40] {
        let (_dir, c) = cluster();
        let (n, _control) = node(1, 4);
        c.nodes.lock().unwrap().insert(1, n);
        set_unit(&c, ComputeKind::EvalGpBatch, 1.);
        submit(&c, 1, size);
        let (a, rx) = c.allocate(1, None).unwrap().unwrap();
        report(&c, &a, 5000);
        c.release_batch(1);
        submit(&c, 2, 40);
        let next = c.allocate(2, None).unwrap();
        assert_eq!(
            next.as_ref().map(|(a, _)| a.chunk.range.clone()),
            (size < 40).then_some(0..16)
        );
        drop(rx);
        assert!(c.allocate(2, None).unwrap().is_none());
        remove_pending(&c, &a);
        // No CPU charge may outlive pending, even before lease_release.
        let (b, _rx) = c.allocate(2, None).unwrap().unwrap();
        assert_eq!(b.chunk.range, (40 - size)..40);
        assert!(c.allocate(2, None).unwrap().is_none());
        c.release_lease_by_req(1, &a.session_id, a.req_id);
        assert!(
            !c.scheduler
                .lock()
                .unwrap()
                .leases
                .contains_key(&a.attempt_id)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_reconcile_reads_held_capacity_without_buying() {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, c, scaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    for release_first in [true, false] {
        submit(&c, 1, 192);
        let (a, mut rx) = c.allocate(1, None).unwrap().unwrap();
        if release_first {
            report(&c, &a, 0);
            c.release_batch(1);
        } else {
            rx.close();
        }
        scaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(61)));
        scaler.reconcile(&cfg, &c, &shutdown).unwrap();
        let decision = scaler.snapshot(&c).decision;
        assert_eq!(decision.reason, "no_demand");
        assert_eq!(decision.demand_core_secs, 0.);
        assert_eq!(decision.reserved_threads, 4);
        assert_eq!(decision.online_threads, 0);
        assert!((decision.existing_capacity_core_secs - 1171.2).abs() < 1e-8);
        assert_eq!(decision.requested_instances, 0);

        submit(&c, 2, 4);
        scaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(61)));
        scaler.reconcile(&cfg, &c, &shutdown).unwrap();
        let mixed = scaler.snapshot(&c).decision;
        assert_eq!(mixed.reason, "within_target");
        assert!((mixed.demand_core_secs - 0.6).abs() < 1e-8);
        assert_eq!(mixed.reserved_threads, 4);
        assert_eq!(mixed.requested_instances, 0);
        c.release_batch(2);
        c.release_batch(1);
        remove_pending(&c, &a);
        assert_eq!(c.demand_snapshot().available_threads, 4);
        assert_eq!(scaler.snapshot(&c).decision.reserved_threads, 4);
        c.release_lease_by_req(1, &a.session_id, a.req_id);
        scaler.reconcile(&cfg, &c, &shutdown).unwrap();
        let clean = scaler.snapshot(&c).decision;
        assert_eq!((clean.reserved_threads, clean.online_threads), (0, 4));
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 0);
        let ops: i64 = c
            .pool
            .read()
            .query_row("SELECT COUNT(*) FROM cloud_instance_ops", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ops, 0);
    }

    // Positive control using the same loopback endpoint and decision settings.
    c.forecast(SupplyForecast::legacy(
        3,
        1,
        ComputeKind::EvalGpBatch,
        12_000,
        192,
        Instant::now() + Duration::from_secs(600),
    ));
    scaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(61)));
    scaler.reconcile(&cfg, &c, &shutdown).unwrap();
    let backlog = scaler.snapshot(&c).decision;
    assert!((backlog.demand_core_secs - 1800.).abs() < 1e-8);
    assert_eq!(backlog.reason, "scale_up");
    assert_eq!(backlog.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
    let creates = |status: &str| {
        c.pool
            .read()
            .query_row(
                "SELECT COUNT(*) FROM cloud_instance_ops WHERE op_kind='create' AND status=?1",
                [status],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!(creates("accepted"), 1);
    scaler.reconcile(&cfg, &c, &shutdown).unwrap();
    assert_eq!(creates("confirmed"), 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
}

#[test]
fn stale_session_cannot_cancel_or_release_a_new_request_with_the_same_number() {
    let (_dir, c) = cluster();
    let (n, _control) = node(1, 4);
    c.nodes.lock().unwrap().insert(1, n);
    submit(&c, 1, 192);
    let (old, _old_rx) = c.allocate(1, None).unwrap().unwrap();
    let (mut replacement, mut control) = node(1, 4);
    replacement.hello.session_id = "replacement".into();
    c.nodes.lock().unwrap().insert(1, replacement);
    submit(&c, 2, 192);
    let (mut current, _current_rx) = c.allocate(2, None).unwrap().unwrap();
    // Model a reused worker/request pair without changing the cluster's ID source.
    {
        let mut s = c.scheduler.lock().unwrap();
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        let p = n.pending.remove(&current.req_id).unwrap();
        n.pending.insert(old.req_id, p);
        current.req_id = old.req_id;
        s.batches
            .get_mut(&2)
            .unwrap()
            .active
            .insert(current.attempt_id, current.clone());
        s.leases.get_mut(&current.attempt_id).unwrap().req_id = old.req_id;
    }
    assert_eq!(c.demand_snapshot().work.len(), 1);
    c.release_batch(1);
    c.release_lease_by_req(old.worker, &old.session_id, old.req_id);
    let (d, status, _) = c.scaling_snapshot();
    assert_eq!(d.work.len(), 1);
    assert_eq!(d.work[0].task_id, Some(2));
    assert_eq!(d.available_threads, 4);
    assert_eq!(status.workers[0].active_task_ids, HashSet::from([2]));
    assert!(control.try_recv().is_err());
    assert!(!c.scheduler.lock().unwrap().leases[&current.attempt_id].cancelled);
}

fn gp_reply() -> ComputeResponse {
    ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
        meta: ContextMeta {
            warmup_days: 5,
            panel_scope: "scope".into(),
            fp_config_hash: "fp".into(),
            expected_dims: (1, 1),
        },
        items: (0..4)
            .map(|key_id| EvalGpBatchItemResult {
                key_id,
                metrics: Ok(qsuite_factor_types::gp::GpFastMetrics {
                    coverage_ratio: 1.,
                    max_tie_ratio: 0.,
                    ic_periods: 0,
                    rank_ic_mean: None,
                    rank_ic_std: None,
                    rank_ic_ann_ir: None,
                    pos_subperiod_ratio: 0.,
                    rank_autocorr_1d: None,
                    viable: false,
                }),
                fingerprint: None,
            })
            .collect(),
        perf: Default::default(),
        batch: Default::default(),
        blobs: vec![],
    })
}

#[tokio::test]
async fn unsent_cancelled_frame_is_skipped_and_the_next_reply_settles_once() {
    use qsuite_worker_proto::ws::WebSocket;
    use tokio::net::TcpStream;

    let (_dir, c) = cluster();
    let mut listeners = c.serve().await.unwrap();
    let addr = c.local_addr.lock().unwrap().unwrap();
    let mut ws = WebSocket::client_with_headers(
        TcpStream::connect(addr).await.unwrap(),
        &addr.to_string(),
        "/internal/v1/ws",
        &[
            ("Authorization", &format!("Bearer {}", c.token)),
            ("X-QSuite-Build-Id", QSUITE_BUILD_ID),
        ],
    )
    .await
    .unwrap();
    let mut updates = c.updates();
    let hello = node(1, 4).0.hello;
    ws.send(WsMessage::Binary(
        WorkerToMaster::Hello(hello).encode().unwrap(),
    ))
    .await
    .unwrap();
    timeout(Duration::from_secs(5), updates.changed())
        .await
        .unwrap()
        .unwrap();

    // A current-thread runtime does not poll the writer until the next await.
    // Queue Cancel before the writer sees the first data frame.
    let enqueue = |id| {
        submit(&c, id, 4);
        let (a, rx) = c.allocate(id, None).unwrap().unwrap();
        let frame = MasterToWorker::Request {
            req_id: a.req_id,
            manifest_id: None,
            estimated_core_secs: Some(a.chunk.estimate),
            payload: gp(4),
        }
        .encode()
        .unwrap();
        c.nodes.lock().unwrap()[&a.worker]
            .tx
            .send((
                FrameTag {
                    id: a.req_id,
                    sampled: false,
                    receipt: None,
                },
                WsMessage::Binary(frame),
            ))
            .unwrap();
        (a, rx)
    };
    let (old, old_rx) = enqueue(1);
    let (late, late_rx) = enqueue(2);
    let (current, reply) = enqueue(3);
    c.release_batch(1);
    let frames = timeout(Duration::from_secs(5), async {
        let mut frames = vec![];
        while frames.len() < 3 {
            if let WsMessage::Binary(frame) = ws.recv().await.unwrap() {
                frames.push(MasterToWorker::decode(&frame).unwrap());
            }
        }
        frames
    })
    .await
    .unwrap();
    assert!(matches!(frames[0], MasterToWorker::Cancel {req_id} if req_id == old.req_id));
    assert!(matches!(frames[1], MasterToWorker::Request {req_id, ..} if req_id == late.req_id));
    assert!(matches!(frames[2], MasterToWorker::Request {req_id, ..} if req_id == current.req_id));
    assert!(
        timeout(Duration::from_secs(5), old_rx)
            .await
            .unwrap()
            .is_err()
    );
    assert!(
        !c.scheduler
            .lock()
            .unwrap()
            .leases
            .contains_key(&old.attempt_id)
    );
    c.release_batch(2);
    drop(late_rx);
    assert_eq!(c.demand_snapshot().available_threads, 0);
    for (req_id, session, secs) in [
        (late.req_id, late.session_id.as_str(), 88.),
        (current.req_id, "foreign", 99.),
        (current.req_id, current.session_id.as_str(), 2.),
    ] {
        let response = WorkerToMaster::Response {
            req_id,
            result: Ok(gp_reply()),
            telemetry: WorkerTelemetry {
                session_id: session.into(),
                report_seq: 1,
                ..Default::default()
            },
            stats: ChunkExecStats {
                compute_core_secs: secs,
                completed_units: 4,
                ..Default::default()
            },
        };
        ws.send(WsMessage::Binary(response.encode().unwrap()))
            .await
            .unwrap();
    }
    let (result, stats) = timeout(Duration::from_secs(5), reply)
        .await
        .unwrap()
        .unwrap();
    let result = result.unwrap();
    Input::new(gp(4), None)
        .unwrap()
        .validate(current.chunk.range.clone(), &result)
        .unwrap();
    assert_eq!(stats.compute_core_secs, 2.);
    assert_eq!(c.demand_snapshot().available_threads, 4);
    assert!(c.demand_snapshot().work.is_empty());
    {
        let mut s = c.scheduler.lock().unwrap();
        assert!(s.leases.is_empty());
        assert!(!s.settle(&late, stats, true, true));
        assert!(s.settle(&current, stats, true, true));
        assert!(!s.settle(&current, stats, true, true));
        assert_eq!(s.stats.compute_core_secs, 2.);
    }
    c.release_batch(3);
    ws.send(WsMessage::Close(None)).await.unwrap();
    listeners.shutdown().await;
}
