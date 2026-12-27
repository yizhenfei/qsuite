use super::*;

const THREADS: usize = 16;
const SECURITIES: usize = 7463;
const MIB: u64 = 1024 * 1024;
type FrameRx = mpsc::UnboundedReceiver<(u64, WsMessage)>;

fn corr_matrix_req(rows: Range<i64>, start: &str, end: &str) -> ComputeRequest {
    let mut eval = qsuite_eval::EvalConfig::new(start.parse().unwrap());
    eval.end = Some(end.parse().unwrap());
    eval.universe = qsuite_eval::UniverseSpec::AllStock;
    let source = |id| {
        (
            id,
            WireFactorSource::Expr {
                expr_toml: "[steps]\noutput='close'".into(),
            },
        )
    };
    ComputeRequest::EvalGru(EvalGruRequest {
        eval,
        fp: Default::default(),
        blobs: Vec::new(),
        task: GruEvalTask::CorrMatrix {
            queries: rows.map(source).collect(),
            targets: Vec::new(),
        },
    })
}

fn setup_worker(c: &WorkerCluster, id: u64) -> FrameRx {
    *c.security_count_hint.lock().unwrap() = Some((Instant::now(), SECURITIES));
    c.set_retry_backoff_base(Duration::from_millis(5));
    let (mut n, rx) = node(id, THREADS);
    n.hello.memory_limit_mb = 32 * 1024;
    n.telemetry.memory_safe_limit_mb = 32 * 1024;
    n.telemetry.scratch_probe_ok = true;
    n.telemetry.scratch_total_bytes = 64 * 1024 * MIB;
    n.telemetry.scratch_available_bytes = 64 * 1024 * MIB;
    n.telemetry.report_seq = 1;
    c.nodes.lock().unwrap().insert(id, n);
    c.updates.send_replace(());
    rx
}

fn setup_worker_with_ctrl(c: &WorkerCluster, id: u64) -> (FrameRx, FrameRx) {
    *c.security_count_hint.lock().unwrap() = Some((Instant::now(), SECURITIES));
    c.set_retry_backoff_base(Duration::from_millis(5));
    let (tx, rx) = mpsc::unbounded_channel();
    let (control, ctrl_rx) = mpsc::unbounded_channel();
    let mut n = Node {
        state_version: 1,
        refilling: true,
        manual: false,
        drain_requested: false,
        drain_flushed_at: None,
        drain_acknowledged: false,
        control,
        hello: WorkerHello {
            worker_id: format!("w{id}"),
            session_id: format!("s{id}"),
            memory_limit_mb: 32 * 1024,
            capabilities: WorkerCapabilities::new(true),
            name: format!("w{id}"),
            kind: if id == 1 {
                WorkerKind::Local
            } else {
                WorkerKind::Remote
            },
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: id as u32,
            cpu_cores: THREADS,
            compute_threads: THREADS,
            total_memory_mb: 64 * 1024,
            field_cache_limit_mb: 128,
            dedup_cache_limit_mb: 128,
            cas_disk_limit_mb: 1024,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        },
        peer: format!("127.0.0.1:{}", 12000 + id).parse().unwrap(),
        connected_at: Utc::now(),
        state: WorkerState::Active,
        telemetry: Default::default(),
        pending: Default::default(),
        tx,
    };
    n.telemetry.memory_safe_limit_mb = 32 * 1024;
    n.telemetry.scratch_probe_ok = true;
    n.telemetry.scratch_total_bytes = 64 * 1024 * MIB;
    n.telemetry.scratch_available_bytes = 64 * 1024 * MIB;
    n.telemetry.report_seq = 1;
    c.nodes.lock().unwrap().insert(id, n);
    c.updates.send_replace(());
    (rx, ctrl_rx)
}

async fn recv_req(rx: &mut FrameRx) -> (u64, ComputeRequest) {
    let Some((_, WsMessage::Binary(frame))) = rx.recv().await else {
        panic!("expected request frame");
    };
    let MasterToWorker::Request {
        req_id, payload, ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!("expected Request message");
    };
    (req_id, payload)
}

async fn ack_cancel(
    c: &WorkerCluster,
    worker_id: u64,
    ctrl_rx: &mut FrameRx,
    expected_req_id: u64,
) {
    let Some((_, WsMessage::Binary(frame))) = timeout(Duration::from_secs(2), ctrl_rx.recv())
        .await
        .unwrap()
    else {
        panic!("expected cancel control frame");
    };
    assert!(matches!(
        MasterToWorker::decode(&frame).unwrap(),
        MasterToWorker::Cancel { req_id } if req_id == expected_req_id
    ));
    let session = {
        let mut nodes = c.nodes.lock().unwrap();
        let node = nodes.get_mut(&worker_id).unwrap();
        let pending = node.pending.remove(&expected_req_id).unwrap();
        drop(pending);
        node.hello.session_id.clone()
    };
    c.release_lease_by_req(worker_id, &session, expected_req_id);
    c.changed();
}

fn assert_zero_reservations(c: &WorkerCluster, expected_threads: usize) {
    let s = c.scheduler.lock().unwrap();
    assert!(s.batches.is_empty(), "all batches must be cleared");
    let reserved_bytes: u64 = s.leases.values().map(|l| l.memory_mb * MIB).sum();
    assert_eq!(reserved_bytes, 0, "reserved_bytes must be 0");
    assert!(s.leases.is_empty(), "all leases must be released");
    drop(s);
    let nodes = c.nodes.lock().unwrap();
    for node in nodes.values() {
        assert!(
            node.pending.is_empty(),
            "worker {} still has pending requests",
            node.hello.name
        );
    }
    drop(nodes);
    let snap = c.demand_snapshot();
    assert_eq!(
        snap.available_threads, expected_threads,
        "reserved_cores must be 0"
    );
}

#[tokio::test]
async fn rank_correlation_15x15_consecutive_timeouts_fail_after_limit_and_release_resources() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
    backend.expire_attempts(10, Duration::from_millis(25));

    let req = corr_matrix_req(1..16, "2018-01-02", "2024-12-31");
    let serve = async {
        let mut seen_sizes = Vec::new();
        for _ in 0..MAX_EXECUTION_TIMEOUTS {
            let (req_id, payload) = recv_req(&mut rx).await;
            let ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { queries, targets },
                ..
            }) = payload
            else {
                panic!("expected CorrMatrix");
            };
            assert!(targets.is_empty());
            seen_sizes.push(queries.len());
            ack_cancel(&c, 1, &mut ctrl_rx, req_id).await;
        }
        seen_sizes
    };

    let (result, seen_sizes) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(req, None), serve)
    })
    .await
    .unwrap();

    // Timeout #1 (15x15) shrinks -> Timeout #2 (7x7) shrinks -> Timeout #3 (3x3) fails immediately.
    assert_eq!(seen_sizes, vec![15, 7, 3]);
    let err = result.expect_err("must fail after 3 timeouts");
    let msg = err.to_string();
    assert!(
        msg.contains("exceeded max timeout retries (3/3)") && msg.contains("reduce matrix size"),
        "unexpected timeout error: {msg}"
    );
    assert!(c.observations.lock().unwrap().failures.contains(&task_id));
    assert_zero_reservations(&c, THREADS);
}

#[tokio::test]
async fn generic_indivisible_and_divisible_timeouts_fail_after_limit_and_release_resources() {
    for count in [1usize, 16usize] {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
        backend.expire_attempts(10, Duration::from_millis(25));

        let (done_tx, mut done_rx) = oneshot::channel::<()>();
        let compute = async {
            let res = backend.compute(seeds(count), None).await;
            let _ = done_tx.send(());
            res
        };
        let serve = async {
            let mut dispatched = 0usize;
            let mut cancelled = 0usize;
            loop {
                tokio::select! {
                    Some((_, WsMessage::Binary(frame))) = rx.recv() => {
                        if matches!(MasterToWorker::decode(&frame).unwrap(), MasterToWorker::Request { .. }) {
                            dispatched += 1;
                        }
                    }
                    Some((_, WsMessage::Binary(frame))) = ctrl_rx.recv() => {
                        if let MasterToWorker::Cancel { req_id } = MasterToWorker::decode(&frame).unwrap() {
                            cancelled += 1;
                            let session = {
                                let mut nodes = c.nodes.lock().unwrap();
                                let node = nodes.get_mut(&1).unwrap();
                                let _ = node.pending.remove(&req_id);
                                node.hello.session_id.clone()
                            };
                            c.release_lease_by_req(1, &session, req_id);
                            c.changed();
                        }
                    }
                    _ = &mut done_rx => break,
                }
            }
            // Drain any trailing Cancel sent by Ticket::drop / release_batch.
            while let Ok((_, WsMessage::Binary(frame))) = ctrl_rx.try_recv() {
                if let MasterToWorker::Cancel { req_id } = MasterToWorker::decode(&frame).unwrap() {
                    cancelled += 1;
                    let session = {
                        let mut nodes = c.nodes.lock().unwrap();
                        let node = nodes.get_mut(&1).unwrap();
                        let _ = node.pending.remove(&req_id);
                        node.hello.session_id.clone()
                    };
                    c.release_lease_by_req(1, &session, req_id);
                    c.changed();
                }
            }
            (dispatched, cancelled)
        };

        let (result, (dispatched, cancelled)) = timeout(Duration::from_secs(5), async {
            tokio::join!(compute, serve)
        })
        .await
        .unwrap();

        if count == 1 {
            assert_eq!(dispatched, MAX_EXECUTION_TIMEOUTS as usize);
        } else {
            // Divisible batch splits after timeout #1 and dispatches sibling chunks concurrently,
            // but still terminates cleanly once 3 timeouts occur instead of looping forever.
            assert!(dispatched >= MAX_EXECUTION_TIMEOUTS as usize && dispatched <= 6);
        }
        assert_eq!(cancelled, dispatched);
        let err = result.expect_err("generic task must fail after 3 timeouts");
        assert!(
            err.to_string()
                .contains("exceeded max timeout retries (3/3)"),
            "unexpected error for seeds({count}): {err}"
        );
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }
}

#[tokio::test]
async fn ordered_rank_correlation_stream_timeouts_fail_and_release_resources() {
    struct SingleMatrix;
    impl OrderedRequestSource for SingleMatrix {
        fn len(&self) -> usize {
            1
        }
        fn kind(&self) -> ComputeKind {
            ComputeKind::RankCorrelation
        }
        fn deliver_out_of_order(&self) -> bool {
            true
        }
        fn item_spec(&self, _: usize) -> OrderedItemSpec {
            OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: 120,
                max_parallelism: 120,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            }
        }
        fn build_request(&mut self, _: usize) -> Result<ComputeRequest, ProtoError> {
            Ok(corr_matrix_req(1..16, "2018-01-02", "2024-12-31"))
        }
    }

    let (_dir, c) = cluster();
    let (_task_id, mut backend) = task_backend(&c);
    let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
    backend.expire_attempts(10, Duration::from_millis(25));

    let run = tokio::task::spawn_blocking(move || {
        backend.execute_request_stream(
            RequestStream::Ordered {
                source: &mut SingleMatrix,
                on_progress: None,
            },
            &AtomicBool::new(false),
            &mut |_, _, res| {
                res?;
                Ok(StreamDecision::Continue)
            },
        )
    });

    let serve = async {
        for _ in 0..MAX_EXECUTION_TIMEOUTS {
            let (req_id, _) = recv_req(&mut rx).await;
            ack_cancel(&c, 1, &mut ctrl_rx, req_id).await;
        }
    };

    let (res, ()) = timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
        .await
        .unwrap();
    let err = res
        .unwrap()
        .expect_err("ordered stream must fail after 3 timeouts");
    assert!(
        err.to_string()
            .contains("exceeded max timeout retries (3/3)"),
        "unexpected ordered timeout error: {err}"
    );
    assert_zero_reservations(&c, THREADS);
}

#[tokio::test]
async fn spot_disconnect_and_drain_do_not_exhaust_execution_timeout_budget() {
    let (_dir, c) = cluster();
    let (_, mut backend) = task_backend(&c);
    let (mut rx1, mut ctrl1) = setup_worker_with_ctrl(&c, 1);
    let mut rx2 = setup_worker(&c, 2);

    // Expire only the 5th attempt (after 2 drains + 2 disconnects).
    // Verify drains + Spot disconnects never consume timeout retries and recovery still succeeds.
    let serve = async {
        // 1 & 2: graceful drain rejections on w1/w2
        for (wid, rx) in [(1, &mut rx1), (2, &mut rx2)] {
            let (req_id, items) = request(rx).await;
            reply(&c, wid, req_id, &items, Some(ProtoError::DrainingRejected));
        }
        // 3 & 4: Spot disconnects (drop reply channel without response)
        for _ in 0..2 {
            let (wid, req_id) = tokio::select! {
                (req_id, _) = request(&mut rx1) => (1, req_id),
                (req_id, _) = request(&mut rx2) => (2, req_id),
            };
            let session = {
                let mut nodes = c.nodes.lock().unwrap();
                let n = nodes.get_mut(&wid).unwrap();
                let pending = n.pending.remove(&req_id).unwrap();
                drop(pending);
                n.hello.session_id.clone()
            };
            c.release_lease_by_req(wid, &session, req_id);
            c.changed();
        }
        // 5: succeed cleanly
        let (wid, req_id, items) = tokio::select! {
            (req_id, items) = request(&mut rx1) => (1, req_id, items),
            (req_id, items) = request(&mut rx2) => (2, req_id, items),
        };
        reply(&c, wid, req_id, &items, None);
        let _ = ctrl1.try_recv();
    };

    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(seeds(1), None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(out, Ok(ComputeResponse::SeedsEvaluated(_))));
    assert_zero_reservations(&c, THREADS * 2);
}

#[tokio::test]
async fn transient_worker_errors_fail_after_three_attempts() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let mut rx = setup_worker(&c, 1);

    let serve = async {
        for _ in 0..MAX_TRANSIENT_FAILURES {
            let (req_id, items) = request(&mut rx).await;
            reply(
                &c,
                1,
                req_id,
                &items,
                Some(ProtoError::Storage("transient io".into())),
            );
        }
    };

    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(seeds(1), None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(out, Err(ProtoError::Storage(msg)) if msg == "transient io"));
    assert!(c.observations.lock().unwrap().failures.contains(&task_id));
    assert_zero_reservations(&c, THREADS);
}

#[test]
fn rank_correlation_deadlines_scale_boundedly_with_window_and_models() {
    let make_model = |id: i64| {
        (
            id,
            WireFactorSource::Gru {
                spec_hash: format!("h{id}"),
                train_universe: qsuite_eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 0,
                gru_config: Default::default(),
                extra_factors: Vec::new(),
                model_sha256: "a".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            },
        )
    };
    let charge_secs = |req: ComputeRequest| -> u64 {
        let mut s = ComputeScheduler::default();
        let (mut n, _rx) = node(1, THREADS);
        n.hello.memory_limit_mb = 256 * 1024;
        n.telemetry.memory_safe_limit_mb = 256 * 1024;
        n.telemetry.scratch_probe_ok = true;
        n.telemetry.scratch_total_bytes = 64 * 1024 * MIB;
        n.telemetry.scratch_available_bytes = 64 * 1024 * MIB;
        n.telemetry.report_seq = 1;
        let mut nodes = BTreeMap::from([(1, n)]);
        let mut b = batch(1, 1, Arc::new(Input::new(req, None).unwrap()));
        b.market.securities = SECURITIES;
        s.submit(b, TaskPriority::Normal);
        let now = Instant::now();
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        let attempt = s.charge(choice, &nodes[&1], 1, 1, now);
        attempt.deadline.saturating_duration_since(now).as_secs()
    };

    let short_expr = charge_secs(corr_matrix_req(1..5, "2024-01-02", "2024-12-31"));
    let long_expr = charge_secs(corr_matrix_req(1..5, "2018-01-02", "2024-12-31"));

    let mut spill_eval = qsuite_eval::EvalConfig::new("2018-01-02".parse().unwrap());
    spill_eval.end = Some("2024-12-31".parse().unwrap());
    let long_spill = charge_secs(ComputeRequest::EvalGru(EvalGruRequest {
        eval: spill_eval.clone(),
        fp: Default::default(),
        blobs: Vec::new(),
        task: GruEvalTask::CorrPairSpill {
            left: (1, "[steps]\noutput='close'".into()),
            right: (2, "[steps]\noutput='open'".into()),
        },
    }));

    let four_models = charge_secs(ComputeRequest::EvalGru(EvalGruRequest {
        eval: spill_eval.clone(),
        fp: Default::default(),
        blobs: Vec::new(),
        task: GruEvalTask::CorrMatrix {
            queries: (1..=4).map(make_model).collect(),
            targets: Vec::new(),
        },
    }));

    let twenty_models = charge_secs(ComputeRequest::EvalGru(EvalGruRequest {
        eval: spill_eval.clone(),
        fp: Default::default(),
        blobs: Vec::new(),
        task: GruEvalTask::CorrMatrix {
            queries: (1..=20).map(make_model).collect(),
            targets: Vec::new(),
        },
    }));

    // Verify shrunk tile deadline also scales down with projected model count.
    let shrunk_models = {
        let req = ComputeRequest::EvalGru(EvalGruRequest {
            eval: spill_eval,
            fp: Default::default(),
            blobs: Vec::new(),
            task: GruEvalTask::CorrMatrix {
                queries: (1..=4).map(make_model).collect(),
                targets: Vec::new(),
            },
        });
        let mut s = ComputeScheduler::default();
        let (mut n, _rx) = node(1, THREADS);
        n.hello.memory_limit_mb = 256 * 1024;
        n.telemetry.memory_safe_limit_mb = 256 * 1024;
        n.telemetry.report_seq = 1;
        let mut nodes = BTreeMap::from([(1, n)]);
        let mut b = batch(1, 1, Arc::new(Input::new(req, None).unwrap()));
        b.market.securities = SECURITIES;
        assert!(b.shrink_matrix(0, false));
        s.submit(b, TaskPriority::Normal);
        let now = Instant::now();
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        let attempt = s.charge(choice, &nodes[&1], 1, 1, now);
        attempt.deadline.saturating_duration_since(now).as_secs()
    };

    assert_eq!(short_expr, 300);
    assert!(long_expr > short_expr && long_expr <= 1800);
    assert!(long_spill > long_expr && long_spill <= 1800);
    assert!(shrunk_models > long_expr && shrunk_models < four_models);
    assert!(four_models > long_spill && four_models < 1800);
    assert_eq!(twenty_models, 1800);
}

#[tokio::test]
async fn repeated_worker_disconnects_fail_after_four_attempts() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let mut rx = setup_worker(&c, 1);

    let serve = async {
        for _ in 0..MAX_DISCONNECT_FAILURES {
            let (req_id, _) = request(&mut rx).await;
            let session = {
                let mut nodes = c.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                let pending = n.pending.remove(&req_id).unwrap();
                drop(pending);
                n.hello.session_id.clone()
            };
            c.release_lease_by_req(1, &session, req_id);
            c.changed();
        }
    };

    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(seeds(1), None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(out, Err(ProtoError::Storage(msg)) if msg == "worker disconnected"));
    assert!(c.observations.lock().unwrap().failures.contains(&task_id));
    assert_zero_reservations(&c, THREADS);
}
