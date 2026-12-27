use super::*;

const THREADS: usize = 16;
const SECURITIES: usize = 7463;
const MIB: u64 = 1024 * 1024;
type FrameRx = mpsc::UnboundedReceiver<Outbound>;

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

#[derive(Default)]
struct CancelledSeedRequests {
    requests: HashSet<u64>,
    cancels: HashSet<u64>,
}

impl CancelledSeedRequests {
    fn decode((_, msg): Outbound) -> Result<MasterToWorker, String> {
        let WsMessage::Binary(frame) = msg else {
            return Err("expected a binary worker frame".into());
        };
        MasterToWorker::decode(&frame).map_err(|err| format!("invalid worker frame: {err}"))
    }

    fn request(&mut self, frame: Outbound) -> Result<(), String> {
        let tag = frame.0.id;
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::EvalSeeds(_),
            ..
        } = Self::decode(frame)?
        else {
            return Err("expected EvalSeeds Request on data channel".into());
        };
        if tag != req_id {
            return Err(format!("Request {req_id} has queue tag {tag}"));
        }
        if !self.requests.insert(req_id) {
            return Err(format!("duplicate Request {req_id}"));
        }
        Ok(())
    }

    fn cancel(&mut self, frame: Outbound) -> Result<u64, String> {
        let MasterToWorker::Cancel { req_id } = Self::decode(frame)? else {
            return Err("expected Cancel on control channel".into());
        };
        if !self.cancels.insert(req_id) {
            return Err(format!("duplicate Cancel {req_id}"));
        }
        Ok(req_id)
    }

    // Dispatch::send, timeout handling and Ticket::drop enqueue synchronously.
    // After compute returns this batch has no more writes, but Node still owns
    // both senders. Close both receivers and read through EOF before matching.
    async fn finish(
        mut self,
        mut rx: FrameRx,
        mut ctrl_rx: FrameRx,
        ack: impl Fn(u64),
    ) -> Result<usize, String> {
        rx.close();
        ctrl_rx.close();
        while let Some(frame) = rx.recv().await {
            self.request(frame)?;
        }
        while let Some(frame) = ctrl_rx.recv().await {
            ack(self.cancel(frame)?);
        }
        if self.requests != self.cancels {
            return Err(format!(
                "unmatched worker frames: requests={:?}, cancels={:?}",
                self.requests, self.cancels
            ));
        }
        Ok(self.requests.len())
    }
}

#[tokio::test]
async fn cancelled_seed_requests_match_late_frames_and_reject_invalid_pairs() {
    let request = |req_id| {
        let frame = MasterToWorker::Request {
            req_id,
            manifest_id: None,
            estimated_core_secs: None,
            payload: seeds(1),
        };
        (
            FrameTag {
                id: req_id,
                sampled: false,
                receipt: None,
            },
            WsMessage::Binary(frame.encode().unwrap()),
        )
    };
    let cancel = |req_id| {
        let frame = MasterToWorker::Cancel { req_id };
        (
            FrameTag::control(0),
            WsMessage::Binary(frame.encode().unwrap()),
        )
    };
    let finish = |data: Vec<Outbound>, control: Vec<Outbound>| async move {
        let mut frames = CancelledSeedRequests::default();
        for id in [1, 2, 3] {
            frames.request(request(id)).unwrap();
        }
        // Cancel 4 was read before Request 4. Cancel 2 is still queued.
        for id in [3, 1, 4] {
            assert_eq!(frames.cancel(cancel(id)), Ok(id));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
        for frame in data {
            tx.send(frame).unwrap();
        }
        for frame in control {
            ctrl_tx.send(frame).unwrap();
        }
        timeout(Duration::from_secs(2), frames.finish(rx, ctrl_rx, |_| ()))
            .await
            .expect("closed receivers must reach EOF even with live senders")
    };
    assert_eq!(finish(vec![request(4)], vec![cancel(2)]).await, Ok(4));
    let mut wrong_tag = request(4);
    wrong_tag.0.id = 5;
    let close = (FrameTag::control(0), WsMessage::Close(None));
    let corrupt = (FrameTag::control(0), WsMessage::Binary(vec![]));
    for (data, control, error) in [
        (vec![], vec![cancel(2)], "unmatched"),
        (vec![request(4)], vec![], "unmatched"),
        (vec![request(5)], vec![cancel(2)], "unmatched"),
        (vec![wrong_tag], vec![cancel(2)], "queue tag"),
        (vec![request(4)], vec![cancel(2), cancel(5)], "unmatched"),
        (
            vec![request(4), request(1)],
            vec![cancel(2)],
            "duplicate Request",
        ),
        (
            vec![request(4)],
            vec![cancel(2), cancel(3)],
            "duplicate Cancel",
        ),
        (vec![request(4), cancel(2)], vec![cancel(2)], "data channel"),
        (
            vec![request(4)],
            vec![cancel(2), request(4)],
            "control channel",
        ),
        (vec![request(4), close], vec![cancel(2)], "binary"),
        (
            vec![request(4)],
            vec![cancel(2), corrupt],
            "invalid worker frame",
        ),
    ] {
        let err = finish(data, control).await.unwrap_err();
        assert!(err.contains(error), "expected {error}, got {err}");
    }
}

// Pause only the dispatcher. Let the first child expire before dispatching
// its sibling, then let a pending attempt expire with a sibling still active.
// The reply receiver closes on timeout; no clock offset or sleep is needed.
async fn stagger_split_timeouts<T>(c: &WorkerCluster, compute: impl Future<Output = T>) -> T {
    tokio::pin!(compute);
    let mut staggered = false;
    let result = std::future::poll_fn(|cx| {
        let wait_for = c.scheduler.lock().unwrap().batches.values().find_map(|b| {
            match (b.timeout_failures.get(&0), b.active.len()) {
                (Some(1), 1) | (Some(2), 2..) => b.active.values().map(|a| a.req_id).min(),
                _ => None,
            }
        });
        if let Some(id) = wait_for {
            let mut nodes = c.nodes.lock().unwrap();
            let pending = nodes.get_mut(&1).unwrap().pending.get_mut(&id).unwrap();
            std::task::ready!(pending.reply.poll_closed(cx));
            staggered = true;
        }
        compute.as_mut().poll(cx)
    })
    .await;
    assert!(staggered, "expected to observe a split attempt expire");
    result
}

#[tokio::test]
async fn generic_indivisible_and_divisible_timeouts_fail_after_limit_and_release_resources() {
    for (count, stagger) in [(1, false), (16, false), (16, true)] {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
        backend.expire_attempts(10, Duration::from_millis(25));

        let (result, dispatched) = timeout(Duration::from_secs(5), async {
            let compute = async {
                let run = backend.compute(seeds(count), None);
                if stagger {
                    stagger_split_timeouts(&c, run).await
                } else {
                    run.await
                }
            };
            tokio::pin!(compute);
            let mut frames = CancelledSeedRequests::default();
            let ack = |id| disconnect_req(&c, 1, id);
            let result = loop {
                tokio::select! {
                    result = &mut compute => break result,
                    // Hold all split requests until completion, however many are dispatched.
                    frame = rx.recv(), if !stagger || frames.requests.is_empty() => {
                        frames.request(frame.expect("data channel closed")).unwrap();
                    }
                    frame = ctrl_rx.recv() => {
                        ack(frames.cancel(frame.expect("control channel closed")).unwrap());
                    }
                }
            };
            let live = frames.requests.len();
            let dispatched = frames.finish(rx, ctrl_rx, ack).await.unwrap();
            if stagger {
                assert!(
                    dispatched > live,
                    "expected a queued Request at batch completion"
                );
            }
            (result, dispatched)
        })
        .await
        .unwrap();

        if count == 1 {
            assert_eq!(dispatched, MAX_EXECUTION_TIMEOUTS as usize);
        } else {
            assert!((MAX_EXECUTION_TIMEOUTS as usize..=6).contains(&dispatched));
        }
        let err = result.expect_err("generic task must fail after 3 timeouts");
        assert!(
            err.to_string()
                .contains("exceeded max timeout retries (3/3)"),
            "unexpected error for seeds({count}): {err}"
        );
        // No worker replies in this fixture. Only timeout settlements count as
        // failed attempts; Ticket::drop can cancel additional in-flight siblings.
        let settled: (u32, u32) = c
            .pool
            .read()
            .query_row(
                "SELECT json_extract(biz_counters_json, '$.compute.EvalSeeds.attempts'),
                        json_extract(biz_counters_json, '$.compute.EvalSeeds.failures')
                 FROM task_stats WHERE task_id=?",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(settled, (MAX_EXECUTION_TIMEOUTS, MAX_EXECUTION_TIMEOUTS));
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

#[test]
fn rank_correlation_final_deadline_clamps_high_cost_ema_to_1800s() {
    let make_scheduler = |with_high_ema: bool| {
        let mut s = ComputeScheduler::default();
        if with_high_ema {
            s.costs.insert(
                "EvalGru.Exact".into(),
                ComputeCostStat {
                    compute_kind: "EvalGru.Exact".into(),
                    cost_version: 3,
                    work_unit: "comparison".into(),
                    sample_count: 10,
                    ema_core_secs_per_unit: 4000.0,
                    updated_at: "2026-01-01T00:00:00Z".into(),
                },
            );
        }
        s
    };

    // 1. Direct CorrMatrix: cold start = 300s, high-cost EMA (4000 core-secs/unit) clamped to 1800s.
    for (with_high_ema, expected_secs) in [(false, 300u64), (true, 1800u64)] {
        let mut s = make_scheduler(with_high_ema);
        let (mut n, _rx) = node(1, THREADS);
        n.hello.memory_limit_mb = 256 * 1024;
        n.telemetry.memory_safe_limit_mb = 256 * 1024;
        n.telemetry.report_seq = 1;
        let mut nodes = BTreeMap::from([(1, n)]);
        let req = corr_matrix_req(1..5, "2024-01-02", "2024-12-31");
        let mut b = batch(1, 1, Arc::new(Input::new(req, None).unwrap()));
        b.market.securities = SECURITIES;
        s.submit(b, TaskPriority::Normal);
        let now = Instant::now();
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        let attempt = s.charge(choice, &nodes[&1], 1, 1, now);
        assert_eq!(
            attempt.deadline.saturating_duration_since(now).as_secs(),
            expected_secs,
            "direct RankCorrelation deadline mismatch (high_ema={with_high_ema})"
        );
    }

    // 2. Ordered stream RankCorrelation with high-cost EMA (4000 core-secs/unit) also clamps to 1800s.
    {
        let mut s = make_scheduler(true);
        let (mut n, _rx) = node(1, THREADS);
        n.hello.memory_limit_mb = 256 * 1024;
        n.telemetry.memory_safe_limit_mb = 256 * 1024;
        n.telemetry.report_seq = 1;
        let mut nodes = BTreeMap::from([(1, n)]);
        let spec = OrderedItemSpec {
            kind: ComputeKind::RankCorrelation,
            work_units: 10,
            max_parallelism: 10,
            requires_lightgbm: false,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        };
        let input = Input::ordered(ComputeKind::RankCorrelation, vec![spec], None);
        {
            let mut g = input.ordered.as_ref().unwrap().lock().unwrap();
            g.ready.insert(
                0,
                crate::cluster::batch::ReadyItem::new(corr_matrix_req(
                    1..5,
                    "2024-01-02",
                    "2024-12-31",
                ))
                .unwrap(),
            );
            g.enqueued = 1;
            g.closed = true;
        }
        let mut b = batch(2, 2, Arc::new(input));
        b.market.securities = SECURITIES;
        s.submit(b, TaskPriority::Normal);
        let now = Instant::now();
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        let attempt = s.charge(choice, &nodes[&1], 2, 2, now);
        assert_eq!(
            attempt.deadline.saturating_duration_since(now).as_secs(),
            1800
        );
    }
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

fn disconnect_req(c: &WorkerCluster, worker_id: u64, req_id: u64) {
    let session = {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&worker_id).unwrap();
        let pending = n.pending.remove(&req_id).unwrap();
        drop(pending);
        n.hello.session_id.clone()
    };
    c.release_lease_by_req(worker_id, &session, req_id);
    c.changed();
}

fn respond_corr_tile(
    c: &WorkerCluster,
    worker_id: u64,
    req_id: u64,
    payload: &ComputeRequest,
    err: Option<ProtoError>,
) {
    let ComputeRequest::EvalGru(eg) = payload else {
        panic!("expected EvalGru");
    };
    let GruEvalTask::CorrMatrix { queries, targets } = &eg.task else {
        panic!("expected CorrMatrix");
    };
    let (pending, session) = {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&worker_id).unwrap();
        (
            n.pending.remove(&req_id).unwrap(),
            n.hello.session_id.clone(),
        )
    };
    c.release_lease_by_req(worker_id, &session, req_id);
    let reply = match err {
        Some(e) => Err(e.into()),
        None => {
            let mut pairs = Vec::new();
            for (i, &(left_id, _)) in queries.iter().enumerate() {
                let row = if targets.is_empty() {
                    &queries[i..]
                } else {
                    targets.as_slice()
                };
                for &(right_id, _) in row {
                    if !targets.is_empty() && left_id == right_id {
                        continue;
                    }
                    pairs.push(SignedCorrPair {
                        left_id,
                        right_id,
                        mean_rank_corr: Some(if left_id == right_id { 1.0 } else { 0.25 }),
                        overlap_days: 10,
                    });
                }
            }
            Ok(ComputeResponse::EvalGru(Box::new(
                EvalGruResponse::CorrPairs(pairs),
            )))
        }
    };
    let units = reply.as_ref().map_or(0, |r| match r {
        ComputeResponse::EvalGru(out) => match out.as_ref() {
            EvalGruResponse::CorrPairs(p) => p.len() as u64,
            _ => 0,
        },
        _ => 0,
    });
    pending
        .reply
        .send((
            reply,
            ChunkExecStats {
                compute_core_secs: 0.1,
                completed_units: units,
                ..Default::default()
            },
        ))
        .unwrap();
    c.changed();
}

#[tokio::test]
async fn mixed_transient_and_disconnect_budgets_stay_strictly_isolated() {
    // Case A: 1 transient + 3 disconnects + 2 drains must NOT exhaust disconnect budget (limit 4).
    {
        let (_dir, c) = cluster();
        let (_, mut backend) = task_backend(&c);
        let mut rx = setup_worker(&c, 1);

        let serve = async {
            let (id, items) = request(&mut rx).await;
            reply(
                &c,
                1,
                id,
                &items,
                Some(ProtoError::Storage("transient io".into())),
            );
            for _ in 0..2 {
                let (id, items) = request(&mut rx).await;
                reply(&c, 1, id, &items, Some(ProtoError::DrainingRejected));
            }
            for _ in 0..3 {
                let (id, _) = request(&mut rx).await;
                disconnect_req(&c, 1, id);
            }
            let (id, items) = request(&mut rx).await;
            reply(&c, 1, id, &items, None);
        };
        let (out, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(backend.compute(seeds(1), None), serve)
        })
        .await
        .unwrap();
        assert!(matches!(out, Ok(ComputeResponse::SeedsEvaluated(_))));
        assert_zero_reservations(&c, THREADS);
    }

    // Case B: 1 transient + 4 disconnects fails specifically on the 4th disconnect.
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let mut rx = setup_worker(&c, 1);

        let serve = async {
            let (id, items) = request(&mut rx).await;
            reply(
                &c,
                1,
                id,
                &items,
                Some(ProtoError::Storage("transient io".into())),
            );
            let mut disconnects = 0usize;
            for _ in 0..MAX_DISCONNECT_FAILURES {
                let (id, _) = request(&mut rx).await;
                disconnects += 1;
                disconnect_req(&c, 1, id);
            }
            disconnects
        };
        let (out, disconnects) = timeout(Duration::from_secs(5), async {
            tokio::join!(backend.compute(seeds(1), None), serve)
        })
        .await
        .unwrap();
        assert_eq!(disconnects, MAX_DISCONNECT_FAILURES as usize);
        assert!(matches!(out, Err(ProtoError::Storage(msg)) if msg == "worker disconnected"));
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }
}

#[tokio::test]
async fn shrink_matrix_partial_accept_and_retry_smaller_preserve_all_three_failure_budgets() {
    // Part A: CorrMatrix across shrink_matrix + partial tile accept() preserves disconnect_failures
    // (and stays isolated from 2 transient failures).
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let mut rx = setup_worker(&c, 1);
        let req = corr_matrix_req(1..5, "2024-01-02", "2024-06-01");

        let serve = async {
            // 1. InsufficientMemory -> shrink_matrix (calls c.resized())
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(
                &c,
                1,
                id,
                &part,
                Some(ProtoError::InsufficientMemory("shrink1".into())),
            );
            // 2. disconnect #1
            let (id, _) = recv_req(&mut rx).await;
            disconnect_req(&c, 1, id);
            // 3. InsufficientMemory -> shrink_matrix again (calls c.resized())
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(
                &c,
                1,
                id,
                &part,
                Some(ProtoError::InsufficientMemory("shrink2".into())),
            );
            // 4. disconnect #2
            let (id, _) = recv_req(&mut rx).await;
            disconnect_req(&c, 1, id);
            // 5. Partial tile accept() succeeds (calls next.resized())
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(&c, 1, id, &part, None);
            // 6 & 7. 2 transient errors (must NOT consume disconnect budget)
            for _ in 0..2 {
                let (id, part) = recv_req(&mut rx).await;
                respond_corr_tile(
                    &c,
                    1,
                    id,
                    &part,
                    Some(ProtoError::Storage("transient".into())),
                );
            }
            // 8 & 9. disconnect #3 and #4 -> 4th disconnect must fail immediately!
            for _ in 0..2 {
                let (id, _) = recv_req(&mut rx).await;
                disconnect_req(&c, 1, id);
            }
        };

        let (out, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(backend.compute(req, None), serve)
        })
        .await
        .unwrap();
        assert!(matches!(out, Err(ProtoError::Storage(msg)) if msg == "worker disconnected"));
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }

    // Part B1: CorrMatrix across shrink_matrix + partial tile accept() preserves timeout_failures (cap 3).
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
        backend.expire_attempts(10, Duration::from_millis(60));
        let req = corr_matrix_req(1..5, "2024-01-02", "2024-06-01");

        let serve = async {
            // 1. Timeout #1 -> shrinks 4x4 to 2x2 (calls c.resized())
            let (id, _) = recv_req(&mut rx).await;
            ack_cancel(&c, 1, &mut ctrl_rx, id).await;
            // 2. Partial tile accept() responds immediately (<60ms) -> calls next.resized()
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(&c, 1, id, &part, None);
            // 3. Timeout #2 on next tile -> shrinks again
            let (id, _) = recv_req(&mut rx).await;
            ack_cancel(&c, 1, &mut ctrl_rx, id).await;
            // 4. Timeout #3 -> MUST fail immediately at 3/3 (partial accept never reset timeout_failures!)
            let (id, _) = recv_req(&mut rx).await;
            ack_cancel(&c, 1, &mut ctrl_rx, id).await;
        };

        let (out, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(backend.compute(req, None), serve)
        })
        .await
        .unwrap();
        assert!(
            out.unwrap_err()
                .to_string()
                .contains("exceeded max timeout retries (3/3)")
        );
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }

    // Part B2: CorrMatrix across shrink_matrix + partial tile accept() preserves transient_failures (cap 3).
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
        backend.expire_attempts(1, Duration::from_millis(25));
        let req = corr_matrix_req(1..5, "2024-01-02", "2024-06-01");

        let serve = async {
            // 1. Timeout #1 -> shrinks 4x4 to 2x2
            let (id, _) = recv_req(&mut rx).await;
            ack_cancel(&c, 1, &mut ctrl_rx, id).await;
            // 2. Partial tile accept() succeeds on 2x2 (calls next.resized())
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(&c, 1, id, &part, None);
            // 3. transient #1 -> shrink -> partial accept -> transient #2 -> transient #3 fails!
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(
                &c,
                1,
                id,
                &part,
                Some(ProtoError::Storage("transient1".into())),
            );
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(
                &c,
                1,
                id,
                &part,
                Some(ProtoError::InsufficientMemory(
                    "shrink_after_transient".into(),
                )),
            );
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(&c, 1, id, &part, None);
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(
                &c,
                1,
                id,
                &part,
                Some(ProtoError::Storage("transient2".into())),
            );
            let (id, part) = recv_req(&mut rx).await;
            respond_corr_tile(
                &c,
                1,
                id,
                &part,
                Some(ProtoError::Storage("transient3".into())),
            );
        };

        let (out, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(backend.compute(req, None), serve)
        })
        .await
        .unwrap();
        assert!(matches!(out, Err(ProtoError::Storage(msg)) if msg == "transient3"));
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }

    // Part C: Divisible batch across retry_smaller (chunk.resized()) preserves disconnect_failures (cap 4).
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let (mut rx, ctrl_rx) = setup_worker_with_ctrl(&c, 1);

        let serve = async {
            // 1 & 2. Two disconnects on full 0..8
            for _ in 0..2 {
                let (id, _) = request(&mut rx).await;
                disconnect_req(&c, 1, id);
            }
            // 3. InsufficientMemory -> retry_smaller splits 0..8 into 0..4 and 4..8 (calls chunk.resized())
            let (id, items) = request(&mut rx).await;
            reply(
                &c,
                1,
                id,
                &items,
                Some(ProtoError::InsufficientMemory("split".into())),
            );
            // 4 & 5. Two more disconnects across split children -> hits 4/4 disconnect limit!
            for _ in 0..2 {
                let (id, _) = request(&mut rx).await;
                disconnect_req(&c, 1, id);
            }
            rx
        };

        let out = timeout(Duration::from_secs(5), async {
            let (out, rx) = tokio::join!(backend.compute(seeds(8), None), serve);
            // Only siblings beyond the injected disconnects should be cancelled.
            CancelledSeedRequests::default()
                .finish(rx, ctrl_rx, |id| disconnect_req(&c, 1, id))
                .await
                .unwrap();
            out
        })
        .await
        .unwrap();
        assert!(matches!(out, Err(ProtoError::Storage(msg)) if msg == "worker disconnected"));
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }
}

#[tokio::test]
async fn execute_screen_stream_typed_retry_budgets_and_resource_release() {
    struct OneShardProvider;
    fn packed_reps(ids: &[i64]) -> ScreenRepChunk {
        let date = "2024-01-01".parse().unwrap();
        let mut blobs = Vec::new();
        let reps = ids
            .iter()
            .map(|&factor_id| {
                let fp = qsuite_factor_types::eval::FactorFingerprint {
                    fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp").unwrap(),
                    data_latest_date: date,
                    start_date: date,
                    end_date: date,
                    universe: "all-stock".into(),
                    neutralize: qsuite_eval::NeutralizeMode::None,
                    sample_days: 1,
                    security_count: 4,
                    coverage_ratio: 1.0,
                    data: vec![1, 3, -3, -1],
                };
                WireCurationRep {
                    factor_id,
                    fingerprint: WireFingerprint::attach(fp, &mut blobs).unwrap(),
                }
            })
            .collect();
        ScreenRepChunk { reps, blobs }
    }
    impl ScreenShardProvider for OneShardProvider {
        fn full_ids(&self, _: u32, range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
            Ok(range.map(|i| i as i64 + 1).collect())
        }
        fn delta_for(&self, _: u32, _: u64) -> Option<ScreenShardDelta> {
            None
        }
        fn load_reps(
            &self,
            ids: &[i64],
            _: usize,
            _: usize,
            _: &AtomicBool,
        ) -> Result<(usize, ScreenRepChunk), ProtoError> {
            Ok((ids.len(), packed_reps(ids)))
        }
    }
    fn screen_req() -> LogicalScreenRequest {
        let candidates = packed_reps(&[-1]);
        LogicalScreenRequest {
            domain: "history".into(),
            snapshot_ref: None,
            fp_config_hash: "fp".into(),
            expected_dims: Some((4, 1)),
            threshold: 0.5,
            fp: qsuite_eval::FingerprintConfig {
                sample_days: 1,
                coarse_margin: 0.0,
                low_coverage_fallback: 0.0,
            },
            include_intra_candidates: false,
            signed: false,
            shards: vec![LogicalScreenShard {
                shard_id: 0,
                total_shards: 1,
                probe_base_revision: None,
                target_revision: 10,
                representative_count: 1,
                estimated_bytes: 1024,
            }],
            candidates: candidates.reps,
            candidate_blobs: candidates.blobs,
        }
    }
    fn respond_screen(
        c: &WorkerCluster,
        worker_id: u64,
        req_id: u64,
        result: Result<CurateScreenOutput, ProtoError>,
    ) {
        let (pending, session) = {
            let mut nodes = c.nodes.lock().unwrap();
            let n = nodes.get_mut(&worker_id).unwrap();
            (
                n.pending.remove(&req_id).unwrap(),
                n.hello.session_id.clone(),
            )
        };
        c.release_lease_by_req(worker_id, &session, req_id);
        pending
            .reply
            .send((
                result
                    .map(ComputeResponse::CurationScreened)
                    .map_err(Into::into),
                ChunkExecStats {
                    compute_core_secs: 0.1,
                    completed_units: 1,
                    ..Default::default()
                },
            ))
            .unwrap();
        c.changed();
    }

    // 1. Mixed typed isolation (proves ZERO substring matching and ZERO shared retry counter!):
    //    2 real timeouts + 2 worker transient errors whose text literally says "worker chunk timeout"
    //    + 3 disconnects + 2 DrainingRejected -> MUST SUCCEED on next attempt!
    {
        let (_dir, c) = cluster();
        let (_, mut backend) = task_backend(&c);
        let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
        backend.expire_attempts(2, Duration::from_millis(25));

        let run = tokio::task::spawn_blocking(move || {
            let mut chunks = Vec::new();
            backend.execute_screen_stream(
                screen_req(),
                &OneShardProvider,
                &AtomicBool::new(false),
                &mut |chunk| {
                    chunks.push(chunk);
                    Ok(StreamDecision::Continue)
                },
            )?;
            Ok::<_, ProtoError>(chunks)
        });

        let serve = async {
            // 2 real timeouts
            for _ in 0..2 {
                let (req_id, _) = recv_req(&mut rx).await;
                ack_cancel(&c, 1, &mut ctrl_rx, req_id).await;
            }
            // 2 worker transient errors with deceptive "worker chunk timeout" text
            for _ in 0..2 {
                let (req_id, _) = recv_req(&mut rx).await;
                respond_screen(
                    &c,
                    1,
                    req_id,
                    Err(ProtoError::Storage("worker chunk timeout".into())),
                );
            }
            // 2 DrainingRejected (0 penalty)
            for _ in 0..2 {
                let (req_id, _) = recv_req(&mut rx).await;
                respond_screen(&c, 1, req_id, Err(ProtoError::DrainingRejected));
            }
            // 3 disconnects (limit is 4)
            for _ in 0..3 {
                let (req_id, _) = recv_req(&mut rx).await;
                disconnect_req(&c, 1, req_id);
            }
            // Final attempt succeeds!
            let (req_id, _) = recv_req(&mut rx).await;
            respond_screen(
                &c,
                1,
                req_id,
                Ok(CurateScreenOutput::Screened {
                    comparisons: 1,
                    matches: vec![vec![]],
                }),
            );
        };

        let (res, ()) = timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
            .await
            .unwrap();
        assert_eq!(res.unwrap().unwrap().len(), 1);
        assert_zero_reservations(&c, THREADS);
    }

    // 2. Typed timeout cap = 3
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let (mut rx, mut ctrl_rx) = setup_worker_with_ctrl(&c, 1);
        backend.expire_attempts(10, Duration::from_millis(25));

        let run = tokio::task::spawn_blocking(move || {
            backend.execute_screen_stream(
                screen_req(),
                &OneShardProvider,
                &AtomicBool::new(false),
                &mut |_| Ok(StreamDecision::Continue),
            )
        });
        let serve = async {
            let mut attempts = 0usize;
            for _ in 0..MAX_EXECUTION_TIMEOUTS {
                let (req_id, _) = recv_req(&mut rx).await;
                attempts += 1;
                ack_cancel(&c, 1, &mut ctrl_rx, req_id).await;
            }
            attempts
        };
        let (res, attempts) = timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
            .await
            .unwrap();
        assert_eq!(attempts, MAX_EXECUTION_TIMEOUTS as usize);
        let err = res.unwrap().unwrap_err();
        assert!(
            err.to_string()
                .contains("exceeded max timeout retries (3/3)")
        );
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }

    // 3. Typed transient cap = 3
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let mut rx = setup_worker(&c, 1);

        let run = tokio::task::spawn_blocking(move || {
            backend.execute_screen_stream(
                screen_req(),
                &OneShardProvider,
                &AtomicBool::new(false),
                &mut |_| Ok(StreamDecision::Continue),
            )
        });
        let serve = async {
            let mut attempts = 0usize;
            for _ in 0..MAX_TRANSIENT_FAILURES {
                let (req_id, _) = recv_req(&mut rx).await;
                attempts += 1;
                respond_screen(
                    &c,
                    1,
                    req_id,
                    Err(ProtoError::Storage("transient screen error".into())),
                );
            }
            attempts
        };
        let (res, attempts) = timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
            .await
            .unwrap();
        assert_eq!(attempts, MAX_TRANSIENT_FAILURES as usize);
        assert!(matches!(
            res.unwrap(),
            Err(ProtoError::Storage(msg)) if msg == "transient screen error"
        ));
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }

    // 4. Typed disconnect cap = 4
    {
        let (_dir, c) = cluster();
        let (task_id, mut backend) = task_backend(&c);
        let mut rx = setup_worker(&c, 1);

        let run = tokio::task::spawn_blocking(move || {
            backend.execute_screen_stream(
                screen_req(),
                &OneShardProvider,
                &AtomicBool::new(false),
                &mut |_| Ok(StreamDecision::Continue),
            )
        });
        let serve = async {
            let mut attempts = 0usize;
            for _ in 0..MAX_DISCONNECT_FAILURES {
                let (req_id, _) = recv_req(&mut rx).await;
                attempts += 1;
                disconnect_req(&c, 1, req_id);
            }
            attempts
        };
        let (res, attempts) = timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
            .await
            .unwrap();
        assert_eq!(attempts, MAX_DISCONNECT_FAILURES as usize);
        assert!(matches!(
            res.unwrap(),
            Err(ProtoError::Storage(msg)) if msg == "worker disconnected"
        ));
        assert!(c.observations.lock().unwrap().failures.contains(&task_id));
        assert_zero_reservations(&c, THREADS);
    }
}
