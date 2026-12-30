use super::*;

const SECURITIES: usize = 7463;
const THREADS: usize = 16;
const MIB: u64 = 1024 * 1024;
type Receiver = mpsc::UnboundedReceiver<Outbound>;

fn matrix(rows: Range<i64>, columns: Range<i64>) -> ComputeRequest {
    let mut eval = qsuite_eval::EvalConfig::new("2015-12-31".parse().unwrap());
    eval.end = Some("2017-12-22".parse().unwrap());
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
        blobs: vec![],
        task: GruEvalTask::CorrMatrix {
            queries: rows.map(source).collect(),
            targets: columns.map(source).collect(),
        },
    })
}

fn market_matrix(rows: Range<i64>, columns: Range<i64>) -> ComputeRequest {
    let mut request = matrix(rows, columns);
    let ComputeRequest::EvalGru(r) = &mut request else {
        unreachable!()
    };
    r.eval.universe = qsuite_eval::UniverseSpec::AllStock;
    request
}

fn expected(request: &ComputeRequest) -> Vec<SignedCorrPair> {
    let ComputeRequest::EvalGru(r) = request else {
        panic!()
    };
    let cell = |left_id, right_id| {
        let value = if left_id == right_id {
            Some(1.)
        } else if (left_id + right_id) % 5 == 0 {
            None
        } else {
            Some(-0.54321)
        };
        SignedCorrPair {
            left_id,
            right_id,
            mean_rank_corr: value,
            overlap_days: if value.is_some() { 321 } else { 0 },
        }
    };
    match &r.task {
        GruEvalTask::CorrPairSpill { left, right } => vec![cell(left.0, right.0)],
        GruEvalTask::CorrMatrix { queries, targets } => {
            let mut pairs = vec![];
            for (i, (left, _)) in queries.iter().enumerate() {
                if targets.is_empty() {
                    for (right, _) in &queries[i..] {
                        pairs.push(cell(*left, *right));
                    }
                } else {
                    for (right, _) in targets {
                        if left != right {
                            pairs.push(cell(*left, *right));
                        }
                    }
                }
            }
            pairs
        }
        _ => panic!(),
    }
}

fn response(pairs: Vec<SignedCorrPair>) -> ComputeResponse {
    ComputeResponse::EvalGru(Box::new(EvalGruResponse::CorrPairs(pairs)))
}

fn pairs(out: ComputeResponse) -> Vec<SignedCorrPair> {
    let ComputeResponse::EvalGru(inner) = out else {
        panic!()
    };
    let EvalGruResponse::CorrPairs(rows) = *inner else {
        panic!()
    };
    rows
}

fn setup(c: &WorkerCluster) {
    *c.security_count_hint.lock().unwrap() = Some((Instant::now(), SECURITIES));
    c.pool
        .write_tx(|tx| tx.execute_batch(crate::store::JOBS_MIGRATIONS[16].sql))
        .unwrap();
}

fn worker(c: &WorkerCluster, id: u64, mb: u64, disk: u64) -> Receiver {
    let (mut n, rx) = node(id, THREADS);
    n.hello.memory_limit_mb = mb;
    n.telemetry.memory_safe_limit_mb = mb;
    n.telemetry.scratch_probe_ok = true;
    n.telemetry.scratch_total_bytes = disk;
    n.telemetry.scratch_available_bytes = disk;
    n.telemetry.report_seq = 1;
    c.nodes.lock().unwrap().insert(id, n);
    c.updates.send_replace(());
    rx
}

async fn receive(rx: &mut Receiver) -> (u64, ComputeRequest) {
    let Some((_, WsMessage::Binary(frame))) = rx.recv().await else {
        panic!()
    };
    let MasterToWorker::Request {
        req_id, payload, ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!()
    };
    (req_id, payload)
}

fn respond(
    c: &WorkerCluster,
    worker: u64,
    req_id: u64,
    result: Result<Vec<SignedCorrPair>, ProtoError>,
) {
    let completed_units = result.as_ref().map_or(0, |rows| rows.len() as u64);
    let (pending, session) = {
        let mut nodes = c.nodes.lock().unwrap();
        let node = nodes.get_mut(&worker).unwrap();
        (
            node.pending.remove(&req_id).unwrap(),
            node.hello.session_id.clone(),
        )
    };
    // The server releases the lease before the dispatcher sees the reply.
    c.release_lease_by_req(worker, &session, req_id);
    pending
        .reply
        .send((
            result.map(response).map_err(Into::into),
            ChunkExecStats {
                compute_core_secs: 1.,
                completed_units,
                ..Default::default()
            },
        ))
        .unwrap();
    c.changed();
}

async fn waiting(c: &WorkerCluster, id: i64, reason: &str) {
    loop {
        let observed: Option<String> = c
            .pool
            .read()
            .query_row("SELECT wait_reason FROM tasks WHERE task_id=?", [id], |r| {
                r.get(0)
            })
            .unwrap();
        if observed.as_deref() == Some(reason) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[tokio::test]
async fn matrices_bisect_both_axes_and_retry_only_the_declined_tile() {
    for (req, mb, force_spill) in [
        (market_matrix(1..9, 101..117), 512, false),
        (market_matrix(1..14, 0..0), 512, false),
        (matrix(1..9, 101..117), 1536, false),
        (matrix(1..14, 0..0), 1280, false),
        (matrix(1..5, 2..7), 128, true),
        (matrix(1..5, 0..0), 128, true),
    ] {
        let (_dir, c) = cluster();
        setup(&c);
        let (_, mut backend) = task_backend(&c);
        let mut rx = worker(&c, 1, mb, 512 * MIB);
        let reference = expected(&req);
        let serve = async {
            let mut accepted = HashSet::new();
            let mut rejected = None;
            let mut calls = 0;
            while accepted.len() < reference.len() {
                let (id, part) = receive(&mut rx).await;
                calls += 1;
                let cells = expected(&part);
                let ComputeRequest::EvalGru(eval) = &part else {
                    panic!()
                };
                let days = correlation::MarketShape::default().days(eval);
                let bytes = estimate_eval_gru_private_bytes(eval, days, SECURITIES as u64, THREADS)
                    .unwrap();
                assert!(bytes > 0 && bytes <= mb * MIB, "{bytes} > {mb} MiB");
                let lease = c
                    .scheduler
                    .lock()
                    .unwrap()
                    .leases
                    .values()
                    .find(|l| l.req_id == id)
                    .unwrap()
                    .clone();
                assert_eq!(lease.memory_mb, bytes.div_ceil(MIB));
                if force_spill && !cells.is_empty() {
                    assert!(matches!(eval.task, GruEvalTask::CorrPairSpill { .. }));
                    assert_eq!(
                        lease.scratch_bytes > 0,
                        cells[0].left_id != cells[0].right_id
                    );
                } else if !force_spill && calls == 2 {
                    rejected = Some(cells.len());
                    respond(
                        &c,
                        1,
                        id,
                        Err(ProtoError::InsufficientMemory("runtime peak".into())),
                    );
                    continue;
                } else if !force_spill && calls == 3 {
                    assert!(cells.len() < rejected.unwrap());
                }
                for p in &cells {
                    assert!(accepted.insert((p.left_id, p.right_id)));
                }
                respond(&c, 1, id, Ok(cells));
            }
            assert!(calls > 2);
        };
        let (out, ()) = timeout(Duration::from_secs(6), async {
            tokio::join!(backend.compute(req.clone(), None), serve)
        })
        .await
        .unwrap();
        assert_eq!(pairs(out.unwrap()), reference);
        assert!(c.scheduler.lock().unwrap().leases.is_empty());
        assert_eq!(
            c.demand_snapshot().retry_core_secs,
            if force_spill { 0. } else { 1. }
        );
    }
}

#[test]
fn learned_tile_limits_follow_worker_session_and_never_block_the_last_pair() {
    let input = Arc::new(Input::new(market_matrix(1..9, 101..117), None).unwrap());
    let mut b = batch(1, 5, input);
    assert!(b.shrink_matrix(0, false));
    let plan = b.matrices.get_mut(&0).unwrap();
    plan.record_refusal(1, "old", 320);
    plan.record_refusal(1, "old", 400);
    assert_eq!(plan.tile_limit(1, "old"), Some(288));
    assert_eq!(plan.tile_limit(1, "new"), None);
    assert_eq!(plan.tile_limit(2, "old"), None);
    plan.record_refusal(1, "new", 400);
    assert_eq!(plan.tile_limit(1, "new"), Some(360));
    while b.shrink_matrix(0, false) {}
    assert_eq!(b.matrices[&0].tile().units(), 1);
    assert_eq!(b.matrices[&0].tile_limit(1, "new"), None);
    assert!(!b.matrices[&0].prefers_spill(1, "new", 400));
    assert!(b.shrink_matrix(0, true));
    let plan = b.matrices.get_mut(&0).unwrap();
    plan.record_refusal(1, "new", 100);
    assert!(!plan.prefers_spill(1, "new", 100));
    plan.set_spill(false);
    assert!(plan.prefers_spill(1, "new", 100));
    assert!(!plan.prefers_spill(1, "new", 90));
    assert!(!plan.prefers_spill(2, "new", 100));
    assert!(!plan.prefers_spill(1, "reconnected", 100));
}

#[tokio::test]
async fn a_declined_pair_prefers_available_scratch_for_siblings_only() {
    let (_dir, c) = cluster();
    setup(&c);
    let (_, mut backend) = task_backend(&c);
    let ComputeRequest::EvalGru(single) = market_matrix(1..2, 2..3) else {
        unreachable!()
    };
    let days = correlation::MarketShape::default().days(&single);
    let mb = estimate_eval_gru_private_bytes(&single, days, SECURITIES as u64, THREADS)
        .unwrap()
        .div_ceil(MIB);
    let mut rx = worker(&c, 1, mb, 512 * MIB);
    let req = market_matrix(1..2, 2..6);
    let reference = expected(&req);
    let is_spill = |request: &ComputeRequest| {
        matches!(
            request,
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrPairSpill { .. },
                ..
            })
        )
    };
    let serve = async {
        let (id, first) = receive(&mut rx).await;
        assert!(!is_spill(&first));
        assert_eq!(expected(&first).len(), 1);
        respond(
            &c,
            1,
            id,
            Err(ProtoError::InsufficientMemory("cold fields".into())),
        );
        for (i, expected_spill) in [true, true, false, true].into_iter().enumerate() {
            let (id, part) = receive(&mut rx).await;
            let cells = expected(&part);
            assert_eq!(cells, reference[i..=i]);
            assert_eq!(is_spill(&part), expected_spill, "pair {i}");
            // A full temporary volume must not prevent a regular RAM attempt.
            c.nodes
                .lock()
                .unwrap()
                .get_mut(&1)
                .unwrap()
                .telemetry
                .scratch_available_bytes = if i == 1 { 0 } else { 512 * MIB };
            respond(&c, 1, id, Ok(cells));
        }
    };
    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(req.clone(), None), serve)
    })
    .await
    .unwrap();
    assert_eq!(pairs(out.unwrap()), reference);
    assert_eq!(c.demand_snapshot().retry_core_secs, 1.);
    // An independent matrix may fit once fields are resident.
    let fresh = market_matrix(1..2, 2..3);
    let (out, ()) = tokio::join!(backend.compute(fresh.clone(), None), async {
        let (id, part) = receive(&mut rx).await;
        assert!(!is_spill(&part));
        respond(&c, 1, id, Ok(expected(&part)));
    });
    assert_eq!(pairs(out.unwrap()), expected(&fresh));
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[tokio::test]
async fn later_matrix_tiles_skip_the_same_overlarge_allocation() {
    let (_dir, c) = cluster();
    setup(&c);
    let (_, mut backend) = task_backend(&c);
    let mut rx = worker(&c, 1, 512, 0);
    let req = market_matrix(1..9, 101..117);
    let reference = expected(&req);
    let serve = async {
        let (id, declined) = receive(&mut rx).await;
        let largest = expected(&declined).len();
        assert!(largest >= 4);
        respond(
            &c,
            1,
            id,
            Err(ProtoError::InsufficientMemory("cold fields".into())),
        );
        let mut completed = 0;
        while completed < reference.len() {
            let (id, request) = receive(&mut rx).await;
            let cells = expected(&request);
            assert!(cells.len() < largest);
            completed += cells.len();
            respond(&c, 1, id, Ok(cells));
        }
        assert_eq!(completed, 128);
    };
    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(req.clone(), None), serve)
    })
    .await
    .unwrap();
    assert_eq!(pairs(out.unwrap()), reference);
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
    assert_eq!(c.demand_snapshot().retry_core_secs, 1.);
}

#[test]
fn tiles_reject_truncated_extra_reordered_and_invalid_cells_before_publication() {
    for variant in 0..7 {
        let input = Arc::new(Input::new(matrix(1..5, 0..0), None).unwrap());
        let mut b = batch(1, 5, input.clone());
        assert!(b.shrink_matrix(0, false));
        let plan = b.matrices.get_mut(&0).unwrap();
        assert_eq!(plan.remaining_units(), 10);
        let part = plan.tile().request(&input, 0).unwrap();
        let mut cells = expected(&part);
        match variant {
            0 => {
                cells.pop();
            }
            1 => cells.push(cells[0].clone()),
            2 => cells.swap(0, 1),
            3 => cells[1].mean_rank_corr = Some(f64::NAN),
            4 => cells[0].overlap_days = 0,
            5 => cells[0].mean_rank_corr = Some(0.),
            _ => cells[1].mean_rank_corr = Some(-1.1),
        }
        assert!(plan.accept(&input, 0, response(cells)).is_err());
    }
}

#[test]
fn tiling_remaps_model_attachments_preserving_content_and_fails_on_inconsistent_blobs() {
    for corrupt in [false, true] {
        let ComputeRequest::EvalGru(mut req) = matrix(1..3, 10..12) else {
            panic!()
        };
        let GruEvalTask::CorrMatrix { queries, targets } = &mut req.task else {
            panic!()
        };
        req.blobs = b"skipmodelmodel".to_vec();
        if corrupt {
            req.blobs[10] ^= 1;
        }
        let model = |offset| WireFactorSource::Gru {
            spec_hash: "spec".into(),
            train_universe: qsuite_eval::UniverseSpec::AllStock,
            train_benchmark: "000300.SH".parse().unwrap(),
            train_min_list_days: 0,
            gru_config: Default::default(),
            extra_factors: vec![],
            model_sha256: sha256_hex(b"model"),
            model_blob: BlobRef { offset, len: 5 },
        };
        queries[0].1 = model(4);
        targets[0].1 = model(9);
        let input = Arc::new(Input::new(ComputeRequest::EvalGru(req), None).unwrap());
        let mut b = batch(1, 5, input.clone());
        assert!(b.shrink_matrix(0, false));
        assert!(b.shrink_matrix(0, false));
        assert!(!b.shrink_matrix(0, true));
        let plan = &b.matrices[&0];
        assert_eq!(plan.projected(&input.payload).unwrap().1, 5);
        let part = plan.tile().request(&input, 0);
        if corrupt {
            assert!(part.is_err());
            continue;
        }
        let ComputeRequest::EvalGru(r) = part.unwrap() else {
            panic!()
        };
        assert_eq!(r.blobs, b"model");
        let GruEvalTask::CorrMatrix { queries, targets } = r.task else {
            panic!()
        };
        for (_, s) in queries.iter().chain(&targets) {
            let WireFactorSource::Gru { model_blob, .. } = s else {
                panic!()
            };
            assert_eq!(model_blob.bytes(&r.blobs).unwrap(), b"model");
        }
    }
}

#[test]
fn repeated_identifiers_cannot_change_factor_sources_in_a_child_tile() {
    for mut req in [matrix(1..5, 0..0), matrix(1..5, 2..5)] {
        let ComputeRequest::EvalGru(r) = &mut req else {
            panic!()
        };
        let GruEvalTask::CorrMatrix { queries, targets } = &mut r.task else {
            panic!()
        };
        if targets.is_empty() {
            queries[0].0 = queries[1].0;
        } else {
            targets[0].1 = WireFactorSource::Expr {
                expr_toml: "[steps]\noutput='open'".into(),
            };
        }
        let mut b = batch(1, 1, Arc::new(Input::new(req, None).unwrap()));
        assert!(!b.shrink_matrix(0, true));
        assert!(b.matrices.is_empty());
    }
}

#[tokio::test]
async fn disk_wait_wakes_for_scratch_or_for_a_worker_that_can_compute_in_ram() {
    for bigger in [false, true] {
        let (_dir, c) = cluster();
        setup(&c);
        let (id, mut backend) = task_backend(&c);
        let mut small = worker(&c, 1, 128, 0);
        let original = matrix(1..2, 2..3);
        let reference = expected(&original);
        let serve = async {
            waiting(&c, id, "temporary_disk").await;
            let details:String=c.pool.read().query_row(
                "SELECT detail_json FROM task_events WHERE task_id=? AND wait_reason='temporary_disk' ORDER BY event_id DESC LIMIT 1",
                [id],|r|r.get(0)
            ).unwrap();
            let d: serde_json::Value = serde_json::from_str(&details).unwrap();
            assert_eq!(d["wake_on"], "scratch_available");
            assert_eq!(d["work_units"], 1);
            assert!(d["estimated_memory_mb"].as_u64().unwrap() <= 128);
            assert!(d["scratch_bytes"].as_u64().unwrap() > 0);
            assert!(small.is_empty());
            let wid = if bigger { 2 } else { 1 };
            let (req, part) = if bigger {
                receive(&mut worker(&c, wid, 1024, 0)).await
            } else {
                {
                    let mut nodes = c.nodes.lock().unwrap();
                    let t = &mut nodes.get_mut(&wid).unwrap().telemetry;
                    t.report_seq += 1;
                    t.scratch_available_bytes = 512 * MIB;
                    t.scratch_total_bytes = 512 * MIB;
                }
                c.updates.send_replace(());
                receive(&mut small).await
            };
            assert_eq!(
                matches!(
                    part,
                    ComputeRequest::EvalGru(EvalGruRequest {
                        task: GruEvalTask::CorrMatrix { .. },
                        ..
                    })
                ),
                bigger
            );
            respond(&c, wid, req, Ok(expected(&part)));
        };
        let (out, ()) = timeout(Duration::from_secs(3), async {
            tokio::join!(backend.compute(original, None), serve)
        })
        .await
        .unwrap();
        assert_eq!(pairs(out.unwrap()), reference);
        assert_eq!(c.load_resource_wait_ms(id, 1, "RankCorrelation:0"), 0);
    }
}

#[tokio::test]
async fn declined_pair_uses_disk_then_respects_both_refusals_until_capacity_changes() {
    let (_dir, c) = cluster();
    setup(&c);
    let (id, mut backend) = task_backend(&c);
    let mut rx = worker(&c, 1, 1024, 512 * MIB);
    let serve = async {
        let (req, part) = receive(&mut rx).await;
        assert!(matches!(
            part,
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { .. },
                ..
            })
        ));
        respond(
            &c,
            1,
            req,
            Err(ProtoError::InsufficientMemory("pressure".into())),
        );
        let (req, part) = receive(&mut rx).await;
        assert!(matches!(
            part,
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrPairSpill { .. },
                ..
            })
        ));
        respond(
            &c,
            1,
            req,
            Err(ProtoError::InsufficientTemporaryDisk("no scratch".into())),
        );
        waiting(&c, id, "temporary_disk").await;
        assert!(rx.is_empty());
        let mut next = worker(&c, 2, 2048, 0);
        let (req, part) = receive(&mut next).await;
        assert!(matches!(
            part,
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrMatrix { .. },
                ..
            })
        ));
        respond(&c, 2, req, Ok(expected(&part)));
    };
    let original = matrix(1..2, 2..3);
    let reference = expected(&original);
    let (out, ()) = timeout(Duration::from_secs(3), async {
        tokio::join!(backend.compute(original, None), serve)
    })
    .await
    .unwrap();
    assert_eq!(pairs(out.unwrap()), reference);
    assert_eq!(c.demand_snapshot().retry_core_secs, 2.);
    assert!(c.observations.lock().unwrap().failures.is_empty());
}

struct Matrices;
impl OrderedRequestSource for Matrices {
    fn len(&self) -> usize {
        2
    }
    fn kind(&self) -> ComputeKind {
        ComputeKind::RankCorrelation
    }
    fn item_spec(&self, _: usize) -> OrderedItemSpec {
        OrderedItemSpec {
            kind: self.kind(),
            work_units: 32,
            max_parallelism: THREADS,
            requires_lightgbm: false,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        }
    }
    fn build_request(&mut self, index: usize) -> Result<ComputeRequest, ProtoError> {
        let j = 20 * index as i64;
        Ok(market_matrix(j + 1..j + 5, 101..109))
    }
}

#[test]
fn prefetch_yields_to_later_correlation_waves_on_the_same_flow() {
    let mut scheduler = ComputeScheduler::default();
    let (node, _rx) = node(8, THREADS);
    let mut nodes = BTreeMap::from([(8, node)]);
    let mut background = batch(1, 1, Arc::new(Input::new(seeds(20), None).unwrap()));
    background.task_id = WorkloadId::FactorSetBuild(1);
    background.streaming = true;
    background.forecast_scope = ForecastScope::Prefetch(1);
    let now = Instant::now();
    background.wait_started_at = Some(now);
    scheduler.submit(background, TaskPriority::Normal);

    let input = Input::ordered(Matrices.kind(), vec![Matrices.item_spec(0)], None);
    {
        let mut queue = input.ordered.as_ref().unwrap().lock().unwrap();
        let request = Matrices.build_request(0).unwrap();
        queue
            .ready
            .insert(0, crate::cluster::batch::ReadyItem::new(request).unwrap());
        queue.enqueued = 1;
        queue.closed = true;
    }
    let mut current = batch(1, 2, Arc::new(input));
    current.task_id = WorkloadId::FactorSetBuild(1);
    current.streaming = true;
    current.market.securities = SECURITIES;
    scheduler.submit(current, TaskPriority::Normal);
    // Even a long memory reservation by the next slice cannot block the current one.
    for at in [now, now + scheduler.starvation_threshold] {
        let choice = scheduler.next(&mut nodes, true, at).unwrap().unwrap();
        assert_eq!(choice.batch, 2);
    }
    scheduler.batches.get_mut(&2).unwrap().backpressure_paused = true;
    assert_eq!(
        scheduler
            .next(&mut nodes, true, now)
            .unwrap()
            .unwrap()
            .batch,
        1
    );
    assert_eq!(scheduler.flows.len(), 1);
}

#[test]
fn ordered_correlations_use_surplus_while_backtests_hold_the_retained_window() {
    let (dir, c) = cluster();
    let (mut local, _local_rx) = node(1, 4);
    let (remote, _remote_rx) = node(2, 64);
    let (mut spare, _spare_rx) = node(3, 64);
    spare.hello.memory_limit_mb = 8192;
    // After a full window drains down to two long serial requests, the
    // remaining 20 core seconds sit exactly at the 5s refill boundary.
    local.refilling = false;
    local.telemetry.report_seq = 1;
    let mut replies = Vec::new();
    for req in [100, 101] {
        let (reply, rx) = oneshot::channel();
        replies.push(rx);
        local.telemetry.request_running_ms.insert(req, 200_000);
        local.pending.insert(
            req,
            Pending {
                cancel_requested: false,
                sampled: false,
                workload: WorkloadId::BacktestTask(req as i64),
                reply,
                progress_tx: None,
                load: Some(Load {
                    estimate: 400.,
                    threads: 1,
                    occupancy: Occupancy::Serial,
                    report_seq: 0,
                }),
            },
        );
    }
    assert!(local.gap().is_none());
    c.nodes
        .lock()
        .unwrap()
        .extend([(1, local), (2, remote), (3, spare)]);

    let kind = ComputeKind::RankCorrelation;
    let spec = OrderedItemSpec {
        work_units: 28,
        max_parallelism: 28,
        ..Matrices.item_spec(0)
    };
    // The ninth item exceeds the retained node's two-wave lookahead.
    let input = Input::ordered(kind, vec![spec; 9], None);
    {
        let mut stream = input.ordered.as_ref().unwrap().lock().unwrap();
        for idx in 0..input.len() {
            let start = 7 * idx as i64 + 1;
            let request = market_matrix(start..start + 7, 0..0);
            assert_eq!(request.estimated_units(), 28);
            stream
                .ready
                .insert(idx, crate::cluster::batch::ReadyItem::new(request).unwrap());
        }
        stream.enqueued = input.len();
        stream.closed = true;
    }
    let mut work = batch(1, 1, Arc::new(input));
    work.task_id = WorkloadId::FactorSetBuild(1);
    work.market.securities = SECURITIES;
    work.streaming = true;
    c.scheduler
        .lock()
        .unwrap()
        .submit(work, TaskPriority::Normal);
    let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    crate::autoscaler::plan_four_workers(&cfg, &c);
    assert_eq!(c.scheduler.lock().unwrap().surplus, HashSet::from([2, 3]));
    {
        let mut nodes = c.nodes.lock().unwrap();
        nodes.get_mut(&2).unwrap().state = WorkerState::Draining;
        nodes.get_mut(&3).unwrap().telemetry.memory_used_mb = 8192;
    }
    assert!(c.allocate(1, None).unwrap().is_none());
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&3)
        .unwrap()
        .telemetry
        .memory_used_mb = 0;
    for idx in 0..9 {
        let (a, rx) = c
            .allocate(1, None)
            .unwrap()
            .expect("remote window available");
        replies.push(rx);
        assert_eq!((a.kind, a.worker, a.chunk.range), (kind, 3, idx..idx + 1));
        assert!(a.requested_mb > 0);
    }
}

#[tokio::test]
async fn ordered_matrices_complete_out_of_order_but_deliver_one_result_per_input() {
    let (_dir, c) = cluster();
    setup(&c);
    let (_, mut backend) = task_backend(&c);
    let mut a = worker(&c, 1, 384, 0);
    let mut b = worker(&c, 2, 384, 0);
    let run = tokio::task::spawn_blocking(move || {
        let mut delivered = vec![];
        backend
            .execute_request_stream(
                RequestStream::Ordered {
                    source: &mut Matrices,
                    on_progress: None,
                },
                &AtomicBool::new(false),
                &mut |_, range, result| {
                    assert_eq!(range, delivered.len()..delivered.len() + 1);
                    delivered.push(pairs(result?));
                    Ok(StreamDecision::Continue)
                },
            )
            .unwrap();
        delivered
    });
    let mut first = None;
    let mut counts = [0, 0];
    let serve = async {
        while counts.iter().sum::<usize>() < 64 {
            let (wid, (req, part)) = tokio::select! {
                x=receive(&mut a)=>(1,x),
                x=receive(&mut b)=>(2,x),
            };
            let cells = expected(&part);
            let index = usize::from(cells[0].left_id > 20);
            assert!(cells.len() < 32);
            if index == 0 && counts[1] < 32 {
                assert!(first.replace((wid, req, cells)).is_none());
                continue;
            }
            counts[index] += cells.len();
            respond(&c, wid, req, Ok(cells));
            if counts[1] == 32
                && let Some((wid, req, cells)) = first.take()
            {
                counts[0] += cells.len();
                respond(&c, wid, req, Ok(cells));
            }
        }
    };
    let (result, ()) = timeout(Duration::from_secs(5), async { tokio::join!(run, serve) })
        .await
        .unwrap();
    assert_eq!(counts, [32, 32]);
    let reference: Vec<_> = (0..2)
        .map(|i| expected(&Matrices.build_request(i).unwrap()))
        .collect();
    assert_eq!(result.unwrap(), reference);
    let s = c.scheduler.lock().unwrap();
    assert!(s.leases.is_empty() && s.batches.is_empty());
}

#[tokio::test]
async fn prefetch_yields_on_resource_wait_without_projecting_a_task_wait() {
    let (_dir, c) = cluster();
    setup(&c);
    let (id, backend) = task_backend(&c);
    let rx = worker(&c, 1, 1, 0);
    let notified = Arc::new(AtomicBool::new(false));
    let mut backend = backend.with_on_waiting(Box::new({
        let notified = notified.clone();
        move |_| notified.store(true, Ordering::Release)
    }));
    let stop = Arc::new(AtomicBool::new(false));
    let run = tokio::task::spawn_blocking({
        let stop = stop.clone();
        move || {
            let mut result = None;
            backend.with_prefetch(&stop, &mut |_| true, &mut |next, cancel| {
                result = Some(next.execute_request(matrix(1..2, 2..3), cancel));
            });
            result
        }
    });
    let out = timeout(Duration::from_secs(5), run).await;
    stop.store(true, Ordering::Release);
    assert!(matches!(
        out.unwrap().unwrap(),
        Some(Err(ProtoError::Cancelled))
    ));
    assert!(!notified.load(Ordering::Acquire));
    assert!(rx.is_empty());
    assert!(c.scheduler.lock().unwrap().batches.is_empty());
    let waits: i64 = c
        .pool
        .read()
        .query_row(
            "SELECT count(*) FROM task_events WHERE task_id=? AND event_kind='wait'",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(waits, 0);
}

#[tokio::test]
async fn stop_flag_alone_cancels_capacity_wait_in_direct_and_ordered_calls() {
    for ordered in [false, true] {
        let (_dir, c) = cluster();
        setup(&c);
        let (id, mut backend) = task_backend(&c);
        let rx = worker(&c, 1, 1, 0);
        let stop = Arc::new(AtomicBool::new(false));
        let run = tokio::task::spawn_blocking({
            let stop = stop.clone();
            move || {
                if ordered {
                    backend.execute_request_stream(
                        RequestStream::Ordered {
                            source: &mut Matrices,
                            on_progress: None,
                        },
                        &stop,
                        &mut |_, _, _| panic!("cancelled wait published results"),
                    )
                } else {
                    backend
                        .execute_request(matrix(1..2, 2..3), &stop)
                        .map(|_| ())
                }
            }
        });
        timeout(Duration::from_secs(3), waiting(&c, id, "memory"))
            .await
            .unwrap();
        stop.store(true, Ordering::Release);
        let err = timeout(Duration::from_secs(3), run)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, ProtoError::Cancelled));
        assert!(rx.is_empty());
        let wait: Option<String> = c
            .pool
            .read()
            .query_row("SELECT wait_reason FROM tasks WHERE task_id=?", [id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(wait, None);
        assert!(c.scheduler.lock().unwrap().batches.is_empty());
    }
}

#[tokio::test]
async fn fixed_output_limits_are_not_retried_as_worker_capacity() {
    let (_dir, c) = cluster();
    setup(&c);
    let (_, mut backend) = task_backend(&c);
    let mut rx = worker(&c, 1, 1024, 0);
    let serve = async {
        let (req, _) = receive(&mut rx).await;
        respond(
            &c,
            1,
            req,
            Err(ProtoError::ResourceLimitExceeded("file size cap".into())),
        );
    };
    let (out, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(backend.compute(matrix(1..9, 101..117), None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(out,Err(ProtoError::ResourceLimitExceeded(msg)) if msg=="file size cap"));
    assert!(rx.is_empty());
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[tokio::test]
async fn repeated_busy_probes_keep_elapsed_wait_until_progress() {
    let (_dir, c) = cluster();
    setup(&c);
    c.set_retry_backoff_base(Duration::from_millis(20));
    c.set_resource_wait_timeout(Duration::from_millis(45));
    let (id, mut backend) = task_backend(&c);
    let mut rx = worker(&c, 1, 1024, 0);
    let serve = async {
        let mut elapsed = 0;
        for _ in 0..3 {
            let (req, _) = receive(&mut rx).await;
            let stored = c.load_resource_wait_ms(id, 1, "RankCorrelation:0");
            assert!(stored >= elapsed);
            elapsed = stored;
            respond(&c, 1, req, Err(ProtoError::ResourceBusy("occupied".into())));
        }
        let (req, part) = receive(&mut rx).await;
        let stored = c.load_resource_wait_ms(id, 1, "RankCorrelation:0");
        assert!(stored >= 125, "{stored}ms after 3 consecutive waits");
        respond(&c, 1, req, Ok(expected(&part)));
    };
    let (out, ()) = timeout(Duration::from_secs(4), async {
        tokio::join!(backend.compute(matrix(1..2, 2..3), None), serve)
    })
    .await
    .unwrap();
    assert_eq!(pairs(out.unwrap()).len(), 1);
    assert_eq!(c.load_resource_wait_ms(id, 1, "RankCorrelation:0"), 0);
    assert!(c.observations.lock().unwrap().failures.is_empty());
}

#[tokio::test]
async fn idle_node_with_non_evictable_resident_memory_can_still_spill() {
    let (_dir, c) = cluster();
    setup(&c);
    let (_, mut backend) = task_backend(&c);
    let mut rx = worker(&c, 1, 1024, 512 * MIB);
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .telemetry
        .memory_used_mb = 896;
    let req = matrix(1..2, 2..3);
    let reference = expected(&req);
    let serve = async {
        let (request, part) = receive(&mut rx).await;
        assert!(matches!(
            part,
            ComputeRequest::EvalGru(EvalGruRequest {
                task: GruEvalTask::CorrPairSpill { .. },
                ..
            })
        ));
        respond(&c, 1, request, Ok(expected(&part)));
    };
    let (out, ()) = timeout(Duration::from_secs(3), async {
        tokio::join!(backend.compute(req, None), serve)
    })
    .await
    .unwrap();
    assert_eq!(pairs(out.unwrap()), reference);
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[tokio::test]
async fn cancellation_releases_watch_before_running_wait_cleanup() {
    let (_dir, c) = cluster();
    setup(&c);
    c.set_local_enabled(false);
    let (id, _) = task_backend(&c);
    let (cancel, receiver) = watch::channel(false);
    let resend = cancel.clone();
    let (closed, mut finished) = mpsc::unbounded_channel();
    let mut backend =
        ClusterComputeBackend::new(c.clone(), WorkloadId::SeedRun(id), receiver, Arc::default())
            .with_on_waiting(Box::new(move |active| {
                if active {
                    return;
                }
                // A backtest that was cancelled by study advancement reasserts
                // cancellation when observing that the task is no longer running.
                // Bound the check even if a regression leaves the read guard held.
                let tx = resend.clone();
                let (send, ack) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    let _ = send.send(tx.send_replace(true));
                });
                closed
                    .send(ack.recv_timeout(Duration::from_secs(2)))
                    .unwrap();
            }));
    let run = tokio::task::spawn_blocking(move || {
        backend.execute_request(matrix(1..2, 2..3), &AtomicBool::new(false))
    });
    timeout(Duration::from_secs(3), waiting(&c, id, "worker"))
        .await
        .unwrap();
    cancel.send_replace(true);
    let result = timeout(Duration::from_secs(4), run).await.unwrap().unwrap();
    assert!(matches!(result, Err(ProtoError::Cancelled)));
    assert_eq!(finished.recv().await, Some(Ok(true)));
    let scheduler = c.scheduler.lock().unwrap();
    assert!(scheduler.batches.is_empty() && scheduler.leases.is_empty());
}
