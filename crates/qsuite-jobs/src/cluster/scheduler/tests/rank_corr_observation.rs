use super::*;
use crate::cluster::observation::{
    CandidateState, FetchSource, MAX_RANK_CANDIDATES, MAX_RANK_FAILED_FRAMES_PER_BATCH,
    RankFrameOutcome, RankPlacementCapture, Scan,
};
use qsuite_eval::{EvalConfig, FingerprintConfig};
use qsuite_worker_proto::{EvalGruRequest, GruEvalTask, OrderedItemSpec, WireFactorSource};

fn expr_source(id: i64) -> (i64, WireFactorSource) {
    (
        id,
        WireFactorSource::Expr {
            expr_toml: format!("[steps]\noutput = 'close' # secret_{id}"),
        },
    )
}

fn corr_req(n: usize) -> ComputeRequest {
    ComputeRequest::EvalGru(EvalGruRequest {
        eval: EvalConfig::new("2024-01-02".parse().unwrap()),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: (1..=n as i64).map(expr_source).collect(),
            targets: vec![],
        },
        blobs: Vec::new(),
    })
}

fn ordered_corr_input(items: usize, units: usize) -> Arc<Input> {
    let specs: Vec<OrderedItemSpec> = (0..items)
        .map(|_| OrderedItemSpec {
            kind: ComputeKind::RankCorrelation,
            work_units: units,
            max_parallelism: units,
            requires_lightgbm: false,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        })
        .collect();
    let input = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
    if let Some(ordered) = &input.ordered {
        let mut guard = ordered.lock().unwrap();
        for idx in 0..items {
            guard.ready.insert(
                idx,
                crate::cluster::batch::ReadyItem::new(corr_req(4)).unwrap(),
            );
        }
        guard.enqueued = items;
    }
    input
}

fn make_node(id: u64, kind: WorkerKind, threads: usize, mem_mb: u64, capable: bool) -> Node {
    let (tx, _rx) = mpsc::unbounded_channel();
    let (control, _ctrl) = mpsc::unbounded_channel();
    let mut compute_kinds = vec![ComputeKind::EvalSeeds];
    if capable {
        compute_kinds.push(ComputeKind::RankCorrelation);
    }
    Node {
        state_version: 1,
        refilling: true,
        manual: false,
        drain_requested: false,
        drain_flushed_at: None,
        drain_acknowledged: false,
        control,
        hello: WorkerHello {
            kind,
            worker_id: format!("w-{id}"),
            name: format!("w-{id}"),
            session_id: format!("secret-session-{id}"),
            build_id: "test".into(),
            protocol_version: qsuite_worker_proto::PROTOCOL_VERSION,
            pid: 1,
            cpu_cores: threads,
            compute_threads: threads,
            total_memory_mb: mem_mb,
            memory_limit_mb: mem_mb,
            field_cache_limit_mb: 16,
            dedup_cache_limit_mb: 16,
            cas_disk_limit_mb: 0,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
            capabilities: qsuite_worker_proto::WorkerCapabilities {
                compute_kinds,
                ..qsuite_worker_proto::WorkerCapabilities::new(true)
            },
        },
        peer: "127.0.0.1:9000".parse().unwrap(),
        connected_at: Utc::now(),
        state: WorkerState::Active,
        telemetry: WorkerTelemetry {
            effective_threads: threads,
            memory_safe_limit_mb: mem_mb,
            report_seq: 1,
            scratch_probe_ok: true,
            ..Default::default()
        },
        pending: HashMap::new(),
        tx,
    }
}

fn corr_batch(task_id: u64, batch_id: u64, input: Arc<Input>) -> ComputeBatch {
    let mut b = batch(task_id as i64, batch_id, input);
    b.task_id = WorkloadId::FactorEval(task_id);
    b.scan = Some(Arc::new(Scan {
        scope: observe::Scope::task(task_id as i64, 1),
        batch_id,
        ..Default::default()
    }));
    b
}

/// Offline replay verifier matching `scheduler.rs` strict `<` over ascending `worker_id`.
fn replay_winner(cap: &RankPlacementCapture, use_alt_par: bool) -> Option<u64> {
    if cap.truncated_nodes > 0 {
        return None;
    }
    let len = usize::from(cap.recorded_nodes);
    let mut scored: Vec<_> = cap.candidates[..len]
        .iter()
        .filter(|c| c.state == CandidateState::Scored && c.scored)
        .collect();
    scored.sort_by_key(|c| c.worker_id);
    let mut best: Option<(u64, f64)> = None;
    for c in scored {
        let par = if use_alt_par {
            c.item_max_parallelism.min(c.effective_threads).max(1)
        } else {
            c.scoring_parallelism.max(1)
        };
        let finish = c.queue_secs
            + c.fetch_secs
            + c.estimate_core_secs / f64::from(par)
            + c.avoid_penalty_secs;
        if !finish.is_finite() {
            return None;
        }
        if best.is_none_or(|(_, bf)| finish < bf) {
            best = Some((c.worker_id, finish));
        }
    }
    best.map(|(wid, _)| wid)
}

#[test]
fn ordered_rank_corr_captures_parallel_1_blindness_and_matches_off_vs_on_invariance() {
    let now = Instant::now();
    let mut nodes_off = BTreeMap::from([
        (1, make_node(1, WorkerKind::Local, 4, 8192, true)),
        (2, make_node(2, WorkerKind::Remote, 16, 8192, true)),
    ]);
    let mut nodes_on = BTreeMap::from([
        (1, make_node(1, WorkerKind::Local, 4, 8192, true)),
        (2, make_node(2, WorkerKind::Remote, 16, 8192, true)),
    ]);
    let mut s_off = ComputeScheduler::default();
    let mut s_on = ComputeScheduler::default();
    let unit = s_off.unit(ComputeKind::RankCorrelation);
    let units = (10.0 / unit).ceil().max(16.0) as usize;
    let input = ordered_corr_input(3, units);
    s_off.submit(corr_batch(1, 10, input.clone()), TaskPriority::Normal);
    s_on.submit(corr_batch(1, 10, input), TaskPriority::Normal);
    s_off.cold_fetch_secs = 2.0;
    s_on.cold_fetch_secs = 2.0;

    let c_off = s_off.next(&mut nodes_off, true, now).unwrap().unwrap();
    let mut cap = RankPlacementCapture::for_batch(10);
    let c_on = s_on
        .next_observed(&mut nodes_on, true, now, Some(&mut cap))
        .unwrap()
        .unwrap();

    // Observe OFF vs ON invariance.
    assert_eq!(c_off.worker, c_on.worker);
    assert_eq!(c_off.batch, c_on.batch);
    assert_eq!(c_off.end, c_on.end);
    assert_eq!(c_off.estimate.to_bits(), c_on.estimate.to_bits());
    assert_eq!(c_off.finish.to_bits(), c_on.finish.to_bits());

    // Local 4T wins because cold local half (1.0s) < cold remote (2.0s) while scoring_parallelism == 1.
    assert_eq!(c_on.worker, 1);
    assert!(cap.captured);
    assert!(cap.is_ordered);
    assert_eq!(cap.batch_len, 3);
    assert_eq!(cap.total_nodes, 2);
    assert_eq!(cap.truncated_nodes, 0);
    let n1 = &cap.candidates[0];
    let n2 = &cap.candidates[1];
    assert_eq!(n1.fetch_source, Some(FetchSource::ColdGlobalLocalHalf));
    assert_eq!(n2.fetch_source, Some(FetchSource::ColdGlobal));
    assert_eq!(n1.scoring_parallelism, 1);
    assert_eq!(n2.scoring_parallelism, 1);
    assert_eq!(n1.item_max_parallelism, units.min(u32::MAX as usize) as u32);
    assert_eq!(n2.item_max_parallelism, units.min(u32::MAX as usize) as u32);

    // Offline replay reproduces original winner and detects flip under alternate parallelism.
    assert_eq!(replay_winner(&cap, false), Some(1));
    assert_eq!(replay_winner(&cap, true), Some(2));

    let a_off = s_off.charge(c_off, &nodes_off[&1], 1, 100, now);
    let a_on = s_on.charge(c_on, &nodes_on[&1], 1, 100, now);
    assert_eq!(a_off.load.threads, a_on.load.threads);
    assert_eq!(a_on.load.threads, 4);
    assert_eq!(
        s_off.flows[&WorkloadId::FactorEval(1).flow_key()]
            .service
            .to_bits(),
        s_on.flows[&WorkloadId::FactorEval(1).flow_key()]
            .service
            .to_bits()
    );
}

#[test]
fn non_ordered_single_item_uses_full_parallelism_and_strict_lt_tie_break() {
    let now = Instant::now();
    let input = Arc::new(Input::new(corr_req(4), None).unwrap());
    let mut nodes = BTreeMap::from([
        (5, make_node(5, WorkerKind::Remote, 8, 8192, true)),
        (2, make_node(2, WorkerKind::Remote, 8, 8192, true)),
    ]);
    let mut s = ComputeScheduler::default();
    s.submit(corr_batch(1, 20, input), TaskPriority::Normal);
    let mut cap = RankPlacementCapture::for_batch(20);
    let c = s
        .next_observed(&mut nodes, true, now, Some(&mut cap))
        .unwrap()
        .unwrap();
    // Exact tie: worker_id 2 < 5 retains smaller worker_id 2.
    assert_eq!(c.worker, 2);
    assert!(!cap.is_ordered);
    assert_eq!(cap.batch_len, 1);
    assert_eq!(cap.candidates[0].scoring_parallelism, 8);
    assert_eq!(
        cap.candidates[0].fetch_source,
        Some(FetchSource::DefaultCold)
    );
    assert_eq!(replay_winner(&cap, false), Some(2));
    assert_eq!(replay_winner(&cap, true), Some(2));
}

#[test]
fn captures_exclusion_states_screening_failures_and_truncates_over_32_nodes() {
    let now = Instant::now();
    let input = ordered_corr_input(2, 10);

    // 1. All exclusion/ineligible states in one frame.
    let mut draining = make_node(1, WorkerKind::Remote, 8, 8192, true);
    draining.state = WorkerState::Draining;
    let local_disabled = make_node(2, WorkerKind::Local, 4, 8192, true);
    let no_cap = make_node(3, WorkerKind::Remote, 8, 8192, false);
    let tiny_mem = make_node(4, WorkerKind::Remote, 8, 1, true);
    let mut busy_mem = make_node(5, WorkerKind::Remote, 8, 8192, true);
    busy_mem.telemetry.memory_used_mb = 8190;
    let mut no_gap = make_node(6, WorkerKind::Remote, 8, 8192, true);
    no_gap.refilling = false;
    let (rtx, _rrx) = oneshot::channel();
    no_gap.pending.insert(
        9001,
        Pending {
            sampled: false,
            load: Some(Load {
                estimate: 8.0 * WINDOW,
                threads: 8,
                occupancy: Occupancy::Shared,
                report_seq: 1,
            }),
            progress_tx: None,
            workload: WorkloadId::FactorEval(999),
            reply: rtx,
        },
    );
    let mut nodes = BTreeMap::from([
        (1, draining),
        (2, local_disabled),
        (3, no_cap),
        (4, tiny_mem),
        (5, busy_mem),
        (6, no_gap),
    ]);
    let mut s = ComputeScheduler::default();
    let mut b30 = corr_batch(1, 30, input.clone());
    b30.explicit_demand = Some(ResourceDemand {
        memory_mb: 16,
        ..Default::default()
    });
    s.submit(b30, TaskPriority::Normal);
    let mut cap = RankPlacementCapture::for_batch(30);
    assert!(
        s.next_observed(&mut nodes, false, now, Some(&mut cap))
            .unwrap()
            .is_none()
    );
    assert!(cap.captured);
    assert_eq!(cap.outcome, RankFrameOutcome::NoCandidate);
    let state_of = |wid: u64| {
        cap.candidates[..usize::from(cap.recorded_nodes)]
            .iter()
            .find(|c| c.worker_id == wid)
            .unwrap()
            .state
    };
    assert_eq!(state_of(1), CandidateState::IneligibleDraining);
    assert_eq!(state_of(2), CandidateState::IneligibleLocalDisabled);
    assert_eq!(state_of(3), CandidateState::IneligibleCapability);
    assert_eq!(state_of(4), CandidateState::ExcludedIdleMemory);
    assert_eq!(state_of(5), CandidateState::ExcludedCurrentMemory);
    assert_eq!(state_of(6), CandidateState::ExcludedNoGap);

    // 2. Empty cluster -> NoEligibleNodes.
    let mut empty = BTreeMap::new();
    let mut cap_empty = RankPlacementCapture::for_batch(30);
    assert!(
        s.next_observed(&mut empty, false, now, Some(&mut cap_empty))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap_empty.outcome, RankFrameOutcome::NoEligibleNodes);

    // 3. > 32 nodes truncates candidate array at 32 while preserving winner at node #35.
    let mut many = BTreeMap::new();
    for id in 1..=35u64 {
        let mut n = make_node(id, WorkerKind::Remote, 8, 8192, true);
        if id < 35 {
            n.telemetry.memory_used_mb = 8190;
        }
        many.insert(id, n);
    }
    let mut cap_many = RankPlacementCapture::for_batch(30);
    let winner = s
        .next_observed(&mut many, true, now, Some(&mut cap_many))
        .unwrap()
        .unwrap();
    assert_eq!(winner.worker, 35);
    assert_eq!(cap_many.total_nodes, 35);
    assert_eq!(usize::from(cap_many.recorded_nodes), MAX_RANK_CANDIDATES);
    assert_eq!(cap_many.truncated_nodes, 3);
    assert_eq!(cap_many.winner_candidate.unwrap().worker_id, 35);
    // Truncated frames must be excluded from offline replay denominator.
    assert_eq!(replay_winner(&cap_many, false), None);

    // 4. Retry with tile + avoid penalty + backoff.
    let mut retry_s = ComputeScheduler::default();
    let mut b = corr_batch(2, 40, input);
    assert!(b.shrink_matrix(0, false));
    let tile_id = b.matrices[&0].tile().identity();
    b.retries.push(Chunk {
        chunk_id: 0,
        range: 0..1,
        estimate: 10.,
        retry_at: now + Duration::from_secs(30),
        memory_retry: false,
        min_memory_mb: 0,
        min_scratch_bytes: 0,
        busy_retries: 2,
        rejected: HashMap::new(),
        avoid: Some(1),
    });
    b.cursor = 2;
    retry_s.submit(b, TaskPriority::Normal);
    let mut two = BTreeMap::from([
        (1, make_node(1, WorkerKind::Local, 4, 8192, true)),
        (2, make_node(2, WorkerKind::Remote, 16, 8192, true)),
    ]);
    let mut cap_bo = RankPlacementCapture::for_batch(40);
    assert!(
        retry_s
            .next_observed(&mut two, true, now, Some(&mut cap_bo))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap_bo.outcome, RankFrameOutcome::Backoff);

    retry_s.batches.get_mut(&40).unwrap().retries[0].retry_at = now;
    let mut cap_retry = RankPlacementCapture::for_batch(40);
    let c_retry = retry_s
        .next_observed(&mut two, true, now, Some(&mut cap_retry))
        .unwrap()
        .unwrap();
    assert_eq!(c_retry.worker, 2);
    assert!(cap_retry.is_retry);
    assert_eq!(cap_retry.busy_retries, 2);
    assert_eq!(cap_retry.avoid_worker, Some(1));
    assert_eq!(cap_retry.tile, Some(tile_id));
    assert_eq!(
        cap_retry.candidates[0].avoid_penalty_secs.to_bits(),
        WINDOW.to_bits()
    );
}

#[test]
fn failed_frame_emission_is_bounded_and_counts_suppressed_and_truncated_frames() {
    let scan = Scan {
        scope: observe::Scope::task(99, 1),
        batch_id: 77,
        ..Default::default()
    };
    for i in 0..80u64 {
        let mut cap = RankPlacementCapture::for_batch(77);
        cap.captured = true;
        cap.outcome = RankFrameOutcome::NoCandidate;
        cap.chunk_id = i;
        if i == 0 {
            cap.truncated_nodes = 2;
        }
        cap.emit_outside_lock(&scan, None);
    }
    assert_eq!(scan.rank_failed_frames.load(Ordering::Relaxed), 80);
    assert_eq!(
        scan.rank_failed_emitted.load(Ordering::Relaxed),
        MAX_RANK_FAILED_FRAMES_PER_BATCH
    );
    assert_eq!(
        scan.rank_failed_suppressed.load(Ordering::Relaxed),
        80 - MAX_RANK_FAILED_FRAMES_PER_BATCH
    );
    assert_eq!(scan.rank_truncated_frames.load(Ordering::Relaxed), 1);
}

#[test]
fn covers_fetch_sources_surplus_concentrate_starving_and_flow_outcomes() {
    let now = Instant::now();
    let input = ordered_corr_input(4, 16);

    // FetchSource variants: WarmAffinity, WarmScope, ObservedWorker, DefaultLocalHalf, DefaultCold.
    let mut s = ComputeScheduler::default();
    let mut b = corr_batch(1, 50, input.clone());
    b.scope = "corr-scope".into();
    b.affinity = Some(1);
    s.submit(b, TaskPriority::Normal);
    let n1 = make_node(1, WorkerKind::Local, 4, 8192, true);
    let mut n2 = make_node(2, WorkerKind::Remote, 16, 8192, true);
    n2.telemetry.warm_scopes.push("corr-scope".into());
    let n3 = make_node(3, WorkerKind::Remote, 16, 8192, true);
    s.worker_perf.insert(
        3,
        WorkerPerf {
            session_id: n3.hello.session_id.clone(),
            fetch_secs: Some(3.5),
            ..Default::default()
        },
    );
    let n4 = make_node(4, WorkerKind::Local, 4, 8192, true);
    let mut nodes = BTreeMap::from([(1, n1), (2, n2), (3, n3), (4, n4)]);
    let mut cap = RankPlacementCapture::for_batch(50);
    s.next_observed(&mut nodes, true, now, Some(&mut cap))
        .unwrap()
        .unwrap();
    let fsrc = |wid: u64| {
        cap.candidates[..usize::from(cap.recorded_nodes)]
            .iter()
            .find(|c| c.worker_id == wid)
            .unwrap()
            .fetch_source
    };
    assert_eq!(fsrc(1), Some(FetchSource::WarmAffinity));
    assert_eq!(fsrc(2), Some(FetchSource::WarmScope));
    assert_eq!(fsrc(3), Some(FetchSource::ObservedWorker));
    assert_eq!(fsrc(4), Some(FetchSource::DefaultLocalHalf));

    // ExcludedSurplusConcentrated & ExcludedStarvingReserved.
    let mut s2 = ComputeScheduler::default();
    s2.surplus.insert(2);
    s2.submit(corr_batch(10, 60, input.clone()), TaskPriority::Normal);
    let mut starving = corr_batch(11, 61, input.clone());
    starving.task_id = WorkloadId::FactorSetBuild(11);
    starving.wait_started_at = Some(now - Duration::from_secs(60));
    s2.submit(starving, TaskPriority::Normal);
    let mut nodes2 = BTreeMap::from([
        (1, make_node(1, WorkerKind::Local, 4, 8192, true)),
        (2, make_node(2, WorkerKind::Remote, 16, 8192, true)),
    ]);
    // Starving batch 61 reserves node 1; batch 60 runs first and sees node 1 reserved for starving.
    let mut cap60 = RankPlacementCapture::for_batch(60);
    let choice = s2
        .next_observed(&mut nodes2, true, now, Some(&mut cap60))
        .unwrap()
        .unwrap();
    assert_eq!(choice.batch, 60);
    assert_eq!(choice.worker, 2);
    let st60 = |wid: u64| {
        cap60.candidates[..usize::from(cap60.recorded_nodes)]
            .iter()
            .find(|c| c.worker_id == wid)
            .unwrap()
            .state
    };
    assert_eq!(st60(1), CandidateState::ExcludedStarvingReserved);

    // SameFlow when an earlier batch of the same flow already picked a choice.
    let mut s3 = ComputeScheduler::default();
    s3.submit(corr_batch(20, 70, input.clone()), TaskPriority::Normal);
    s3.submit(corr_batch(20, 71, input.clone()), TaskPriority::Normal);
    let mut cap71 = RankPlacementCapture::for_batch(71);
    s3.next_observed(&mut nodes2, true, now, Some(&mut cap71))
        .unwrap()
        .unwrap();
    assert_eq!(cap71.outcome, RankFrameOutcome::SameFlow);

    // Concentrate excludes surplus node 2 when retained node 1 can accept work.
    let mut s4 = ComputeScheduler::default();
    s4.surplus.insert(2);
    s4.submit(corr_batch(30, 80, input.clone()), TaskPriority::Normal);
    let mut cap80 = RankPlacementCapture::for_batch(80);
    let c80 = s4
        .next_observed(&mut nodes2, true, now, Some(&mut cap80))
        .unwrap()
        .unwrap();
    assert_eq!(c80.worker, 1);
    assert!(cap80.concentrate);
    assert_eq!(
        cap80.candidates[1].state,
        CandidateState::ExcludedSurplusConcentrated
    );

    // LookaheadCap on ordered stream when cursor > delivered and active >= lookahead_cap.
    let mut s5 = ComputeScheduler::default();
    let mut b81 = corr_batch(31, 81, ordered_corr_input(20, 1));
    b81.cursor = 1;
    b81.delivered = 0;
    b81.buffered_result_count = 100;
    s5.submit(b81, TaskPriority::Normal);
    let mut cap81 = RankPlacementCapture::for_batch(81);
    assert!(
        s5.next_observed(&mut nodes2, true, now, Some(&mut cap81))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap81.outcome, RankFrameOutcome::LookaheadCap);
}
