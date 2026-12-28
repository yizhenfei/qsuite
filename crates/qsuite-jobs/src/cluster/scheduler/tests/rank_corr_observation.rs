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
/// Excludes non-granted, truncated, incomplete, empty-scored, or missing-field frames.
fn replay_winner(cap: &RankPlacementCapture, use_alt_par: bool) -> Option<u64> {
    if cap.outcome != RankFrameOutcome::Granted {
        return None;
    }
    if cap.truncated_nodes > 0 {
        return None;
    }
    let views = cap.materialize_candidates();
    if views.len() as u32 != cap.total_nodes {
        return None;
    }
    let mut scored: Vec<_> = views
        .iter()
        .filter(|c| c.state == CandidateState::Scored && c.scored)
        .collect();
    if scored.is_empty() {
        return None;
    }
    scored.sort_by_key(|c| c.worker_id);
    let mut best: Option<(u64, f64)> = None;
    for c in scored {
        let par = if use_alt_par {
            c.item_max_parallelism?.min(c.effective_threads?).max(1)
        } else {
            c.scoring_parallelism?.max(1)
        };
        let finish = c.queue_secs?
            + c.fetch_secs?
            + c.estimate_core_secs? / f64::from(par)
            + c.avoid_penalty_secs?;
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

    let (c_off, cnt_off) = measure_next_calls(|| s_off.next(&mut nodes_off, true, now).unwrap());
    let c_off = c_off.unwrap();
    let mut cap = RankPlacementCapture::for_batch(10);
    let (c_on, cnt_on) = measure_next_calls(|| {
        s_on.next_observed(&mut nodes_on, true, now, Some(&mut cap))
            .unwrap()
    });
    let c_on = c_on.unwrap();
    assert_eq!(cnt_off, cnt_on);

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
    assert_eq!(cap.concentrate, Some(false));
    assert_eq!(cap.is_retry, Some(false));
    let views = cap.materialize_candidates();
    let n1 = &views[0];
    let n2 = &views[1];
    assert_eq!(n1.fetch_source, Some(FetchSource::ColdGlobalLocalHalf));
    assert_eq!(n2.fetch_source, Some(FetchSource::ColdGlobal));
    assert_eq!(n1.scoring_parallelism, Some(1));
    assert_eq!(n2.scoring_parallelism, Some(1));
    assert_eq!(
        n1.item_max_parallelism,
        Some(units.min(u32::MAX as usize) as u32)
    );
    assert_eq!(
        n2.item_max_parallelism,
        Some(units.min(u32::MAX as usize) as u32)
    );

    // Non-granted capture cannot be replayed until granted.
    assert_eq!(replay_winner(&cap, false), None);
    cap.outcome = RankFrameOutcome::Granted;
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
    let views = cap.materialize_candidates();
    assert_eq!(views[0].scoring_parallelism, Some(8));
    assert_eq!(views[0].fetch_source, Some(FetchSource::DefaultCold));
    cap.outcome = RankFrameOutcome::Granted;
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
            cancel_requested: false,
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
    let views = cap.materialize_candidates();
    let view_of = |wid: u64| views.iter().find(|c| c.worker_id == wid).unwrap();
    assert_eq!(view_of(1).state, CandidateState::IneligibleDraining);
    assert_eq!(view_of(2).state, CandidateState::IneligibleLocalDisabled);
    assert_eq!(view_of(3).state, CandidateState::IneligibleCapability);
    assert_eq!(view_of(4).state, CandidateState::ExcludedIdleMemory);
    assert_eq!(view_of(5).state, CandidateState::ExcludedCurrentMemory);
    assert_eq!(view_of(6).state, CandidateState::ExcludedNoGap);
    // Unevaluated fields remain explicitly None (never filled with false or 0).
    // Note: gaps() runs for nodes matching `local || n.remote()` whose `Node::gap()` returns Some
    // (active with effective_threads > 0 and open refill window). Thus draining (1, !active())
    // and local_disabled (2, skipped by filter) are absent from `gaps`, while remote active
    // incapable (3), idle-memory-excluded (4), and current-memory-excluded (5) are visited.
    // `effective_threads` is recorded only when evaluated in `gap()` or scoring, so node 2
    // (local_disabled with local=false) stays None while nodes 1,3,4,5,6 record Some(8).
    assert!(view_of(2).effective_threads.is_none());
    for wid in [1, 3, 4, 5, 6] {
        assert_eq!(view_of(wid).effective_threads, Some(8));
    }
    for wid in [1, 2] {
        let v = view_of(wid);
        assert!(v.in_dispatch_pool.is_none());
        assert!(v.has_gap.is_none());
        assert!(v.mem_pressured.is_none());
        assert!(v.demand_memory_mb.is_none());
        assert!(v.avoid.is_none());
        assert!(v.fetch_secs.is_none());
        assert!(v.scoring_parallelism.is_none());
        assert!(v.finish_secs.is_none());
    }
    {
        let v = view_of(3);
        assert_eq!(v.in_dispatch_pool, Some(true));
        assert_eq!(v.has_gap, Some(true));
        assert!(v.mem_pressured.is_none());
        assert!(v.demand_memory_mb.is_none());
        assert!(v.avoid.is_none());
        assert!(v.fetch_secs.is_none());
        assert!(v.scoring_parallelism.is_none());
        assert!(v.finish_secs.is_none());
    }
    assert_eq!(view_of(4).in_dispatch_pool, Some(true));
    assert_eq!(view_of(4).has_gap, Some(true));
    assert!(view_of(4).avoid.is_none());
    assert!(view_of(4).fetch_secs.is_none());
    assert!(view_of(4).scoring_parallelism.is_none());
    assert!(view_of(4).finish_secs.is_none());
    assert_eq!(view_of(5).in_dispatch_pool, Some(true));
    assert_eq!(view_of(5).has_gap, Some(true));
    assert!(view_of(5).avoid.is_none());
    assert!(view_of(6).in_dispatch_pool.is_none());
    assert_eq!(view_of(6).has_gap, Some(false));
    assert!(view_of(6).in_dispatch_pool.is_none());
    assert!(view_of(6).gap_secs.is_none());
    assert!(view_of(6).queue_secs.is_none());
    assert!(cap.unit_core_secs.is_none());
    assert_eq!(replay_winner(&cap, false), None);

    // 2. Empty cluster -> NoEligibleNodes.
    let mut empty = BTreeMap::new();
    let mut cap_empty = RankPlacementCapture::for_batch(30);
    assert!(
        s.next_observed(&mut empty, false, now, Some(&mut cap_empty))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap_empty.outcome, RankFrameOutcome::NoEligibleNodes);
    assert!(cap_empty.unit_core_secs.is_none());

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
    assert!(
        cap_many
            .winner_candidate
            .unwrap()
            .scored
            .scoring_parallelism
            .is_some()
    );
    cap_many.outcome = RankFrameOutcome::Granted;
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
    assert_eq!(cap_bo.is_retry, Some(true));
    assert_eq!(cap_bo.chunk_id, Some(0));
    assert_eq!((cap_bo.range_start, cap_bo.range_end), (Some(0), Some(1)));
    assert_eq!(cap_bo.memory_retry, Some(false));
    assert_eq!(cap_bo.busy_retries, Some(2));
    assert_eq!(cap_bo.avoid_worker, Some(1));
    assert!(cap_bo.concentrate.is_none());
    assert!(cap_bo.unit_core_secs.is_none());

    retry_s.batches.get_mut(&40).unwrap().retries[0].retry_at = now;
    let mut cap_retry = RankPlacementCapture::for_batch(40);
    let c_retry = retry_s
        .next_observed(&mut two, true, now, Some(&mut cap_retry))
        .unwrap()
        .unwrap();
    assert_eq!(c_retry.worker, 2);
    assert_eq!(cap_retry.is_retry, Some(true));
    assert_eq!(cap_retry.busy_retries, Some(2));
    assert_eq!(cap_retry.avoid_worker, Some(1));
    assert_eq!(cap_retry.tile, Some(tile_id));
    let retry_views = cap_retry.materialize_candidates();
    assert_eq!(
        retry_views[0].avoid_penalty_secs.unwrap().to_bits(),
        WINDOW.to_bits()
    );
    assert_eq!(retry_views[0].avoid, Some(true));
    assert_eq!(retry_views[1].avoid, Some(false));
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
        cap.chunk_id = Some(i);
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
    let views = cap.materialize_candidates();
    let fsrc = |wid: u64| {
        views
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
    let views60 = cap60.materialize_candidates();
    let st60 = |wid: u64| views60.iter().find(|c| c.worker_id == wid).unwrap().state;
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
    assert!(cap71.concentrate.is_none());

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
    assert_eq!(cap80.concentrate, Some(true));
    let views80 = cap80.materialize_candidates();
    assert_eq!(
        views80[1].state,
        CandidateState::ExcludedSurplusConcentrated
    );
    assert!(views80[1].avoid.is_none());
    assert!(views80[1].fetch_secs.is_none());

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
    let views81 = cap81.materialize_candidates();
    assert_eq!(views81[0].state, CandidateState::Admitted);
    assert_eq!(views81[1].state, CandidateState::Admitted);
    assert!(views81[0].finish_secs.is_none());
    assert!(cap81.unit_core_secs.is_none());
    assert_eq!(replay_winner(&cap81, false), None);
}

#[test]
fn off_vs_on_call_counts_and_short_circuits_are_identical_across_all_scenarios() {
    let now = Instant::now();
    let check_pair = |name: &str,
                      mut s_off: ComputeScheduler,
                      mut s_on: ComputeScheduler,
                      mut nodes_off: BTreeMap<u64, Node>,
                      mut nodes_on: BTreeMap<u64, Node>,
                      target_batch: u64,
                      local: bool| {
        let (out_off, cnt_off) =
            measure_next_calls(|| s_off.next(&mut nodes_off, local, now).unwrap());
        let mut cap = RankPlacementCapture::for_batch(target_batch);
        let (out_on, cnt_on) = measure_next_calls(|| {
            s_on.next_observed(&mut nodes_on, local, now, Some(&mut cap))
                .unwrap()
        });
        assert_eq!(cnt_off, cnt_on, "call-count mismatch in scenario {name}");
        assert_eq!(
            out_off.as_ref().map(|c| (
                c.worker,
                c.batch,
                c.end,
                c.estimate.to_bits(),
                c.finish.to_bits()
            )),
            out_on.as_ref().map(|c| (
                c.worker,
                c.batch,
                c.end,
                c.estimate.to_bits(),
                c.finish.to_bits()
            )),
            "choice mismatch in scenario {name}"
        );
        let winner_worker = out_on.as_ref().map(|c| c.worker);
        if let (Some(c_off), Some(c_on)) = (out_off, out_on) {
            let w_off = c_off.worker;
            let w_on = c_on.worker;
            let a_off = s_off.charge(c_off, &nodes_off[&w_off], 1, 100, now);
            let a_on = s_on.charge(c_on, &nodes_on[&w_on], 1, 100, now);
            assert_eq!(a_off.load.threads, a_on.load.threads, "{name}");
            assert_eq!(a_off.requested_mb, a_on.requested_mb, "{name}");
            assert_eq!(a_off.load.occupancy, a_on.load.occupancy, "{name}");
        }
        let delta = serde_json::json!({
            "gap": cnt_on.gap as i64 - cnt_off.gap as i64,
            "usable": cnt_on.usable as i64 - cnt_off.usable as i64,
            "pinned_check": cnt_on.pinned_check as i64 - cnt_off.pinned_check as i64,
            "capable": cnt_on.capable as i64 - cnt_off.capable as i64,
            "idle_fits": cnt_on.idle_fits as i64 - cnt_off.idle_fits as i64,
            "now_fits": cnt_on.now_fits as i64 - cnt_off.now_fits as i64,
            "rejected": cnt_on.rejected as i64 - cnt_off.rejected as i64,
            "starving_check": cnt_on.starving_check as i64 - cnt_off.starving_check as i64,
            "can_admit": cnt_on.can_admit as i64 - cnt_off.can_admit as i64,
            "in_dispatch_pool": cnt_on.in_dispatch_pool as i64 - cnt_off.in_dispatch_pool as i64,
            "memory_retry_score": cnt_on.memory_retry_score as i64 - cnt_off.memory_retry_score as i64,
            "idle_feasible_find": cnt_on.idle_feasible_find as i64 - cnt_off.idle_feasible_find as i64,
            "any_budget_elem_cmp": cnt_on.any_budget_elem_cmp as i64 - cnt_off.any_budget_elem_cmp as i64,
            "find_budget_elem_cmp": cnt_on.find_budget_elem_cmp as i64 - cnt_off.find_budget_elem_cmp as i64,
            "fetch_secs": cnt_on.fetch_secs as i64 - cnt_off.fetch_secs as i64,
            "avoid_check": cnt_on.avoid_check as i64 - cnt_off.avoid_check as i64,
            "matrices_get": cnt_on.matrices_get as i64 - cnt_off.matrices_get as i64,
            "effective_threads": cnt_on.effective_threads as i64 - cnt_off.effective_threads as i64,
            "remote": cnt_on.remote as i64 - cnt_off.remote as i64,
            "idle_mem_cmp": cnt_on.idle_mem_cmp as i64 - cnt_off.idle_mem_cmp as i64,
            "idle_slot_cmp": cnt_on.idle_slot_cmp as i64 - cnt_off.idle_slot_cmp as i64,
            "idle_scratch_cmp": cnt_on.idle_scratch_cmp as i64 - cnt_off.idle_scratch_cmp as i64,
            "current_mem_cmp": cnt_on.current_mem_cmp as i64 - cnt_off.current_mem_cmp as i64,
            "current_slot_cmp": cnt_on.current_slot_cmp as i64 - cnt_off.current_slot_cmp as i64,
            "current_scratch_cmp": cnt_on.current_scratch_cmp as i64 - cnt_off.current_scratch_cmp as i64,
            "tile_units": cnt_on.tile_units as i64 - cnt_off.tile_units as i64,
            "plan_tile": cnt_on.plan_tile as i64 - cnt_off.plan_tile as i64,
            "tile_identity": cnt_on.tile_identity as i64 - cnt_off.tile_identity as i64,
            "outside_lock_tile_units": cnt_on.outside_lock_tile_units as i64 - cnt_off.outside_lock_tile_units as i64,
            "outside_lock_plan_tile": cnt_on.outside_lock_plan_tile as i64 - cnt_off.outside_lock_plan_tile as i64,
            "outside_lock_tile_identity": cnt_on.outside_lock_tile_identity as i64 - cnt_off.outside_lock_tile_identity as i64,
        });
        println!(
            "CALL_COUNTS_SCENARIO:{}",
            serde_json::json!({
                "scenario": name,
                "off": cnt_off,
                "on": cnt_on,
                "delta": delta,
                "winner_worker": winner_worker,
                "outcome": cap.outcome,
                "recorded_nodes": cap.recorded_nodes,
                "truncated_nodes": cap.truncated_nodes,
                "total_nodes": cap.total_nodes,
                "winner_detail_worker": cap.winner_candidate.map(|w| w.worker_id),
            })
        );
        (cap, cnt_on)
    };

    // 1. Original 2-node idle eligible no-surplus counterexample (demand.memory_mb = 37, matching QA 522 Case 1).
    let input = ordered_corr_input(3, 16);
    let make_b1 = || {
        let mut b = corr_batch(1, 101, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        b
    };
    let mut s1_off = ComputeScheduler::default();
    let mut s1_on = ComputeScheduler::default();
    s1_off.submit(make_b1(), TaskPriority::Normal);
    s1_on.submit(make_b1(), TaskPriority::Normal);
    let two = || {
        BTreeMap::from([
            (1, make_node(1, WorkerKind::Local, 4, 8192, true)),
            (2, make_node(2, WorkerKind::Remote, 16, 8192, true)),
        ])
    };
    let (cap1, cnt1) = check_pair(
        "two_idle_no_surplus",
        s1_off,
        s1_on,
        two(),
        two(),
        101,
        true,
    );
    assert_eq!(cap1.recorded_nodes, 2);
    assert_eq!(cap1.truncated_nodes, 0);
    // Exact OFF/ON parity with unmodified 6329b6c4 and 522fd4a4 baselines (25 counters).
    assert_eq!(cnt1.idle_fits, 5);
    assert_eq!(cnt1.idle_mem_cmp, 5);
    assert_eq!(cnt1.idle_slot_cmp, 5);
    assert_eq!(cnt1.now_fits, 3);
    assert_eq!(cnt1.current_mem_cmp, 3);
    assert_eq!(cnt1.current_slot_cmp, 3);
    assert_eq!(cnt1.can_admit, 2);
    assert_eq!(cnt1.rejected, 2);
    assert_eq!(cnt1.gap, 2);
    assert_eq!(cnt1.effective_threads, 4);
    assert_eq!(cnt1.remote, 2);
    assert_eq!(cnt1.any_budget_elem_cmp, 3);
    assert_eq!(cnt1.find_budget_elem_cmp, 1);

    // 2. Short-circuit paths (draining, local_disabled, !idle_fits, !now_fits, rejected, surplus concentrate).
    let short_nodes = || {
        let mut draining = make_node(1, WorkerKind::Remote, 8, 8192, true);
        draining.state = WorkerState::Draining;
        let local_off = make_node(2, WorkerKind::Local, 4, 8192, true);
        let idle_fail = make_node(3, WorkerKind::Remote, 8, 1, true);
        let mut now_fail = make_node(4, WorkerKind::Remote, 8, 8192, true);
        now_fail.telemetry.memory_used_mb = 8190;
        let rej = make_node(5, WorkerKind::Remote, 8, 8192, true);
        let retained = make_node(6, WorkerKind::Remote, 8, 8192, true);
        let surplus = make_node(7, WorkerKind::Remote, 16, 8192, true);
        BTreeMap::from([
            (1, draining),
            (2, local_off),
            (3, idle_fail),
            (4, now_fail),
            (5, rej),
            (6, retained),
            (7, surplus),
        ])
    };
    let make_s2 = || {
        let mut s = ComputeScheduler::default();
        s.surplus.insert(7);
        let mut b = corr_batch(2, 102, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 16,
            ..Default::default()
        });
        b.retries.push(Chunk {
            chunk_id: 0,
            range: 0..1,
            estimate: 10.,
            retry_at: now,
            memory_retry: false,
            min_memory_mb: 0,
            min_scratch_bytes: 0,
            busy_retries: 1,
            rejected: HashMap::from([(
                (5, false),
                Rejection {
                    session: "secret-session-5".into(),
                    available: u64::MAX,
                    until: now + Duration::from_secs(60),
                    reason: BlockedReason::Memory,
                },
            )]),
            avoid: None,
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap2, cnt2) = check_pair(
        "short_circuits_and_concentrate",
        make_s2(),
        make_s2(),
        short_nodes(),
        short_nodes(),
        102,
        false,
    );
    assert_eq!(cnt2.remote, 14);
    let v2 = cap2.materialize_candidates();
    let v2_of = |wid: u64| v2.iter().find(|c| c.worker_id == wid).unwrap();
    assert_eq!(v2_of(1).state, CandidateState::IneligibleDraining);
    assert_eq!(v2_of(2).state, CandidateState::IneligibleLocalDisabled);
    assert!(v2_of(2).effective_threads.is_none());
    assert_eq!(v2_of(3).state, CandidateState::ExcludedIdleMemory);
    assert_eq!(v2_of(4).state, CandidateState::ExcludedCurrentMemory);
    assert_eq!(v2_of(5).state, CandidateState::ExcludedRejectedMemory);
    assert_eq!(v2_of(6).state, CandidateState::Scored);
    assert_eq!(v2_of(7).state, CandidateState::ExcludedSurplusConcentrated);
    assert!(v2_of(7).avoid.is_none());
    assert!(v2_of(7).fetch_secs.is_none());

    // 3. Memory retry path.
    let mem_nodes = || {
        let mut pressured = make_node(1, WorkerKind::Remote, 8, 8192, true);
        pressured.telemetry.memory_pressure = true;
        let clean = make_node(2, WorkerKind::Remote, 8, 8192, true);
        BTreeMap::from([(1, pressured), (2, clean)])
    };
    let make_s3 = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(3, 103, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        b.retries.push(Chunk {
            chunk_id: 0,
            range: 0..1,
            estimate: 10.,
            retry_at: now,
            memory_retry: true,
            min_memory_mb: 0,
            min_scratch_bytes: 0,
            busy_retries: 1,
            rejected: HashMap::new(),
            avoid: None,
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap3, cnt3) = check_pair(
        "memory_retry",
        make_s3(),
        make_s3(),
        mem_nodes(),
        mem_nodes(),
        103,
        true,
    );
    assert_eq!(cnt3.idle_mem_cmp, 5);
    assert_eq!(cnt3.idle_slot_cmp, 5);
    assert_eq!(cnt3.current_mem_cmp, 3);
    assert_eq!(cnt3.current_slot_cmp, 3);
    assert_eq!(cnt3.effective_threads, 3);
    assert_eq!(cnt3.remote, 1);
    assert_eq!(cnt3.memory_retry_score, 4);
    let v3 = cap3.materialize_candidates();
    assert_eq!(v3[0].state, CandidateState::ExcludedMemoryRetry);
    assert!(v3[0].finish_secs.is_none());
    assert_eq!(v3[1].state, CandidateState::Scored);

    // 4a. > 32 nodes truncated (35 all-idle scored, winner at #35 via non-ordered full parallelism).
    let single_input = Arc::new(Input::new(corr_req(4), None).unwrap());
    let many_scored = || {
        let mut m = BTreeMap::new();
        for id in 1..=35u64 {
            let mut n = make_node(id, WorkerKind::Remote, 8, 8192, true);
            if id == 35 {
                n.telemetry.effective_threads = 32;
                n.hello.compute_threads = 32;
                n.hello.cpu_cores = 32;
            }
            m.insert(id, n);
        }
        m
    };
    let make_s4 = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(4, 104, single_input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (mut cap4, cnt4) = check_pair(
        "truncate_35_all_scored_winner_35",
        make_s4(),
        make_s4(),
        many_scored(),
        many_scored(),
        104,
        true,
    );
    assert_eq!(cnt4.idle_fits, 71);
    assert_eq!(cnt4.idle_mem_cmp, 71);
    assert_eq!(cnt4.idle_slot_cmp, 71);
    assert_eq!(cnt4.now_fits, 36);
    assert_eq!(cnt4.current_mem_cmp, 36);
    assert_eq!(cnt4.current_slot_cmp, 36);
    assert_eq!(cnt4.effective_threads, 70);
    assert_eq!(cnt4.remote, 35);
    assert_eq!(cnt4.any_budget_elem_cmp, 630);
    assert_eq!(cnt4.find_budget_elem_cmp, 36);
    assert_eq!(cap4.total_nodes, 35);
    assert_eq!(usize::from(cap4.recorded_nodes), MAX_RANK_CANDIDATES);
    assert_eq!(cap4.truncated_nodes, 3);
    let w4 = cap4.winner_candidate.unwrap();
    assert_eq!(w4.worker_id, 35);
    assert_eq!(w4.effective_threads, 32);
    assert_eq!(w4.kind, WorkerKind::Remote);
    cap4.outcome = RankFrameOutcome::Granted;
    assert_eq!(replay_winner(&cap4, false), None);

    // 4b. > 32 nodes pinned to winner #35 (QA 522 Case 8).
    let make_s4b = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(40, 140, single_input.clone());
        b.pinned_worker = Some(35);
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap4b, cnt4b) = check_pair(
        "truncate_35_pinned_winner_35",
        make_s4b(),
        make_s4b(),
        many_scored(),
        many_scored(),
        140,
        true,
    );
    assert_eq!(cnt4b.effective_threads, 36);
    assert_eq!(cnt4b.remote, 1);
    assert_eq!(cnt4b.idle_mem_cmp, 3);
    assert_eq!(cnt4b.idle_slot_cmp, 3);
    assert_eq!(cnt4b.current_mem_cmp, 2);
    assert_eq!(cnt4b.current_slot_cmp, 2);
    assert_eq!(cap4b.winner_candidate.unwrap().worker_id, 35);

    // 4c. Idle memory rejection short-circuit (QA 522 Case 17).
    let idle_mem_nodes = || {
        BTreeMap::from([
            (1, make_node(1, WorkerKind::Local, 4, 8192, true)),
            (2, make_node(2, WorkerKind::Remote, 16, 16, true)),
        ])
    };
    let make_s4c = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(17, 117, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (_, cnt4c) = check_pair(
        "reject_idle_mem_short_circuit",
        make_s4c(),
        make_s4c(),
        idle_mem_nodes(),
        idle_mem_nodes(),
        117,
        true,
    );
    assert_eq!(cnt4c.idle_mem_cmp, 4);
    assert_eq!(cnt4c.idle_slot_cmp, 3);
    assert_eq!(cnt4c.current_mem_cmp, 2);
    assert_eq!(cnt4c.current_slot_cmp, 2);
    assert_eq!(cnt4c.effective_threads, 3);
    assert_eq!(cnt4c.remote, 1);

    // 4d. Current memory rejection short-circuit (QA 522 Case 18).
    let current_mem_nodes = || {
        let mut n2 = make_node(2, WorkerKind::Remote, 16, 8192, true);
        n2.telemetry.memory_used_mb = 8170;
        BTreeMap::from([(1, make_node(1, WorkerKind::Local, 4, 8192, true)), (2, n2)])
    };
    let make_s4d = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(18, 118, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (_, cnt4d) = check_pair(
        "reject_current_mem_short_circuit",
        make_s4d(),
        make_s4d(),
        current_mem_nodes(),
        current_mem_nodes(),
        118,
        true,
    );
    assert_eq!(cnt4d.idle_mem_cmp, 5);
    assert_eq!(cnt4d.idle_slot_cmp, 5);
    assert_eq!(cnt4d.current_mem_cmp, 3);
    assert_eq!(cnt4d.current_slot_cmp, 2);
    assert_eq!(cnt4d.effective_threads, 3);
    assert_eq!(cnt4d.remote, 1);

    // 4e. Idle slot rejection short-circuit.
    let idle_slot_nodes = || {
        let mut n1 = make_node(1, WorkerKind::Remote, 8, 8192, true);
        n1.hello.combine_slots = 2;
        let n2 = make_node(2, WorkerKind::Remote, 8, 8192, true);
        BTreeMap::from([(1, n1), (2, n2)])
    };
    let make_s4e = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(19, 119, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            combine_slots: 2,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap4e, cnt4e) = check_pair(
        "reject_idle_slot",
        make_s4e(),
        make_s4e(),
        idle_slot_nodes(),
        idle_slot_nodes(),
        119,
        true,
    );
    assert_eq!(
        cap4e
            .materialize_candidates()
            .iter()
            .find(|c| c.worker_id == 2)
            .unwrap()
            .state,
        CandidateState::ExcludedIdleSlot
    );
    assert_eq!(cnt4e.idle_scratch_cmp, 0);
    assert_eq!(cnt4e.current_scratch_cmp, 0);

    // 4f. Current slot rejection short-circuit.
    let cur_slot_nodes = || {
        let n1 = make_node(1, WorkerKind::Remote, 8, 8192, true);
        let mut n2 = make_node(2, WorkerKind::Remote, 8, 8192, true);
        n2.telemetry.combine_slots_used = 1;
        BTreeMap::from([(1, n1), (2, n2)])
    };
    let make_s4f = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(20, 120, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            combine_slots: 1,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap4f, cnt4f) = check_pair(
        "reject_current_slot",
        make_s4f(),
        make_s4f(),
        cur_slot_nodes(),
        cur_slot_nodes(),
        120,
        true,
    );
    assert_eq!(
        cap4f
            .materialize_candidates()
            .iter()
            .find(|c| c.worker_id == 2)
            .unwrap()
            .state,
        CandidateState::ExcludedCurrentSlot
    );
    assert_eq!(cnt4f.idle_scratch_cmp, 0);
    assert_eq!(cnt4f.current_scratch_cmp, 0);

    // 4g. Idle scratch rejection short-circuit.
    let idle_scratch_nodes = || {
        let mut n1 = make_node(1, WorkerKind::Remote, 8, 8192, true);
        n1.hello.scratch_total_bytes = 10_000;
        n1.telemetry.scratch_total_bytes = 10_000;
        n1.telemetry.scratch_available_bytes = 10_000;
        let mut n2 = make_node(2, WorkerKind::Remote, 8, 8192, true);
        n2.hello.scratch_total_bytes = 100;
        n2.telemetry.scratch_total_bytes = 100;
        n2.telemetry.scratch_available_bytes = 100;
        BTreeMap::from([(1, n1), (2, n2)])
    };
    let make_s4g = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(21, 121, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            scratch_bytes: 1000,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap4g, cnt4g) = check_pair(
        "reject_idle_scratch",
        make_s4g(),
        make_s4g(),
        idle_scratch_nodes(),
        idle_scratch_nodes(),
        121,
        true,
    );
    assert_eq!(
        cap4g
            .materialize_candidates()
            .iter()
            .find(|c| c.worker_id == 2)
            .unwrap()
            .state,
        CandidateState::ExcludedIdleScratch
    );
    assert!(cnt4g.idle_scratch_cmp > 0);
    assert!(cnt4g.current_scratch_cmp > 0);

    // 4h. Current scratch rejection short-circuit.
    let cur_scratch_nodes = || {
        let mut n1 = make_node(1, WorkerKind::Remote, 8, 8192, true);
        n1.hello.scratch_total_bytes = 10_000;
        n1.telemetry.scratch_total_bytes = 10_000;
        n1.telemetry.scratch_available_bytes = 10_000;
        let mut n2 = make_node(2, WorkerKind::Remote, 8, 8192, true);
        n2.hello.scratch_total_bytes = 10_000;
        n2.telemetry.scratch_total_bytes = 10_000;
        n2.telemetry.scratch_available_bytes = 500;
        n2.telemetry.scratch_written_bytes = 9500;
        BTreeMap::from([(1, n1), (2, n2)])
    };
    let make_s4h = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(22, 122, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            scratch_bytes: 1000,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap4h, cnt4h) = check_pair(
        "reject_current_scratch",
        make_s4h(),
        make_s4h(),
        cur_scratch_nodes(),
        cur_scratch_nodes(),
        122,
        true,
    );
    assert_eq!(
        cap4h
            .materialize_candidates()
            .iter()
            .find(|c| c.worker_id == 2)
            .unwrap()
            .state,
        CandidateState::ExcludedCurrentScratch
    );
    assert!(cnt4h.idle_scratch_cmp > 0);
    assert!(cnt4h.current_scratch_cmp > 0);

    // 4i. Scratch unknown short-circuit (!scratch_known).
    let scratch_unknown_nodes = || {
        let mut n1 = make_node(1, WorkerKind::Remote, 8, 8192, true);
        n1.hello.scratch_total_bytes = 10_000;
        n1.telemetry.scratch_total_bytes = 10_000;
        n1.telemetry.scratch_available_bytes = 10_000;
        let mut n2 = make_node(2, WorkerKind::Remote, 8, 8192, true);
        n2.telemetry.scratch_probe_ok = false;
        BTreeMap::from([(1, n1), (2, n2)])
    };
    let make_s4i = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(23, 123, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            scratch_bytes: 1000,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap4i, _) = check_pair(
        "reject_scratch_unknown",
        make_s4i(),
        make_s4i(),
        scratch_unknown_nodes(),
        scratch_unknown_nodes(),
        123,
        true,
    );
    assert_eq!(
        cap4i
            .materialize_candidates()
            .iter()
            .find(|c| c.worker_id == 2)
            .unwrap()
            .state,
        CandidateState::ExcludedCurrentScratch
    );

    // 4j. Zero memory short-circuit (demand.memory_mb == 0 skips current_mem_cmp).
    let make_s4j = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(24, 124, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 0,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (_, cnt4j) = check_pair(
        "zero_memory_short_circuit",
        make_s4j(),
        make_s4j(),
        two(),
        two(),
        124,
        true,
    );
    assert_eq!(cnt4j.current_mem_cmp, 0);

    // 5. Exact tie-break (worker_id 2 < 5).
    let tie_nodes = || {
        BTreeMap::from([
            (5, make_node(5, WorkerKind::Remote, 8, 8192, true)),
            (2, make_node(2, WorkerKind::Remote, 8, 8192, true)),
        ])
    };
    let make_s5 = || {
        let mut s = ComputeScheduler::default();
        s.submit(corr_batch(5, 105, input.clone()), TaskPriority::Normal);
        s
    };
    let (mut cap5, _) = check_pair(
        "tie_break_strict_lt",
        make_s5(),
        make_s5(),
        tie_nodes(),
        tie_nodes(),
        105,
        true,
    );
    cap5.outcome = RankFrameOutcome::Granted;
    assert_eq!(replay_winner(&cap5, false), Some(2));

    // 6. Failed screening (all nodes excluded).
    let fail_nodes = || {
        let mut n1 = make_node(1, WorkerKind::Remote, 8, 8192, true);
        n1.telemetry.memory_used_mb = 8190;
        let n2 = make_node(2, WorkerKind::Remote, 8, 1, true);
        BTreeMap::from([(1, n1), (2, n2)])
    };
    let make_s6 = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(6, 106, input.clone());
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 16,
            ..Default::default()
        });
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (cap6, cnt6) = check_pair(
        "failed_screening_no_candidate",
        make_s6(),
        make_s6(),
        fail_nodes(),
        fail_nodes(),
        106,
        true,
    );
    assert_eq!(cap6.outcome, RankFrameOutcome::NoCandidate);
    assert!(cap6.tile.is_none());
    assert_eq!(cnt6.tile_units, 0);
    assert_eq!(cnt6.plan_tile, 3);
    assert_eq!(cnt6.tile_identity, 0);
    assert_eq!(cnt6.outside_lock_tile_units, 0);
    assert_eq!(cnt6.outside_lock_plan_tile, 0);
    assert_eq!(cnt6.outside_lock_tile_identity, 0);
    assert_eq!(replay_winner(&cap6, false), None);

    // 7. Shrink retry (QA 538 extended.tsv line 17: units=3, plan_tile=7, identity=0).
    let make_shrink_retry = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(7, 107, input.clone());
        assert!(b.shrink_matrix(0, false));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        b.retries.push(Chunk {
            chunk_id: 0,
            range: 0..1,
            estimate: 10.,
            retry_at: now,
            memory_retry: false,
            min_memory_mb: 0,
            min_scratch_bytes: 0,
            busy_retries: 2,
            rejected: HashMap::new(),
            avoid: Some(1),
        });
        b.cursor = 2;
        s.submit(b, TaskPriority::Normal);
        s
    };
    let expected_tile = {
        let mut b_ref = corr_batch(7, 107, input.clone());
        assert!(b_ref.shrink_matrix(0, false));
        b_ref.matrices[&0].tile().identity()
    };
    let (cap7, cnt7) = check_pair(
        "shrink_retry",
        make_shrink_retry(),
        make_shrink_retry(),
        two(),
        two(),
        107,
        true,
    );
    assert_eq!(cnt7.tile_units, 3);
    assert_eq!(cnt7.plan_tile, 7);
    assert_eq!(cnt7.tile_identity, 0);
    assert_eq!(cnt7.outside_lock_tile_units, 0);
    assert_eq!(cnt7.outside_lock_plan_tile, 0);
    assert_eq!(cnt7.outside_lock_tile_identity, 0);
    assert_eq!(cap7.tile, Some(expected_tile));

    // 8. Shrink retry with 35 nodes truncated (ordered range len 1 -> tie at parallel=1, strict < picks worker 2).
    let shrink35_input = ordered_corr_input(3, 32);
    let expected_tile_35 = {
        let mut b_ref = corr_batch(8, 108, shrink35_input.clone());
        assert!(b_ref.shrink_matrix(0, false));
        b_ref.matrices[&0].tile().identity()
    };
    let make_shrink_35 = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(8, 108, shrink35_input.clone());
        assert!(b.shrink_matrix(0, false));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        b.retries.push(Chunk {
            chunk_id: 0,
            range: 0..1,
            estimate: 10.,
            retry_at: now,
            memory_retry: false,
            min_memory_mb: 0,
            min_scratch_bytes: 0,
            busy_retries: 2,
            rejected: HashMap::new(),
            avoid: Some(1),
        });
        b.cursor = 2;
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (mut cap8, cnt8) = check_pair(
        "shrink_retry_35_truncated_winner_outside_cap",
        make_shrink_35(),
        make_shrink_35(),
        many_scored(),
        many_scored(),
        108,
        true,
    );
    assert_eq!(cnt8.tile_units, 36);
    assert_eq!(cnt8.plan_tile, 73);
    assert_eq!(cnt8.tile_identity, 0);
    assert_eq!(cnt8.outside_lock_tile_units, 0);
    assert_eq!(cnt8.outside_lock_plan_tile, 0);
    assert_eq!(cnt8.outside_lock_tile_identity, 0);
    assert_eq!(cap8.tile, Some(expected_tile_35));
    assert_eq!(cap8.truncated_nodes, 3);
    assert_eq!(cap8.winner_candidate.unwrap().worker_id, 2);
    cap8.outcome = RankFrameOutcome::Granted;
    assert_eq!(replay_winner(&cap8, false), None);

    // 9. Shrink retry with 35 nodes truncated & winner truly outside 32 cap (worker 35 via non-ordered single_input).
    let expected_tile_35_w35 = {
        let mut b_ref = corr_batch(9, 109, single_input.clone());
        assert!(b_ref.shrink_matrix(0, false));
        b_ref.matrices[&0].tile().identity()
    };
    let make_shrink_35_w35 = || {
        let mut s = ComputeScheduler::default();
        let mut b = corr_batch(9, 109, single_input.clone());
        assert!(b.shrink_matrix(0, false));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 37,
            ..Default::default()
        });
        b.retries.push(Chunk {
            chunk_id: 0,
            range: 0..1,
            estimate: 10.,
            retry_at: now,
            memory_retry: false,
            min_memory_mb: 0,
            min_scratch_bytes: 0,
            busy_retries: 2,
            rejected: HashMap::new(),
            avoid: Some(1),
        });
        b.cursor = 1;
        s.submit(b, TaskPriority::Normal);
        s
    };
    let (mut cap9, cnt9) = check_pair(
        "shrink_retry_35_single_input_winner_35",
        make_shrink_35_w35(),
        make_shrink_35_w35(),
        many_scored(),
        many_scored(),
        109,
        true,
    );
    assert_eq!(cnt9.tile_identity, 0);
    assert_eq!(cnt9.outside_lock_tile_units, 0);
    assert_eq!(cnt9.outside_lock_plan_tile, 0);
    assert_eq!(cnt9.outside_lock_tile_identity, 0);
    assert_eq!(cap9.tile, Some(expected_tile_35_w35));
    assert_eq!(cap9.truncated_nodes, 3);
    assert_eq!(cap9.winner_candidate.unwrap().worker_id, 35);
    cap9.outcome = RankFrameOutcome::Granted;
    assert_eq!(replay_winner(&cap9, false), None);
}

#[test]
fn backoff_binds_unique_retry_marks_ambiguous_unknown_and_distinguishes_watermark_and_no_ready() {
    let now = Instant::now();
    let input = ordered_corr_input(2, 16);
    let nodes = || BTreeMap::from([(1, make_node(1, WorkerKind::Remote, 8, 8192, true))]);

    let run = |b_fn: fn(Instant, Arc<Input>) -> ComputeBatch| {
        let mut s_off = ComputeScheduler::default();
        let mut s_on = ComputeScheduler::default();
        let b_off = b_fn(now, input.clone());
        let bid = b_off.batch_id;
        let b_on = b_fn(now, input.clone());
        s_off.submit(b_off, TaskPriority::Normal);
        s_on.submit(b_on, TaskPriority::Normal);
        let (o_off, c_off) = measure_next_calls(|| s_off.next(&mut nodes(), true, now).unwrap());
        let mut cap = RankPlacementCapture::for_batch(bid);
        let (o_on, c_on) = measure_next_calls(|| {
            s_on.next_observed(&mut nodes(), true, now, Some(&mut cap))
                .unwrap()
        });
        assert_eq!(c_off, c_on);
        assert_eq!(o_off.is_some(), o_on.is_some());
        cap
    };

    // 1. Single pending retry in backoff (chunk 0, busy_retries = 2, avoid = 1).
    let cap_single = run(|now, input| {
        let mut b = corr_batch(1, 201, input);
        b.cursor = 2;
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
        b
    });
    assert_eq!(cap_single.outcome, RankFrameOutcome::Backoff);
    assert_eq!(cap_single.is_retry, Some(true));
    assert_eq!(cap_single.chunk_id, Some(0));
    assert_eq!(
        (cap_single.range_start, cap_single.range_end),
        (Some(0), Some(1))
    );
    assert_eq!(cap_single.memory_retry, Some(false));
    assert_eq!(cap_single.busy_retries, Some(2));
    assert_eq!(cap_single.avoid_worker, Some(1));

    // 2. Two pending retries in backoff -> ambiguous, leave identity explicitly None.
    let cap_multi = run(|now, input| {
        let mut b = corr_batch(2, 202, input);
        b.cursor = 2;
        for cid in [0u64, 1u64] {
            b.retries.push(Chunk {
                chunk_id: cid,
                range: cid as usize..cid as usize + 1,
                estimate: 10.,
                retry_at: now + Duration::from_secs(30),
                memory_retry: false,
                min_memory_mb: 0,
                min_scratch_bytes: 0,
                busy_retries: 2,
                rejected: HashMap::new(),
                avoid: Some(1),
            });
        }
        b
    });
    assert_eq!(cap_multi.outcome, RankFrameOutcome::Backoff);
    assert_eq!(cap_multi.is_retry, Some(true));
    assert!(cap_multi.chunk_id.is_none());
    assert!(cap_multi.range_start.is_none());
    assert!(cap_multi.range_end.is_none());
    assert!(cap_multi.memory_retry.is_none());
    assert!(cap_multi.busy_retries.is_none());
    assert!(cap_multi.avoid_worker.is_none());

    // 3. NoReadyItem (cursor == enqueued, retries empty) -> identity None.
    let cap_no_ready = run(|_now, input| {
        let mut b = corr_batch(3, 203, input);
        b.cursor = 2;
        b
    });
    assert_eq!(cap_no_ready.outcome, RankFrameOutcome::NoReadyItem);
    assert_eq!(cap_no_ready.is_retry, Some(false));
    assert!(cap_no_ready.chunk_id.is_none());
    assert!(cap_no_ready.range_start.is_none());
    assert!(cap_no_ready.range_end.is_none());

    // 4. BufferWatermark (cursor < enqueued, streaming, cursor > delivered, buffered_result_bytes >= STREAM_BUFFER_WATERMARK).
    let cap_wm = run(|_now, input| {
        let mut b = corr_batch(4, 204, input);
        b.cursor = 1;
        b.delivered = 0;
        b.streaming = true;
        b.buffered_result_bytes = STREAM_BUFFER_WATERMARK;
        b
    });
    assert_eq!(cap_wm.outcome, RankFrameOutcome::BufferWatermark);
    assert_eq!(cap_wm.is_retry, Some(false));
    assert_eq!(cap_wm.busy_retries, Some(0));
    assert_eq!(cap_wm.chunk_id, Some(1));
    assert_eq!((cap_wm.range_start, cap_wm.range_end), (Some(1), Some(2)));

    // 5. Normal ready new chunk & ready retry controls.
    let cap_ready_new = run(|_now, input| corr_batch(5, 205, input));
    assert_eq!(cap_ready_new.is_retry, Some(false));
    assert_eq!(cap_ready_new.chunk_id, Some(0));
    assert_eq!(
        (cap_ready_new.range_start, cap_ready_new.range_end),
        (Some(0), Some(1))
    );

    let cap_ready_retry = run(|now, input| {
        let mut b = corr_batch(6, 206, input);
        b.cursor = 2;
        b.retries.push(Chunk {
            chunk_id: 1,
            range: 1..2,
            estimate: 10.,
            retry_at: now,
            memory_retry: false,
            min_memory_mb: 0,
            min_scratch_bytes: 0,
            busy_retries: 3,
            rejected: HashMap::new(),
            avoid: Some(2),
        });
        b
    });
    assert_eq!(cap_ready_retry.is_retry, Some(true));
    assert_eq!(cap_ready_retry.chunk_id, Some(1));
    assert_eq!(
        (cap_ready_retry.range_start, cap_ready_retry.range_end),
        (Some(1), Some(2))
    );
    assert_eq!(cap_ready_retry.busy_retries, Some(3));
    assert_eq!(cap_ready_retry.avoid_worker, Some(2));
}

#[test]
fn allocate_preserves_failure_outcomes_and_distinguishes_true_lost_cross_flow() {
    if std::env::var_os("QSUITE_TEST_ALLOC_OBS_CHILD").is_some() {
        let (_dir, c) = cluster();
        let _rx = attach(&c, 2);
        let input = ordered_corr_input(2, 16);

        let submit_batch = |task_id: u64,
                            batch_id: u64,
                            priority: TaskPriority,
                            customize: fn(&mut ComputeBatch)| {
            let mut b = corr_batch(task_id, batch_id, input.clone());
            b.task_id = WorkloadId::FactorSetBuild(task_id as i64);
            customize(&mut b);
            c.scheduler.lock().unwrap().submit(b, priority);
        };

        // 1. Same-flow follower blocked by earlier batch 301 -> SameFlow (NOT LostCrossFlow).
        submit_batch(1, 301, TaskPriority::Normal, |_| {});
        submit_batch(1, 302, TaskPriority::Normal, |_| {});
        assert!(c.allocate(302, None).unwrap().is_none());

        // 2. Pinned to missing worker 999 while batch 301 wins -> NoEligibleNodes (NOT LostCrossFlow).
        submit_batch(2, 303, TaskPriority::Normal, |b| {
            b.pinned_worker = Some(999)
        });
        assert!(c.allocate(303, None).unwrap().is_none());

        // 3. True cross-flow WFQ loss: batch 304 (task 3, service = 50.0) competes and loses to batch 301 (service = 0.0).
        submit_batch(3, 304, TaskPriority::Normal, |_| {});
        {
            let mut sched = c.scheduler.lock().unwrap();
            let flow = sched
                .flows
                .entry(WorkloadId::FactorSetBuild(3).flow_key())
                .or_default();
            flow.ready = true;
            flow.service = 50.0;
        }
        assert!(c.allocate(304, None).unwrap().is_none());

        // 4. Normal success: batch 301 allocated, payload built, dispatched from single Action source.
        let (a301, _rx301, pending301) = c.allocate_observed(301, None).unwrap().unwrap();
        let payload301 = input.slice_observed(a301.chunk.range.clone(), None);
        let action301 = observe::Action::new(&payload301);
        pending301
            .unwrap()
            .emit_dispatched(&a301.session_id, &action301, true);

        // 5. Allocated but dropped without dispatch -> emits not_dispatched (non-granted, null action).
        let (_dir5, c5) = cluster();
        let _rx5 = attach(&c5, 2);
        let mut b305 = corr_batch(4, 305, input.clone());
        b305.task_id = WorkloadId::FactorSetBuild(4);
        c5.scheduler
            .lock()
            .unwrap()
            .submit(b305, TaskPriority::Normal);
        let pending305 = {
            let (a305, _rx305, p305) = c5.allocate_observed(305, None).unwrap().unwrap();
            assert_eq!(a305.batch_id, 305);
            p305.unwrap()
        };
        drop(pending305);

        // Allow detached tail-log thread to flush all 5 emitted events.
        std::thread::sleep(Duration::from_millis(200));
        return;
    }

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cluster::scheduler::tests::observation_tests::rank_corr_observation::allocate_preserves_failure_outcomes_and_distinguishes_true_lost_cross_flow",
            "--nocapture",
        ])
        .env("QSUITE_TEST_ALLOC_OBS_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "60")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");
    let rows: Vec<serde_json::Value> = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v["qsuite_tail"] == 1 && v["data"]["event"] == "rank_placement")
        .map(|v| v["data"]["fields"].clone())
        .collect();
    let by_batch = |bid: u64| {
        rows.iter()
            .find(|r| r["batch_id"] == bid)
            .unwrap_or_else(|| panic!("missing batch {bid} in {rows:?}"))
    };

    let r302 = by_batch(302);
    assert_eq!(r302["outcome"], "same_flow");
    assert_eq!(r302["winning_other_batch_id"], 301);
    assert!(r302["key"].is_null() && r302["winner"].is_null() && r302["identifiable"] == false);

    let r303 = by_batch(303);
    assert_eq!(r303["outcome"], "no_eligible_nodes");
    assert_eq!(r303["winning_other_batch_id"], 301);
    assert!(r303["key"].is_null() && r303["winner"].is_null() && r303["identifiable"] == false);

    let r304 = by_batch(304);
    assert_eq!(r304["outcome"], "lost_cross_flow");
    assert_eq!(r304["winning_other_batch_id"], 301);
    assert!(r304["key"].is_null() && r304["winner"].is_null() && r304["identifiable"] == false);

    let r301 = by_batch(301);
    assert_eq!(r301["outcome"], "granted");
    assert_eq!(r301["action"], "corr_matrix");
    assert!(r301["winning_other_batch_id"].is_null());
    assert_eq!(r301["identifiable"], true);
    assert!(r301["winner"]["details"].is_object());

    let r305 = by_batch(305);
    assert_eq!(r305["outcome"], "not_dispatched");
    assert!(r305["action"].is_null());
    assert!(r305["key"].is_null());
    assert!(r305["winner"].is_null());
    assert_eq!(r305["identifiable"], false);
}

#[test]
fn covers_remaining_scheduler_and_observation_branches() {
    assert_eq!(BlockedReason::Memory.as_str(), "memory");
    assert_eq!(BlockedReason::TemporaryDisk.as_str(), "temporary_disk");
    assert_eq!(BlockedReason::Slot.as_str(), "slot");
    assert_eq!(BlockedReason::Worker.as_str(), "worker");

    let now = Instant::now();
    let input = ordered_corr_input(2, 10);
    let mut nodes = BTreeMap::from([(1, make_node(1, WorkerKind::Remote, 8, 8192, true))]);

    // Paused & HardError (pre-existing).
    let mut s = ComputeScheduler::default();
    let mut b_paused = corr_batch(1, 401, input.clone());
    b_paused.backpressure_paused = true;
    s.submit(b_paused, TaskPriority::Normal);
    let mut cap_p = RankPlacementCapture::for_batch(401);
    assert!(
        s.next_observed(&mut nodes, true, now, Some(&mut cap_p))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap_p.outcome, RankFrameOutcome::Paused);

    let mut s2 = ComputeScheduler::default();
    let mut b_err = corr_batch(2, 402, input.clone());
    b_err.hard_error = Some(ProtoError::Invalid("boom"));
    s2.submit(b_err, TaskPriority::Normal);
    let mut cap_e = RankPlacementCapture::for_batch(402);
    assert!(
        s2.next_observed(&mut nodes, true, now, Some(&mut cap_e))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap_e.outcome, RankFrameOutcome::HardError);

    // MissingSpec on ordered batch with empty specs.
    let empty_input = Arc::new(Input::ordered(ComputeKind::RankCorrelation, vec![], None));
    let mut s3 = ComputeScheduler::default();
    let mut b_ms = corr_batch(3, 403, empty_input);
    b_ms.retries.push(Chunk {
        chunk_id: 0,
        range: 0..1,
        estimate: 1.,
        retry_at: now,
        memory_retry: false,
        min_memory_mb: 0,
        min_scratch_bytes: 0,
        busy_retries: 0,
        rejected: HashMap::new(),
        avoid: None,
    });
    s3.submit(b_ms, TaskPriority::Normal);
    let mut cap_ms = RankPlacementCapture::for_batch(403);
    assert!(
        s3.next_observed(&mut nodes, true, now, Some(&mut cap_ms))
            .unwrap()
            .is_none()
    );
    assert_eq!(cap_ms.outcome, RankFrameOutcome::MissingSpec);

    // IneligiblePinned, ExcludedIdleSlot/Scratch, ExcludedCurrentSlot/Scratch, ExcludedRejectedDisk/Slot/Worker.
    let mut n_slot = make_node(2, WorkerKind::Remote, 8, 8192, true);
    n_slot.hello.combine_slots = 1;
    n_slot.telemetry.scratch_total_bytes = 10_000;
    n_slot.telemetry.scratch_available_bytes = 10_000;
    let mut n_scratch = make_node(3, WorkerKind::Remote, 8, 8192, true);
    n_scratch.hello.combine_slots = 2;
    n_scratch.telemetry.scratch_total_bytes = 100;
    n_scratch.telemetry.scratch_available_bytes = 100;
    let mut n_cur_scratch = make_node(4, WorkerKind::Remote, 8, 8192, true);
    n_cur_scratch.hello.combine_slots = 2;
    n_cur_scratch.telemetry.scratch_total_bytes = 10_000;
    n_cur_scratch.telemetry.scratch_available_bytes = 10_000;
    n_cur_scratch.telemetry.scratch_reserved_bytes = 9_500;
    let mut n_rej_disk = make_node(5, WorkerKind::Remote, 8, 8192, true);
    n_rej_disk.hello.combine_slots = 2;
    n_rej_disk.telemetry.scratch_total_bytes = 10_000;
    n_rej_disk.telemetry.scratch_available_bytes = 10_000;
    let mut n_rej_slot = make_node(6, WorkerKind::Remote, 8, 8192, true);
    n_rej_slot.hello.combine_slots = 2;
    n_rej_slot.telemetry.scratch_total_bytes = 10_000;
    n_rej_slot.telemetry.scratch_available_bytes = 10_000;
    let mut n_rej_worker = make_node(7, WorkerKind::Remote, 8, 8192, true);
    n_rej_worker.hello.combine_slots = 2;
    n_rej_worker.telemetry.scratch_total_bytes = 10_000;
    n_rej_worker.telemetry.scratch_available_bytes = 10_000;
    let mut rich_nodes = BTreeMap::from([
        (2, n_slot),
        (3, n_scratch),
        (4, n_cur_scratch),
        (5, n_rej_disk),
        (6, n_rej_slot),
        (7, n_rej_worker),
    ]);
    let mut s4 = ComputeScheduler::default();
    let mut b_rich = corr_batch(4, 404, input.clone());
    b_rich.explicit_demand = Some(ResourceDemand {
        memory_mb: 16,
        combine_slots: 2,
        scratch_bytes: 1000,
        exact: false,
    });
    b_rich.retries.push(Chunk {
        chunk_id: 0,
        range: 0..1,
        estimate: 10.,
        retry_at: now,
        memory_retry: false,
        min_memory_mb: 0,
        min_scratch_bytes: 0,
        busy_retries: 0,
        rejected: HashMap::from([
            (
                (5, false),
                Rejection {
                    session: "secret-session-5".into(),
                    available: u64::MAX,
                    until: now + Duration::from_secs(60),
                    reason: BlockedReason::TemporaryDisk,
                },
            ),
            (
                (6, false),
                Rejection {
                    session: "secret-session-6".into(),
                    available: u64::MAX,
                    until: now + Duration::from_secs(60),
                    reason: BlockedReason::Slot,
                },
            ),
            (
                (7, false),
                Rejection {
                    session: "secret-session-7".into(),
                    available: u64::MAX,
                    until: now + Duration::from_secs(60),
                    reason: BlockedReason::Worker,
                },
            ),
        ]),
        avoid: None,
    });
    s4.submit(b_rich, TaskPriority::Normal);
    let mut cap_r = RankPlacementCapture::for_batch(404);
    assert!(
        s4.next_observed(&mut rich_nodes, true, now, Some(&mut cap_r))
            .unwrap()
            .is_none()
    );
    let vr = cap_r.materialize_candidates();
    let st = |wid: u64| vr.iter().find(|c| c.worker_id == wid).unwrap().state;
    assert_eq!(st(2), CandidateState::ExcludedIdleSlot);
    assert_eq!(st(3), CandidateState::ExcludedIdleScratch);
    assert_eq!(st(4), CandidateState::ExcludedCurrentScratch);
    assert_eq!(st(5), CandidateState::ExcludedRejectedDisk);
    assert_eq!(st(6), CandidateState::ExcludedRejectedSlot);
    assert_eq!(st(7), CandidateState::ExcludedRejectedWorker);
    assert_eq!(cap_r.blocked_reason, Some("temporary_disk"));

    // IneligiblePinned.
    let mut s5 = ComputeScheduler::default();
    let mut b_pin = corr_batch(5, 405, input.clone());
    b_pin.pinned_worker = Some(999);
    s5.submit(b_pin, TaskPriority::Normal);
    let mut cap_pin = RankPlacementCapture::for_batch(405);
    assert!(
        s5.next_observed(&mut nodes, true, now, Some(&mut cap_pin))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        cap_pin.materialize_candidates()[0].state,
        CandidateState::IneligiblePinned
    );
    assert_eq!(cap_pin.outcome, RankFrameOutcome::NoEligibleNodes);

    // Emit outside lock with tile + blocked_reason + failure signature exercising non-empty path.
    let scan = Scan {
        scope: observe::Scope::task(404, 1),
        batch_id: 404,
        ..Default::default()
    };
    let mut b_tile = corr_batch(6, 406, input);
    assert!(b_tile.shrink_matrix(0, false));
    cap_r.tile = Some(b_tile.matrices[&0].tile().identity());
    cap_r.emit_outside_lock(&scan, None);
    assert_eq!(scan.rank_failed_emitted.load(Ordering::Relaxed), 1);

    // Verify missing-field frame is rejected from replayable denominator.
    let mut cap_missing = RankPlacementCapture::for_batch(407);
    cap_missing.captured = true;
    cap_missing.outcome = RankFrameOutcome::Granted;
    cap_missing.push_node(crate::cluster::observation::NodeScalar {
        worker_id: 1,
        kind: WorkerKind::Local,
        state: CandidateState::EligiblePendingBudget,
    });
    assert_eq!(replay_winner(&cap_missing, false), None);
}

#[tokio::test]
async fn three_frame_pairing_matches_direct_spill_tile_spill_matrix_and_failed_frames() {
    use qsuite_worker_proto::{EvalGruResponse, MasterToWorker, SignedCorrPair};

    if std::env::var_os("QSUITE_TEST_THREE_FRAME_CHILD").is_some() {
        let (_dir, c) = cluster();
        let _setup = backend(&c);
        let mut rx = attach(&c, 1);
        {
            let mut nodes = c.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.hello
                .capabilities
                .compute_kinds
                .push(ComputeKind::RankCorrelation);
            n.hello.memory_limit_mb = 8192;
            n.telemetry.memory_safe_limit_mb = 8192;
            n.telemetry.report_seq = 1;
            n.telemetry.scratch_probe_ok = true;
            n.telemetry.scratch_total_bytes = 100_000_000;
            n.telemetry.scratch_available_bytes = 100_000_000;
        }
        let mut b = ClusterComputeBackend::new(
            c.clone(),
            WorkloadId::FactorEval(1),
            watch::channel(false).1,
            Arc::default(),
        )
        .with_observation_claim(Some((1, 1)));

        async fn serve_one(
            c: Arc<WorkerCluster>,
            rx: &mut mpsc::UnboundedReceiver<Outbound>,
            fail_matrix: bool,
        ) -> bool {
            let (_, WsMessage::Binary(frame)) = rx.recv().await.unwrap() else {
                panic!("expected binary frame");
            };
            let MasterToWorker::Request {
                req_id, payload, ..
            } = MasterToWorker::decode(&frame).unwrap()
            else {
                panic!("expected Request");
            };
            let ComputeRequest::EvalGru(eg) = &payload else {
                panic!("expected EvalGru");
            };
            let (pending, session) = {
                let mut nodes = c.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                (
                    n.pending.remove(&req_id).unwrap(),
                    n.hello.session_id.clone(),
                )
            };
            c.release_lease_by_req(1, &session, req_id);
            let reply = match &eg.task {
                GruEvalTask::CorrPairSpill { left, right } => {
                    let mean = if left.0 == right.0 { 1.0 } else { 0.42 };
                    Ok(ComputeResponse::EvalGru(Box::new(
                        EvalGruResponse::CorrPairs(vec![SignedCorrPair {
                            left_id: left.0,
                            right_id: right.0,
                            mean_rank_corr: Some(mean),
                            overlap_days: 10,
                        }]),
                    )))
                }
                GruEvalTask::CorrMatrix { queries, targets } if !fail_matrix => {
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
                                mean_rank_corr: Some(if left_id == right_id { 1.0 } else { 0.42 }),
                                overlap_days: 10,
                            });
                        }
                    }
                    Ok(ComputeResponse::EvalGru(Box::new(
                        EvalGruResponse::CorrPairs(pairs),
                    )))
                }
                GruEvalTask::CorrMatrix { .. } => {
                    Err(ProtoError::InsufficientMemory("tight for spill".into()).into())
                }
                other => panic!("unexpected task {other:?}"),
            };
            let units = reply.as_ref().map_or(0, |r| match r {
                ComputeResponse::EvalGru(inner) => match inner.as_ref() {
                    EvalGruResponse::CorrPairs(p) => p.len() as u64,
                    _ => 0,
                },
                _ => 0,
            });
            let is_spill = matches!(&eg.task, GruEvalTask::CorrPairSpill { .. });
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
            is_spill
        }

        // 1. Direct CorrPairSpill request.
        let spill_req = ComputeRequest::EvalGru(EvalGruRequest {
            eval: EvalConfig::new("2024-01-02".parse().unwrap()),
            fp: FingerprintConfig::default(),
            task: GruEvalTask::CorrPairSpill {
                left: (1, "[steps]\noutput = 'close'".into()),
                right: (2, "[steps]\noutput = 'open'".into()),
            },
            blobs: Vec::new(),
        });
        let (direct_res, direct_is_spill) = tokio::join!(
            b.compute(spill_req, None),
            serve_one(c.clone(), &mut rx, false)
        );
        assert!(direct_is_spill);
        let ComputeResponse::EvalGru(direct_out) = direct_res.unwrap() else {
            panic!()
        };
        let EvalGruResponse::CorrPairs(direct_pairs) = *direct_out else {
            panic!()
        };
        assert_eq!(direct_pairs.len(), 1);
        assert_eq!(
            direct_pairs[0].mean_rank_corr.unwrap().to_bits(),
            0.42f64.to_bits()
        );

        // 2. Normal CorrMatrix request.
        let (mat_res, mat_is_spill) = tokio::join!(
            b.compute(corr_req(2), None),
            serve_one(c.clone(), &mut rx, false)
        );
        assert!(!mat_is_spill);
        let ComputeResponse::EvalGru(mat_out) = mat_res.unwrap() else {
            panic!()
        };
        let EvalGruResponse::CorrPairs(mat_pairs) = *mat_out else {
            panic!()
        };
        assert_eq!(mat_pairs.len(), 3);
        assert_eq!(
            mat_pairs
                .iter()
                .find(|p| p.left_id == 1 && p.right_id == 2)
                .unwrap()
                .mean_rank_corr
                .unwrap()
                .to_bits(),
            0.42f64.to_bits()
        );

        // 3. Tile-derived spill (worker rejects non-spill CorrMatrix with InsufficientMemory until spill pairs finish).
        let tile_fut = b.compute(corr_req(2), None);
        let serve_tile = async {
            let mut spills = 0usize;
            while spills < 3 {
                if serve_one(c.clone(), &mut rx, true).await {
                    spills += 1;
                }
            }
            spills
        };
        let (tile_res, spill_count) = tokio::join!(tile_fut, serve_tile);
        assert_eq!(spill_count, 3);
        let ComputeResponse::EvalGru(tile_out) = tile_res.unwrap() else {
            panic!()
        };
        let EvalGruResponse::CorrPairs(tile_pairs) = *tile_out else {
            panic!()
        };
        assert_eq!(tile_pairs.len(), 3);
        assert_eq!(
            tile_pairs
                .iter()
                .find(|p| p.left_id == 1 && p.right_id == 2)
                .unwrap()
                .mean_rank_corr
                .unwrap()
                .to_bits(),
            0.42f64.to_bits()
        );

        // 4. Failed unidentifiable RankCorrelation frame (pinned to missing worker 999).
        let mut failed_b = corr_batch(9, 909, ordered_corr_input(1, 4));
        failed_b.pinned_worker = Some(999);
        c.scheduler
            .lock()
            .unwrap()
            .submit(failed_b, TaskPriority::Normal);
        assert!(c.allocate(909, None).unwrap().is_none());

        tokio::time::sleep(Duration::from_millis(200)).await;
        return;
    }

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cluster::scheduler::tests::observation_tests::rank_corr_observation::three_frame_pairing_matches_direct_spill_tile_spill_matrix_and_failed_frames",
            "--nocapture",
        ])
        .env("QSUITE_TEST_THREE_FRAME_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "60")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");

    let events = |name: &str| -> Vec<serde_json::Value> {
        stderr
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .filter(|v| v["qsuite_tail"] == 1 && v["data"]["event"] == name)
            .map(|v| v["data"]["fields"].clone())
            .collect()
    };
    let placements = events("rank_placement");
    let dispatches = events("dispatch");
    let attempts = events("attempt");

    let key4 = |row: &serde_json::Value, action_field: &serde_json::Value| {
        (
            row["key"]["session"].as_str().unwrap().to_owned(),
            row["key"]["req_id"].as_u64().unwrap(),
            "RankCorrelation".to_owned(),
            action_field.as_str().unwrap().to_owned(),
        )
    };
    let mut direct_spill = (0usize, 0usize);
    let mut normal_matrix = (0usize, 0usize);
    let mut tile_spill = (0usize, 0usize);
    let mut failed_unidentifiable = 0usize;

    for p in &placements {
        if p["batch_id"] == 909 {
            failed_unidentifiable += 1;
            assert_eq!(p["outcome"], "no_eligible_nodes");
            assert!(p["action"].is_null());
            assert!(p["key"].is_null());
            assert!(p["attempt_id"].is_null());
            assert!(p["winner"].is_null());
            assert_eq!(p["identifiable"], false);
            assert_eq!(
                replay_winner(&RankPlacementCapture::for_batch(909), false),
                None
            );
            continue;
        }
        if p["outcome"] != "granted" {
            continue;
        }
        assert_eq!(p["identifiable"], true);
        let k = key4(p, &p["action"]);
        let d_matches: Vec<_> = dispatches
            .iter()
            .filter(|d| {
                d["identifiable"] == true
                    && d["request"]["kind"] == "RankCorrelation"
                    && key4(d, &d["request"]["action"]) == k
            })
            .collect();
        let a_matches: Vec<_> = attempts
            .iter()
            .filter(|a| {
                a["identifiable"] == true
                    && a["request"]["kind"] == "RankCorrelation"
                    && key4(a, &a["request"]["action"]) == k
            })
            .collect();
        assert_eq!(d_matches.len(), 1, "dispatch mismatch for {k:?} in {p}");
        assert_eq!(a_matches.len(), 1, "attempt mismatch for {k:?} in {p}");
        let has_tile_spill = p["tile"].is_object() && p["tile"]["spill"] == true;
        if has_tile_spill {
            assert_eq!(p["action"], "corr_pair_spill");
            tile_spill.1 += 1;
            tile_spill.0 += 1;
        } else if p["action"] == "corr_pair_spill" {
            direct_spill.1 += 1;
            direct_spill.0 += 1;
        } else if p["action"] == "corr_matrix" && p["tile"].is_null() {
            normal_matrix.1 += 1;
            normal_matrix.0 += 1;
        }
    }
    assert_eq!(direct_spill, (1, 1), "direct CorrPairSpill 3-frame pairing");
    // Step 2 (normal matrix) + Step 3's initial non-spill CorrMatrix attempt before InsufficientMemory triggers spill.
    assert_eq!(
        normal_matrix,
        (2, 2),
        "normal + pre-spill CorrMatrix 3-frame pairing"
    );
    assert_eq!(tile_spill, (3, 3), "tile-derived spill 3-frame pairing");
    assert_eq!(failed_unidentifiable, 1);
    println!(
        "THREE_FRAME_PAIRING:{}",
        serde_json::json!({
            "direct_spill": {"paired": direct_spill.0, "total": direct_spill.1},
            "normal_matrix": {"paired": normal_matrix.0, "total": normal_matrix.1},
            "tile_spill": {"paired": tile_spill.0, "total": tile_spill.1},
            "failed_unidentifiable": failed_unidentifiable,
        })
    );
}

#[tokio::test]
async fn send_errors_undispatched_and_timeout_retry_preserve_single_source_and_denominators() {
    use qsuite_worker_proto::{EvalGruResponse, MasterToWorker, SignedCorrPair};

    if std::env::var_os("QSUITE_TEST_SEND_ERR_CHILD").is_some() {
        let (_dir, c) = cluster();
        let _setup = backend(&c);
        let rx1 = attach(&c, 1);
        let rx2 = attach(&c, 2);
        {
            let mut nodes = c.nodes.lock().unwrap();
            for wid in [1u64, 2u64] {
                let n = nodes.get_mut(&wid).unwrap();
                n.hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RankCorrelation);
                n.hello.memory_limit_mb = 8192;
                n.telemetry.memory_safe_limit_mb = 8192;
                n.telemetry.report_seq = 1;
                n.telemetry.scratch_probe_ok = true;
                n.telemetry.scratch_total_bytes = 100_000_000;
                n.telemetry.scratch_available_bytes = 100_000_000;
            }
        }
        let d = ClusterComputeBackend::new(
            c.clone(),
            WorkloadId::FactorEval(1),
            watch::channel(false).1,
            Arc::default(),
        )
        .with_observation_claim(Some((1, 1)));

        // 1. tile.request() failure inside Dispatch::send -> send_failed (no dispatch, attempt request=null).
        let scan1 = Arc::new(Scan {
            scope: observe::Scope::task(1, 1),
            batch_id: 951,
            ..Default::default()
        });
        let input1 = ordered_corr_input(1, 16);
        let mut b1 = corr_batch(1, 951, input1.clone());
        b1.scan = Some(scan1.clone());
        assert!(b1.shrink_matrix(0, false));
        c.scheduler.lock().unwrap().submit(b1, TaskPriority::Normal);
        let (mut a1, _r1, p1) = c.allocate_observed(951, None).unwrap().unwrap();
        assert!(a1.tile.is_some());
        // Release the ordered item so tile.request() fails cleanly on missing item.
        input1.release_ordered_item(0);
        let mut t1 = Trace::start(&Some(scan1.clone()), &a1);
        let err = d
            .send_for_test(&input1, &mut a1, t1.as_deref_mut(), p1)
            .unwrap_err();
        assert!(matches!(err, ProtoError::Invalid(_)));
        if let Some(t) = &mut t1 {
            t.status = "send_error";
        }
        drop(t1);
        assert_eq!(scan1.rank_granted_frames.load(Ordering::Relaxed), 0);
        assert_eq!(scan1.rank_failed_frames.load(Ordering::Relaxed), 1);

        // 2. Worker channel closed before enqueue inside Dispatch::send -> not_dispatched.
        let scan2 = Arc::new(Scan {
            scope: observe::Scope::task(1, 1),
            batch_id: 952,
            ..Default::default()
        });
        let input2 = Arc::new(Input::new(corr_req(2), None).unwrap());
        let mut b2 = corr_batch(1, 952, input2.clone());
        b2.scan = Some(scan2.clone());
        b2.pinned_worker = Some(1);
        c.scheduler.lock().unwrap().submit(b2, TaskPriority::Normal);
        let (mut a2, _r2, p2) = c.allocate_observed(952, None).unwrap().unwrap();
        drop(rx1);
        let mut t2 = Trace::start(&Some(scan2.clone()), &a2);
        d.send_for_test(&input2, &mut a2, t2.as_deref_mut(), p2)
            .unwrap();
        drop(t2);
        assert_eq!(scan2.rank_granted_frames.load(Ordering::Relaxed), 0);
        assert_eq!(scan2.rank_failed_frames.load(Ordering::Relaxed), 1);

        // 3. Timeout on worker 1 (or 2) -> #314 cancel_pending -> retry on other worker -> both attempts paired 1:1:1.
        // Use a fresh cluster so prior failed batches 951/952 cannot hold leases or compete.
        drop(rx2);
        let (_dir3, c3) = cluster();
        let _setup3 = backend(&c3);
        let mut rx1_det = attach(&c3, 1);
        let mut rx2_det = attach(&c3, 2);
        {
            let mut nodes = c3.nodes.lock().unwrap();
            for wid in [1u64, 2u64] {
                let n = nodes.get_mut(&wid).unwrap();
                n.hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RankCorrelation);
                n.hello.memory_limit_mb = 8192;
                n.telemetry.memory_safe_limit_mb = 8192;
                n.telemetry.report_seq = 1;
                n.telemetry.scratch_probe_ok = true;
                n.telemetry.scratch_total_bytes = 100_000_000;
                n.telemetry.scratch_available_bytes = 100_000_000;
            }
        }
        let mut d_retry = ClusterComputeBackend::new(
            c3.clone(),
            WorkloadId::FactorEval(1),
            watch::channel(false).1,
            Arc::default(),
        )
        .with_observation_claim(Some((1, 1)));
        d_retry.expire_attempts(1, Duration::from_millis(80));
        // Clean deterministic server: drop timed-out first request, answer all subsequent requests
        // on whichever worker receives them, and count #314 Cancel frames.
        let c_det = c3.clone();
        let (done_tx, mut done_rx) = oneshot::channel::<()>();
        let det_task = tokio::spawn(async move {
            let mut dropped_first = false;
            let mut cancel_seen = 0usize;
            loop {
                let (wid, frame) = tokio::select! {
                    _ = &mut done_rx => break,
                    Some((_, WsMessage::Binary(f))) = rx1_det.recv() => (1u64, f),
                    Some((_, WsMessage::Binary(f))) = rx2_det.recv() => (2u64, f),
                    else => break,
                };
                match MasterToWorker::decode(&frame).unwrap() {
                    MasterToWorker::Cancel { .. } => {
                        cancel_seen += 1;
                    }
                    MasterToWorker::Request {
                        req_id, payload, ..
                    } => {
                        if !dropped_first {
                            dropped_first = true;
                            continue;
                        }
                        let ComputeRequest::EvalGru(eg) = payload else {
                            panic!("expected EvalGru");
                        };
                        let pairs = match eg.task {
                            GruEvalTask::CorrMatrix { queries, targets } => {
                                let mut out = Vec::new();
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
                                        out.push(SignedCorrPair {
                                            left_id,
                                            right_id,
                                            mean_rank_corr: Some(if left_id == right_id {
                                                1.0
                                            } else {
                                                0.5
                                            }),
                                            overlap_days: 10,
                                        });
                                    }
                                }
                                out
                            }
                            GruEvalTask::CorrPairSpill { left, right } => vec![SignedCorrPair {
                                left_id: left.0,
                                right_id: right.0,
                                mean_rank_corr: Some(if left.0 == right.0 { 1.0 } else { 0.5 }),
                                overlap_days: 10,
                            }],
                            other => panic!("unexpected task {other:?}"),
                        };
                        let units = pairs.len() as u64;
                        let (pending, session) = {
                            let mut nodes = c_det.nodes.lock().unwrap();
                            let n = nodes.get_mut(&wid).unwrap();
                            (
                                n.pending.remove(&req_id).unwrap(),
                                n.hello.session_id.clone(),
                            )
                        };
                        c_det.release_lease_by_req(wid, &session, req_id);
                        pending
                            .reply
                            .send((
                                Ok(ComputeResponse::EvalGru(Box::new(
                                    EvalGruResponse::CorrPairs(pairs),
                                ))),
                                ChunkExecStats {
                                    completed_units: units,
                                    compute_core_secs: 0.5,
                                    ..Default::default()
                                },
                            ))
                            .unwrap();
                        c_det.changed();
                    }
                    _ => {}
                }
            }
            cancel_seen
        });
        let res = tokio::time::timeout(Duration::from_secs(10), d_retry.compute(corr_req(2), None))
            .await
            .expect("retry timed out")
            .expect("retry on second worker succeeds");
        assert!(matches!(res, ComputeResponse::EvalGru(_)));
        let _ = done_tx.send(());
        let cancel_seen = det_task.await.unwrap();
        assert!(
            cancel_seen >= 1,
            "expected #314 Cancel frame on timed-out worker"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        return;
    }

    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cluster::scheduler::tests::observation_tests::rank_corr_observation::send_errors_undispatched_and_timeout_retry_preserve_single_source_and_denominators",
            "--nocapture",
        ])
        .env("QSUITE_TEST_SEND_ERR_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "60")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(out.status.success(), "{stderr}");
    let rows: Vec<serde_json::Value> = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v["qsuite_tail"] == 1)
        .collect();
    let events = |name: &str| -> Vec<&serde_json::Value> {
        rows.iter()
            .filter(|r| r["data"]["event"] == name)
            .map(|r| &r["data"]["fields"])
            .collect()
    };
    let placements = events("rank_placement");
    let dispatches = events("dispatch");
    let attempts = events("attempt");

    // 1. Batch 951: tile.request() failure -> send_failed, no dispatch, attempt request=null.
    let p951 = placements
        .iter()
        .find(|p| p["batch_id"] == 951)
        .expect("missing 951 placement");
    assert_eq!(p951["outcome"], "send_failed");
    assert!(p951["action"].is_null());
    assert!(p951["key"].is_null());
    assert_eq!(p951["identifiable"], false);
    assert!(dispatches.iter().all(|d| d["batch_id"] != 951));
    let a951 = attempts
        .iter()
        .find(|a| a["batch_id"] == 951)
        .expect("missing 951 attempt");
    assert_eq!(a951["status"], "send_error");
    assert!(a951["request"].is_null());

    // 2. Batch 952: worker closed before enqueue -> not_dispatched, no dispatch.
    let p952 = placements
        .iter()
        .find(|p| p["batch_id"] == 952)
        .expect("missing 952 placement");
    assert_eq!(p952["outcome"], "not_dispatched");
    assert!(p952["action"].is_null());
    assert!(p952["key"].is_null());
    assert_eq!(p952["identifiable"], false);
    assert!(dispatches.iter().all(|d| d["batch_id"] != 952));

    // 3. Timeout + #314 Cancel + shrink-retry tiles -> all granted placements paired 1:1:1.
    let granted_retry: Vec<_> = placements
        .iter()
        .filter(|p| p["batch_id"] != 951 && p["batch_id"] != 952 && p["outcome"] == "granted")
        .collect();
    assert!(
        granted_retry.len() >= 2,
        "expected initial timeout attempt + retry tile attempts: {placements:?}"
    );
    let key4 = |v: &serde_json::Value, action: &serde_json::Value| {
        (
            v["key"]["session"].as_str().unwrap().to_owned(),
            v["key"]["req_id"].as_u64().unwrap(),
            "RankCorrelation".to_owned(),
            action.as_str().unwrap().to_owned(),
        )
    };
    let mut saw_timeout = false;
    let mut saw_tile_or_retry = false;
    let mut saw_inserted = false;
    for p in granted_retry {
        assert_eq!(p["identifiable"], true);
        assert_eq!(p["action"], "corr_matrix");
        let k = key4(p, &p["action"]);
        let dm: Vec<_> = dispatches
            .iter()
            .filter(|d| {
                d["identifiable"] == true
                    && d["request"]["kind"] == "RankCorrelation"
                    && key4(d, &d["request"]["action"]) == k
            })
            .collect();
        let am: Vec<_> = attempts
            .iter()
            .filter(|a| {
                a["identifiable"] == true
                    && a["request"]["kind"] == "RankCorrelation"
                    && key4(a, &a["request"]["action"]) == k
            })
            .collect();
        assert_eq!(dm.len(), 1);
        assert_eq!(am.len(), 1);
        if am[0]["status"] == "timeout" {
            assert_eq!(am[0]["disposition"], "retry");
            saw_timeout = true;
        }
        if p["is_retry"] == true && p["tile"].is_object() {
            saw_tile_or_retry = true;
        }
        if am[0]["disposition"] == "inserted" {
            assert_eq!(p["is_retry"], true);
            saw_inserted = true;
        }
    }
    assert!(
        saw_timeout && saw_tile_or_retry && saw_inserted,
        "expected timeout + shrunk retry tile + inserted retry"
    );
}

#[test]
fn allocate_observed_double_lock_off_vs_on_zero_delta_and_identical_decision() {
    if let Ok(mode) = std::env::var("QSUITE_TEST_DOUBLE_LOCK_CASE") {
        let (_dir, c) = cluster();
        let count_nodes = if mode == "35" {
            35u64
        } else if mode == "backoff_tiled" {
            1u64
        } else {
            2u64
        };
        let mut rxs = Vec::new();
        for wid in 1..=count_nodes {
            rxs.push(attach(&c, wid));
        }
        {
            let mut nodes = c.nodes.lock().unwrap();
            for wid in 1..=count_nodes {
                let n = nodes.get_mut(&wid).unwrap();
                n.hello.kind = if wid == 1 && count_nodes == 2 {
                    WorkerKind::Local
                } else {
                    WorkerKind::Remote
                };
                n.hello.cpu_cores = if count_nodes == 35 && wid == 35 {
                    32
                } else if count_nodes == 2 && wid == 2 {
                    16
                } else {
                    4
                };
                n.hello.compute_threads = n.hello.cpu_cores;
                n.telemetry.effective_threads = n.hello.cpu_cores;
                n.hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RankCorrelation);
                n.hello.memory_limit_mb = if mode == "failed_shrink" && wid == 2 {
                    1
                } else {
                    8192
                };
                n.telemetry.memory_safe_limit_mb = n.hello.memory_limit_mb;
                if mode == "failed_shrink" && wid == 1 {
                    n.telemetry.memory_used_mb = 8190;
                }
                n.telemetry.report_seq = 1;
                n.telemetry.scratch_probe_ok = true;
            }
        }
        let now = Instant::now();
        let input = if mode == "35" {
            Arc::new(Input::new(corr_req(4), None).unwrap())
        } else if mode == "non_rank" {
            Arc::new(Input::new(seeds(1), None).unwrap())
        } else {
            ordered_corr_input(3, 16)
        };
        let mut b = if mode == "non_rank" {
            let mut nb = batch(1, 501, input);
            nb.task_id = WorkloadId::FactorEval(1);
            nb.scan = Some(Arc::new(Scan {
                scope: observe::Scope::task(1, 1),
                batch_id: 501,
                ..Default::default()
            }));
            nb
        } else {
            corr_batch(1, 501, input)
        };
        if mode == "tile" {
            assert!(b.shrink_matrix(0, false));
        } else if mode == "backoff_tiled" {
            assert!(b.shrink_matrix(0, false));
            b.cursor = 3;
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
        }
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: if mode == "failed_shrink" { 16 } else { 37 },
            ..Default::default()
        });
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
        let (res, cnt) = measure_next_calls(|| c.allocate_observed(501, None).unwrap());
        let mut emit_cnt = NextCallCounts::default();
        let (payload_info, decision) = if let Some((a, _rx, pending)) = res {
            let has_pending = if let Some(p) = pending {
                let dummy = Input::new(corr_req(2), None)
                    .unwrap()
                    .slice_observed(0..1, None);
                let act = observe::Action::new(&dummy);
                let (_, ec) = measure_next_calls(|| {
                    p.emit_dispatched(&a.session_id, &act, true);
                });
                emit_cnt = ec;
                std::thread::sleep(Duration::from_millis(120));
                true
            } else {
                false
            };
            let service_bits = c
                .scheduler
                .lock()
                .unwrap()
                .flows
                .values()
                .next()
                .map_or(0u64, |f| f.service.to_bits());
            (
                has_pending,
                serde_json::json!({
                    "granted": true,
                    "worker": a.worker,
                    "batch": a.batch_id,
                    "threads": a.load.threads,
                    "requested_mb": a.requested_mb,
                    "occupancy": format!("{:?}", a.load.occupancy),
                    "deadline_ms": a.deadline.saturating_duration_since(a.started_at).as_millis() as u64,
                    "lease_mb": a.requested_mb,
                    "service_bits": service_bits,
                    "has_tile": a.tile.is_some(),
                }),
            )
        } else {
            std::thread::sleep(Duration::from_millis(120));
            (false, serde_json::json!({ "granted": false }))
        };
        let out = serde_json::json!({
            "counts": cnt,
            "emit_counts": emit_cnt,
            "has_pending": payload_info,
            "decision": decision,
        });
        println!("DOUBLE_LOCK_RESULT:{out}");
        return;
    }

    let run_mode = |case: &str, on: bool| -> (serde_json::Value, Vec<serde_json::Value>) {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "cluster::scheduler::tests::observation_tests::rank_corr_observation::allocate_observed_double_lock_off_vs_on_zero_delta_and_identical_decision",
            "--nocapture",
        ])
        .env("QSUITE_TEST_DOUBLE_LOCK_CASE", case);
        if on {
            cmd.env("QSUITE_TAIL_SECS", "60")
                .env("QSUITE_TAIL_EVERY", "1")
                .env("QSUITE_TAIL_RANK", "1");
        } else {
            cmd.env_remove("QSUITE_TAIL_SECS")
                .env_remove("QSUITE_TAIL_EVERY")
                .env_remove("QSUITE_TAIL_RANK");
        }
        let out = cmd.output().unwrap();
        let stdout = String::from_utf8(out.stdout).unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            out.status.success(),
            "case={case} on={on}\n{stdout}\n{stderr}"
        );
        let line = stdout
            .lines()
            .find_map(|l| l.strip_prefix("DOUBLE_LOCK_RESULT:"))
            .unwrap_or_else(|| panic!("missing DOUBLE_LOCK_RESULT in {stdout}\n{stderr}"));
        let placements: Vec<serde_json::Value> = stderr
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .filter(|v| v["qsuite_tail"] == 1 && v["data"]["event"] == "rank_placement")
            .map(|v| v["data"]["fields"].clone())
            .collect();
        (serde_json::from_str(line).unwrap(), placements)
    };

    for case in [
        "2",
        "35",
        "tile",
        "failed_shrink",
        "backoff_tiled",
        "non_rank",
    ] {
        let (off, off_events) = run_mode(case, false);
        let (on, on_events) = run_mode(case, true);
        assert!(off_events.is_empty(), "case={case} unexpected OFF events");
        assert_eq!(off["has_pending"], false);
        let expect_pending = matches!(case, "2" | "35" | "tile");
        assert_eq!(on["has_pending"], expect_pending, "case={case}");
        assert_eq!(
            off["counts"], on["counts"],
            "double-lock count mismatch for case={case}"
        );
        assert_eq!(
            on["emit_counts"]["tile_units"], 0,
            "case={case} emit_dispatched called Tile::units"
        );
        assert_eq!(
            on["emit_counts"]["plan_tile"], 0,
            "case={case} emit_dispatched called Plan::tile"
        );
        assert_eq!(
            on["emit_counts"]["tile_identity"], 0,
            "case={case} emit_dispatched called Tile::identity"
        );
        assert_eq!(
            on["counts"]["tile_identity"], 0,
            "case={case} allocate_observed called Tile::identity"
        );
        assert_eq!(
            on["counts"]["outside_lock_tile_units"], 0,
            "case={case} outside-lock Tile::units"
        );
        assert_eq!(
            on["counts"]["outside_lock_plan_tile"], 0,
            "case={case} outside-lock Plan::tile"
        );
        assert_eq!(
            on["counts"]["outside_lock_tile_identity"], 0,
            "case={case} outside-lock Tile::identity"
        );
        assert_eq!(off["decision"]["granted"], on["decision"]["granted"]);
        if on["decision"]["granted"] == true {
            assert_eq!(off["decision"]["worker"], on["decision"]["worker"]);
            assert_eq!(off["decision"]["batch"], on["decision"]["batch"]);
            assert_eq!(off["decision"]["threads"], on["decision"]["threads"]);
            assert_eq!(
                off["decision"]["requested_mb"],
                on["decision"]["requested_mb"]
            );
            assert_eq!(off["decision"]["occupancy"], on["decision"]["occupancy"]);
            assert_eq!(off["decision"]["lease_mb"], on["decision"]["lease_mb"]);
            assert_eq!(
                off["decision"]["service_bits"],
                on["decision"]["service_bits"]
            );
            assert_eq!(off["decision"]["has_tile"], on["decision"]["has_tile"]);
            // deadline_ms is derived from Instant::now() inside allocate_observed vs started_at;
            // verify it stayed within 50ms of the identical base deadline.
            let dm_off = off["decision"]["deadline_ms"].as_u64().unwrap();
            let dm_on = on["decision"]["deadline_ms"].as_u64().unwrap();
            assert!(
                dm_off.abs_diff(dm_on) <= 50,
                "case={case} deadline_ms off={dm_off} on={dm_on}"
            );
        }
        match case {
            "tile" => {
                assert_eq!(on["counts"]["tile_units"], 3);
                assert_eq!(on["counts"]["plan_tile"], 7);
                assert_eq!(on_events.len(), 1);
                let p = &on_events[0];
                assert_eq!(p["outcome"], "granted");
                assert_eq!(p["tile"]["rows"], serde_json::json!([0, 2]));
                assert_eq!(p["tile"]["cols"], serde_json::json!([0, 0]));
                assert_eq!(p["tile"]["spill"], false);
                assert_eq!(p["tile"]["units"], 3);
            }
            "failed_shrink" => {
                assert_eq!(on["counts"]["tile_units"], 0);
                assert_eq!(on["counts"]["plan_tile"], 3);
                assert_eq!(on_events.len(), 1);
                let p = &on_events[0];
                assert_eq!(p["outcome"], "no_candidate");
                assert!(p["tile"].is_null());
                assert_eq!(p["identifiable"], false);
            }
            "backoff_tiled" => {
                assert_eq!(on["counts"]["tile_units"], 0);
                assert_eq!(on["counts"]["plan_tile"], 0);
                assert_eq!(on_events.len(), 1);
                let p = &on_events[0];
                assert_eq!(p["outcome"], "backoff");
                assert_eq!(p["chunk_id"], 0);
                assert_eq!(p["busy_retries"], 2);
                assert_eq!(p["avoid_worker"], 1);
                assert!(p["tile"].is_null());
                assert_eq!(p["identifiable"], false);
            }
            "non_rank" => {
                assert!(on_events.is_empty());
            }
            _ => {}
        }
        println!(
            "DOUBLE_LOCK_CASE:{{\"case\":\"{case}\",\"off\":{},\"on\":{},\"emit_on\":{},\"decision_off\":{},\"decision_on\":{}}}",
            off["counts"], on["counts"], on["emit_counts"], off["decision"], on["decision"]
        );
    }
}
