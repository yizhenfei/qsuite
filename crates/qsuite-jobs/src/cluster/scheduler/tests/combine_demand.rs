use super::*;

const MIB: u64 = 1024 * 1024;
const SECURITIES: usize = 8192;

fn training_batch(shard: bool) -> ComputeBatch {
    let start = "2024-01-01".parse().unwrap();
    let end = Some("2025-01-01".parse().unwrap());
    // 32 columns x 8192 securities x 4 bytes = 1 MiB per day.
    let inputs = (0..32)
        .map(|id| WireCombineInputFactor {
            id: Some(id),
            name: id.to_string(),
            expr_toml: "[steps]\noutput = 'close'".into(),
        })
        .collect();
    let combine_config = qsuite_factor_types::combine::CombineConfig {
        train_window: 240,
        valid_window: 40,
        embargo_days: Some(6),
        retrain_every: 20,
        sample_filter: Some(Box::default()),
        ..Default::default()
    };
    let input = if shard {
        let req = ComputeRequest::RunCombineShard(RunCombineShardRequest {
            segment_start: start,
            segment_end: end,
            eval_template: qsuite_eval::EvalConfig::new(start),
            combine_config,
            inputs,
            extra_inputs: vec![],
            factor_set_slices: vec![],
            fold_index_offset: 0,
            fold_start: 3,
            fold_end: 5,
            total_folds: 8,
        });
        let spec = OrderedItemSpec {
            kind: ComputeKind::RunCombine,
            work_units: 2,
            max_parallelism: 4,
            requires_lightgbm: true,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        };
        let input = Input::ordered(ComputeKind::RunCombine, vec![spec], None);
        {
            let mut stream = input.ordered.as_ref().unwrap().lock().unwrap();
            stream
                .ready
                .insert(0, crate::cluster::batch::ReadyItem::new(req).unwrap());
            stream.enqueued = 1;
            stream.closed = true;
        }
        input
    } else {
        Input::new(
            ComputeRequest::RunCombine(RunCombineRequest {
                segment_start: start,
                segment_end: end,
                eval_template: qsuite_eval::EvalConfig::new(start),
                combine_config,
                inputs,
                extra_inputs: vec![],
                factor_set_slices: vec![],
                fold_index_offset: 0,
            }),
            None,
        )
        .unwrap()
    };
    let mut b = batch(1, 1, Arc::new(input));
    b.market = correlation::MarketShape {
        securities: SECURITIES,
        latest: Some("2024-01-05".parse().unwrap()),
    };
    b
}

fn worker(id: u64, limit_mb: u64, disk: u64) -> Node {
    let (mut n, _rx) = node(id, 4);
    n.hello.memory_limit_mb = limit_mb;
    n.telemetry.memory_safe_limit_mb = n.hello.static_safe_limit_bytes() / MIB;
    n.telemetry.report_seq = 1;
    n.telemetry.scratch_probe_ok = true;
    n.telemetry.scratch_available_bytes = disk;
    n.telemetry.scratch_total_bytes = disk;
    n
}

fn shard(id: u64) -> ComputeBatch {
    let mut b = training_batch(true);
    b.batch_id = id;
    b.task_id = WorkloadId::CombineRun(id as i64);
    b
}

#[test]
fn occupied_training_slots_allow_top5_backfill_on_every_worker() {
    let (_dir, c) = cluster();
    c.set_starvation_threshold(Duration::ZERO);
    let mut replies = Vec::new();
    for id in 2..=8 {
        let mut n = node(id, 64).0;
        n.hello.memory_limit_mb = 256 * 1024;
        c.nodes.lock().unwrap().insert(id, n);
        c.scheduler
            .lock()
            .unwrap()
            .submit(shard(id), TaskPriority::Normal);
        let (a, rx) = c.allocate(id, None).unwrap().expect("first shard fits");
        replies.push(rx);
        assert_eq!(a.worker, id);
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&id).unwrap().telemetry;
        t.report_seq = 1;
        t.combine_slots_used = 1;
        t.busy_threads = 1;
        t.inflight_chunks = 1;
    }
    for id in 12..=18 {
        c.scheduler
            .lock()
            .unwrap()
            .submit(shard(id), TaskPriority::Normal);
    }
    assert!(c.allocate(12, None).unwrap().is_none());
    {
        let mut s = c.scheduler.lock().unwrap();
        for id in 12..=18 {
            assert_eq!(s.batches[&id].blocked_reason(), Some(BlockedReason::Slot));
        }
        let mut screen = top5_request();
        screen.items = (1..=448)
            .map(|id| (id, "[steps]\noutput='close'".into()))
            .collect();
        let input = Input::with_max_chunk_items(ComputeRequest::ScreenTop5(screen), None, Some(64))
            .unwrap();
        let mut b = batch(9, 9, Arc::new(input));
        b.task_id = WorkloadId::FactorSetBuild(9);
        s.submit(b, TaskPriority::Normal);
    }
    let mut workers = HashSet::new();
    for start in (0..448).step_by(64) {
        let (a, rx) = c
            .allocate(9, None)
            .unwrap()
            .expect("idle threads can screen");
        replies.push(rx);
        assert!(workers.insert(a.worker));
        assert_eq!(a.chunk.range, start..start + 64);
        assert_eq!(a.kind, ComputeKind::ScreenTop5);
    }
    assert!(c.allocate(12, None).unwrap().is_none());
    let s = c.scheduler.lock().unwrap();
    assert_eq!(s.leases.len(), 14);
    assert_eq!(
        s.leases
            .values()
            .map(|lease| lease.combine_slots)
            .sum::<usize>(),
        7
    );
}

#[test]
fn first_released_slot_stays_with_oldest_waiter_until_charged() {
    let mut s = ComputeScheduler::default();
    let mut nodes = BTreeMap::from([(2, worker(2, 4096, 0)), (3, worker(3, 4096, 0))]);
    for n in nodes.values_mut() {
        n.telemetry.combine_slots_used = 1;
    }
    let now = Instant::now();
    s.submit(shard(2), TaskPriority::Normal);
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    s.submit(shard(1), TaskPriority::Normal);
    assert!(
        s.next(&mut nodes, true, now + Duration::from_secs(1))
            .unwrap()
            .is_none()
    );
    let ready = now + s.starvation_threshold + Duration::from_secs(2);
    nodes.get_mut(&3).unwrap().telemetry.combine_slots_used = 0;
    // A call from batch 1 can observe batch 2's turn without dispatching it.
    let probe = s.next(&mut nodes, true, ready).unwrap().unwrap();
    assert_eq!((probe.batch, probe.worker), (2, 3));
    assert_eq!(s.batches[&2].wait_started_at, Some(now));
    assert_eq!(s.batches[&2].blocked_reason(), None);
    let choice = s.next(&mut nodes, true, ready).unwrap().unwrap();
    assert_eq!((choice.batch, choice.worker), (2, 3));
    let a = s.charge(choice, &nodes[&3], 1, 1, ready);
    assert_eq!(s.batches[&2].wait_started_at, None);
    assert!(s.next(&mut nodes, true, ready).unwrap().is_none());
    assert_eq!(s.batches[&1].blocked_reason(), Some(BlockedReason::Slot));
    assert!(s.settle(&a, Default::default(), true, true));
    let next = s.next(&mut nodes, true, ready).unwrap().unwrap();
    assert_eq!((next.batch, next.worker), (1, 3));
}

#[test]
fn reserved_retained_worker_does_not_hide_a_free_fallback_slot() {
    let mut s = ComputeScheduler::default();
    let mut nodes = BTreeMap::from([(2, worker(2, 4096, 0)), (3, worker(3, 4096, 0))]);
    s.surplus.insert(3);
    let mut large = batch(1, 1, Arc::new(Input::new(seeds(1), None).unwrap()));
    large.pinned_worker = Some(2);
    large.explicit_demand = Some(ResourceDemand {
        memory_mb: nodes[&2].telemetry.memory_safe_limit_mb,
        ..Default::default()
    });
    nodes.get_mut(&2).unwrap().telemetry.memory_used_mb = 512;
    let now = Instant::now();
    s.submit(large, TaskPriority::Normal);
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    assert_eq!(s.batches[&1].blocked_reason(), Some(BlockedReason::Memory));
    s.submit(shard(2), TaskPriority::Normal);
    let ready = now + s.starvation_threshold;
    let choice = s.next(&mut nodes, true, ready).unwrap().unwrap();
    assert_eq!((choice.batch, choice.worker), (2, 3));
    s.charge(choice, &nodes[&3], 1, 1, ready);
    nodes.get_mut(&2).unwrap().telemetry.memory_used_mb = 0;
    let next = s.next(&mut nodes, true, ready).unwrap().unwrap();
    assert_eq!((next.batch, next.worker), (1, 2));
}

#[test]
fn slot_release_preserves_memory_and_scratch_starvation_protection() {
    let scratch = combine_scratch_required_bytes(280 * MIB, 112 * MIB).unwrap();
    for reason in [BlockedReason::Memory, BlockedReason::TemporaryDisk] {
        let mut s = ComputeScheduler::default();
        let mut n = worker(2, 512, scratch);
        n.telemetry.combine_slots_used = 1;
        if reason == BlockedReason::Memory {
            n.telemetry.memory_used_mb = n.telemetry.memory_safe_limit_mb - 32;
        } else {
            n.telemetry.scratch_reserved_bytes = 1;
        }
        let mut nodes = BTreeMap::from([(2, n)]);
        let now = Instant::now();
        s.submit(shard(1), TaskPriority::Normal);
        assert!(s.next(&mut nodes, true, now).unwrap().is_none());
        assert_eq!(s.batches[&1].blocked_reason(), Some(BlockedReason::Slot));
        s.submit(
            batch(2, 2, Arc::new(Input::new(seeds(1), None).unwrap())),
            TaskPriority::Normal,
        );
        let ready = now + s.starvation_threshold;
        assert_eq!(s.next(&mut nodes, true, ready).unwrap().unwrap().batch, 2);
        nodes.get_mut(&2).unwrap().telemetry.combine_slots_used = 0;
        assert!(s.next(&mut nodes, true, ready).unwrap().is_none());
        assert_eq!(s.batches[&1].blocked_reason(), Some(reason));
        let t = &mut nodes.get_mut(&2).unwrap().telemetry;
        t.memory_used_mb = 0;
        t.scratch_reserved_bytes = 0;
        assert_eq!(s.next(&mut nodes, true, ready).unwrap().unwrap().batch, 1);
        assert_eq!(s.batches[&1].shortage, None);
    }
}

#[test]
fn equal_threads_use_distinct_training_caps_for_full_and_ordered_requests() {
    for (shard, days) in [(false, 292 + 5), (true, 292 + 40)] {
        let mut scheduler = ComputeScheduler::default();
        scheduler.submit(training_batch(shard), TaskPriority::Normal);
        let mut nodes = BTreeMap::from([(2, worker(2, 512, 512 * MIB)), (3, worker(3, 4096, 0))]);
        // Live capacity affects admission only. The large node still uses
        // its configured 512 MiB window even when temporarily constrained.
        nodes.get_mut(&3).unwrap().telemetry.memory_safe_limit_mb = 448;
        let now = Instant::now();
        let masks = (SECURITIES as u64 * (days * 2 + 366 * 16 + 1024)).div_ceil(MIB);
        let scratch = combine_scratch_required_bytes(280 * MIB, 112 * MIB).unwrap();
        assert!(scratch > 280 * MIB);
        let small = ResourceDemand {
            memory_mb: 224 + masks,
            scratch_bytes: scratch,
            combine_slots: 1,
            exact: true,
        };
        let large = ResourceDemand {
            memory_mb: days + 240 + masks,
            scratch_bytes: 0,
            ..small
        };
        let budgets = scheduler.budgets(1, None, &[3, 2], &nodes, now).unwrap();
        assert_eq!(budgets[0].1.demand, large);
        assert!(!budgets[0].1.now_fits());
        assert_eq!(budgets[1].1.demand, small);
        assert!(budgets[1].1.now_fits());
        let choice = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
        assert_eq!(choice.worker, 2);
        assert_eq!(choice.demand, small);
        assert_eq!(
            scheduler.snapshot(&nodes, true, now).work[0].min_memory_mb,
            128 + masks
        );
        nodes.get_mut(&2).unwrap().telemetry.scratch_available_bytes = scratch - 1;
        nodes.get_mut(&3).unwrap().telemetry.memory_safe_limit_mb = large.memory_mb;
        let choice = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
        assert_eq!(choice.worker, 3);
        assert_eq!(choice.demand, large);
    }
}

#[test]
fn small_worker_resumes_after_scratch_and_slot_recover() {
    let mut scheduler = ComputeScheduler {
        starvation_threshold: Duration::ZERO,
        ..Default::default()
    };
    scheduler.submit(training_batch(true), TaskPriority::Normal);
    let scratch = combine_scratch_required_bytes(280 * MIB, 112 * MIB).unwrap();
    let mut nodes = BTreeMap::from([(2, worker(2, 512, scratch))]);
    let now = Instant::now();
    nodes.get_mut(&2).unwrap().telemetry.scratch_reserved_bytes = 1;
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
    assert_eq!(
        scheduler.batches[&1].blocked_reason,
        Some(BlockedReason::TemporaryDisk)
    );
    let telemetry = &mut nodes.get_mut(&2).unwrap().telemetry;
    telemetry.scratch_reserved_bytes = 0;
    telemetry.combine_slots_used = 1;
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
    assert_eq!(
        scheduler.batches[&1].blocked_reason,
        Some(BlockedReason::Slot)
    );
    assert!(scheduler.leases.is_empty());
    nodes.get_mut(&2).unwrap().telemetry.combine_slots_used = 0;
    let choice = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(scheduler.batches[&1].blocked_reason, None);
    let memory = choice.demand.memory_mb;
    let attempt = scheduler.charge(choice, &nodes[&2], 1, 1, now);
    let lease = &scheduler.leases[&1];
    assert_eq!(lease.memory_mb, memory);
    assert_eq!(lease.combine_slots, 1);
    assert_eq!(lease.scratch_bytes, scratch);

    // A worker-side refusal releases the lease. A larger reported scratch
    // budget can wake this exact shard before its retry cooldown expires.
    assert!(scheduler.settle(&attempt, ChunkExecStats::default(), false, true));
    let mut retry = attempt.chunk;
    retry.reject(
        &nodes,
        (2, false),
        &attempt.session_id,
        BlockedReason::TemporaryDisk,
        Duration::from_secs(30),
    );
    scheduler.batches.get_mut(&1).unwrap().retries.push(retry);
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
    assert_eq!(
        scheduler.batches[&1].blocked_reason,
        Some(BlockedReason::TemporaryDisk)
    );
    assert!(scheduler.leases.is_empty());
    let telemetry = &mut nodes.get_mut(&2).unwrap().telemetry;
    telemetry.scratch_total_bytes += 1;
    telemetry.scratch_available_bytes += 1;
    let choice = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice.retry, Some(0));
    assert_eq!(choice.demand.scratch_bytes, scratch);
}

#[test]
fn mixed_disk_and_memory_shortages_are_not_disk_only() {
    let mut scheduler = ComputeScheduler::default();
    let mut b = training_batch(false);
    b.task_id = WorkloadId::StrategyCompile(1);
    scheduler.submit(b, TaskPriority::Normal);
    let mut nodes = BTreeMap::from([(2, worker(2, 512, 1)), (3, worker(3, 4096, 1))]);
    nodes.get_mut(&3).unwrap().telemetry.memory_safe_limit_mb = 448;
    assert!(
        scheduler
            .next(&mut nodes, true, Instant::now())
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        scheduler.batches[&1].hard_error,
        Some(ProtoError::ResourceLimitExceeded(_))
    ));
}

#[test]
fn pinned_training_waits_for_probe_then_reports_disk_shortage() {
    let mut scheduler = ComputeScheduler::default();
    let mut b = training_batch(false);
    b.pinned_worker = Some(2);
    scheduler.submit(b, TaskPriority::Normal);
    let mut nodes = BTreeMap::from([(2, worker(2, 512, 1))]);
    nodes.get_mut(&2).unwrap().telemetry.scratch_probe_ok = false;
    let now = Instant::now();
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
    assert!(scheduler.batches[&1].hard_error.is_none());
    assert_eq!(
        scheduler.batches[&1].blocked_reason,
        Some(BlockedReason::TemporaryDisk)
    );
    nodes.get_mut(&2).unwrap().telemetry.scratch_probe_ok = true;
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
    assert!(matches!(
        scheduler.batches[&1].hard_error,
        Some(ProtoError::InsufficientTemporaryDisk(_))
    ));
}

fn hetero_combine_worker(
    id: u64,
    kind: WorkerKind,
    threads: usize,
    limit_mb: u64,
    session_id: &str,
) -> Node {
    let (mut n, _rx) = node(id, threads);
    n.hello.kind = kind;
    n.hello.session_id = session_id.to_owned();
    n.hello.memory_limit_mb = limit_mb;
    n.hello.combine_slots = 1;
    n.hello.capabilities.lightgbm_available = true;
    n.hello
        .capabilities
        .compute_kinds
        .push(ComputeKind::RunCombine);
    n.telemetry.memory_safe_limit_mb = n.hello.static_safe_limit_bytes() / MIB;
    n.telemetry.report_seq = 1;
    n
}

fn combine_shard_batch(
    batch_id: u64,
    shard_count: usize,
    folds_per_shard: usize,
    linear: bool,
    explicit_lgbm_threads: i32,
) -> ComputeBatch {
    let start: qsuite_core::TradeDate = "2024-01-02".parse().unwrap();
    let end = Some("2025-01-02".parse().unwrap());
    let inputs: Vec<WireCombineInputFactor> = (0..32)
        .map(|id| WireCombineInputFactor {
            id: Some(id),
            name: id.to_string(),
            expr_toml: "[steps]\noutput = 'close'".into(),
        })
        .collect();
    let mut combine_config = qsuite_factor_types::combine::CombineConfig {
        train_window: 120,
        valid_window: 20,
        retrain_every: 20,
        ..Default::default()
    };
    combine_config.lgbm.num_threads = explicit_lgbm_threads;
    if linear {
        combine_config.linear = Some(qsuite_factor_types::combine::LinearTrainParams::default());
    }
    let total_folds = shard_count * folds_per_shard;
    let specs: Vec<OrderedItemSpec> = (0..shard_count)
        .map(|_| OrderedItemSpec {
            kind: ComputeKind::RunCombine,
            work_units: folds_per_shard,
            max_parallelism: folds_per_shard,
            requires_lightgbm: !linear,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        })
        .collect();
    let input = Input::ordered(ComputeKind::RunCombine, specs, None);
    {
        let mut stream = input.ordered.as_ref().unwrap().lock().unwrap();
        for idx in 0..shard_count {
            let req = ComputeRequest::RunCombineShard(RunCombineShardRequest {
                segment_start: start,
                segment_end: end,
                eval_template: qsuite_eval::EvalConfig::new(start),
                combine_config: combine_config.clone(),
                inputs: inputs.clone(),
                extra_inputs: vec![],
                factor_set_slices: vec![],
                fold_index_offset: 0,
                fold_start: idx * folds_per_shard,
                fold_end: (idx + 1) * folds_per_shard,
                total_folds,
            });
            stream
                .ready
                .insert(idx, crate::cluster::batch::ReadyItem::new(req).unwrap());
        }
        stream.enqueued = shard_count;
        stream.closed = true;
    }
    let mut b = batch(batch_id as i64, batch_id, Arc::new(input));
    b.task_id = WorkloadId::CombineRun(batch_id as i64);
    b.streaming = true;
    b.market = correlation::MarketShape {
        securities: 2048,
        latest: Some("2025-01-02".parse().unwrap()),
    };
    b
}

#[test]
fn combine_shards_prefer_64c_surplus_and_hold_tail_against_4c_straggler() {
    let mut s = ComputeScheduler {
        surplus: HashSet::from([2]),
        // Simulate a polluted global cold_fetch EMA from earlier slow local fetches.
        cold_fetch_secs: 15.0,
        ..Default::default()
    };
    let mut nodes = BTreeMap::from([
        (
            1,
            hetero_combine_worker(1, WorkerKind::Local, 4, 24_000, "s1"),
        ),
        (
            2,
            hetero_combine_worker(2, WorkerKind::Remote, 64, 128_000, "s2"),
        ),
    ]);
    let now = Instant::now();

    // 1. Reproduce prod #2703: 8 folds -> 2 shards of 4 folds.
    // Shard 0 must pick idle 64C surplus worker 2 despite 4C retained worker 1 and cold_fetch_secs=15.
    s.submit(combine_shard_batch(1, 2, 4, false, 0), TaskPriority::Normal);
    let c0 = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(c0.worker, 2);
    let a0 = s.charge(c0, &nodes[&2], 1, 101, now);
    attach_pending(
        nodes.get_mut(&2).unwrap(),
        101,
        WorkloadId::CombineRun(1),
        a0.load,
    );

    // Shard 1 must wait for busy 64C worker 2 rather than spilling onto idle 4C local worker 1.
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    assert_eq!(s.batches[&1].blocked_reason, Some(BlockedReason::Worker));

    // Settle shard 0 on 64C worker 2 with actual prod telemetry (25.78s wall, 284ms fetch, 150.7 core_secs).
    let stats_64c = ChunkExecStats {
        compute_core_secs: 150.7,
        completed_units: 4,
        data_fetch_ms: 284,
        worker_elapsed_ms: 25_780,
        ..Default::default()
    };
    nodes.get_mut(&2).unwrap().pending.remove(&101);
    assert!(s.settle(&a0, stats_64c, true, true));
    assert!((s.observed_fetch_secs(2, "s2").unwrap() - 0.284).abs() < 1e-6);
    assert!(
        (s.observed_combine_unit_wall(2, "s2", CostBucket::CombineFoldSeed)
            .unwrap()
            - (25.496 / 4.0))
            .abs()
            < 1e-4
    );

    // Shard 1 now dispatches to 64C worker 2.
    let c1 = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(c1.worker, 2);
    let a1 = s.charge(c1, &nodes[&2], 2, 102, now);
    attach_pending(
        nodes.get_mut(&2).unwrap(),
        102,
        WorkloadId::CombineRun(1),
        a1.load,
    );

    // 2. While 64C #2 is busy with shard 1 and 4C #1 is STILL unmeasured, a new 2-shard job
    // (#2704) must also hold back for #2 via peer-ratio fallback instead of locking onto #1.
    s.submit(combine_shard_batch(2, 2, 4, false, 0), TaskPriority::Normal);
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());

    // Progress report on #2 (50% done at 15s) keeps holding #1.
    {
        let t = &mut nodes.get_mut(&2).unwrap().telemetry;
        t.report_seq = 2;
        t.request_running_ms.insert(102, 15_000);
        t.request_progress.insert(102, 0.5);
    }
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());

    // Stalled #2 (>2x expected duration with 0 progress) stops holding back and fails over to #1.
    {
        let t = &mut nodes.get_mut(&2).unwrap().telemetry;
        t.report_seq = 3;
        t.request_running_ms.insert(102, 60_000);
        t.request_progress.remove(&102);
    }
    let failover = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(failover.worker, 1);
    let a_fail = s.charge(failover, &nodes[&1], 3, 103, now);
    // Record #1's actual prod telemetry (139.58s wall, 32.606s fetch, 299.8 core_secs) and clear #2 progress.
    let stats_4c = ChunkExecStats {
        compute_core_secs: 299.8,
        completed_units: 4,
        data_fetch_ms: 32_606,
        worker_elapsed_ms: 139_580,
        ..Default::default()
    };
    assert!(s.settle(&a_fail, stats_4c, true, true));
    nodes
        .get_mut(&2)
        .unwrap()
        .telemetry
        .request_running_ms
        .clear();
    // Second sample checks EMA smoothing.
    assert!(s.observed_fetch_secs(1, "s1").unwrap() > 30.0);
    assert!(
        s.observed_combine_unit_wall(1, "s1", CostBucket::CombineFoldSeed)
            .unwrap()
            > 25.0
    );

    // Clear batch 2 so batch 3 and 4 test exact threshold behavior cleanly.
    s.batches.remove(&2);
    // Reset #2 telemetry report seq to keep #2 healthy running req 102.
    {
        let t = &mut nodes.get_mut(&2).unwrap().telemetry;
        t.report_seq = 4;
        t.request_running_ms.insert(102, 5_000);
    }

    // 3. 16 folds (4 shards of 4 folds): 64C finishes 16 folds (102s) faster than 4C finishes 1 shard (139.6s) -> hold.
    s.submit(combine_shard_batch(3, 4, 4, false, 0), TaskPriority::Normal);
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    s.batches.remove(&3);

    // 4. 24 folds (6 shards of 4 folds): 4C finishes 1 shard (139.6s) faster than 64C finishes all 6 (153s+) -> spill 1 shard to 4C.
    s.submit(combine_shard_batch(4, 6, 4, false, 0), TaskPriority::Normal);
    let spill = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(spill.worker, 1);
    s.batches.remove(&4);

    // 5. Retry with avoid=Some(2) immediately dispatches to 4C without waiting for #2.
    let mut b_retry = combine_shard_batch(5, 1, 4, false, 0);
    b_retry.cursor = 1;
    b_retry.retries.push(Chunk {
        chunk_id: 0,
        range: 0..1,
        estimate: 60.0,
        failures: 1,
        retry_at: now,
        memory_retry: false,
        min_memory_mb: 0,
        min_scratch_bytes: 0,
        busy_retries: 0,
        rejected: HashMap::new(),
        avoid: Some(2),
    });
    s.submit(b_retry, TaskPriority::Normal);
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 1);
    s.batches.remove(&5);

    // 6. Session mismatch resets old worker perf; forget_worker removes worker perf completely.
    let mut n1_new = hetero_combine_worker(1, WorkerKind::Local, 4, 24_000, "s1-new");
    n1_new.telemetry.report_seq = 1;
    assert_eq!(s.observed_fetch_secs(1, "s1-new"), None);
    let a_new = Attempt {
        session_id: "s1-new".into(),
        ..a_fail
    };
    s.record_worker_perf(
        1,
        &a_new.session_id,
        CostBucket::CombineFoldSeed,
        ChunkExecStats {
            completed_units: 4,
            data_fetch_ms: 500,
            worker_elapsed_ms: 10_500,
            ..Default::default()
        },
        true,
    );
    assert!((s.observed_fetch_secs(1, "s1-new").unwrap() - 0.5).abs() < 1e-6);
    s.record_worker_perf(
        1,
        &a_new.session_id,
        CostBucket::CombineFoldSeed,
        ChunkExecStats {
            completed_units: 4,
            data_fetch_ms: 1500,
            worker_elapsed_ms: 21_500,
            ..Default::default()
        },
        true,
    );
    assert!((s.observed_fetch_secs(1, "s1-new").unwrap() - 0.8).abs() < 1e-6);
    assert!(
        (s.observed_combine_unit_wall(1, "s1-new", CostBucket::CombineFoldSeed)
            .unwrap()
            - 3.25)
            .abs()
            < 1e-6
    );
    s.forget_worker(2);
    assert_eq!(s.observed_fetch_secs(2, "s2"), None);
}

#[test]
fn combine_eft_parallelism_and_retained_16c_surplus_protection() {
    let mut s = ComputeScheduler {
        surplus: HashSet::from([2]),
        ..Default::default()
    };
    let mut nodes = BTreeMap::from([
        (
            1,
            hetero_combine_worker(1, WorkerKind::Local, 16, 64_000, "s16"),
        ),
        (
            2,
            hetero_combine_worker(2, WorkerKind::Remote, 64, 128_000, "s64"),
        ),
    ]);
    let now = Instant::now();
    // Retained 16C matches combine_eft_parallelism (16) for 4 folds x 1 seed, so surplus 64C stays protected.
    s.submit(
        combine_shard_batch(10, 2, 4, false, 0),
        TaskPriority::Normal,
    );
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 1);
    s.batches.remove(&10);

    // Non-sharded RunCombine (2024-01-01..2025-01-01 ~= 14 folds x 1 seed x 4 = 56) and linear/explicit-thread bounds.
    let mut full_batch = training_batch(false);
    full_batch.batch_id = 11;
    full_batch.task_id = WorkloadId::CombineRun(11);
    s.submit(full_batch, TaskPriority::Normal);
    assert_eq!(
        combine_eft_parallelism(&s.batches[&11].input.payload, 64),
        Some(56)
    );
    assert_eq!(
        combine_eft_parallelism(&s.batches[&11].input.payload, 4),
        Some(4)
    );
    s.batches.remove(&11);

    let lin = combine_shard_batch(12, 1, 4, true, 0);
    assert_eq!(
        lin.input
            .with_request(0, |r| combine_eft_parallelism(r, 64))
            .flatten(),
        Some(16)
    );
    let exp = combine_shard_batch(13, 1, 2, false, 2);
    assert_eq!(
        exp.input
            .with_request(0, |r| combine_eft_parallelism(r, 64))
            .flatten(),
        Some(16)
    );
    let mut non_combine = training_batch(false);
    non_combine.input = Arc::new(Input::new(seeds(1), None).unwrap());
    assert_eq!(
        combine_eft_parallelism(&non_combine.input.payload, 64),
        None
    );

    // Unmeasured 4C vs 64C with non-sharded RunCombine picks 64C.
    let mut nodes4 = BTreeMap::from([
        (
            1,
            hetero_combine_worker(1, WorkerKind::Local, 4, 24_000, "s4"),
        ),
        (
            2,
            hetero_combine_worker(2, WorkerKind::Remote, 64, 128_000, "s64"),
        ),
    ]);
    let mut full2 = training_batch(false);
    full2.batch_id = 14;
    full2.task_id = WorkloadId::CombineRun(14);
    s.submit(full2, TaskPriority::Normal);
    assert_eq!(s.next(&mut nodes4, true, now).unwrap().unwrap().worker, 2);
}
