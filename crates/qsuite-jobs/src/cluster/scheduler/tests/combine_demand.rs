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
