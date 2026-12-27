use super::*;
use crate::autoscaler::{AutoscalerRuntimeSettings, ScalingPolicy, worker_capacity};
use qsuite_factor_types::gru::{DevicePreference, GruTrainConfig};

fn training(ordered: bool) -> Input {
    training_folds(ordered, 1)
}

fn training_folds(ordered: bool, folds: usize) -> Input {
    let mut eval = qsuite_eval::EvalConfig::new("2024-01-02".parse().unwrap());
    eval.end = None;
    let mut gru_config = GruTrainConfig::default();
    gru_config.gru.seeds = vec![42, 1024];
    let device_preference = DevicePreference::Auto;
    if !ordered {
        let req = ComputeRequest::RunGruTrain(RunGruTrainRequest {
            eval,
            gru_config,
            extra_factors: vec![],
            device_preference,
            fingerprint: None,
            factor_set_slices: vec![],
            fold_index_offset: 0,
        });
        return Input::new(req, None).unwrap();
    }

    let units = folds.max(1).saturating_mul(gru_config.gru.seeds.len());
    let req = ComputeRequest::RunGruShard(RunGruShardRequest {
        eval,
        gru_config,
        extra_factors: vec![],
        device_preference,
        fold_start: 0,
        fold_end: folds,
        total_folds: folds,
        factor_set_slices: vec![],
        fold_index_offset: 0,
    });
    let spec = OrderedItemSpec {
        kind: req.kind(),
        work_units: units,
        max_parallelism: units,
        requires_lightgbm: false,
        device_preference: Some(device_preference),
        required_gru_backend: None,
        required_target_abi: None,
    };
    let input = Input::ordered(req.kind(), vec![spec], None);
    {
        let mut stream = input.ordered.as_ref().unwrap().lock().unwrap();
        stream
            .ready
            .insert(0, crate::cluster::batch::ReadyItem::new(req).unwrap());
        stream.enqueued = 1;
        stream.closed = true;
    }
    input
}

fn submit_training(c: &WorkerCluster, backend: GruBackendCapability, ordered: bool) {
    let (mut n, _rx) = node(1, 4);
    n.hello.capabilities.gru_backend = backend;
    n.hello.memory_limit_mb = 8192;
    c.nodes.lock().unwrap().insert(1, n);
    let mut b = batch(1, 1, Arc::new(training(ordered)));
    b.task_id = WorkloadId::GruRun(1);
    b.streaming = ordered;
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
}

fn report_halfway(c: &WorkerCluster, req: u64) {
    let mut nodes = c.nodes.lock().unwrap();
    let t = &mut nodes.get_mut(&1).unwrap().telemetry;
    t.report_seq += 1;
    t.request_running_ms.insert(req, 600_000);
    t.request_progress.insert(req, 0.5);
}

fn submit_evals(c: &WorkerCluster, ids: Range<u64>) {
    let req = ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
        spec_toml: "[steps]\noutput='close'".into(),
        params: Default::default(),
        eval_config: qsuite_eval::EvalConfig::new("2024-01-02".parse().unwrap()),
        include_series: false,
    }));
    let input = Arc::new(Input::new(req, None).unwrap());
    for id in ids {
        let mut b = batch(id as i64, id, input.clone());
        b.task_id = WorkloadId::FactorEval(id);
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    }
}

#[test]
fn open_cpu_gru_reserves_all_threads_only_when_running_and_scales_queued_evals() {
    let (_dir, c) = cluster();
    submit_training(&c, GruBackendCapability::Cpu, false);
    {
        let mut s = c.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::RunGruTrain, 374.84227),
            (ComputeKind::EvalSingleFactor, 11.63894),
        ] {
            s.sample(
                kind,
                ChunkExecStats {
                    compute_core_secs: unit,
                    completed_units: 1,
                    ..Default::default()
                },
            );
            s.costs
                .get_mut(&format!("{kind:?}"))
                .unwrap()
                .ema_core_secs_per_unit = unit;
        }
    }
    let (a, _reply) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(a.load.threads, 4);
    assert!((a.chunk.estimate - 749.68454).abs() < 1e-6);
    submit_evals(&c, 2..10);
    assert!(c.allocate(2, None).unwrap().is_none());
    let queued = c.demand_snapshot();
    assert!(queued.releases.is_empty());
    assert_eq!(queued.available_threads, 4);
    assert!(
        queued
            .work
            .iter()
            .any(|w| w.kind == ComputeKind::RunGruTrain)
    );

    report_halfway(&c, a.req_id);
    let demand = c.demand_snapshot();
    assert_eq!(demand.releases[&1], [(4, 600.)]);
    assert_eq!(demand.available_threads, 0);
    assert_eq!(demand.work.len(), 8);
    assert_eq!(demand.serial_threads, 0);
    assert!((demand.unassigned - 93.11152).abs() < 1e-6);
    assert!(
        demand
            .work
            .iter()
            .all(|w| w.kind == ComputeKind::EvalSingleFactor)
    );
    assert_eq!(demand.scalable_core_secs(), demand.unassigned);
    for id in 2..10 {
        assert!(c.allocate(id, None).unwrap().is_none());
    }

    assert_eq!(
        c.scheduler.lock().unwrap().batches[&2].blocked_reason(),
        Some(BlockedReason::Worker)
    );

    let settings = AutoscalerRuntimeSettings {
        enabled: true,
        max_instances: 4,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        boot_estimate_secs: 120,
        ..Default::default()
    };
    let worker = &c.snapshot().workers[0];
    let pool = worker_capacity(worker, &demand);
    let candidate = Capacity {
        worker_id: None,
        threads: 64,
        ready_secs: settings.boot_estimate_secs as f64,
        memory_mb: worker.hello.memory_limit_mb,
        capabilities: worker.hello.capabilities.clone(),
    };
    let mut policy = ScalingPolicy::default();
    let now = Instant::now();
    for (secs, reason, count) in [
        (0, "debouncing", 0),
        (59, "debouncing", 0),
        (60, "scale_up", 1),
    ] {
        let decision = policy.decide(
            now + Duration::from_secs(secs),
            &settings,
            demand.clone(),
            &pool,
            &candidate,
            0,
        );
        assert_eq!(decision.reason, reason);
        assert_eq!(decision.requested_instances, count);
        assert_eq!(decision.reserved_threads, 4);
        if count == 1 {
            assert!((decision.projected_eta_secs.unwrap() - 131.63894).abs() < 1e-6);
        }
    }

    c.nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .complete(a.req_id, c.grace)
        .unwrap();
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&a, Default::default(), true, true)
    );
    let done = c.demand_snapshot();
    assert!(done.releases.is_empty());
    assert_eq!(done.available_threads, 4);
    assert_eq!(c.allocate(2, None).unwrap().unwrap().0.worker, 1);
}

#[test]
fn auto_gpu_and_partial_cpu_lease_leave_room_for_local_evals() {
    use GruBackendCapability::{Cpu, Cuda};
    for (backend, ordered, threads) in [(Cuda, false, 1), (Cuda, true, 1), (Cpu, true, 2)] {
        let (_dir, c) = cluster();
        submit_training(&c, backend, ordered);
        let (a, _reply) = c.allocate(1, None).unwrap().unwrap();
        if backend == Cpu {
            assert_eq!(a.load.threads, 2);
            c.nodes
                .lock()
                .unwrap()
                .get_mut(&1)
                .unwrap()
                .telemetry
                .busy_threads = threads;
        }
        report_halfway(&c, a.req_id);
        let demand = c.demand_snapshot();
        assert_eq!(demand.releases[&1], [(threads, 600.)]);
        assert_eq!(demand.available_threads, 4 - threads);
        assert!(demand.work.is_empty());
        submit_evals(&c, 2..3);
        assert_eq!(c.allocate(2, None).unwrap().unwrap().0.worker, 1);
    }

    // Four 1-fold x 2-seed CPU shards run concurrently on a 64-core Spot node.
    let (_dir, c) = cluster();
    let (mut spot, _rx) = node(9, 64);
    spot.hello.capabilities.gru_backend = GruBackendCapability::Cpu;
    spot.hello.memory_limit_mb = 256 * 1024;
    c.nodes.lock().unwrap().insert(9, spot);
    let mut replies = Vec::new();
    for id in 1..=4 {
        let mut b = batch(id as i64, id, Arc::new(training_folds(true, 1)));
        b.task_id = WorkloadId::GruRun(id as i64);
        b.streaming = true;
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
        let (a, rx) = c
            .allocate(id, None)
            .unwrap()
            .expect("shard fits on 64-core");
        assert_eq!(a.worker, 9);
        assert_eq!(a.load.threads, 2);
        report_halfway_on(&c, 9, a.req_id);
        replies.push(rx);
    }
    let snap = c.demand_snapshot();
    assert_eq!(snap.available_threads, 56);
    assert_eq!(snap.releases[&9].len(), 4);
}

fn report_halfway_on(c: &WorkerCluster, worker_id: u64, req: u64) {
    let mut nodes = c.nodes.lock().unwrap();
    let t = &mut nodes.get_mut(&worker_id).unwrap().telemetry;
    t.report_seq += 1;
    t.request_running_ms.insert(req, 600_000);
    t.request_progress.insert(req, 0.5);
}

#[test]
fn partial_gru_and_other_reservations_never_exceed_the_node_budget() {
    let (_dir, c) = cluster();
    let (mut n, _rx) = node(1, 4);
    n.hello.capabilities.gru_backend = GruBackendCapability::Cpu;
    n.hello.memory_limit_mb = 8192;
    c.nodes.lock().unwrap().insert(1, n);
    let mut b = batch(1, 1, Arc::new(training_folds(true, 2)));
    b.task_id = WorkloadId::GruRun(1);
    b.streaming = true;
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    submit_evals(&c, 2..3);
    // Dispatch a short request first, then let training take the remaining threads.
    let mut s = c.scheduler.lock().unwrap();
    s.batches.get_mut(&1).unwrap().backpressure_paused = true;
    drop(s);
    let (short, _rx) = c.allocate(2, None).unwrap().unwrap();
    c.set_backpressure(1, false);
    let (train, _train_rx) = c.allocate(1, None).unwrap().unwrap();
    report_halfway(&c, train.req_id);
    report_halfway(&c, short.req_id);
    let snap = c.demand_snapshot();
    assert_eq!(snap.releases[&1], [(1, 600.), (3, 600.)]);
    assert_eq!((snap.available_threads, snap.serial_threads), (0, 1));
    assert_eq!(snap.scalable_core_secs(), 0.);
    let mut nodes = c.nodes.lock().unwrap();
    let n = nodes.get_mut(&1).unwrap();
    n.telemetry.effective_threads = 1;
    drop(nodes);
    let limited = c.demand_snapshot();
    assert_eq!(limited.available_threads, 0);
    assert_eq!(limited.releases[&1], [(1, 300.)]);
}

#[test]
fn crypto_gru_matches_the_workers_host_lease_on_both_devices() {
    use GruBackendCapability::{Cpu, Cuda};
    for (backend, threads) in [(Cpu, 4), (Cuda, 1)] {
        let (_dir, c) = cluster();
        let (mut n, _rx) = node(1, 4);
        n.hello.capabilities.gru_backend = backend;
        c.nodes.lock().unwrap().insert(1, n);
        let mut gru_config = GruTrainConfig::default();
        gru_config.gru.device = DevicePreference::Auto;
        let req = ComputeRequest::RunCryptoGru(Box::new(RunCryptoGruRequest {
            instruments: vec![],
            gru_config,
            extra_factors: vec![],
            eval_config: qsuite_factor_types::eval::TimeSeriesEvalConfig::new(
                qsuite_core::BarInterval::H1,
                0,
            ),
            device_preference: DevicePreference::Auto,
            build_fingerprint: false,
        }));
        c.scheduler.lock().unwrap().submit(
            batch(1, 1, Arc::new(Input::new(req, None).unwrap())),
            TaskPriority::Normal,
        );
        let (train, _train_rx) = c.allocate(1, None).unwrap().unwrap();
        assert_eq!(train.load.threads, threads);
        report_halfway(&c, train.req_id);
        assert_eq!(c.demand_snapshot().releases[&1], [(threads, 600.)]);
    }
}
