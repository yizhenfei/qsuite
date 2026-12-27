use super::*;
use crate::autoscaler::{AutoscalerRuntimeSettings, ScalingPolicy, worker_capacity};

#[test]
fn autoscaler_snapshot_propagates_inflight_memory_pressure_and_queue_wait_age() {
    let (_dir, c) = cluster();
    let (mut n, _rx) = node(1, 4);
    n.hello.total_memory_mb = 32_768;
    n.hello.memory_limit_mb = 22_214;
    n.telemetry.memory_safe_limit_mb = 22_214;
    n.telemetry.non_reclaimable_baseline_mb = 1_000;
    c.nodes.lock().unwrap().insert(1, n);

    let req1 = Arc::new(Input::new(seeds(1_200), None).unwrap());
    let req2 = Arc::new(Input::new(seeds(1_200), None).unwrap());
    let mut b1 = batch(10, 10, req1);
    let mut b2 = batch(11, 11, req2);
    b1.explicit_demand = Some(ResourceDemand {
        memory_mb: 11_849,
        ..Default::default()
    });
    b2.explicit_demand = Some(ResourceDemand {
        memory_mb: 11_849,
        ..Default::default()
    });
    let old = Instant::now() - Duration::from_secs(320);
    b2.submitted_at = old;
    b2.wait_started_at = Some(old);
    b2.shortage = b2.explicit_demand;

    c.scheduler.lock().unwrap().submit(b1, TaskPriority::Normal);
    let (a1, _reply) = c.allocate(10, None).unwrap().unwrap();
    c.scheduler.lock().unwrap().submit(b2, TaskPriority::Normal);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a1.req_id, 10_000);
        t.memory_reserved_mb = 11_849;
        t.memory_pressure = true;
    }

    let demand = c.demand_snapshot();
    let in_flight = demand
        .work
        .iter()
        .find(|w| w.task_id == Some(10) && w.in_flight)
        .expect("running Shared attempt must be marked in_flight");
    assert_eq!(in_flight.queue_wait_secs, 0.);
    // Under memory_pressure, the lone running chunk claims the worker's idle memory budget.
    assert_eq!(in_flight.min_memory_mb, 21_214);

    let queued = demand
        .work
        .iter()
        .find(|w| w.task_id == Some(11) && !w.in_flight)
        .expect("blocked batch must appear as queued slice");
    assert!(queued.queue_wait_secs >= 319.);
    assert_eq!(queued.min_memory_mb, 11_849);

    let worker = &c.snapshot().workers[0];
    let pool = worker_capacity(worker, &demand);
    assert_eq!(pool.len(), 1);
    assert_eq!(pool[0].memory_mb, 21_214);

    // Even when memory_waiters holds a dispatched attempt, it remains visible to autoscaler.
    {
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.wait_reason = Some("memory".into());
        t.memory_waiters = vec![a1.req_id];
    }
    let waiting_demand = c.demand_snapshot();
    assert!(waiting_demand.memory_wait_core_secs > 0.);
    assert!(
        waiting_demand
            .work
            .iter()
            .any(|w| w.task_id == Some(10) && !w.in_flight)
    );
    assert!(waiting_demand.scalable_core_secs() >= waiting_demand.memory_wait_core_secs);

    // Active policy sees overdue work and scales up once debounce elapses.
    let settings = AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        boot_estimate_secs: 120,
        max_instances: 4,
        ..Default::default()
    };
    let candidate = Capacity {
        threads: 64,
        ready_secs: 120.,
        memory_mb: 209_715,
        capabilities: WorkerCapabilities::new(true),
    };
    let mut policy = ScalingPolicy::default();
    let now = Instant::now();
    let d0 = policy.decide(now, &settings, demand.clone(), &pool, &candidate, 0);
    assert_eq!(d0.reason, "debouncing");
    let d60 = policy.decide(
        now + Duration::from_secs(60),
        &settings,
        demand,
        &pool,
        &candidate,
        0,
    );
    assert_eq!(d60.reason, "scale_up");
    assert_eq!(d60.requested_instances, 1);
}

fn candidate_req(count: usize) -> ComputeRequest {
    ComputeRequest::EvalCandidates(EvalCandidatesBatch {
        eval: qsuite_eval::EvalConfig::new("2024-01-02".parse().unwrap()),
        fp: Default::default(),
        quality_gate: Default::default(),
        warmup_days: 4,
        probe: false,
        extra_fields: vec![],
        items: (0..count)
            .map(|i| EvalCandidateItem {
                key_id: i,
                candidate_index: i,
                expr_toml: "[steps]\noutput='close'".into(),
                unflipped_toml: None,
            })
            .collect(),
    })
}

#[test]
fn autoscaler_dual_inflight_memory_pressure_toggle_preserves_parallel_progress() {
    let settings = AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        boot_estimate_secs: 120,
        max_instances: 16,
        ..Default::default()
    };
    let aliyun = qsuite_storage::config::AliyunAutoscalerConfig {
        instance_types: vec!["ecs.g8a.16xlarge".into()],
        ..Default::default()
    };
    let (specs, disabled) = crate::resolve_instance_specs(&aliyun);
    assert!(disabled.is_empty());

    let set_unit = |c: &Arc<WorkerCluster>, kind: ComputeKind, unit: f64| {
        let mut s = c.scheduler.lock().unwrap();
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
    };

    // Case 1: 4-core / 22,214 MB local worker running two 2-core 8,000 MB Shared tasks in parallel
    // (each 500 core-secs initial -> 380 core-secs remaining at t=60s, i.e., 190s wall time),
    // plus one queued 2-core 4,000 MB 100 core-secs task (50s wall time) already waited 60s.
    // Total latency = 60 + 190 + 50 = 300s == target_backlog_secs => within_target for BOTH
    // memory_pressure=false and memory_pressure=true.
    //
    // Case 2: 4-core node throttled to effective_threads=2, two 1-core 8,000 MB Shared tasks
    // (each 250 core-secs initial -> 190 core-secs remaining at t=60s, 190s parallel on 2 cores)
    // + one queued 2-core 4,000 MB 100 core-secs task (50s) waited 60s => ETA=240s, within_target.
    for (label, eff_threads, task_par, inflight_unit, expected_rem) in [
        ("4c_dual_2c", 4usize, 2usize, 500., 380.),
        ("4c_throttled_2c_dual_1c", 2, 1, 250., 190.),
    ] {
        for pressured in [false, true] {
            let (_dir, c) = cluster();
            set_unit(&c, ComputeKind::EvalSeeds, inflight_unit);
            set_unit(&c, ComputeKind::EvalCandidates, 50.);
            let (mut n, _rx) = node(1, 4);
            n.hello.total_memory_mb = 32_768;
            n.hello.memory_limit_mb = 22_214;
            n.telemetry.effective_threads = eff_threads;
            n.telemetry.memory_safe_limit_mb = 22_214;
            n.telemetry.non_reclaimable_baseline_mb = 0;
            c.nodes.lock().unwrap().insert(1, n);

            let make_inflight_batch = |id: u64| {
                let mut input = Input::new(seeds(1), None).unwrap();
                input.max_parallelism = task_par;
                let mut b = batch(id as i64, id, Arc::new(input));
                b.explicit_demand = Some(ResourceDemand {
                    memory_mb: 8_000,
                    ..Default::default()
                });
                b
            };
            c.scheduler
                .lock()
                .unwrap()
                .submit(make_inflight_batch(10), TaskPriority::Normal);
            let (a1, _r1) = c.allocate(10, None).unwrap().unwrap();
            assert_eq!(a1.load.threads, task_par, "{label}");

            c.scheduler
                .lock()
                .unwrap()
                .submit(make_inflight_batch(11), TaskPriority::Normal);
            let (a2, _r2) = c.allocate(11, None).unwrap().unwrap();
            assert_eq!(a2.load.threads, task_par, "{label}");

            let mut queued_input = Input::new(candidate_req(2), None).unwrap();
            queued_input.max_parallelism = 2;
            let mut b3 = batch(12, 12, Arc::new(queued_input));
            b3.explicit_demand = Some(ResourceDemand {
                memory_mb: 4_000,
                ..Default::default()
            });
            // Wait 59s (< 60s minus test execution jitter) so queue_wait + 190s + 50s <= 300s.
            let waited = Instant::now() - Duration::from_secs(59);
            b3.submitted_at = waited;
            b3.wait_started_at = Some(waited);
            b3.shortage = b3.explicit_demand;
            c.scheduler.lock().unwrap().submit(b3, TaskPriority::Normal);

            {
                let mut nodes = c.nodes.lock().unwrap();
                let t = &mut nodes.get_mut(&1).unwrap().telemetry;
                t.report_seq += 1;
                t.request_running_ms.insert(a1.req_id, 60_000);
                t.request_running_ms.insert(a2.req_id, 60_000);
                t.memory_reserved_mb = 16_000;
                t.memory_pressure = pressured;
            }

            let demand = c.demand_snapshot();
            let in_flight: Vec<_> = demand.work.iter().filter(|w| w.in_flight).collect();
            assert_eq!(in_flight.len(), 2, "{label} pressured={pressured}");
            for s in &in_flight {
                assert!(
                    (s.core_secs - expected_rem).abs() < 1e-6,
                    "{label} pressured={pressured} got={} expected={expected_rem}",
                    s.core_secs
                );
                assert_eq!(s.parallelism, task_par);
                if pressured {
                    // Memory pressure splits idle_mem_mb once across the 2 running Shared tasks
                    // (11,107 MB each) rather than inflating each to 22,214 MB.
                    assert_eq!(s.min_memory_mb, 11_107);
                } else {
                    assert_eq!(s.min_memory_mb, 8_000);
                }
            }

            let worker = &c.snapshot().workers[0];
            let pool = worker_capacity(worker, &demand);
            assert_eq!(pool[0].threads, eff_threads, "{label}");
            let mut policy = ScalingPolicy::default();
            let now = Instant::now();
            let (d0, l0) =
                policy.decide_multi_slice(now, &settings, demand.clone(), &pool, &specs, vec![], 0);
            let (d60, l60) = policy.decide_multi_slice(
                now + Duration::from_secs(60),
                &settings,
                demand,
                &pool,
                &specs,
                vec![],
                0,
            );
            assert_eq!(
                d0.reason, "within_target",
                "{label} pressured={pressured} eta={:?} gap={}",
                d0.eta_secs, d0.gap_core_secs
            );
            assert_eq!(d60.reason, "within_target", "{label} pressured={pressured}");
            assert!((d60.eta_secs.unwrap() - 240.).abs() < 1e-3, "{label}");
            assert_eq!(d60.requested_instances, 0, "{label}");
            assert!(l0.is_empty() && l60.is_empty(), "{label}");
        }
    }

    // Also verify memory_pressure STILL prevents a queued task from squeezing into idle cores
    // while two 1-core in-flight tasks hold the node under pressure.
    let (_dir, c) = cluster();
    set_unit(&c, ComputeKind::EvalSeeds, 250.);
    set_unit(&c, ComputeKind::EvalCandidates, 100.);
    let (mut n, _rx) = node(1, 4);
    n.hello.total_memory_mb = 32_768;
    n.hello.memory_limit_mb = 22_214;
    n.telemetry.memory_safe_limit_mb = 22_214;
    c.nodes.lock().unwrap().insert(1, n);

    let mut req_ids = Vec::new();
    for id in [20u64, 21u64] {
        let mut input = Input::new(seeds(1), None).unwrap();
        input.max_parallelism = 1;
        let mut b = batch(id as i64, id, Arc::new(input));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 8_000,
            ..Default::default()
        });
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
        let (a, _r) = c.allocate(id, None).unwrap().unwrap();
        req_ids.push(a.req_id);
    }
    {
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        for req_id in req_ids {
            t.request_running_ms.insert(req_id, 10_000);
        }
        t.memory_reserved_mb = 16_000;
        t.memory_pressure = true;
    }
    let mut queued_input = Input::new(candidate_req(2), None).unwrap();
    queued_input.max_parallelism = 2;
    let mut bq = batch(22, 22, Arc::new(queued_input));
    bq.explicit_demand = Some(ResourceDemand {
        memory_mb: 4_000,
        ..Default::default()
    });
    c.scheduler.lock().unwrap().submit(bq, TaskPriority::Normal);

    let demand = c.demand_snapshot();
    let worker = &c.snapshot().workers[0];
    let pool = worker_capacity(worker, &demand);
    let mut policy = ScalingPolicy::default();
    let (d, _) =
        policy.decide_multi_slice(Instant::now(), &settings, demand, &pool, &specs, vec![], 0);
    // Two 1-core in-flight tasks take 240s in parallel; queued 200 core-secs / 2 cores = 100s
    // must wait behind memory_pressure (total ETA = 340s > 300s) instead of squeezing into the
    // 2 idle cores!
    assert_eq!(d.reason, "debouncing");
    assert!((d.eta_secs.unwrap() - 340.).abs() < 1e-2);
}

#[derive(Default)]
struct LoopbackEcs {
    instances: BTreeMap<String, serde_json::Value>,
    run_instances_calls: usize,
}

async fn start_loopback_ecs() -> (String, Arc<Mutex<LoopbackEcs>>) {
    use axum::{
        Json, Router,
        extract::{Query, State},
        http::{HeaderMap, Method, StatusCode},
        routing::get,
    };
    use serde_json::{Value, json};

    async fn rpc(
        State(mock): State<Arc<Mutex<LoopbackEcs>>>,
        _method: Method,
        headers: HeaderMap,
        Query(p): Query<HashMap<String, String>>,
    ) -> (StatusCode, Json<Value>) {
        let mut ecs = mock.lock().unwrap();
        match headers["x-acs-action"].to_str().unwrap() {
            "DescribeInstances" => {
                let rows: Vec<&Value> = ecs.instances.values().collect();
                (
                    StatusCode::OK,
                    Json(json!({
                        "TotalCount": rows.len(),
                        "Instances": { "Instance": rows }
                    })),
                )
            }
            "DescribeImages" => (
                StatusCode::OK,
                Json(json!({
                    "Images": { "Image": [{ "ImageId": "img-13", "ImageName": "DEBIAN_13_x64", "CreationTime": "2026-02-01T00:00:00Z" }] }
                })),
            ),
            "RunInstances" => {
                ecs.run_instances_calls += 1;
                let id = format!("i-{}", ecs.instances.len() + 1);
                let ty = p["InstanceType"].clone();
                let inst = json!({
                    "InstanceId": id,
                    "InstanceName": p["InstanceName"],
                    "HostName": p["HostName"],
                    "InstanceType": ty,
                    "ZoneId": "cn-test-a",
                    "Status": "Running",
                    "VpcAttributes": { "VSwitchId": "vsw-a", "PrivateIpAddress": { "IpAddress": ["127.0.0.1"] } },
                    "Cpu": 64,
                    "Memory": 262_144,
                    "InstanceChargeType": "PostPaid",
                    "SpotStrategy": p["SpotStrategy"],
                    "CreationTime": Utc::now().to_rfc3339(),
                    "Tags": {
                        "Tag": [
                            { "TagKey": "qsuite:managed", "TagValue": "cloud-worker" },
                            { "TagKey": "qsuite:cluster", "TagValue": "default" },
                            { "TagKey": "qsuite:op_id", "TagValue": p["ClientToken"] }
                        ]
                    }
                });
                ecs.instances.insert(id.clone(), inst);
                (
                    StatusCode::OK,
                    Json(json!({ "InstanceIdSets": { "InstanceIdSet": [id] } })),
                )
            }
            other => panic!("unexpected ECS action: {other}"),
        }
    }

    let mock = Arc::new(Mutex::new(LoopbackEcs::default()));
    let router = Router::new()
        .route("/", get(rpc).post(rpc))
        .with_state(mock.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (endpoint, mock)
}

fn prod_reconcile_fixture(
    endpoint: String,
) -> (
    tempfile::TempDir,
    JobsConfig,
    Arc<WorkerCluster>,
    crate::autoscaler::CloudAutoscaler,
) {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().into(), PathSource::Derived);
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = true;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:7879".parse().unwrap()),
        auth_token: Some("worker-token".into()),
        ..Default::default()
    });
    cfg.autoscaler = qsuite_storage::config::AutoscalerConfig {
        enabled: true,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        idle_shutdown_secs: 600,
        boot_estimate_secs: 120,
        max_instances: 16,
        aliyun: Some(qsuite_storage::config::AliyunAutoscalerConfig {
            endpoint: Some(endpoint),
            access_key_id: "access-id".into(),
            access_key_secret: "private-key".into(),
            region_id: "cn-test".into(),
            security_group_id: "sg".into(),
            master_private_ip: "10.0.0.1".into(),
            master_worker_port: Some(7879),
            instance_types: vec!["ecs.g8a.16xlarge".into()],
            vswitch_ids: vec!["vsw-a".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    let store = crate::Store::open(&cfg.layout, &cfg.storage, false).unwrap();
    let cluster = WorkerCluster::new(&cfg, store.pool().clone(), Arc::default()).unwrap();
    let autoscaler = crate::autoscaler::CloudAutoscaler::new(&cfg, &store).unwrap();
    let (mut local, _rx) = node(1, 4);
    local.hello.total_memory_mb = 32_768;
    local.hello.memory_limit_mb = 22_214;
    local.telemetry.memory_safe_limit_mb = 22_214;
    cluster.nodes.lock().unwrap().insert(1, local);
    (dir, cfg, cluster, autoscaler)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_reconcile_cross_tick_35_overdue_tasks_launches_strictly_once() {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);

    {
        let mut s = cluster.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::EvalCandidates, 1_000.),
            (ComputeKind::EvalSeeds, 16.),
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

    // 1 indivisible in-flight task (parallelism=4, 1,000 core-secs, 11,849 MB) on 4C / 22,214 MB local.
    let mut inf_input = Input::new(candidate_req(1), None).unwrap();
    inf_input.max_parallelism = 4;
    let mut b_inf = batch(1, 1, Arc::new(inf_input));
    b_inf.explicit_demand = Some(ResourceDemand {
        memory_mb: 11_849,
        ..Default::default()
    });
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(b_inf, TaskPriority::Normal);
    let (a_inf, _reply) = cluster.allocate(1, None).unwrap().unwrap();
    assert_eq!(a_inf.load.threads, 4);
    assert!((a_inf.chunk.estimate - 1_000.).abs() < 1e-6);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_inf.req_id, 1);
        t.memory_reserved_mb = 11_849;
    }

    // 35 queued tasks (parallelism=4, 64 core-secs, 512 MB, initial wait 311..345s).
    for idx in 0..35u64 {
        let mut q_input = Input::new(seeds(4), None).unwrap();
        q_input.max_parallelism = 4;
        let id = 100 + idx;
        let mut b = batch(id as i64, id, Arc::new(q_input));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 512,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(311 + idx);
        b.submitted_at = waited;
        b.wait_started_at = Some(waited);
        b.shortage = b.explicit_demand;
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
    }

    // Tick at t=60s (debounce satisfied): must launch strictly 1 x 64C Spot.
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
    let snap60 = autoscaler.snapshot(&cluster);
    assert_eq!(snap60.instances.len(), 1);
    assert_eq!(snap60.decision.reason, "scale_up");

    // Tick at t=61s and t=65s: 1 x 64C Spot is booting (forward_gap == 0, ETA == 250s <= 300s).
    // Must NOT launch any additional instances despite sunk 311..345s queue_wait_secs.
    for tick_label in ["t=61s", "t=65s"] {
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, "within_target",
            "{tick_label} eta={:?} projected={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
        assert!((snap.decision.eta_secs.unwrap() - 250.).abs() < 1.);
        assert_eq!(snap.decision.requested_instances, 0, "{tick_label}");
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            1,
            "{tick_label} must not overscale"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_reconcile_17_eval_seeds_advancing_inflight_no_cross_tick_overscale() {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);

    // 1 indivisible advancing in-flight EvalCandidates batch (1,000 core-secs -> 980 remaining at
    // t=65s => 245s ETA) + 17 queued EvalSeeds batches (each 128 core-secs, waited 315..331s).
    {
        let mut s = cluster.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::EvalCandidates, 1_000.),
            (ComputeKind::EvalSeeds, 32.),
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
    let mut inf_input = Input::new(candidate_req(1), None).unwrap();
    inf_input.max_parallelism = 4;
    let b_inf = batch(1, 1, Arc::new(inf_input));
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(b_inf, TaskPriority::Normal);
    let (a_inf, _reply) = cluster.allocate(1, None).unwrap().unwrap();
    assert_eq!(a_inf.load.threads, 4);
    assert!((a_inf.chunk.estimate - 1_000.).abs() < 1e-6);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_inf.req_id, 1);
    }

    // 17 queued EvalSeeds batches with overdue wait age (total 17 * 128 = 2,176 core-secs).
    for idx in 0..17u64 {
        let mut q_input = Input::new(seeds(4), None).unwrap();
        q_input.max_parallelism = 4;
        let id = 200 + idx;
        let mut b = batch(id as i64, id, Arc::new(q_input));
        let waited = Instant::now() - Duration::from_secs(315 + idx);
        b.submitted_at = waited;
        b.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
    }

    // t=60s: launches 1 x 64C Spot.
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // t=65s: in-flight advances by 5s (20 core-secs consumed -> 980 remaining, ETA=245s).
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_inf.req_id, 5_000);
    }
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let snap65 = autoscaler.snapshot(&cluster);
    assert_eq!(snap65.decision.reason, "within_target");
    assert!((snap65.decision.eta_secs.unwrap() - 245.).abs() < 1.);
    assert_eq!(snap65.decision.requested_instances, 0);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_reconcile_booting_spot_scales_to_two_when_forward_gap_positive() {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);

    // Wave 1: 10,000 core-secs (fits on 4C local + 1 x 64C booting: 1,200 + 11,520 = 12,720).
    cluster.forecast(SupplyForecast::legacy(
        1,
        1,
        ComputeKind::EvalSeeds,
        20_000,
        256,
        Instant::now() + Duration::from_secs(600),
    ));
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Next tick with Wave 1 only: 1 x 64C booting covers it -> within_target and resets debounce.
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(
        autoscaler.snapshot(&cluster).decision.reason,
        "within_target"
    );
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Wave 2 arrives while 1 x 64C is still booting: total 22,000 core-secs => forward_gap > 0!
    cluster.forecast(SupplyForecast::legacy(
        2,
        1,
        ComputeKind::EvalSeeds,
        24_000,
        256,
        Instant::now() + Duration::from_secs(600),
    ));
    // First reconcile starts fresh debounce (since wave 1 was covered), then at t+60s scales to 2.
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(autoscaler.snapshot(&cluster).decision.reason, "debouncing");
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 2);
    assert_eq!(autoscaler.snapshot(&cluster).instances.len(), 2);

    // Next tick with 2 x 64C booting covers 22,000 core-secs (1,200 + 23,040 = 24,240) => no 3rd VM.
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    assert_eq!(
        autoscaler.snapshot(&cluster).decision.reason,
        "within_target"
    );
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 2);
}
