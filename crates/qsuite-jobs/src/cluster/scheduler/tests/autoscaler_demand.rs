use super::*;
use crate::autoscaler::{AutoscalerRuntimeSettings, ScalingPolicy, worker_capacity};

fn set_unit(cluster: &WorkerCluster, kind: ComputeKind, unit: f64) {
    let mut s = cluster.scheduler.lock().unwrap();
    s.costs.insert(
        format!("{kind:?}"),
        ComputeCostStat {
            compute_kind: format!("{kind:?}"),
            cost_version: VERSION,
            work_unit: "item".into(),
            ema_core_secs_per_unit: unit,
            sample_count: 10,
            updated_at: Utc::now().to_rfc3339(),
        },
    );
}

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
    // Under memory_pressure, the host carries the pressure lock while the in-flight slice
    // keeps its exact releasable reservation without inflation.
    assert_eq!(in_flight.min_memory_mb, 11_849);
    assert!(demand.host_budgets[&1].memory_pressure);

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
    let candidate = Capacity::host(64, 120., 209_715, WorkerCapabilities::new(true));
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
                assert_eq!(s.min_memory_mb, 8_000);
            }
            assert_eq!(demand.host_budgets[&1].memory_pressure, pressured);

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
    let mut _replies = Vec::new();
    for id in [20u64, 21u64] {
        let mut input = Input::new(seeds(1), None).unwrap();
        input.max_parallelism = 1;
        let mut b = batch(id as i64, id, Arc::new(input));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 8_000,
            ..Default::default()
        });
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
        let (a, r) = c.allocate(id, None).unwrap().unwrap();
        req_ids.push(a.req_id);
        _replies.push(r);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_dual_pressured_nodes_pin_inflight_hosts_and_scale_matching_allocate() {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);

    // Two 4-core / 22,214 MB nodes (id=1 local, id=2 fixed remote), both throttled to
    // effective_threads=2 and under memory_pressure=true.
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n1 = nodes.get_mut(&1).unwrap();
        n1.telemetry.effective_threads = 2;
        let (mut n2, _rx2) = node(2, 4);
        n2.hello.total_memory_mb = 32_768;
        n2.hello.memory_limit_mb = 22_214;
        n2.telemetry.effective_threads = 2;
        n2.telemetry.memory_safe_limit_mb = 22_214;
        nodes.insert(2, n2);
    }

    {
        let mut s = cluster.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::EvalSeeds, 250.),
            (ComputeKind::EvalCandidates, 100.),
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

    // Pin 1 x 1-core / 16,000 MB / 250 core-secs Shared in-flight task onto each node.
    let mut attempts = Vec::new();
    let mut _replies = Vec::new();
    for (bid, wid) in [(10u64, 1u64), (11u64, 2u64)] {
        let mut input = Input::new(seeds(1), None).unwrap();
        input.max_parallelism = 1;
        let mut b = batch(bid as i64, bid, Arc::new(input));
        b.pinned_worker = Some(wid);
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
        let (a, r) = cluster.allocate(bid, None).unwrap().unwrap();
        assert_eq!(a.worker, wid);
        assert_eq!(a.load.threads, 1);
        attempts.push((wid, a.req_id));
        _replies.push(r);
    }
    // Advance both in-flight tasks by 60s (190 core-secs remaining on each) and mark pressured.
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        for (wid, req_id) in attempts {
            let t = &mut nodes.get_mut(&wid).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(req_id, 60_000);
            t.memory_reserved_mb = 16_000;
            t.memory_pressure = true;
        }
    }

    // Enqueue 1 x 2-core / 4,000 MB / 200 core-secs task (waited 60s).
    let mut q_input = Input::new(candidate_req(2), None).unwrap();
    q_input.max_parallelism = 2;
    let mut bq = batch(12, 12, Arc::new(q_input));
    bq.explicit_demand = Some(ResourceDemand {
        memory_mb: 4_000,
        ..Default::default()
    });
    let waited = Instant::now() - Duration::from_secs(60);
    bq.submitted_at = waited;
    bq.wait_started_at = Some(waited);
    bq.shortage = bq.explicit_demand;
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bq, TaskPriority::Normal);

    // Real allocate() must refuse both pressured nodes.
    assert!(cluster.allocate(12, None).unwrap().is_none());

    // Snapshot pins each in-flight slice to its true host_worker_id (1 and 2).
    let demand = cluster.demand_snapshot();
    assert!(demand.releases.is_empty());
    let mut hosts: Vec<u64> = demand
        .work
        .iter()
        .filter(|w| w.in_flight)
        .filter_map(|w| w.host_worker_id)
        .collect();
    hosts.sort_unstable();
    assert_eq!(hosts, vec![1, 2]);

    // Simulator must NOT migrate both in-flight tasks onto one node: ETA = 190 + 100 = 290s,
    // total latency = 60 + 290 = 350s > 300s => scales up 1 Spot at t=60s!
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let snap = autoscaler.snapshot(&cluster);
    assert_eq!(snap.decision.reason, "scale_up");
    assert!((snap.decision.eta_secs.unwrap() - 290.).abs() < 1.);
    assert_eq!(snap.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_non_uniform_memory_reservation_matches_allocate_without_overscale() {
    // Compare non-uniform (15,000 + 1,000 MB) and equal control (8,000 + 8,000 MB)
    // on a single 4-core / 22,214 MB non-pressured node (reserved=16,000, used=1,000 =>
    // current_mem_avail = 5,214 MB >= 4,000 MB queued task).
    for (label, mem_a, mem_b) in [
        ("non_uniform_15000_1000", 15_000u64, 1_000u64),
        ("equal_control_8000_8000", 8_000, 8_000),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for (kind, unit) in [
                (ComputeKind::EvalSeeds, 240.),
                (ComputeKind::EvalCandidates, 100.),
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

        let mut req_ids = Vec::new();
        let mut _replies = Vec::new();
        for (bid, mem_mb) in [(10u64, mem_a), (11u64, mem_b)] {
            let mut input = Input::new(seeds(1), None).unwrap();
            input.max_parallelism = 1;
            let mut b = batch(bid as i64, bid, Arc::new(input));
            b.explicit_demand = Some(ResourceDemand {
                memory_mb: mem_mb,
                ..Default::default()
            });
            cluster
                .scheduler
                .lock()
                .unwrap()
                .submit(b, TaskPriority::Normal);
            let (a, r) = cluster.allocate(bid, None).unwrap().unwrap();
            assert_eq!(a.load.threads, 1);
            req_ids.push(a.req_id);
            _replies.push(r);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            for req_id in req_ids {
                t.request_running_ms.insert(req_id, 60_000);
            }
            t.memory_used_mb = 1_000;
            t.memory_reserved_mb = 16_000;
            t.memory_pressure = false;
        }

        let mut q_input = Input::new(candidate_req(2), None).unwrap();
        q_input.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_input));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // Verify simulated host budget separates exact 16,000 MB releasable reservations
        // from 1,000 MB constant resident `used`, leaving 5,214 MB >= 4,000 MB => queued
        // task runs in parallel (ETA = 180s, within_target).
        let demand = cluster.demand_snapshot();
        assert!(demand.releases.is_empty(), "{label}");
        let inflight_mem_sum: u64 = demand
            .work
            .iter()
            .filter(|w| w.in_flight)
            .map(|w| w.min_memory_mb)
            .sum();
        assert_eq!(inflight_mem_sum, 16_000, "{label}");
        assert_eq!(demand.host_budgets[&1].resident_mem_mb, 1_000, "{label}");

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, "within_target",
            "{label} eta={:?} gap={}",
            snap.decision.eta_secs, snap.decision.gap_core_secs
        );
        assert!(
            (snap.decision.eta_secs.unwrap() - 180.).abs() < 1.,
            "{label}"
        );
        assert_eq!(snap.decision.requested_instances, 0, "{label}");
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 0, "{label}");

        // Confirm real allocate() agrees and immediately admits the queued 4,000 MB task.
        let admitted = cluster.allocate(12, None).unwrap();
        assert!(
            admitted.is_some(),
            "{label}: real allocate() must admit queued task"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_draining_cloud_nodes_excluded_from_active_capacity_but_counted_in_quota() {
    #[derive(Clone, Copy)]
    enum DrainMode {
        ManualDrain,
        RetireWorker,
        ExplicitDrainingIds,
    }

    for (label, mode, cloud_count, expected_reason, expected_launches) in [
        (
            "manual_drain_1_replaces",
            DrainMode::ManualDrain,
            1usize,
            "scale_up",
            1usize,
        ),
        (
            "retire_worker_1_replaces",
            DrainMode::RetireWorker,
            1,
            "scale_up",
            1,
        ),
        (
            "explicit_draining_1_replaces",
            DrainMode::ExplicitDrainingIds,
            1,
            "scale_up",
            1,
        ),
        (
            "manual_drain_16_at_capacity",
            DrainMode::ManualDrain,
            16,
            "at_capacity",
            0,
        ),
        (
            "retire_worker_16_at_capacity",
            DrainMode::RetireWorker,
            16,
            "at_capacity",
            0,
        ),
        (
            "explicit_draining_16_at_capacity",
            DrainMode::ExplicitDrainingIds,
            16,
            "at_capacity",
            0,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);

        // Seed `cloud_count` connected managed cloud workers (64C ecs.g8a.16xlarge).
        for idx in 1..=cloud_count {
            let inst_id = format!("i-cloud-{idx}");
            let host = format!("qsuite-cloud-{idx}");
            let ip = format!("10.0.1.{idx}");
            ecs.lock().unwrap().instances.insert(
                inst_id.clone(),
                serde_json::json!({
                    "InstanceId": inst_id,
                    "InstanceName": host,
                    "HostName": host,
                    "InstanceType": "ecs.g8a.16xlarge",
                    "ZoneId": "cn-test-a",
                    "Status": "Running",
                    "VpcAttributes": { "VSwitchId": "vsw-a", "PrivateIpAddress": { "IpAddress": [ip] } },
                    "Cpu": 64,
                    "Memory": 262_144,
                    "InstanceChargeType": "PostPaid",
                    "SpotStrategy": "SpotAsPriceGo",
                    "CreationTime": Utc::now().to_rfc3339(),
                    "Tags": {
                        "Tag": [
                            { "TagKey": "qsuite:managed", "TagValue": "cloud-worker" },
                            { "TagKey": "qsuite:cluster", "TagValue": "default" }
                        ]
                    }
                }),
            );
            let wid = 100 + idx as u64;
            let (mut remote, _rx) = node(wid, 64);
            remote.hello.kind = WorkerKind::Remote;
            remote.hello.name = host;
            remote.hello.total_memory_mb = 262_144;
            remote.hello.memory_limit_mb = 209_715;
            remote.peer = format!("{ip}:9000").parse().unwrap();
            cluster.nodes.lock().unwrap().insert(wid, remote);
            match mode {
                DrainMode::ManualDrain => {
                    cluster.manual_drain(wid, true);
                }
                DrainMode::RetireWorker => {
                    cluster.retire_worker(wid);
                }
                DrainMode::ExplicitDrainingIds => {
                    cluster.drain_worker(wid);
                    // Mark explicit pending delete op so State::plan inserts inst_id into draining_ids.
                    autoscaler.mark_draining_for_test(&inst_id);
                }
            }
        }

        // Single queued EvalSeeds batch: 1,000 core-secs, parallelism=64, waited 311s.
        let mut q_input = Input::new(seeds(2_000), None).unwrap();
        q_input.max_parallelism = 64;
        let mut bq = batch(500, 500, Arc::new(q_input));
        let waited = Instant::now() - Duration::from_secs(311);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // At t=60s: draining cloud nodes must NOT count as active_cloud_instances (so 1 draining
        // cloud node launches 1 replacement Spot), yet MUST still count in quota (so 16 draining
        // cloud nodes return at_capacity with 0 launches).
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} gap={}",
            snap.decision.eta_secs, snap.decision.gap_core_secs
        );
        assert_eq!(
            snap.decision.requested_instances, expected_launches,
            "{label}"
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "{label}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_staggered_release_preserves_resident_used_mem_matching_settle() {
    // Blocker 1: 4C / 22,214 MB node with constant resident used=1,001 MB, two 1-core Shared
    // in-flight tasks (15,000 MB / 240s and 1,000 MB / 150s) at t=60s (180s & 90s remaining),
    // and queued 2-core / 200 core-secs task waited 60s.
    // Settling the short 1,000 MB task leaves 22,214 - 1,001 - 15,000 = 6,213 MB (NOT 6,713 MB):
    // 6,400 MB and 6,214 MB must wait until t=180s (ETA=280s, scale_up=1), while 6,000 MB enters
    // immediately at t=90s (ETA=190s, within_target=0).
    for (
        label,
        queued_mem_mb,
        expected_reason,
        expected_eta,
        expected_launches,
        admit_after_short,
    ) in [
        (
            "queued_6400_blocked_until_240s",
            6_400u64,
            "scale_up",
            280.,
            1usize,
            false,
        ),
        (
            "queued_6214_boundary_blocked",
            6_214,
            "scale_up",
            280.,
            1,
            false,
        ),
        (
            "queued_6000_control_admitted_at_150s",
            6_000,
            "within_target",
            190.,
            0,
            true,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        // Long task: 15,000 MB / 240s (ScreenTop5, 1 item).
        let mut top5 = top5_request();
        top5.items.truncate(1);
        let long_req = ComputeRequest::ScreenTop5(top5);
        let mut long_in = Input::new(long_req, None).unwrap();
        let long_units = long_in.units(0..1).max(1) as f64;
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for (kind, unit) in [
                (ComputeKind::ScreenTop5, 240. / long_units),
                (ComputeKind::EvalSeeds, 150.),
                (ComputeKind::EvalCandidates, 100.),
            ] {
                s.costs.insert(
                    format!("{kind:?}"),
                    ComputeCostStat {
                        compute_kind: format!("{kind:?}"),
                        cost_version: VERSION,
                        work_unit: "item".into(),
                        ema_core_secs_per_unit: unit,
                        sample_count: 10,
                        updated_at: Utc::now().to_rfc3339(),
                    },
                );
            }
        }
        long_in.max_parallelism = 1;
        let mut b_long = batch(10, 10, Arc::new(long_in));
        b_long.explicit_demand = Some(ResourceDemand {
            memory_mb: 15_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_long, TaskPriority::Normal);
        let (a_long, _r_long) = cluster.allocate(10, None).unwrap().unwrap();
        assert!((a_long.chunk.estimate - 240.).abs() < 1e-3);

        // Short task: 1,000 MB / 150s (EvalSeeds, 1 item).
        let mut short_in = Input::new(seeds(1), None).unwrap();
        short_in.max_parallelism = 1;
        let mut b_short = batch(11, 11, Arc::new(short_in));
        b_short.explicit_demand = Some(ResourceDemand {
            memory_mb: 1_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_short, TaskPriority::Normal);
        let (a_short, _r_short) = cluster.allocate(11, None).unwrap().unwrap();
        assert!((a_short.chunk.estimate - 150.).abs() < 1e-3);

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_long.req_id, 60_000);
            t.request_running_ms.insert(a_short.req_id, 60_000);
            t.memory_used_mb = 1_001;
            t.memory_reserved_mb = 16_000;
            t.memory_pressure = false;
        }

        let mut q_in = Input::new(candidate_req(2), None).unwrap();
        q_in.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: queued_mem_mb,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // Verify constant resident used=1,001 is separated from releasable [15,000, 1,000].
        let demand = cluster.demand_snapshot();
        assert_eq!(demand.host_budgets[&1].resident_mem_mb, 1_001, "{label}");
        let mut rel_mems: Vec<u64> = demand
            .work
            .iter()
            .filter(|w| w.in_flight)
            .map(|w| w.min_memory_mb)
            .collect();
        rel_mems.sort_unstable();
        assert_eq!(rel_mems, vec![1_000, 15_000], "{label}");

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, expected_reason, "{label}");
        assert!(
            (snap.decision.eta_secs.unwrap() - expected_eta).abs() < 1.,
            "{label} eta={:?} expected={expected_eta}",
            snap.decision.eta_secs
        );
        assert_eq!(
            snap.decision.requested_instances, expected_launches,
            "{label}"
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "{label}"
        );

        // Real settle() of the short 1,000 MB task must agree with the simulator:
        // used remains 1,001 MB, reserved drops to 15,000 MB => 6,213 MB available.
        assert!(cluster.scheduler.lock().unwrap().settle(
            &a_short,
            ChunkExecStats::default(),
            true,
            true
        ));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a_short.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.remove(&a_short.req_id);
            n.telemetry.memory_used_mb = 1_001;
            n.telemetry.memory_reserved_mb = 15_000;
        }
        let after_short = cluster.allocate(12, None).unwrap();
        assert_eq!(
            after_short.is_some(),
            admit_after_short,
            "{label}: real allocate() after settling short task"
        );
        if !admit_after_short {
            assert!(cluster.scheduler.lock().unwrap().settle(
                &a_long,
                ChunkExecStats::default(),
                true,
                true
            ));
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a_long.req_id);
                n.telemetry.report_seq += 1;
                n.telemetry.request_running_ms.remove(&a_long.req_id);
                n.telemetry.memory_used_mb = 1_001;
                n.telemetry.memory_reserved_mb = 0;
            }
            assert!(
                cluster.allocate(12, None).unwrap().is_some(),
                "{label}: real allocate() must admit once long task settles"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_inflight_stays_host_pinned_when_safe_memory_limit_drops() {
    // Blocker 2: two 4C (effective 2C) nodes each already running a 16,000 MB / 250s Shared
    // in-flight task (190s remaining at t=60s). When telemetry lowers memory_safe_limit_mb
    // to 15,000 MB (< 16,000 MB), both in-flight tasks must remain pinned to their true hosts
    // (never dropped to ETA=None / no_speedup), blocking the queued 4,000 MB task until t=190s
    // => ETA = 290s, scale_up 1 Spot.
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let local = nodes.get_mut(&1).unwrap();
        local.telemetry.effective_threads = 2;
        let (mut second, _rx2) = node(2, 4);
        second.hello.total_memory_mb = 32_768;
        second.hello.memory_limit_mb = 22_214;
        second.telemetry.memory_safe_limit_mb = 22_214;
        second.telemetry.effective_threads = 2;
        nodes.insert(2, second);
    }
    {
        let mut s = cluster.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::EvalSeeds, 250.),
            (ComputeKind::EvalCandidates, 100.),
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

    let mut attempts = Vec::new();
    let mut _replies = Vec::new();
    for (bid, wid) in [(10u64, 1u64), (11u64, 2u64)] {
        let mut input = Input::new(seeds(1), None).unwrap();
        input.max_parallelism = 1;
        let mut b = batch(bid as i64, bid, Arc::new(input));
        b.pinned_worker = Some(wid);
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
        let (a, r) = cluster.allocate(bid, None).unwrap().unwrap();
        assert_eq!(a.worker, wid);
        attempts.push((wid, a.req_id));
        _replies.push(r);
    }
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        for (wid, req_id) in attempts {
            let t = &mut nodes.get_mut(&wid).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(req_id, 60_000);
            t.memory_reserved_mb = 16_000;
            // Safe limit drops below the already-running 16,000 MB task!
            t.memory_safe_limit_mb = 15_000;
            t.memory_pressure = false;
        }
    }

    let mut q_in = Input::new(candidate_req(2), None).unwrap();
    q_in.max_parallelism = 2;
    let mut bq = batch(12, 12, Arc::new(q_in));
    bq.explicit_demand = Some(ResourceDemand {
        memory_mb: 4_000,
        ..Default::default()
    });
    let waited = Instant::now() - Duration::from_secs(60);
    bq.submitted_at = waited;
    bq.wait_started_at = Some(waited);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bq, TaskPriority::Normal);

    // Real allocate() refuses both nodes (safe=15,000 - reserved=16,000 => 0 MB available).
    assert!(cluster.allocate(12, None).unwrap().is_none());

    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let snap = autoscaler.snapshot(&cluster);
    assert_eq!(snap.decision.reason, "scale_up");
    assert!((snap.decision.eta_secs.unwrap() - 290.).abs() < 1.);
    assert_eq!(snap.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_telemetry_reserved_below_nominal_sum_matches_allocate_without_overscale() {
    // Telemetry boundary 1: two 8,000 MB in-flight tasks on 4C / 22,214 MB node, telemetry
    // reports used=1,000 MB and reserved=14,000 MB (< 16,000 nominal sum) => real available
    // is 7,214 MB, which admits a queued 7,000 MB task immediately (ETA=180s, within_target).
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    {
        let mut s = cluster.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::EvalSeeds, 240.),
            (ComputeKind::EvalCandidates, 100.),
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

    let mut req_ids = Vec::new();
    let mut _replies = Vec::new();
    for bid in [10u64, 11u64] {
        let mut input = Input::new(seeds(1), None).unwrap();
        input.max_parallelism = 1;
        let mut b = batch(bid as i64, bid, Arc::new(input));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 8_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
        let (a, r) = cluster.allocate(bid, None).unwrap().unwrap();
        req_ids.push(a.req_id);
        _replies.push(r);
    }
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        for req_id in req_ids {
            t.request_running_ms.insert(req_id, 60_000);
        }
        t.memory_used_mb = 1_000;
        t.memory_reserved_mb = 14_000;
        t.memory_pressure = false;
    }

    let mut q_in = Input::new(candidate_req(2), None).unwrap();
    q_in.max_parallelism = 2;
    let mut bq = batch(12, 12, Arc::new(q_in));
    bq.explicit_demand = Some(ResourceDemand {
        memory_mb: 7_000,
        ..Default::default()
    });
    let waited = Instant::now() - Duration::from_secs(60);
    bq.submitted_at = waited;
    bq.wait_started_at = Some(waited);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bq, TaskPriority::Normal);

    let demand = cluster.demand_snapshot();
    assert_eq!(demand.host_budgets[&1].resident_mem_mb, 1_000);
    let inflight_sum: u64 = demand
        .work
        .iter()
        .filter(|w| w.in_flight)
        .map(|w| w.min_memory_mb)
        .sum();
    assert_eq!(inflight_sum, 14_000);

    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let snap = autoscaler.snapshot(&cluster);
    assert_eq!(snap.decision.reason, "within_target");
    assert!((snap.decision.eta_secs.unwrap() - 180.).abs() < 1.);
    assert_eq!(snap.decision.requested_instances, 0);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 0);

    // Real allocate() agrees and immediately admits the queued 7,000 MB task.
    assert!(cluster.allocate(12, None).unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_staggered_release_under_memory_pressure_and_used_5000_scales_matching_allocate()
{
    // Telemetry boundary 2: 4C node throttled to effective_threads=2 with memory_pressure=true
    // and constant used=5,000 MB, running 15,000 MB / 240s + 1,000 MB / 150s Shared tasks, plus
    // queued 2C / 200 core-secs / 4,000 MB task at t=60s. Settling the short task leaves only
    // 2,214 MB (< 4,000 MB) and pressure remains active until the long task ends at t=180s
    // => ETA = 280s (NOT 235s), scale_up 1 Spot.
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        nodes.get_mut(&1).unwrap().telemetry.effective_threads = 2;
    }
    let mut top5 = top5_request();
    top5.items.truncate(1);
    let long_req = ComputeRequest::ScreenTop5(top5);
    let mut long_in = Input::new(long_req, None).unwrap();
    let long_units = long_in.units(0..1).max(1) as f64;
    {
        let mut s = cluster.scheduler.lock().unwrap();
        for (kind, unit) in [
            (ComputeKind::ScreenTop5, 240. / long_units),
            (ComputeKind::EvalSeeds, 150.),
            (ComputeKind::EvalCandidates, 100.),
        ] {
            s.costs.insert(
                format!("{kind:?}"),
                ComputeCostStat {
                    compute_kind: format!("{kind:?}"),
                    cost_version: VERSION,
                    work_unit: "item".into(),
                    ema_core_secs_per_unit: unit,
                    sample_count: 10,
                    updated_at: Utc::now().to_rfc3339(),
                },
            );
        }
    }

    long_in.max_parallelism = 1;
    let mut b_long = batch(10, 10, Arc::new(long_in));
    b_long.explicit_demand = Some(ResourceDemand {
        memory_mb: 15_000,
        ..Default::default()
    });
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(b_long, TaskPriority::Normal);
    let (a_long, _r_long) = cluster.allocate(10, None).unwrap().unwrap();
    assert!((a_long.chunk.estimate - 240.).abs() < 1e-3);

    let mut short_in = Input::new(seeds(1), None).unwrap();
    short_in.max_parallelism = 1;
    let mut b_short = batch(11, 11, Arc::new(short_in));
    b_short.explicit_demand = Some(ResourceDemand {
        memory_mb: 1_000,
        ..Default::default()
    });
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(b_short, TaskPriority::Normal);
    let (a_short, _r_short) = cluster.allocate(11, None).unwrap().unwrap();
    assert!((a_short.chunk.estimate - 150.).abs() < 1e-3);

    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_long.req_id, 60_000);
        t.request_running_ms.insert(a_short.req_id, 60_000);
        t.memory_used_mb = 5_000;
        t.memory_reserved_mb = 16_000;
        t.memory_pressure = true;
    }

    let mut q_in = Input::new(candidate_req(2), None).unwrap();
    q_in.max_parallelism = 2;
    let mut bq = batch(12, 12, Arc::new(q_in));
    bq.explicit_demand = Some(ResourceDemand {
        memory_mb: 4_000,
        ..Default::default()
    });
    let waited = Instant::now() - Duration::from_secs(60);
    bq.submitted_at = waited;
    bq.wait_started_at = Some(waited);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bq, TaskPriority::Normal);

    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let snap = autoscaler.snapshot(&cluster);
    assert_eq!(snap.decision.reason, "scale_up");
    assert!((snap.decision.eta_secs.unwrap() - 280.).abs() < 1.);
    assert_eq!(snap.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Real settle() of the short task still refuses 4,000 MB (22,214 - 5,000 - 15,000 = 2,214 MB).
    assert!(cluster.scheduler.lock().unwrap().settle(
        &a_short,
        ChunkExecStats::default(),
        true,
        true
    ));
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a_short.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.request_running_ms.remove(&a_short.req_id);
        n.telemetry.memory_used_mb = 5_000;
        n.telemetry.memory_reserved_mb = 15_000;
        n.telemetry.memory_pressure = true;
    }
    assert!(cluster.allocate(12, None).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_same_host_shared_and_serial_share_memory_pool_without_slot_duplication() {
    // Blocker 5: single 4C / 22,214 MB host (used=0, no pressure) concurrently running a
    // Shared 1C / 16,000 MB / 250s task and a Serial RunBacktest 1C / 1,000 MB / 100s task,
    // plus a queued 1C / 100 core-secs task at t=60s.
    // All slots on the host share ONE 22,214 MB memory pool:
    // - Queued 8,000 MB cannot fit when Serial finishes at t=40s (only 6,214 MB left) and must
    //   wait until Shared finishes at t=190s => ETA=290s, projected=220s, scale_up=1 Spot.
    // - Control 6,000 MB fits immediately when Serial finishes at t=40s => finishes at 140s
    //   (total 200s <= 300s, overall ETA=190s), within_target=0 Spot.
    for (
        label,
        queued_mem_mb,
        expected_reason,
        expected_eta,
        expected_proj,
        expected_launches,
        admit_after_serial,
    ) in [
        (
            "queued_8000_blocked_until_shared_finishes",
            8_000u64,
            "scale_up",
            290.,
            220.,
            1usize,
            false,
        ),
        (
            "queued_6000_control_admitted_after_serial",
            6_000,
            "within_target",
            190.,
            190.,
            0,
            true,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let caps = &mut nodes.get_mut(&1).unwrap().hello.capabilities.compute_kinds;
            if !caps.contains(&ComputeKind::RunBacktest) {
                caps.push(ComputeKind::RunBacktest);
            }
        }
        let mut bt_in = Input::new(backtest_req(Vec::new()), None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for (kind, unit) in [
                (ComputeKind::EvalSeeds, 250.),
                (ComputeKind::RunBacktest, 100. / bt_units),
                (ComputeKind::EvalCandidates, 100.),
            ] {
                s.costs.insert(
                    format!("{kind:?}"),
                    ComputeCostStat {
                        compute_kind: format!("{kind:?}"),
                        cost_version: VERSION,
                        work_unit: "item".into(),
                        ema_core_secs_per_unit: unit,
                        sample_count: 10,
                        updated_at: Utc::now().to_rfc3339(),
                    },
                );
            }
        }

        // Shared 1C / 16,000 MB / 250s.
        let mut sh_in = Input::new(seeds(1), None).unwrap();
        sh_in.max_parallelism = 1;
        let mut b_sh = batch(10, 10, Arc::new(sh_in));
        b_sh.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_sh, TaskPriority::Normal);
        let (a_sh, _r_sh) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_sh.load.occupancy, Occupancy::Shared);
        assert!((a_sh.chunk.estimate - 250.).abs() < 1e-3);

        // Serial RunBacktest 1C / 1,000 MB / 100s.
        bt_in.max_parallelism = 1;
        let mut b_bt = batch(11, 11, Arc::new(bt_in));
        b_bt.explicit_demand = Some(ResourceDemand {
            memory_mb: 1_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_bt, TaskPriority::Normal);
        let (a_bt, _r_bt) = cluster.allocate(11, None).unwrap().unwrap();
        assert_eq!(a_bt.load.occupancy, Occupancy::Serial);
        assert!((a_bt.chunk.estimate - 100.).abs() < 1e-3);

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_sh.req_id, 60_000);
            t.request_running_ms.insert(a_bt.req_id, 60_000);
            t.memory_used_mb = 0;
            t.memory_reserved_mb = 17_000;
            t.memory_pressure = false;
        }

        let mut q_in = Input::new(candidate_req(1), None).unwrap();
        q_in.max_parallelism = 1;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: queued_mem_mb,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // Single physical host in worker_capacity with 1 release (no duplicated 22,214 MB slot).
        let demand = cluster.demand_snapshot();
        let worker_snap = &cluster.snapshot().workers[0];
        let pool = worker_capacity(worker_snap, &demand);
        assert_eq!(pool.len(), 1, "{label}");
        assert_eq!(pool[0].releases.len(), 1, "{label}");
        assert_eq!(pool[0].releases[0].threads, 1, "{label}");
        assert_eq!(pool[0].releases[0].reserved_mem_mb, 1_000, "{label}");
        assert!(
            (pool[0].releases[0].ready_secs - 40.).abs() < 1e-6,
            "{label}"
        );

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, expected_reason, "{label}");
        assert!(
            (snap.decision.eta_secs.unwrap() - expected_eta).abs() < 1.,
            "{label} eta={:?}",
            snap.decision.eta_secs
        );
        assert!(
            (snap.decision.projected_eta_secs.unwrap() - expected_proj).abs() < 1.,
            "{label} proj={:?}",
            snap.decision.projected_eta_secs
        );
        assert_eq!(
            snap.decision.requested_instances, expected_launches,
            "{label}"
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "{label}"
        );

        // Real settle() of the Serial task leaves 22,214 - 16,000 = 6,214 MB available.
        assert!(cluster.scheduler.lock().unwrap().settle(
            &a_bt,
            ChunkExecStats::default(),
            true,
            true
        ));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a_bt.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.remove(&a_bt.req_id);
            n.telemetry.memory_reserved_mb = 16_000;
        }
        assert_eq!(
            cluster.allocate(12, None).unwrap().is_some(),
            admit_after_serial,
            "{label}: real allocate() after Serial settles"
        );
        if !admit_after_serial {
            assert!(cluster.scheduler.lock().unwrap().settle(
                &a_sh,
                ChunkExecStats::default(),
                true,
                true
            ));
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a_sh.req_id);
                n.telemetry.report_seq += 1;
                n.telemetry.request_running_ms.remove(&a_sh.req_id);
                n.telemetry.memory_reserved_mb = 0;
            }
            assert!(
                cluster.allocate(12, None).unwrap().is_some(),
                "{label}: real allocate() must admit after Shared settles"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_draining_cloud_node_with_inflight_keeps_finite_eta_and_clears_gap_since_after_replacement()
 {
    // Blocker 6: all 3 draining paths (manual_drain, retire_worker, explicit draining_ids)
    // while the draining cloud node STILL carries an active Shared in-flight task (tested for
    // both <=300s remaining and >300s remaining).
    // - At t=60s: ETA is finite (NEVER None) and orders exactly 1 replacement Spot.
    // - At t=61s & t=65s: ETA stays finite, 0 extra launches, and gap_since is cleanly cleared
    //   (never stuck at Some(0) / stale debounce).
    #[derive(Clone, Copy)]
    enum DrainMode {
        ManualDrain,
        RetireWorker,
        ExplicitDrainingIds,
    }
    for (label, mode, inflight_total_secs) in [
        ("manual_drain_short_inflight", DrainMode::ManualDrain, 250.),
        (
            "retire_worker_short_inflight",
            DrainMode::RetireWorker,
            250.,
        ),
        (
            "draining_ids_short_inflight",
            DrainMode::ExplicitDrainingIds,
            250.,
        ),
        ("manual_drain_long_inflight", DrainMode::ManualDrain, 420.),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for (kind, unit) in [
                (ComputeKind::EvalCandidates, inflight_total_secs),
                (ComputeKind::EvalSeeds, 0.5),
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

        let inst_id = "i-drain-inflight".to_string();
        let ip = "10.0.10.2";
        ecs.lock().unwrap().instances.insert(
            inst_id.clone(),
            serde_json::json!({
                "InstanceId": inst_id,
                "InstanceName": "qsuite-w-drain-inf",
                "HostName": "qsuite-w-drain-inf",
                "InstanceType": "ecs.g8a.16xlarge",
                "ZoneId": "cn-test-a",
                "Status": "Running",
                "VpcAttributes": { "VSwitchId": "vsw-a", "PrivateIpAddress": { "IpAddress": [ip] } },
                "Cpu": 64,
                "Memory": 262_144,
                "InstanceChargeType": "PostPaid",
                "SpotStrategy": "SpotAsPriceGo",
                "CreationTime": (Utc::now() - chrono::Duration::minutes(10)).to_rfc3339(),
                "Tags": {
                    "Tag": [
                        { "TagKey": "qsuite:managed", "TagValue": "cloud-worker" },
                        { "TagKey": "qsuite:cluster", "TagValue": "default" },
                    ]
                }
            }),
        );
        let (mut remote, _rx_remote) = node(2, 64);
        remote.hello.name = "qsuite-w-drain-inf".into();
        remote.hello.total_memory_mb = 262_144;
        remote.hello.memory_limit_mb = 209_715;
        remote.peer = format!("{ip}:9000").parse().unwrap();
        cluster.nodes.lock().unwrap().insert(2, remote);

        // Allocate an active Shared in-flight task onto cloud worker 2 before draining it.
        let mut inf_in = Input::new(candidate_req(1), None).unwrap();
        inf_in.max_parallelism = 1;
        let mut b_inf = batch(10, 10, Arc::new(inf_in));
        b_inf.pinned_worker = Some(2);
        b_inf.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_inf, TaskPriority::Normal);
        let (a_inf, _r_inf) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_inf.worker, 2);
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&2).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_inf.req_id, 60_000);
            t.memory_reserved_mb = 4_000;
        }

        // Now drain worker 2 via the selected path while its in-flight task is still running!
        match mode {
            DrainMode::ManualDrain => {
                cluster.manual_drain(2, true);
            }
            DrainMode::RetireWorker => {
                cluster.retire_worker(2);
            }
            DrainMode::ExplicitDrainingIds => {
                cluster.drain_worker(2);
                autoscaler.mark_draining_for_test(&inst_id);
            }
        }

        // Queued EvalSeeds: 1,000 core-secs, parallelism=64, waited 311s.
        let mut q_in = Input::new(seeds(2_000), None).unwrap();
        q_in.max_parallelism = 64;
        let mut bq = batch(500, 500, Arc::new(q_in));
        let waited = Instant::now() - Duration::from_secs(311);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // Tick t=60s: finite ETA (never None), launches exactly 1 replacement Spot.
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let s60 = autoscaler.snapshot(&cluster);
        assert!(
            s60.decision.eta_secs.is_some(),
            "{label} t=60s ETA must be finite"
        );
        assert_eq!(s60.decision.reason, "scale_up", "{label}");
        assert_eq!(s60.decision.requested_instances, 1, "{label}");
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1, "{label}");

        // Ticks t=61s and t=65s: replacement Spot is booting => finite ETA, 0 additional
        // launches, and gap_since is cleanly cleared (never stuck at Some).
        for elapsed_ms in [61_000u64, 65_000u64] {
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                nodes
                    .get_mut(&2)
                    .unwrap()
                    .telemetry
                    .request_running_ms
                    .insert(a_inf.req_id, elapsed_ms);
            }
            autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
            let snap = autoscaler.snapshot(&cluster);
            assert!(
                snap.decision.eta_secs.is_some(),
                "{label} t={}s ETA must stay finite",
                elapsed_ms / 1000
            );
            assert_eq!(snap.decision.requested_instances, 0, "{label}");
            assert_eq!(ecs.lock().unwrap().run_instances_calls, 1, "{label}");
            assert!(
                autoscaler.gap_since_for_test().is_none(),
                "{label} t={}s gap_since must be cleared, reason={}",
                elapsed_ms / 1000,
                snap.decision.reason
            );
            assert_eq!(snap.decision.gap_duration_secs, 0, "{label}");
            if inflight_total_secs <= 300. {
                assert_eq!(snap.decision.reason, "within_target", "{label}");
            } else {
                assert_eq!(snap.decision.reason, "no_speedup", "{label}");
            }
        }
    }
}

#[test]
fn autoscaler_fallback_worker_capacity_unconfigured_snapshot_and_odd_reserved_scaling() {
    // 1. Unconfigured CloudAutoscaler::snapshot builds pool from both active and draining
    //    in-flight workers cleanly.
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    cfg.worker.local_enabled = true;
    let store = crate::Store::open(&cfg.layout, &cfg.storage, false).unwrap();
    let cluster = WorkerCluster::new(&cfg, store.pool().clone(), Arc::default()).unwrap();
    let autoscaler = crate::autoscaler::CloudAutoscaler::new(&cfg, &store).unwrap();
    let (mut local, _rx1) = node(1, 4);
    local.hello.memory_limit_mb = 22_214;
    local.telemetry.memory_safe_limit_mb = 22_214;
    local.telemetry.memory_used_mb = 500;
    let (mut draining, _rx2) = node(2, 4);
    draining.hello.memory_limit_mb = 22_214;
    cluster.nodes.lock().unwrap().insert(1, local);
    cluster.nodes.lock().unwrap().insert(2, draining);
    cluster.manual_drain(2, true);
    let snap = autoscaler.snapshot(&cluster);
    assert!(!snap.configured);
    assert_eq!(snap.decision.online_threads, 4);

    // 2. worker_capacity fallback when host_budgets is absent still attaches releases onto
    //    one unified host without duplicating memory_mb across slots.
    let mut synthetic = SchedulerDemandSnapshot::default();
    synthetic.releases.insert(1, vec![(1, 40.)]);
    let worker_snap = cluster
        .snapshot()
        .workers
        .into_iter()
        .find(|w| w.worker_id == 1)
        .unwrap();
    let pool = worker_capacity(&worker_snap, &synthetic);
    assert_eq!(pool.len(), 1);
    assert_eq!(pool[0].resident_mem_mb, 500);
    assert_eq!(pool[0].releases.len(), 1);
    assert_eq!(pool[0].releases[0].threads, 1);
    assert_eq!(pool[0].immediate_threads(), 3);

    // 3. Largest-remainder proportional scaling when reserved < sum(req) with non-zero remainder
    //    (14,001 MB across two equal 8,000 MB tasks => 7,001 + 7,000 == 14,001 MB exact).
    let mut req_ids = Vec::new();
    let mut _replies = Vec::new();
    for bid in [10u64, 11u64] {
        let mut input = Input::new(seeds(1), None).unwrap();
        input.max_parallelism = 1;
        let mut b = batch(bid as i64, bid, Arc::new(input));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 8_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
        let (a, r) = cluster.allocate(bid, None).unwrap().unwrap();
        req_ids.push(a.req_id);
        _replies.push(r);
    }
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        for req_id in req_ids {
            t.request_running_ms.insert(req_id, 10_000);
        }
        t.memory_reserved_mb = 14_001;
    }
    let demand = cluster.demand_snapshot();
    let mut mems: Vec<u64> = demand
        .work
        .iter()
        .filter(|w| w.in_flight)
        .map(|w| w.min_memory_mb)
        .collect();
    mems.sort_unstable();
    assert_eq!(mems, vec![7_000, 7_001]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_reclaimable_cache_restores_when_last_inflight_finishes_all_three_orders() {
    // P1 regression fix: 4C / 22,214 MB host (no pressure, used=8,000 MB, reclaimable_cache=6,000 MB),
    // queued 2C / 200 core-secs / 16,000 MB waited 60s.
    // Busy host only has <=14,214 MB (<16,000 MB); once the LAST in-flight task finishes at t=160s
    // (100s remaining at t=60s), the host turns idle with no pending/unacked leases and reclaims
    // 6,000 MB => 20,214 MB >= 16,000 MB => queued runs 100s..200s => ETA=200s, within_target, 0 Spot.
    #[derive(Clone, Copy)]
    enum LastFinisher {
        SingleShared,
        DualShared,
        Serial,
    }
    for (label, kind) in [
        ("single_shared_last", LastFinisher::SingleShared),
        ("dual_shared_last", LastFinisher::DualShared),
        ("serial_last", LastFinisher::Serial),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let caps = &mut nodes.get_mut(&1).unwrap().hello.capabilities.compute_kinds;
            if !caps.contains(&ComputeKind::RunBacktest) {
                caps.push(ComputeKind::RunBacktest);
            }
        }

        let mut top5 = top5_request();
        top5.items.truncate(1);
        let mut short_in = Input::new(ComputeRequest::ScreenTop5(top5), None).unwrap();
        let short_units = short_in.units(0..1).max(1) as f64;
        let mut bt_in = Input::new(backtest_req(Vec::new()), None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for (ck, unit) in [
                (ComputeKind::EvalSeeds, 160.),
                (ComputeKind::ScreenTop5, 120. / short_units),
                (ComputeKind::RunBacktest, 160. / bt_units),
                (ComputeKind::EvalCandidates, 100.),
            ] {
                s.costs.insert(
                    format!("{ck:?}"),
                    ComputeCostStat {
                        compute_kind: format!("{ck:?}"),
                        cost_version: VERSION,
                        work_unit: "item".into(),
                        ema_core_secs_per_unit: unit,
                        sample_count: 10,
                        updated_at: Utc::now().to_rfc3339(),
                    },
                );
            }
        }

        let mut _replies = Vec::new();
        let (first_attempt, last_attempt, reserved_total) = match kind {
            LastFinisher::SingleShared => {
                let mut inp = Input::new(seeds(1), None).unwrap();
                inp.max_parallelism = 1;
                let mut b = batch(10, 10, Arc::new(inp));
                b.explicit_demand = Some(ResourceDemand {
                    memory_mb: 4_000,
                    ..Default::default()
                });
                cluster
                    .scheduler
                    .lock()
                    .unwrap()
                    .submit(b, TaskPriority::Normal);
                let (a, r) = cluster.allocate(10, None).unwrap().unwrap();
                assert!((a.chunk.estimate - 160.).abs() < 1e-3);
                _replies.push(r);
                (None, a, 4_000u64)
            }
            LastFinisher::DualShared => {
                // First Shared: 4,000 MB / 120s (ends at t=60s, while second is still running).
                short_in.max_parallelism = 1;
                let mut b1 = batch(10, 10, Arc::new(short_in));
                b1.explicit_demand = Some(ResourceDemand {
                    memory_mb: 4_000,
                    ..Default::default()
                });
                cluster
                    .scheduler
                    .lock()
                    .unwrap()
                    .submit(b1, TaskPriority::Normal);
                let (a1, r1) = cluster.allocate(10, None).unwrap().unwrap();
                assert!((a1.chunk.estimate - 120.).abs() < 1e-3);
                _replies.push(r1);

                // Second Shared (last): 4,000 MB / 160s (ends at t=100s).
                let mut inp2 = Input::new(seeds(1), None).unwrap();
                inp2.max_parallelism = 1;
                let mut b2 = batch(11, 11, Arc::new(inp2));
                b2.explicit_demand = Some(ResourceDemand {
                    memory_mb: 4_000,
                    ..Default::default()
                });
                cluster
                    .scheduler
                    .lock()
                    .unwrap()
                    .submit(b2, TaskPriority::Normal);
                let (a2, r2) = cluster.allocate(11, None).unwrap().unwrap();
                assert!((a2.chunk.estimate - 160.).abs() < 1e-3);
                _replies.push(r2);
                (Some(a1), a2, 8_000u64)
            }
            LastFinisher::Serial => {
                // First Shared: 4,000 MB / 120s (ends at t=60s, while Serial is still running).
                short_in.max_parallelism = 1;
                let mut b1 = batch(10, 10, Arc::new(short_in));
                b1.explicit_demand = Some(ResourceDemand {
                    memory_mb: 4_000,
                    ..Default::default()
                });
                cluster
                    .scheduler
                    .lock()
                    .unwrap()
                    .submit(b1, TaskPriority::Normal);
                let (a1, r1) = cluster.allocate(10, None).unwrap().unwrap();
                assert!((a1.chunk.estimate - 120.).abs() < 1e-3);
                _replies.push(r1);

                // Serial RunBacktest (last): 1,000 MB / 160s (ends at t=100s).
                bt_in.max_parallelism = 1;
                let mut b2 = batch(11, 11, Arc::new(bt_in));
                b2.explicit_demand = Some(ResourceDemand {
                    memory_mb: 1_000,
                    ..Default::default()
                });
                cluster
                    .scheduler
                    .lock()
                    .unwrap()
                    .submit(b2, TaskPriority::Normal);
                let (a2, r2) = cluster.allocate(11, None).unwrap().unwrap();
                assert_eq!(a2.load.occupancy, Occupancy::Serial);
                assert!((a2.chunk.estimate - 160.).abs() < 1e-3);
                _replies.push(r2);
                (Some(a1), a2, 5_000u64)
            }
        };

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            if let Some(a1) = &first_attempt {
                t.request_running_ms.insert(a1.req_id, 60_000);
            }
            t.request_running_ms.insert(last_attempt.req_id, 60_000);
            t.memory_used_mb = 8_000;
            t.reclaimable_cache_mb = 6_000;
            t.memory_reserved_mb = reserved_total;
            t.memory_pressure = false;
        }

        let mut q_in = Input::new(candidate_req(2), None).unwrap();
        q_in.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // Before settle (t=60s..159s): real allocate() refuses (busy avail <= 10,214 < 16,000).
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");

        let demand = cluster.demand_snapshot();
        assert_eq!(demand.host_budgets[&1].resident_mem_mb, 8_000, "{label}");
        assert_eq!(
            demand.host_budgets[&1].reclaimable_cache_mb, 6_000,
            "{label}"
        );

        // Simulator at t=60s: ETA = 100s (wait for LAST in-flight) + 100s = 200s, within_target, 0 Spot!
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, "within_target",
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
        assert!(
            (snap.decision.eta_secs.unwrap() - 200.).abs() < 1.,
            "{label} eta={:?}",
            snap.decision.eta_secs
        );
        assert_eq!(snap.decision.requested_instances, 0, "{label}");
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 0, "{label}");

        // If there was an earlier task, settling ONLY it must STILL refuse 16,000 MB (no early reclaim).
        if let Some(a1) = first_attempt {
            assert!(cluster.scheduler.lock().unwrap().settle(
                &a1,
                ChunkExecStats::default(),
                true,
                true
            ));
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a1.req_id);
                n.telemetry.report_seq += 1;
                n.telemetry.request_running_ms.remove(&a1.req_id);
                n.telemetry.memory_reserved_mb = reserved_total - 4_000;
            }
            assert!(
                cluster.allocate(12, None).unwrap().is_none(),
                "{label}: real allocate() must still refuse while last task is running"
            );
        }

        // Settling the LAST task makes host truly idle => 22,214 - (8,000 - 6,000) = 20,214 >= 16,000 => admitted!
        assert!(cluster.scheduler.lock().unwrap().settle(
            &last_attempt,
            ChunkExecStats::default(),
            true,
            true
        ));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&last_attempt.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.remove(&last_attempt.req_id);
            n.telemetry.memory_reserved_mb = 0;
        }
        assert!(
            cluster.allocate(12, None).unwrap().is_some(),
            "{label}: real allocate() must admit 16,000 MB once last task settles"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_reclaimable_cache_never_reclaims_early_with_active_unacked_or_pending() {
    // Negative protections aligned with node_budget():
    // A. Still has another active in-flight task (260s) after short task (100s) ends: must NOT reclaim early.
    // B. Cancelled / unacked lease remains after settle(release_lease=false): must NOT reclaim.
    // C. Untracked pending reply (load=None) sits in node.pending: must NOT reclaim.
    // D. Idle host reclaims cache for the FIRST queued task only, never double-lending to a 2nd concurrent queued task.

    // --- Guard A: long in-flight task (260s) keeps host busy until t=200s => ETA=300s, total 360s => scale_up=1 ---
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        let mut top5 = top5_request();
        top5.items.truncate(1);
        let mut short_in = Input::new(ComputeRequest::ScreenTop5(top5), None).unwrap();
        let short_units = short_in.units(0..1).max(1) as f64;
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for (ck, unit) in [
                (ComputeKind::EvalSeeds, 260.),
                (ComputeKind::ScreenTop5, 100. / short_units),
                (ComputeKind::EvalCandidates, 100.),
            ] {
                s.costs.insert(
                    format!("{ck:?}"),
                    ComputeCostStat {
                        compute_kind: format!("{ck:?}"),
                        cost_version: VERSION,
                        work_unit: "item".into(),
                        ema_core_secs_per_unit: unit,
                        sample_count: 10,
                        updated_at: Utc::now().to_rfc3339(),
                    },
                );
            }
        }
        short_in.max_parallelism = 1;
        let mut b1 = batch(10, 10, Arc::new(short_in));
        b1.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b1, TaskPriority::Normal);
        let (a1, _r1) = cluster.allocate(10, None).unwrap().unwrap();

        let mut long_in = Input::new(seeds(1), None).unwrap();
        long_in.max_parallelism = 1;
        let mut b2 = batch(11, 11, Arc::new(long_in));
        b2.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b2, TaskPriority::Normal);
        let (a2, _r2) = cluster.allocate(11, None).unwrap().unwrap();
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a1.req_id, 60_000);
            t.request_running_ms.insert(a2.req_id, 60_000);
            t.memory_used_mb = 8_000;
            t.reclaimable_cache_mb = 6_000;
            t.memory_reserved_mb = 8_000;
        }
        let mut q_in = Input::new(candidate_req(2), None).unwrap();
        q_in.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, "scale_up");
        assert!((snap.decision.eta_secs.unwrap() - 300.).abs() < 1.);
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

        // Real settle() of the short task still refuses 16,000 MB while long task runs.
        assert!(cluster.scheduler.lock().unwrap().settle(
            &a1,
            ChunkExecStats::default(),
            true,
            true
        ));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a1.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.remove(&a1.req_id);
            n.telemetry.memory_reserved_mb = 4_000;
        }
        assert!(cluster.allocate(12, None).unwrap().is_none());
    }

    // --- Guard B: cancelled/unacked lease blocks reclaimable_cache ---
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        set_unit(&cluster, ComputeKind::EvalSeeds, 160.);
        set_unit(&cluster, ComputeKind::EvalCandidates, 100.);

        let mut inp = Input::new(seeds(1), None).unwrap();
        inp.max_parallelism = 1;
        let mut b = batch(10, 10, Arc::new(inp));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
        let (a, _r) = cluster.allocate(10, None).unwrap().unwrap();
        // Settle with release_lease=false => lease stays cancelled=true (unacked_mem_mb=4,000).
        assert!(cluster.scheduler.lock().unwrap().settle(
            &a,
            ChunkExecStats::default(),
            false,
            false
        ));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.memory_used_mb = 8_000;
            n.telemetry.reclaimable_cache_mb = 6_000;
            n.telemetry.memory_reserved_mb = 0;
        }
        let mut q_in = Input::new(candidate_req(2), None).unwrap();
        q_in.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        assert!(cluster.allocate(12, None).unwrap().is_none());
        let demand = cluster.demand_snapshot();
        assert_eq!(demand.host_budgets[&1].reclaimable_cache_mb, 0);
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, "scale_up");
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
    }

    // --- Guard C: untracked pending reply in node.pending blocks reclaimable_cache ---
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        set_unit(&cluster, ComputeKind::EvalCandidates, 100.);
        let (reply_tx, _reply_rx) = oneshot::channel();
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.insert(
                999,
                Pending {
                    sampled: false,
                    load: None,
                    progress_tx: None,
                    workload: WorkloadId::SeedRun(999),
                    reply: reply_tx,
                },
            );
            n.telemetry.report_seq += 1;
            n.telemetry.memory_used_mb = 8_000;
            n.telemetry.reclaimable_cache_mb = 6_000;
            n.telemetry.memory_reserved_mb = 0;
        }
        let mut q_in = Input::new(candidate_req(2), None).unwrap();
        q_in.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        assert!(cluster.allocate(12, None).unwrap().is_none());
        let demand = cluster.demand_snapshot();
        assert_eq!(demand.host_budgets[&1].reclaimable_cache_mb, 0);
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, "scale_up");
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
    }

    // --- Guard D: idle host never double-lends reclaimable_cache to a 2nd concurrent queued task ---
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        set_unit(&cluster, ComputeKind::EvalCandidates, 200.);
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 8_000;
            t.reclaimable_cache_mb = 6_000;
            t.memory_reserved_mb = 0;
        }
        let waited = Instant::now() - Duration::from_secs(60);
        for bid in [12u64, 13u64] {
            let mut q_in = Input::new(candidate_req(1), None).unwrap();
            q_in.max_parallelism = 1;
            let mut bq = batch(bid as i64, bid, Arc::new(q_in));
            bq.explicit_demand = Some(ResourceDemand {
                memory_mb: 12_000,
                ..Default::default()
            });
            bq.submitted_at = waited;
            bq.wait_started_at = Some(waited);
            cluster
                .scheduler
                .lock()
                .unwrap()
                .submit(bq, TaskPriority::Normal);
        }

        // 1st queued (12,000 MB) fits on idle host (20,214 MB); 2nd queued (12,000 MB) sees busy
        // host (22,214 - 8,000 - 12,000 = 2,214 MB < 12,000 MB) => runs sequentially => ETA=400s, scale_up=1!
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, "scale_up");
        assert!((snap.decision.eta_secs.unwrap() - 400.).abs() < 1.);
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

        // Real allocate() confirms: 1st admits, 2nd immediately refuses (never double-lends 6,000 MB).
        let (_a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
        assert!(cluster.allocate(13, None).unwrap().is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_reclaimable_cache_128mb_exact_1mb_boundary_matches_settle() {
    // 128 MB small cache + exact 1 MB boundary:
    // 4C / 22,214 MB host, used = 6,300 MB, reclaimable_cache = 128 MB, 1C Shared 4,000 MB / 160s
    // (100s left at t=60s).
    // Busy idle-without-reclaim = 22,214 - 6,300 = 15,914 MB;
    // True idle with 128 MB reclaim = 22,214 - (6,300 - 128) = 16,042 MB!
    // - Queued 16,042 MB (exact available): admitted at t=100s => ETA=200s, within_target, 0 Spot.
    // - Queued 16,043 MB (+1 MB over available): never fits on local => ETA=None, scale_up=1 Spot.
    for (
        label,
        queued_mem_mb,
        expected_reason,
        expected_eta,
        expected_launches,
        admit_after_settle,
    ) in [
        (
            "exact_16042_admitted_with_128mb_reclaim",
            16_042u64,
            "within_target",
            Some(200.),
            0usize,
            true,
        ),
        (
            "plus_1mb_16043_refused_after_settle",
            16_043,
            "scale_up",
            None,
            1,
            false,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        set_unit(&cluster, ComputeKind::EvalSeeds, 160.);
        set_unit(&cluster, ComputeKind::EvalCandidates, 100.);

        let mut inp = Input::new(seeds(1), None).unwrap();
        inp.max_parallelism = 1;
        let mut b = batch(10, 10, Arc::new(inp));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b, TaskPriority::Normal);
        let (a, _r) = cluster.allocate(10, None).unwrap().unwrap();

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a.req_id, 60_000);
            t.memory_used_mb = 6_300;
            t.reclaimable_cache_mb = 128;
            t.memory_reserved_mb = 4_000;
            t.memory_pressure = false;
        }

        let mut q_in = Input::new(candidate_req(2), None).unwrap();
        q_in.max_parallelism = 2;
        let mut bq = batch(12, 12, Arc::new(q_in));
        bq.explicit_demand = Some(ResourceDemand {
            memory_mb: queued_mem_mb,
            ..Default::default()
        });
        let waited = Instant::now() - Duration::from_secs(60);
        bq.submitted_at = waited;
        bq.wait_started_at = Some(waited);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bq, TaskPriority::Normal);

        // Busy host (22,214 - 6,300 - 4,000 = 11,914 MB) refuses both before settle.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");

        let demand = cluster.demand_snapshot();
        assert_eq!(demand.host_budgets[&1].resident_mem_mb, 6_300, "{label}");
        assert_eq!(demand.host_budgets[&1].reclaimable_cache_mb, 128, "{label}");

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
        match expected_eta {
            Some(exp) => assert!(
                (snap.decision.eta_secs.unwrap() - exp).abs() < 1.,
                "{label} eta={:?}",
                snap.decision.eta_secs
            ),
            None => assert!(snap.decision.eta_secs.is_none(), "{label}"),
        }
        assert_eq!(
            snap.decision.requested_instances, expected_launches,
            "{label}"
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "{label}"
        );

        // Real settle() makes host idle: available memory = 22,214 - (6,300 - 128) = 16,042 MB.
        assert!(cluster.scheduler.lock().unwrap().settle(
            &a,
            ChunkExecStats::default(),
            true,
            true
        ));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.remove(&a.req_id);
            n.telemetry.memory_reserved_mb = 0;
        }
        assert_eq!(
            cluster.allocate(12, None).unwrap().is_some(),
            admit_after_settle,
            "{label}: real allocate() exact 1 MB boundary"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_starving_host_reservation_blocks_fresh_queue_jumper_and_scales_matching_allocate()
 {
    // R5 dual-queued regression fix:
    // Single 4C / 22,214 MB host, used=8,000, reclaimable_cache=6,000, no pressure.
    // Running S: 1C Shared 4,000 MB / 200s (140s left at t=60s).
    // Queued A: 1C / 16,000 MB / 50s, waited 40s (>= 30s starvation threshold).
    // Queued B: 1C / 8,000 MB / 180s, freshly arrived (0s wait).
    // Real scheduler reserves host 1 for starving A, refusing both A and B while S runs:
    // - Pure local at t=60s: A runs 140..190s, B runs 190..370s => ETA = 370s (NOT 230s!).
    // - Adding 1x 64C Spot (ready at 120s): A & B both start at 120s => projected ETA = 300s!
    // - Reconcile at t=60s launches 1 Spot; subsequent ticks with booting Spot stay within_target (0 extra).
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    let mut top5 = top5_request();
    top5.items.truncate(1);
    let mut a_in = Input::new(ComputeRequest::ScreenTop5(top5), None).unwrap();
    let a_units = a_in.units(0..1).max(1) as f64;
    set_unit(&cluster, ComputeKind::EvalSeeds, 200.);
    set_unit(&cluster, ComputeKind::ScreenTop5, 50. / a_units);
    set_unit(&cluster, ComputeKind::EvalCandidates, 180.);

    // Running S: 1C / 4,000 MB / 200s.
    let mut s_in = Input::new(seeds(1), None).unwrap();
    s_in.max_parallelism = 1;
    let mut bs = batch(10, 10, Arc::new(s_in));
    bs.explicit_demand = Some(ResourceDemand {
        memory_mb: 4_000,
        ..Default::default()
    });
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bs, TaskPriority::Normal);
    let (a_s, _r_s) = cluster.allocate(10, None).unwrap().unwrap();
    assert!((a_s.chunk.estimate - 200.).abs() < 1e-3);

    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_s.req_id, 60_000);
        t.memory_used_mb = 8_000;
        t.reclaimable_cache_mb = 6_000;
        t.memory_reserved_mb = 4_000;
        t.memory_pressure = false;
    }

    // Queued A: 1C / 16,000 MB / 50s, waited 40s (starving).
    a_in.max_parallelism = 1;
    let mut ba = batch(11, 11, Arc::new(a_in));
    ba.explicit_demand = Some(ResourceDemand {
        memory_mb: 16_000,
        ..Default::default()
    });
    let waited_a = Instant::now() - Duration::from_secs(40);
    ba.submitted_at = waited_a;
    ba.wait_started_at = Some(waited_a);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(ba, TaskPriority::Normal);

    // Queued B: 1C / 8,000 MB / 180s, freshly arrived.
    let mut b_in = Input::new(candidate_req(1), None).unwrap();
    b_in.max_parallelism = 1;
    let mut bb = batch(12, 12, Arc::new(b_in));
    bb.explicit_demand = Some(ResourceDemand {
        memory_mb: 8_000,
        ..Default::default()
    });
    let now = Instant::now();
    bb.submitted_at = now;
    bb.wait_started_at = Some(now);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bb, TaskPriority::Normal);

    // Real allocate() refuses BOTH A (16,000 > 10,214) AND B (host reserved for starving A).
    assert!(cluster.allocate(11, None).unwrap().is_none());
    assert!(cluster.allocate(12, None).unwrap().is_none());

    // (a) Reconcile at t=60s: local ETA = 370s, projected ETA with 1 Spot = 300s => scale_up 1 Spot!
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s60 = autoscaler.snapshot(&cluster);
    assert_eq!(s60.decision.reason, "scale_up");
    assert!(
        (s60.decision.eta_secs.unwrap() - 370.).abs() < 1.,
        "local eta={:?}",
        s60.decision.eta_secs
    );
    assert!(
        (s60.decision.projected_eta_secs.unwrap() - 300.).abs() < 1.,
        "projected eta={:?}",
        s60.decision.projected_eta_secs
    );
    assert_eq!(s60.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // (b) Next tick with the 1x 64C Spot booting (ready <= 120s): ETA <= 300s, within_target, 0 extra!
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s61 = autoscaler.snapshot(&cluster);
    assert_eq!(s61.decision.reason, "within_target");
    assert!(
        s61.decision.eta_secs.unwrap() <= 300.5,
        "booting spot eta={:?}",
        s61.decision.eta_secs
    );
    assert_eq!(s61.decision.requested_instances, 0);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Confirm real settle() order on local host matches simulator:
    // After S settles => A is admitted first (reclaiming 6,000 MB => 20,214 >= 16,000), B still waits.
    assert!(
        cluster
            .scheduler
            .lock()
            .unwrap()
            .settle(&a_s, ChunkExecStats::default(), true, true)
    );
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a_s.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.request_running_ms.remove(&a_s.req_id);
        n.telemetry.memory_reserved_mb = 0;
    }
    let (a_a, _r_a) = cluster.allocate(11, None).unwrap().unwrap();
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.memory_reserved_mb = 16_000;
    }
    assert!(cluster.allocate(12, None).unwrap().is_none());

    // After A settles => B is admitted.
    assert!(
        cluster
            .scheduler
            .lock()
            .unwrap()
            .settle(&a_a, ChunkExecStats::default(), true, true)
    );
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a_a.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.memory_reserved_mb = 0;
    }
    assert!(cluster.allocate(12, None).unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_admitted_queued_task_stays_non_preemptive_across_events_without_midrun_cache_reclaim()
 {
    // Directly verifies Root Cause 1 (non-preemptive persistent occupancy across simulation events):
    // When A has only waited 20s (< 30s starvation threshold), B (8,000 MB, 180s) legitimately
    // starts alongside S (4,000 MB, 140s left). When S ends at t=140s, B still has 40s left and
    // MUST NOT be preempted to let A (16,000 MB, 120s) steal idle reclaimable_cache early:
    // - Non-preemptive (real): B ends at 180s, then A runs 180..300s (total 20 + 300 = 320s > 300s)
    //   => gap_core_secs = 20s, scale_up = 1 Spot!
    // - Preemptive bug: preempted B at 140s, ran A 140..260s (0 tardiness), resumed B 260..300s
    //   (0 tardiness) => false within_target / 0 Spot!
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    let mut top5 = top5_request();
    top5.items.truncate(1);
    let mut a_in = Input::new(ComputeRequest::ScreenTop5(top5), None).unwrap();
    let a_units = a_in.units(0..1).max(1) as f64;
    set_unit(&cluster, ComputeKind::EvalSeeds, 200.);
    set_unit(&cluster, ComputeKind::ScreenTop5, 120. / a_units);
    set_unit(&cluster, ComputeKind::EvalCandidates, 180.);

    let mut s_in = Input::new(seeds(1), None).unwrap();
    s_in.max_parallelism = 1;
    let mut bs = batch(10, 10, Arc::new(s_in));
    bs.explicit_demand = Some(ResourceDemand {
        memory_mb: 4_000,
        ..Default::default()
    });
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bs, TaskPriority::Normal);
    let (a_s, _r_s) = cluster.allocate(10, None).unwrap().unwrap();
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_s.req_id, 60_000);
        t.memory_used_mb = 8_000;
        t.reclaimable_cache_mb = 6_000;
        t.memory_reserved_mb = 4_000;
    }

    // Queued A: waited 20s (< 30s starvation threshold), 16,000 MB, 120s.
    a_in.max_parallelism = 1;
    let mut ba = batch(11, 11, Arc::new(a_in));
    ba.explicit_demand = Some(ResourceDemand {
        memory_mb: 16_000,
        ..Default::default()
    });
    let waited_a = Instant::now() - Duration::from_secs(20);
    ba.submitted_at = waited_a;
    ba.wait_started_at = Some(waited_a);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(ba, TaskPriority::Normal);

    // Queued B: freshly arrived, 8,000 MB, 180s.
    let mut b_in = Input::new(candidate_req(1), None).unwrap();
    b_in.max_parallelism = 1;
    let mut bb = batch(12, 12, Arc::new(b_in));
    bb.explicit_demand = Some(ResourceDemand {
        memory_mb: 8_000,
        ..Default::default()
    });
    let now = Instant::now();
    bb.submitted_at = now;
    bb.wait_started_at = Some(now);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bb, TaskPriority::Normal);

    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let snap = autoscaler.snapshot(&cluster);
    assert_eq!(snap.decision.reason, "scale_up");
    assert!((snap.decision.eta_secs.unwrap() - 300.).abs() < 1.);
    assert!(
        (snap.decision.gap_core_secs - 20.).abs() < 1.5,
        "A must wait until B finishes at 180s => ~20s overdue past 280s deadline, got gap={}",
        snap.decision.gap_core_secs
    );
    assert_eq!(snap.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Real allocate() agrees: B is admitted while S runs; after S settles, A is STILL refused while B runs!
    let (_a_b, _r_b) = cluster.allocate(12, None).unwrap().unwrap();
    assert!(
        cluster
            .scheduler
            .lock()
            .unwrap()
            .settle(&a_s, ChunkExecStats::default(), true, true)
    );
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a_s.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.memory_reserved_mb = 8_000;
    }
    assert!(cluster.allocate(11, None).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_starvation_30s_threshold_boundary_matches_allocate() {
    // Exact 30s starvation reservation boundary (29s < 30s vs >= 30s):
    // - At 29s (< 30s): A is not yet starving => real allocate() admits B immediately alongside S,
    //   B runs 0..180s (non-preemptive across S finish at 140s), A runs 180..230s => ETA=230s,
    //   within_target, 0 launches.
    // - At 30s (>= 30s): A reserves host 1 => real allocate() refuses B, S ends at 140s, A runs
    //   140..190s, B runs 190..370s => local ETA=370s, projected ETA=300s, scale_up=1 Spot.
    for (label, wait_a_ms, expect_b_admitted, expected_reason, expected_eta, expected_launches) in [
        (
            "below_30s_29s_no_reservation",
            29_000u64,
            true,
            "within_target",
            230.,
            0usize,
        ),
        (
            "at_or_above_30s_reserves_host",
            30_100,
            false,
            "scale_up",
            370.,
            1,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        let mut top5 = top5_request();
        top5.items.truncate(1);
        let mut a_in = Input::new(ComputeRequest::ScreenTop5(top5), None).unwrap();
        let a_units = a_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::EvalSeeds, 200.);
        set_unit(&cluster, ComputeKind::ScreenTop5, 50. / a_units);
        set_unit(&cluster, ComputeKind::EvalCandidates, 180.);

        let mut s_in = Input::new(seeds(1), None).unwrap();
        s_in.max_parallelism = 1;
        let mut bs = batch(10, 10, Arc::new(s_in));
        bs.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bs, TaskPriority::Normal);
        let (a_s, _r_s) = cluster.allocate(10, None).unwrap().unwrap();
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_s.req_id, 60_000);
            t.memory_used_mb = 8_000;
            t.reclaimable_cache_mb = 6_000;
            t.memory_reserved_mb = 4_000;
        }

        a_in.max_parallelism = 1;
        let mut ba = batch(11, 11, Arc::new(a_in));
        ba.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        let waited_a = Instant::now() - Duration::from_millis(wait_a_ms);
        ba.submitted_at = waited_a;
        ba.wait_started_at = Some(waited_a);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(ba, TaskPriority::Normal);

        let mut b_in = Input::new(candidate_req(1), None).unwrap();
        b_in.max_parallelism = 1;
        let mut bb = batch(12, 12, Arc::new(b_in));
        bb.explicit_demand = Some(ResourceDemand {
            memory_mb: 8_000,
            ..Default::default()
        });
        let now = Instant::now();
        bb.submitted_at = now;
        bb.wait_started_at = Some(now);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(bb, TaskPriority::Normal);

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(snap.decision.reason, expected_reason, "{label}");
        assert!(
            (snap.decision.eta_secs.unwrap() - expected_eta).abs() < 1.,
            "{label} eta={:?}",
            snap.decision.eta_secs
        );
        assert_eq!(
            snap.decision.requested_instances, expected_launches,
            "{label}"
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "{label}"
        );

        // Real allocate() must agree on whether B can start at this exact threshold side.
        assert_eq!(
            cluster.allocate(12, None).unwrap().is_some(),
            expect_b_admitted,
            "{label}: real allocate(B) at 30s starvation boundary"
        );
    }
}
