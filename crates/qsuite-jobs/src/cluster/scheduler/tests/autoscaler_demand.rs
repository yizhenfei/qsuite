use super::*;
use crate::autoscaler::{AutoscalerRuntimeSettings, ScalingPolicy, worker_capacity};

pub(super) fn set_unit(cluster: &WorkerCluster, kind: ComputeKind, unit: f64) {
    let mut s = cluster.scheduler.lock().unwrap();
    let key = CostBucket::from(kind).key().to_string();
    s.costs.insert(
        key.clone(),
        ComputeCostStat {
            compute_kind: key,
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
            set_unit(&c, ComputeKind::EvalCandidates, 10.);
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

            let mut queued_input = Input::new(candidate_req(10), None).unwrap();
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
    set_unit(&c, ComputeKind::EvalCandidates, 10.);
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
    let mut queued_input = Input::new(candidate_req(20), None).unwrap();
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
pub(super) struct LoopbackEcs {
    pub(super) instances: BTreeMap<String, serde_json::Value>,
    pub(super) run_instances_calls: usize,
}

pub(super) async fn start_loopback_ecs() -> (String, Arc<Mutex<LoopbackEcs>>) {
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
        body: String,
    ) -> (StatusCode, Json<Value>) {
        // Read even the empty POST's final chunk before replying so Hyper can reuse the connection.
        assert!(body.is_empty());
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
                // The rolling forecast fixture uses the 16-vCPU g8a shape.
                let cpu = if ty == "ecs.g8a.4xlarge" { 16 } else { 64 };
                let inst = json!({
                    "InstanceId": id,
                    "InstanceName": p["InstanceName"],
                    "HostName": p["HostName"],
                    "InstanceType": ty,
                    "ZoneId": "cn-test-a",
                    "Status": "Running",
                    "VpcAttributes": { "VSwitchId": "vsw-a", "PrivateIpAddress": { "IpAddress": ["127.0.0.1"] } },
                    "Cpu": cpu,
                    "Memory": cpu * 4096,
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

pub(super) fn prod_reconcile_fixture(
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
                (ComputeKind::EvalCandidates, 10.),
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

        let mut q_input = Input::new(candidate_req(20), None).unwrap();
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
                (ComputeKind::EvalCandidates, 10.),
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

        let mut q_in = Input::new(candidate_req(20), None).unwrap();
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
            (ComputeKind::EvalCandidates, 10.),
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

    let mut q_in = Input::new(candidate_req(20), None).unwrap();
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
            (ComputeKind::EvalCandidates, 10.),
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

    let mut q_in = Input::new(candidate_req(20), None).unwrap();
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
                (ComputeKind::EvalCandidates, 10.),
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

        let mut q_in = Input::new(candidate_req(20), None).unwrap();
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
                (ComputeKind::EvalCandidates, 10.),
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
        let mut q_in = Input::new(candidate_req(20), None).unwrap();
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
                    cancel_requested: false,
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
        set_unit(&cluster, ComputeKind::EvalCandidates, 10.);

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

        let mut q_in = Input::new(candidate_req(20), None).unwrap();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_equal_wait_tie_preserves_batch_id_order_across_multi_slice_reordering() {
    // R6 tie-break regression fix:
    // Single 4C / 22,214 MB host, reclaimable_cache=6,000, no pressure.
    // Running S (batch 10): 1C Shared 4,000 MB / 200s (140s left at t=60s).
    // Batch 12 (A): 1C / 16,000 MB / 50s — smaller workload, lower batch_id.
    // Batch 13 (B): 1C / 8,000 MB / 180s — larger workload, higher batch_id.
    // Both A and B were blocked together at the EXACT same wait_started_at (when used=12,000),
    // then used dropped to 8,000 before t=60s.
    // Real scheduler.rs:1861-1878 breaks equal wait ties by batch_id ASC (batch 12 before 13):
    // - Even though multi_slice.rs sorts groups by total_core_secs DESC (putting batch 13 ahead
    //   of batch 12 in solvable_work), simulate_work MUST preserve (wait DESC, batch_id ASC)
    //   => pure local ETA = 370s (A 140..190s, B 190..370s), +1x 64C Spot projected ETA = 300s,
    //   scale_up launches 1 Spot (NEVER misjudged as 370->370 / no_speedup!).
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

    // Running S (batch 10): 1C / 4,000 MB / 200s.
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

    // At t=0: used=12,000 MB blocks both A (16,000 MB) and B (8,000 MB) with IDENTICAL wait_started_at.
    let same_wait_start = Instant::now() - Duration::from_secs(60);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_s.req_id, 60_000);
        t.memory_used_mb = 12_000;
        t.reclaimable_cache_mb = 6_000;
        t.memory_reserved_mb = 4_000;
    }

    // Batch 12 (A): 1C / 16,000 MB / 50s.
    a_in.max_parallelism = 1;
    let mut ba = batch(12, 12, Arc::new(a_in));
    ba.explicit_demand = Some(ResourceDemand {
        memory_mb: 16_000,
        ..Default::default()
    });
    ba.submitted_at = same_wait_start;
    ba.wait_started_at = Some(same_wait_start);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(ba, TaskPriority::Normal);

    // Batch 13 (B): 1C / 8,000 MB / 180s (larger workload than batch 12!).
    let mut b_in = Input::new(candidate_req(1), None).unwrap();
    b_in.max_parallelism = 1;
    let mut bb = batch(13, 13, Arc::new(b_in));
    bb.explicit_demand = Some(ResourceDemand {
        memory_mb: 8_000,
        ..Default::default()
    });
    bb.submitted_at = same_wait_start;
    bb.wait_started_at = Some(same_wait_start);
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bb, TaskPriority::Normal);

    // Confirm both were blocked when used=12,000 (avail = 22,214 - 12,000 - 4,000 = 6,214 MB).
    assert!(cluster.allocate(12, None).unwrap().is_none());
    assert!(cluster.allocate(13, None).unwrap().is_none());

    // Now used drops to 8,000 MB at t=30s..60s (avail = 10,214 MB >= 8,000 MB for B,
    // but real scheduler reserves host 1 for batch 12 over batch 13 on equal wait tie!).
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.memory_used_mb = 8_000;
    }
    assert!(cluster.allocate(12, None).unwrap().is_none());
    assert!(cluster.allocate(13, None).unwrap().is_none());

    // Verify demand snapshot attaches exact batch_ids 12 and 13 with identical wait age.
    let demand = cluster.demand_snapshot();
    let mut queued_ids: Vec<u64> = demand
        .work
        .iter()
        .filter(|w| !w.in_flight)
        .filter_map(|w| w.batch_id)
        .collect();
    queued_ids.sort_unstable();
    assert_eq!(queued_ids, vec![12, 13]);

    // (a) Pure local ETA=370s, +1x 64C Spot projected ETA=300s => scale_up launches 1 Spot!
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s60 = autoscaler.snapshot(&cluster);
    assert_eq!(
        s60.decision.reason, "scale_up",
        "eta={:?} proj={:?} gap={}",
        s60.decision.eta_secs, s60.decision.projected_eta_secs, s60.decision.gap_core_secs
    );
    assert!((s60.decision.eta_secs.unwrap() - 370.).abs() < 1.);
    assert!((s60.decision.projected_eta_secs.unwrap() - 300.).abs() < 1.);
    assert_eq!(s60.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // (b) Subsequent tick with the 1x 64C Spot booting: ETA <= 300s, within_target, 0 extra!
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s61 = autoscaler.snapshot(&cluster);
    assert_eq!(s61.decision.reason, "within_target");
    assert!(s61.decision.eta_secs.unwrap() <= 300.5);
    assert_eq!(s61.decision.requested_instances, 0);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Confirm real settle() order matches: after S settles, batch 12 admits first, then batch 13.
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
    let (a_12, _r_12) = cluster.allocate(12, None).unwrap().unwrap();
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.memory_reserved_mb = 16_000;
    }
    assert!(cluster.allocate(13, None).unwrap().is_none());
    assert!(
        cluster
            .scheduler
            .lock()
            .unwrap()
            .settle(&a_12, ChunkExecStats::default(), true, true)
    );
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a_12.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.memory_reserved_mb = 0;
    }
    assert!(cluster.allocate(13, None).unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_same_batch_multi_chunk_charges_memory_per_request_par_two() {
    // R6 independent blocker fix (par_two & par_two_boot):
    // Single 4C / 22,214 MB host, used=8,000, reclaimable_cache=6,000, no pressure.
    // Running S: 1C Shared 4,000 MB / 160s (100s left at t=60s).
    // Queued EvalCandidates batch: 2 items, max_parallelism=2, 140 core-secs/item,
    // 16,000 MB PER REQUEST.
    // Real allocate() splits into TWO 1-core 16,000 MB requests:
    // - Item 0 enters local at t=100s (idle avail 20,214 >= 16,000), ends at 240s;
    // - Item 1 CANNOT co-run on local (busy avail = 22,214 - 8,000 - 16,000 = 0 < 16,000),
    //   so locally it enters at 240s and finishes at 380s => par_two local ETA = 380s!
    // - With +1x 64C Spot (ready at 120s): Item 1 enters Spot at 120s and finishes at 260s
    //   => par_two_boot projected ETA = 260s => scale_up launches 1 Spot at t=60s!
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    set_unit(&cluster, ComputeKind::EvalSeeds, 160.);
    set_unit(&cluster, ComputeKind::EvalCandidates, 140.);

    // Running S: 1C / 4,000 MB / 160s.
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
    assert!((a_s.chunk.estimate - 160.).abs() < 1e-3);

    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_s.req_id, 60_000);
        t.memory_used_mb = 8_000;
        t.reclaimable_cache_mb = 6_000;
        t.memory_reserved_mb = 4_000;
    }

    // Queued EvalCandidates: 2 items, max_parallelism=2, 140s/item, 16,000 MB per request.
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

    // (a) par_two (local) + par_two_boot (+1x 64C Spot) via real reconcile at t=60s:
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s60 = autoscaler.snapshot(&cluster);
    assert_eq!(
        s60.decision.reason, "scale_up",
        "eta={:?} proj={:?} gap={}",
        s60.decision.eta_secs, s60.decision.projected_eta_secs, s60.decision.gap_core_secs
    );
    assert!(
        (s60.decision.eta_secs.unwrap() - 380.).abs() < 1.,
        "par_two local eta={:?}",
        s60.decision.eta_secs
    );
    assert!(
        (s60.decision.projected_eta_secs.unwrap() - 260.).abs() < 1.,
        "par_two_boot projected eta={:?}",
        s60.decision.projected_eta_secs
    );
    assert_eq!(s60.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // (b) Subsequent tick with 1x 64C Spot booting: ETA <= 260s, within_target, 0 extra!
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s61 = autoscaler.snapshot(&cluster);
    assert_eq!(s61.decision.reason, "within_target");
    assert!(
        s61.decision.eta_secs.unwrap() <= 260.5,
        "par_two_boot booting eta={:?}",
        s61.decision.eta_secs
    );
    assert_eq!(s61.decision.requested_instances, 0);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Confirm real allocate() splits batch 12 into TWO 1-core 16,000 MB requests sequentially:
    assert!(cluster.allocate(12, None).unwrap().is_none());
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
    let (a_item0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
    assert_eq!(a_item0.load.threads, 1);
    assert_eq!(a_item0.chunk.range.len(), 1);
    assert_eq!(a_item0.requested_mb, 16_000);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.memory_reserved_mb = 16_000;
    }
    // Second item MUST be refused on the same host while item 0 holds 16,000 MB!
    assert!(cluster.allocate(12, None).unwrap().is_none());
    assert!(cluster.scheduler.lock().unwrap().settle(
        &a_item0,
        ChunkExecStats::default(),
        true,
        true
    ));
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a_item0.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.memory_reserved_mb = 0;
    }
    let (a_item1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
    assert_eq!(a_item1.load.threads, 1);
    assert_eq!(a_item1.chunk.range.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_equal_wait_timing_b140_and_b180_scales_on_time_at_60s() {
    // 5-second stepped timeline verification for equal-wait batch_id tie-break:
    // - B=140s: must NOT clear gap_since around t=90s or slip to t=175s; launches 1 Spot right at t=60s!
    // - B=180s: must NOT slip to t=80s; launches 1 Spot right at t=60s!
    for (label, b_secs, expected_eta60, expected_proj60) in [
        ("b140_on_time_at_60s", 140., 330., 260.),
        ("b180_on_time_at_60s", 180., 370., 300.),
    ] {
        let (_dir, c) = cluster();
        let mut top5 = top5_request();
        top5.items.truncate(1);
        let mut a_in = Input::new(ComputeRequest::ScreenTop5(top5), None).unwrap();
        let a_units = a_in.units(0..1).max(1) as f64;
        set_unit(&c, ComputeKind::EvalSeeds, 200.);
        set_unit(&c, ComputeKind::ScreenTop5, 50. / a_units);
        set_unit(&c, ComputeKind::EvalCandidates, b_secs);

        let (mut local, _rx) = node(1, 4);
        local.hello.total_memory_mb = 32_768;
        local.hello.memory_limit_mb = 22_214;
        local.telemetry.memory_safe_limit_mb = 22_214;
        local.telemetry.reclaimable_cache_mb = 6_000;
        local.telemetry.memory_used_mb = 12_000;
        c.nodes.lock().unwrap().insert(1, local);

        let mut s_in = Input::new(seeds(1), None).unwrap();
        s_in.max_parallelism = 1;
        let mut bs = batch(10, 10, Arc::new(s_in));
        bs.explicit_demand = Some(ResourceDemand {
            memory_mb: 4_000,
            ..Default::default()
        });
        c.scheduler.lock().unwrap().submit(bs, TaskPriority::Normal);
        let (a_s, _r_s) = c.allocate(10, None).unwrap().unwrap();
        {
            let mut nodes = c.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_reserved_mb = 4_000;
        }

        // Submit batch 12 (A: 50s / 16,000 MB) and batch 13 (B: b_secs / 8,000 MB) with
        // wait_started_at = None; real allocate() assigns the EXACT same wait_started_at at t=0.
        a_in.max_parallelism = 1;
        let mut ba = batch(12, 12, Arc::new(a_in));
        ba.explicit_demand = Some(ResourceDemand {
            memory_mb: 16_000,
            ..Default::default()
        });
        c.scheduler.lock().unwrap().submit(ba, TaskPriority::Normal);

        let mut b_in = Input::new(candidate_req(1), None).unwrap();
        b_in.max_parallelism = 1;
        let mut bb = batch(13, 13, Arc::new(b_in));
        bb.explicit_demand = Some(ResourceDemand {
            memory_mb: 8_000,
            ..Default::default()
        });
        c.scheduler.lock().unwrap().submit(bb, TaskPriority::Normal);

        assert!(c.allocate(12, None).unwrap().is_none(), "{label}");
        let t0_wait = {
            let s = c.scheduler.lock().unwrap();
            let wa = s.batches[&12].wait_started_at.unwrap();
            let wb = s.batches[&13].wait_started_at.unwrap();
            assert_eq!(
                wa, wb,
                "{label}: single allocate scan sets equal wait_started_at"
            );
            wa
        };

        let settings = AutoscalerRuntimeSettings {
            enabled: true,
            target_backlog_secs: 300,
            scale_up_debounce_secs: 60,
            idle_shutdown_secs: 600,
            max_instances: 16,
            boot_estimate_secs: 120,
            ..Default::default()
        };
        let aliyun = qsuite_storage::config::AliyunAutoscalerConfig {
            instance_types: vec!["ecs.g8a.16xlarge".into()],
            ..Default::default()
        };
        let (specs, disabled) = crate::resolve_instance_specs(&aliyun);
        assert!(disabled.is_empty());
        let mut policy = ScalingPolicy::default();
        let base_now = Instant::now();
        let mut launched_at: Option<u64> = None;

        for step_secs in (0u64..=95).step_by(5) {
            {
                let mut nodes = c.nodes.lock().unwrap();
                let t = &mut nodes.get_mut(&1).unwrap().telemetry;
                t.report_seq += 1;
                t.request_running_ms.insert(a_s.req_id, step_secs * 1000);
                // used drops from 12,000 to 8,000 at t=30s
                t.memory_used_mb = if step_secs < 30 { 12_000 } else { 8_000 };
            }
            {
                let mut s = c.scheduler.lock().unwrap();
                let shifted = t0_wait - Duration::from_secs(step_secs);
                for bid in [12u64, 13u64] {
                    let b = s.batches.get_mut(&bid).unwrap();
                    b.submitted_at = shifted;
                    b.wait_started_at = Some(shifted);
                }
            }
            let demand = c.demand_snapshot();
            let worker = &c.snapshot().workers[0];
            let pool = worker_capacity(worker, &demand);
            let (dec, launches) = policy.decide_multi_slice(
                base_now + Duration::from_secs(step_secs),
                &settings,
                demand,
                &pool,
                &specs,
                vec![],
                0,
            );
            if step_secs < 60 {
                assert_eq!(
                    dec.reason, "debouncing",
                    "{label} t={step_secs}s must stay debouncing without resetting, eta={:?} proj={:?}",
                    dec.eta_secs, dec.projected_eta_secs
                );
                assert_eq!(dec.gap_duration_secs, step_secs, "{label} t={step_secs}s");
                assert!(launches.is_empty(), "{label} t={step_secs}s");
            } else if step_secs == 60 {
                assert_eq!(
                    dec.reason, "scale_up",
                    "{label} t=60s eta={:?} proj={:?}",
                    dec.eta_secs, dec.projected_eta_secs
                );
                assert!(
                    (dec.eta_secs.unwrap() - expected_eta60).abs() < 1.,
                    "{label} t=60s eta={:?}",
                    dec.eta_secs
                );
                assert!(
                    (dec.projected_eta_secs.unwrap() - expected_proj60).abs() < 1.,
                    "{label} t=60s proj={:?}",
                    dec.projected_eta_secs
                );
                assert_eq!(launches.len(), 1, "{label} t=60s");
                launched_at = Some(step_secs);
                break;
            }
        }
        assert_eq!(launched_at, Some(60), "{label}: must scale right at t=60s");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_zero_explicit_demand_backtest_equal_wait_preserves_batch_order() {
    // Zero-explicit_demand built-in estimate regression #1 (RunBacktest equal-wait tie):
    // 4C / 22,214 MB host, security_count_hint=7,463, EvalSeeds in-flight 200s (140s left at t=60s),
    // two RunBacktest batches with ZERO explicit_demand and initial wait_started_at = None:
    // - Batch 12 (A): 250 trading days x 0.2s = 50s, lookback=1,500 => built-in 2,456 MB
    // - Batch 13 (B): 900 trading days x 0.2s = 180s, lookback=60 => built-in 1,376 MB
    // At t=0: used=20,848 MB, reclaimable=1,130 MB => real allocate() blocks both and writes
    // the exact same wait_started_at. At t=30s..60s: used=20,828 MB (busy avail=1,386 >= 1,376,
    // idle avail=2,516 >= 2,456). At t=60s: local ETA=370s, projected ETA=300s => scale_up 1 Spot!
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let local = nodes.get_mut(&1).unwrap();
        if !local
            .hello
            .capabilities
            .compute_kinds
            .contains(&ComputeKind::RunBacktest)
        {
            local
                .hello
                .capabilities
                .compute_kinds
                .push(ComputeKind::RunBacktest);
        }
        local.telemetry.reclaimable_cache_mb = 1_130;
        local.telemetry.memory_used_mb = 20_848;
    }
    set_unit(&cluster, ComputeKind::EvalSeeds, 200.);
    set_unit(&cluster, ComputeKind::RunBacktest, 0.2);

    // Running EvalSeeds (zero explicit_demand, 200s).
    let mut s_in = Input::new(seeds(1), None).unwrap();
    s_in.max_parallelism = 1;
    let bs = batch(10, 10, Arc::new(s_in));
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bs, TaskPriority::Normal);
    let (a_s, _r_s) = cluster.allocate(10, None).unwrap().unwrap();
    assert!((a_s.chunk.estimate - 200.).abs() < 1e-3);

    // Batch 12 (A): RunBacktest 250 trading days (2024-01-01..2024-12-16), lookback=1,500.
    let mut req_a = backtest_req(Vec::new());
    if let ComputeRequest::RunBacktest(r) = &mut req_a {
        r.start_date = "2024-01-01".parse().unwrap();
        r.end_date = Some("2024-12-16".parse().unwrap());
        r.lookback_days = 1_500;
    }
    let in_a = Input::new(req_a, None).unwrap();
    assert_eq!(in_a.units(0..1), 250);
    let ba = batch(12, 12, Arc::new(in_a));
    assert!(ba.explicit_demand.is_none());
    assert!(ba.wait_started_at.is_none());

    // Batch 13 (B): RunBacktest 900 trading days (2021-01-04..2024-06-17), lookback=60.
    let mut req_b = backtest_req(Vec::new());
    if let ComputeRequest::RunBacktest(r) = &mut req_b {
        r.start_date = "2021-01-04".parse().unwrap();
        r.end_date = Some("2024-06-17".parse().unwrap());
        r.lookback_days = 60;
    }
    let in_b = Input::new(req_b, None).unwrap();
    assert_eq!(in_b.units(0..1), 900);
    let bb = batch(13, 13, Arc::new(in_b));
    assert!(bb.explicit_demand.is_none());
    assert!(bb.wait_started_at.is_none());

    {
        let mut s = cluster.scheduler.lock().unwrap();
        s.security_count_hint = 7_463;
        s.submit(ba, TaskPriority::Normal);
        s.submit(bb, TaskPriority::Normal);
    }

    // Real allocate() at t=0 (used=20,848 => avail=1,366 < 1,376 < 2,456) blocks BOTH and
    // populates identical wait_started_at on batch 12 and batch 13.
    assert!(cluster.allocate(12, None).unwrap().is_none());
    {
        let mut s = cluster.scheduler.lock().unwrap();
        let wa = s.batches[&12].wait_started_at.unwrap();
        let wb = s.batches[&13].wait_started_at.unwrap();
        assert_eq!(wa, wb);
        let shifted = wa - Duration::from_secs(60);
        for bid in [12u64, 13u64] {
            let b = s.batches.get_mut(&bid).unwrap();
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
    }

    // Advance to t=60s with used=20,828 MB (avail=1,386 >= 1,376, but host reserved for batch 12!).
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_s.req_id, 60_000);
        t.memory_used_mb = 20_828;
        t.reclaimable_cache_mb = 1_130;
    }
    assert!(cluster.allocate(12, None).unwrap().is_none());
    assert!(cluster.allocate(13, None).unwrap().is_none());

    // Verify built-in memory estimates match 2,456 MB (batch 12) and 1,376 MB (batch 13).
    let demand = cluster.demand_snapshot();
    let mem_a = demand
        .work
        .iter()
        .find(|w| w.batch_id == Some(12))
        .unwrap()
        .min_memory_mb;
    let mem_b = demand
        .work
        .iter()
        .find(|w| w.batch_id == Some(13))
        .unwrap()
        .min_memory_mb;
    assert_eq!(mem_a, 2_457);
    assert_eq!(mem_b, 1_378);

    let settings = AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        idle_shutdown_secs: 600,
        max_instances: 16,
        boot_estimate_secs: 120,
        ..Default::default()
    };
    let aliyun = qsuite_storage::config::AliyunAutoscalerConfig {
        instance_types: vec!["ecs.g8a.16xlarge".into()],
        ..Default::default()
    };
    let (mut specs, disabled) = crate::resolve_instance_specs(&aliyun);
    assert!(disabled.is_empty());
    if !specs[0]
        .capabilities
        .compute_kinds
        .contains(&ComputeKind::RunBacktest)
    {
        specs[0]
            .capabilities
            .compute_kinds
            .push(ComputeKind::RunBacktest);
    }
    let worker = &cluster.snapshot().workers[0];
    let pool = worker_capacity(worker, &demand);
    let mut policy = ScalingPolicy::default();
    let base_now = Instant::now();
    let (d0, l0) = policy.decide_multi_slice(
        base_now,
        &settings,
        demand.clone(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d0.reason, "debouncing");
    assert!(l0.is_empty());
    let (d60, l60) = policy.decide_multi_slice(
        base_now + Duration::from_secs(60),
        &settings,
        demand,
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(
        d60.reason, "scale_up",
        "eta={:?} proj={:?} gap={}",
        d60.eta_secs, d60.projected_eta_secs, d60.gap_core_secs
    );
    assert!((d60.eta_secs.unwrap() - 370.).abs() < 1.);
    assert!((d60.projected_eta_secs.unwrap() - 300.).abs() < 1.);
    assert_eq!(d60.requested_instances, 1);
    assert_eq!(l60.len(), 1);

    // When compiled with `qsuite-worker-proto/backtest` enabled (as in production qsuited and
    // workspace tests), also verify full CloudAutoscaler::reconcile() through loopback ECS.
    if WorkerCapabilities::new(true)
        .compute_kinds
        .contains(&ComputeKind::RunBacktest)
    {
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let s60 = autoscaler.snapshot(&cluster);
        assert_eq!(
            s60.decision.reason, "scale_up",
            "eta={:?} proj={:?} gap={}",
            s60.decision.eta_secs, s60.decision.projected_eta_secs, s60.decision.gap_core_secs
        );
        assert!((s60.decision.eta_secs.unwrap() - 370.).abs() < 1.);
        assert!((s60.decision.projected_eta_secs.unwrap() - 300.).abs() < 1.);
        assert_eq!(s60.decision.requested_instances, 1);
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_zero_explicit_demand_ordered_rank_corr_charges_per_item_memory() {
    // Zero-explicit_demand built-in estimate regression #2 (ordered RankCorrelation 2x 1x1 items):
    // 4C / 22,214 MB host, security_count_hint=7,463, EvalSeeds in-flight 160s (100s left at t=60s),
    // used=22,157 MB, reclaimable_cache=20 MB (busy avail=57 MB, idle avail=77 MB).
    // Ordered RankCorrelation batch with TWO 1x1 CorrMatrix items (built-in 67 MB / 140s each),
    // ZERO explicit_demand and initial wait_started_at = None:
    // - Item 0 enters idle host at t=100s (77 >= 67), finishes at 240s;
    // - Item 1 cannot co-run (busy avail = 57 - 67 = 0 < 67), waits until 240s => local ETA = 380s!
    // - With +1x 64C Spot (ready at 120s): Item 1 runs 120..260s => projected ETA = 260s,
    //   scale_up launches 1 Spot at t=60s!
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let local = nodes.get_mut(&1).unwrap();
        local.telemetry.memory_used_mb = 22_157;
        local.telemetry.reclaimable_cache_mb = 20;
    }
    set_unit(&cluster, ComputeKind::EvalSeeds, 160.);
    set_unit(&cluster, ComputeKind::RankCorrelation, 140.);

    // Running EvalSeeds (zero explicit_demand, 160s).
    let mut s_in = Input::new(seeds(1), None).unwrap();
    s_in.max_parallelism = 1;
    let bs = batch(10, 10, Arc::new(s_in));
    cluster
        .scheduler
        .lock()
        .unwrap()
        .submit(bs, TaskPriority::Normal);
    let (a_s, _r_s) = cluster.allocate(10, None).unwrap().unwrap();
    assert!((a_s.chunk.estimate - 160.).abs() < 1e-3);

    // Ordered RankCorrelation batch with two 1x1 CorrMatrix items (zero explicit_demand).
    let make_corr_1x1 = |left_id: i64, right_id: i64| {
        let mut eval = qsuite_eval::EvalConfig::new("2024-01-02".parse().unwrap());
        eval.end = Some("2025-01-29".parse().unwrap());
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
            blobs: vec![],
            task: GruEvalTask::CorrMatrix {
                queries: vec![source(left_id)],
                targets: vec![source(right_id)],
            },
        })
    };
    let specs: Vec<_> = (0..2)
        .map(|_| qsuite_worker_proto::OrderedItemSpec {
            kind: ComputeKind::RankCorrelation,
            work_units: 1,
            max_parallelism: 1,
            requires_lightgbm: false,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        })
        .collect();
    let ordered_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
    if let Some(ordered) = &ordered_in.ordered {
        let mut g = ordered.lock().unwrap();
        g.ready.insert(
            0,
            crate::cluster::batch::ReadyItem::new(make_corr_1x1(1, 2)).unwrap(),
        );
        g.ready.insert(
            1,
            crate::cluster::batch::ReadyItem::new(make_corr_1x1(3, 4)).unwrap(),
        );
        g.enqueued = 2;
        g.closed = true;
    }
    let mut b_corr = batch(12, 12, ordered_in);
    b_corr.streaming = true;
    assert!(b_corr.explicit_demand.is_none());
    assert!(b_corr.wait_started_at.is_none());
    {
        let mut s = cluster.scheduler.lock().unwrap();
        s.security_count_hint = 7_463;
        s.submit(b_corr, TaskPriority::Normal);
    }

    // Real allocate() at t=0 blocks batch 12 (busy avail = 57 MB < 67 MB) and sets wait_started_at.
    assert!(cluster.allocate(12, None).unwrap().is_none());
    {
        let mut s = cluster.scheduler.lock().unwrap();
        let w = s.batches[&12].wait_started_at.unwrap();
        let shifted = w - Duration::from_secs(60);
        let b = s.batches.get_mut(&12).unwrap();
        b.submitted_at = shifted;
        b.wait_started_at = Some(shifted);
    }
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a_s.req_id, 60_000);
        t.memory_used_mb = 22_157;
        t.reclaimable_cache_mb = 20;
    }

    // Snapshot keeps 1 aggregated DemandSlice for batch 12 with 1 coalesced run of 2 x 67 MB / 140s requests.
    let demand = cluster.demand_snapshot();
    let corr_slice = demand
        .work
        .iter()
        .find(|w| w.batch_id == Some(12))
        .expect("ordered rank correlation slice");
    assert_eq!(corr_slice.parallelism, 2);
    assert_eq!(corr_slice.ordered_runs.len(), 1);
    assert_eq!(corr_slice.ordered_runs[0].count, 2);
    assert_eq!(corr_slice.ordered_runs[0].min_memory_mb, 67);
    assert!((corr_slice.ordered_runs[0].core_secs - 140.).abs() < 1e-6);
    assert_eq!(corr_slice.ordered_runs[0].parallelism, 1);

    // Reconcile at t=60s: local ETA = 380s, projected ETA = 260s => scale_up 1 Spot!
    autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
    autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
    let s60 = autoscaler.snapshot(&cluster);
    assert_eq!(
        s60.decision.reason, "scale_up",
        "eta={:?} proj={:?} gap={}",
        s60.decision.eta_secs, s60.decision.projected_eta_secs, s60.decision.gap_core_secs
    );
    assert!((s60.decision.eta_secs.unwrap() - 380.).abs() < 1.);
    assert!((s60.decision.projected_eta_secs.unwrap() - 260.).abs() < 1.);
    assert_eq!(s60.decision.requested_instances, 1);
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

    // Real settle() + allocate() agrees: after EvalSeeds settles, item 0 enters (77 >= 67 MB),
    // item 1 is refused while item 0 holds 67 MB, and enters only after item 0 settles!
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
    let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
    assert_eq!(a0.requested_mb, 67);
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.memory_reserved_mb = 67;
    }
    assert!(cluster.allocate(12, None).unwrap().is_none());
    assert!(
        cluster
            .scheduler
            .lock()
            .unwrap()
            .settle(&a0, ChunkExecStats::default(), true, true)
    );
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.pending.remove(&a0.req_id);
        n.telemetry.report_seq += 1;
        n.telemetry.memory_reserved_mb = 0;
    }
    let (a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
    assert_eq!(a1.requested_mb, 67);
}

#[test]
fn autoscaler_large_ordered_and_splittable_batches_enforce_per_request_memory() {
    // Covers aggregated >32-item ordered batches and >32-item splittable batches using
    // `split_unit_core_secs` per-request memory accounting (both fitting multiple concurrent
    // requests on the same host and capping concurrency when memory is exhausted).
    let (_dir, c) = cluster();
    let (mut local, _rx) = node(1, 4);
    local.hello.total_memory_mb = 32_768;
    local.hello.memory_limit_mb = 22_214;
    local.telemetry.memory_safe_limit_mb = 22_214;
    local.telemetry.reclaimable_cache_mb = 2_000;
    local.telemetry.memory_used_mb = 2_214;
    c.nodes.lock().unwrap().insert(1, local);
    set_unit(&c, ComputeKind::EvalCandidates, 100.);
    set_unit(&c, ComputeKind::RankCorrelation, 50.);

    // 1) Splittable 40-item EvalCandidates batch (unit=100s > 4*10s window => 1 core/req,
    //    max_par=4, 10,000 MB per request). Idle avail = 22,214 - (2,214 - 2,000) = 22,000 MB:
    //    req 0 enters (free_mem = 20,000 - 10,000 = 10,000), req 1 enters (free_mem = 0),
    //    req 2 blocked by memory => effective concurrency = 2 cores (NOT 4), ETA = 4,000 / 2 = 2,000s!
    let mut big_in = Input::new(candidate_req(40), None).unwrap();
    big_in.max_parallelism = 4;
    let mut big_b = batch(10, 10, Arc::new(big_in));
    big_b.explicit_demand = Some(ResourceDemand {
        memory_mb: 10_000,
        ..Default::default()
    });
    c.scheduler
        .lock()
        .unwrap()
        .submit(big_b, TaskPriority::Normal);

    let demand = c.demand_snapshot();
    let sl = demand.work.iter().find(|w| w.batch_id == Some(10)).unwrap();
    assert!(sl.ordered_runs.is_empty());
    assert_eq!(sl.chunked.as_ref().unwrap().unit_core_secs, 100.);
    assert_eq!(sl.chunked.as_ref().unwrap().remaining_items, 40);
    let worker = &c.snapshot().workers[0];
    let pool = worker_capacity(worker, &demand);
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
    let (specs, _) = crate::resolve_instance_specs(&aliyun);
    let mut policy = ScalingPolicy::default();
    let (dec, _) =
        policy.decide_multi_slice(Instant::now(), &settings, demand, &pool, &specs, vec![], 0);
    assert!(
        (dec.eta_secs.unwrap() - 2_000.).abs() < 1.,
        "2 concurrent 10,000 MB requests on 20,000 MB host => ETA=2,000s, got {:?}",
        dec.eta_secs
    );

    // 2) Ordered batch with 34 items (> 32 discrete cap) falls back to split_unit_core_secs=MAX,
    //    max_chunk_items=Some(1) and caps concurrency by per-request memory.
    let (_dir2, c2) = cluster();
    let (mut local2, _rx2) = node(1, 4);
    local2.hello.total_memory_mb = 32_768;
    local2.hello.memory_limit_mb = 22_214;
    local2.telemetry.memory_safe_limit_mb = 22_214;
    c2.nodes.lock().unwrap().insert(1, local2);
    set_unit(&c2, ComputeKind::RankCorrelation, 10.);
    let specs_34: Vec<_> = (0..34)
        .map(|_| qsuite_worker_proto::OrderedItemSpec {
            kind: ComputeKind::RankCorrelation,
            work_units: 1,
            max_parallelism: 1,
            requires_lightgbm: false,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        })
        .collect();
    let ord_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs_34, None));
    if let Some(ordered) = &ord_in.ordered {
        let mut g = ordered.lock().unwrap();
        g.enqueued = 34;
        g.closed = true;
    }
    let mut ord_b = batch(20, 20, ord_in);
    ord_b.explicit_demand = Some(ResourceDemand {
        memory_mb: 12_000,
        ..Default::default()
    });
    c2.scheduler
        .lock()
        .unwrap()
        .submit(ord_b, TaskPriority::Normal);
    let demand2 = c2.demand_snapshot();
    let sl2 = demand2
        .work
        .iter()
        .find(|w| w.batch_id == Some(20))
        .unwrap();
    assert!(sl2.chunked.is_none());
    assert_eq!(sl2.ordered_runs.len(), 1);
    assert_eq!(sl2.ordered_runs[0].count, 34);
    assert!((sl2.ordered_runs[0].core_secs - 10.).abs() < 1e-6);
    let worker2 = &c2.snapshot().workers[0];
    let pool2 = worker_capacity(worker2, &demand2);
    let (dec2, _) = policy.decide_multi_slice(
        Instant::now(),
        &settings,
        demand2,
        &pool2,
        &specs,
        vec![],
        0,
    );
    // 12,000 MB/req on 22,214 MB host => only 1 concurrent request => 340 core-secs / 1 = 340s!
    assert!(
        (dec2.eta_secs.unwrap() - 340.).abs() < 1.,
        "ordered >32 fallback must cap at 1 concurrent 12,000 MB req => ETA=340s, got {:?}",
        dec2.eta_secs
    );
}

pub(super) fn make_corr_matrix_req(queries: Vec<i64>, targets: Vec<i64>) -> ComputeRequest {
    let mut eval = qsuite_eval::EvalConfig::new("2015-12-31".parse().unwrap());
    eval.end = Some("2017-12-22".parse().unwrap());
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
        blobs: vec![],
        task: GruEvalTask::CorrMatrix {
            queries: queries.into_iter().map(source).collect(),
            targets: targets.into_iter().map(source).collect(),
        },
    })
}

pub(super) fn make_backtest_with_lookback(
    start_date: &str,
    end_date: &str,
    lookback_days: usize,
) -> ComputeRequest {
    let mut req = backtest_req(Vec::new());
    if let ComputeRequest::RunBacktest(r) = &mut req {
        r.start_date = start_date.parse().unwrap();
        r.end_date = Some(end_date.parse().unwrap());
        r.lookback_days = lookback_days;
    }
    req
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_heterogeneous_ordered_rank_corr_four_cell_matrix_matches_allocate() {
    // R7 Blockers 1 & 2 (full 4-cell matrix: {190 MB, 189 MB} avail x {forward (123,67), reverse (67,123)}):
    // Single 4C / 22,214 MB host, no cache, no pressure, security_count_hint=7,463, zero explicit_demand,
    // initial wait_started_at = None populated by real allocate().
    // Running RunBacktest (~164 MB built-in) runs until t=160s (100s left at t=60s).
    // Ordered RankCorrelation batch with two 1C / 140s items:
    //   - 1x1 CorrMatrix (queries=[1], targets=[2]): built-in 123 MB at 4 threads (82 MB at 1 thread)
    //   - diag CorrMatrix (queries=[3], targets=[]): built-in 67 MB at 4 threads
    // Total = 190 MB.
    // - avail=190 MB (used=22,024): BOTH forward and reverse admit both items simultaneously at t=160s
    //   => ETA = 240s, within_target, 0 Spot (shortage on item 0 must NOT leak onto item 1!).
    // - avail=189 MB (used=22,025): BOTH forward and reverse serialize at t=160s & 300s
    //   => ETA = 380s, projected = 260s, scale_up = 1 Spot (item 1 must use 4-thread 123 MB estimate!).
    for (
        label,
        forward,
        used_mb,
        expected_reason,
        expected_eta,
        expected_proj,
        expected_launches,
    ) in [
        (
            "forward_190_fits_both",
            true,
            22_024u64,
            "within_target",
            240.,
            240.,
            0usize,
        ),
        (
            "forward_189_serializes",
            true,
            22_025,
            "scale_up",
            380.,
            260.,
            1,
        ),
        (
            "reverse_190_fits_both",
            false,
            22_024,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "reverse_189_serializes",
            false,
            22_025,
            "scale_up",
            380.,
            260.,
            1,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        // Running RunBacktest: built-in 164 MB (15 eval days + 58 lookback = 73 mkt days), 160s total.
        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 160. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 140.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164, "{label}");
        assert!((a_bt.chunk.estimate - 160.).abs() < 1e-3, "{label}");

        // Set host telemetry to `used_mb` + `reserved = 164` while RunBacktest runs.
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = used_mb;
            t.memory_reserved_mb = 164;
        }

        // Ordered RankCorrelation batch: forward = (1x1 [123 MB], diag [67 MB]), reverse = (diag, 1x1).
        let specs: Vec<_> = (0..2)
            .map(|_| qsuite_worker_proto::OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: 1,
                max_parallelism: 1,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            })
            .collect();
        let ordered_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
        if let Some(ordered) = &ordered_in.ordered {
            let mut g = ordered.lock().unwrap();
            let (first_req, second_req) = if forward {
                (
                    make_corr_matrix_req(vec![1], vec![2]),
                    make_corr_matrix_req(vec![3], vec![]),
                )
            } else {
                (
                    make_corr_matrix_req(vec![3], vec![]),
                    make_corr_matrix_req(vec![1], vec![2]),
                )
            };
            g.ready
                .insert(0, crate::cluster::batch::ReadyItem::new(first_req).unwrap());
            g.ready.insert(
                1,
                crate::cluster::batch::ReadyItem::new(second_req).unwrap(),
            );
            g.enqueued = 2;
            g.closed = true;
        }
        let mut b_corr = batch(12, 12, ordered_in);
        b_corr.streaming = true;
        assert!(b_corr.explicit_demand.is_none());
        assert!(b_corr.wait_started_at.is_none());
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        // Real allocate() at t=0 blocks batch 12 (busy avail = 22,214 - used - 164 <= 26 < 67)
        // and populates both `shortage` and `wait_started_at`.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let w = s.batches[&12].wait_started_at.unwrap();
            // Subtract 59.5s (avoiding >300.000s wall-clock jitter on the exact 60+240=300s boundary).
            let shifted = w - Duration::from_millis(59_500);
            let b = s.batches.get_mut(&12).unwrap();
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }

        // Verify snapshot records exact per-item 4-thread estimates without shortage leak!
        let demand = cluster.demand_snapshot();
        let sl = demand.work.iter().find(|w| w.batch_id == Some(12)).unwrap();
        let expected_mems = if forward {
            vec![123u64, 67u64]
        } else {
            vec![67u64, 123u64]
        };
        let actual_mems: Vec<u64> = sl
            .ordered_runs
            .iter()
            .flat_map(|r| std::iter::repeat_n(r.min_memory_mb, r.count))
            .collect();
        assert_eq!(actual_mems, expected_mems, "{label}");

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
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

        // Confirm real settle() + allocate() matches all 4 cells!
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
            n.telemetry.memory_reserved_mb = 0;
        }
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.requested_mb, expected_mems[0], "{label}");
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_reserved_mb = a0.requested_mb;
        }
        let second_admit = cluster.allocate(12, None).unwrap();
        let expect_concurrent = used_mb == 22_024;
        assert_eq!(
            second_admit.is_some(),
            expect_concurrent,
            "{label}: real allocate() concurrent 2nd item"
        );
        if let Some((a1, _r1)) = second_admit {
            assert_eq!(a1.requested_mb, expected_mems[1], "{label}");
        } else {
            assert!(cluster.scheduler.lock().unwrap().settle(
                &a0,
                ChunkExecStats::default(),
                true,
                true
            ));
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a0.req_id);
                n.telemetry.report_seq += 1;
                n.telemetry.memory_reserved_mb = 0;
            }
            let (a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
            assert_eq!(a1.requested_mb, expected_mems[1], "{label}");
        }
    }

    // Also verify heterogeneous online cluster (1C worker 1 + 4C worker 2) populates exact
    // per-host memory (`host_mem_mb`): 82 MB on 1C worker 1 vs 123 MB on 4C worker 2!
    let (_dir, c) = cluster();
    let (mut w1, _rx1) = node(1, 1);
    w1.hello.memory_limit_mb = 22_214;
    w1.telemetry.memory_safe_limit_mb = 22_214;
    let (mut w2, _rx2) = node(2, 4);
    w2.hello.memory_limit_mb = 22_214;
    w2.telemetry.memory_safe_limit_mb = 22_214;
    {
        let mut nodes = c.nodes.lock().unwrap();
        nodes.insert(1, w1);
        nodes.insert(2, w2);
    }
    let spec1 = vec![qsuite_worker_proto::OrderedItemSpec {
        kind: ComputeKind::RankCorrelation,
        work_units: 1,
        max_parallelism: 1,
        requires_lightgbm: false,
        device_preference: None,
        required_gru_backend: None,
        required_target_abi: None,
    }];
    let ord = Arc::new(Input::ordered(ComputeKind::RankCorrelation, spec1, None));
    if let Some(o) = &ord.ordered {
        let mut g = o.lock().unwrap();
        g.ready.insert(
            0,
            crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(vec![1], vec![2])).unwrap(),
        );
        g.enqueued = 1;
        g.closed = true;
    }
    {
        let mut s = c.scheduler.lock().unwrap();
        s.security_count_hint = 7_463;
        s.submit(batch(30, 30, ord), TaskPriority::Normal);
    }
    let demand = c.demand_snapshot();
    let dr = &demand
        .work
        .iter()
        .find(|w| w.batch_id == Some(30))
        .unwrap()
        .ordered_runs[0];
    assert_eq!(dr.min_memory_mb, 82);
    assert_eq!(dr.host_mem_mb, vec![(2, 123)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_ordered_batch_32_33_34_items_preserves_partial_final_round() {
    // R7 Blocker 3: 32 / 33 / 34 ordered diagonal RankCorrelation items (67 MB, 10s each),
    // 4C / 22,214 MB host, used=22,080 (avail=134 MB => 2 concurrent requests), no cache,
    // no pressure, in-flight 109 MB RunBacktest until t=135s (75s remaining at t=60s).
    // - 32 items: ceil(32/2) = 16 rounds => 75 + 160 = 235s (60+235 = 295 <= 300s => within_target, 0 Spot)
    // - 33 items: ceil(33/2) = 17 rounds => 75 + 170 = 245s (60+245 = 305 > 300s => scale_up 1 Spot, proj=130s => 190s wall)
    // - 34 items: ceil(34/2) = 17 rounds => 75 + 170 = 245s (scale_up 1 Spot, proj=130s => 190s wall)
    for (item_count, expected_reason, expected_eta, expected_proj, expected_launches) in [
        (32usize, "within_target", 235., 235., 0usize),
        (33, "scale_up", 245., 130., 1),
        (34, "scale_up", 245., 130., 1),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        // Running RunBacktest: built-in 109 MB (15 eval days + 17 lookback = 32 mkt days), 135s total.
        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 17);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 135. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 10.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 108, "items={item_count}");
        assert!(
            (a_bt.chunk.estimate - 135.).abs() < 1e-3,
            "items={item_count}"
        );

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 22_080;
            t.memory_reserved_mb = a_bt.requested_mb;
        }

        let specs: Vec<_> = (0..item_count)
            .map(|_| qsuite_worker_proto::OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: 1,
                max_parallelism: 1,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            })
            .collect();
        let ordered_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
        if let Some(ordered) = &ordered_in.ordered {
            let mut g = ordered.lock().unwrap();
            for idx in 0..item_count {
                g.ready.insert(
                    idx,
                    crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(
                        vec![(idx + 1) as i64],
                        vec![],
                    ))
                    .unwrap(),
                );
            }
            g.enqueued = item_count;
            g.closed = true;
        }
        let mut b_corr = batch(12, 12, ordered_in);
        b_corr.streaming = true;
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        // Real allocate() at t=0 blocks batch 12 (busy avail = 22,214 - 22,080 - 109 = 25 < 67).
        assert!(
            cluster.allocate(12, None).unwrap().is_none(),
            "items={item_count}"
        );
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let w = s.batches[&12].wait_started_at.unwrap();
            // Subtract 59.5s (avoiding >300.000s wall-clock jitter on the exact 60+240=300s boundary).
            let shifted = w - Duration::from_millis(59_500);
            let b = s.batches.get_mut(&12).unwrap();
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "items={item_count} eta={:?} proj={:?} gap={}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs, snap.decision.gap_core_secs
        );
        assert!(
            (snap.decision.eta_secs.unwrap() - expected_eta).abs() < 1.,
            "items={item_count} eta={:?} expected={expected_eta}",
            snap.decision.eta_secs
        );
        assert!(
            (snap.decision.projected_eta_secs.unwrap() - expected_proj).abs() < 1.,
            "items={item_count} proj={:?} expected={expected_proj}",
            snap.decision.projected_eta_secs
        );
        assert_eq!(
            snap.decision.requested_instances, expected_launches,
            "items={item_count}"
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "items={item_count}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_single_discrete_request_never_splits_across_hosts_while_multi_item_runs_parallel()
 {
    // R7 Blocker 4:
    // Two 1-core / 22,214 MB nodes each running EvalSeeds until t=200s (140s left at t=60s).
    // - Case A (single 1x2 ordered RankCorrelation request, 200 core-secs, max_parallelism=2):
    //   Real allocate() grants at most 1 core on ONE host (NEVER splits across 2 hosts).
    //   Local ETA = 140 + 200 = 340s (400s wall); +1x 64C Spot (ready=120s, 2 cores) => 220s (280s wall),
    //   scale_up = 1 Spot!
    // - Case B (two distinct 1-core ordered RankCorrelation requests, 100 core-secs each):
    //   Real allocate() runs both in parallel across the two 1-core hosts!
    //   Local ETA = 140 + 100 = 240s, within_target, 0 Spot!
    for (
        label,
        single_two_core_item,
        expected_reason,
        expected_eta,
        expected_proj,
        expected_launches,
    ) in [
        (
            "single_2core_request_stays_on_one_host",
            true,
            "scale_up",
            340.,
            220.,
            1usize,
        ),
        (
            "two_1core_requests_run_parallel_across_hosts",
            false,
            "within_target",
            240.,
            240.,
            0,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let w1 = nodes.get_mut(&1).unwrap();
            w1.hello.compute_threads = 1;
            w1.telemetry.effective_threads = 1;
            let (mut w2, _rx2) = node(2, 1);
            w2.hello.total_memory_mb = 32_768;
            w2.hello.memory_limit_mb = 22_214;
            w2.telemetry.memory_safe_limit_mb = 22_214;
            w2.telemetry.effective_threads = 1;
            nodes.insert(2, w2);
        }
        set_unit(&cluster, ComputeKind::EvalSeeds, 200.);
        set_unit(&cluster, ComputeKind::RankCorrelation, 100.);

        // Pin one 200s EvalSeeds on each 1-core node.
        let mut inflight = Vec::new();
        let mut _replies = Vec::new();
        for (bid, wid) in [(10u64, 1u64), (11u64, 2u64)] {
            let mut inp = Input::new(seeds(1), None).unwrap();
            inp.max_parallelism = 1;
            let mut b = batch(bid as i64, bid, Arc::new(inp));
            b.pinned_worker = Some(wid);
            cluster
                .scheduler
                .lock()
                .unwrap()
                .submit(b, TaskPriority::Normal);
            let (a, r) = cluster.allocate(bid, None).unwrap().unwrap();
            assert_eq!(a.worker, wid, "{label}");
            assert_eq!(a.load.threads, 1, "{label}");
            inflight.push(a);
            _replies.push(r);
        }

        let ordered_in = if single_two_core_item {
            let specs = vec![qsuite_worker_proto::OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: 2,
                max_parallelism: 2,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            }];
            let inp = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
            if let Some(o) = &inp.ordered {
                let mut g = o.lock().unwrap();
                g.ready.insert(
                    0,
                    crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(
                        vec![1],
                        vec![2, 3],
                    ))
                    .unwrap(),
                );
                g.enqueued = 1;
                g.closed = true;
            }
            inp
        } else {
            let specs: Vec<_> = (0..2)
                .map(|_| qsuite_worker_proto::OrderedItemSpec {
                    kind: ComputeKind::RankCorrelation,
                    work_units: 1,
                    max_parallelism: 1,
                    requires_lightgbm: false,
                    device_preference: None,
                    required_gru_backend: None,
                    required_target_abi: None,
                })
                .collect();
            let inp = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
            if let Some(o) = &inp.ordered {
                let mut g = o.lock().unwrap();
                g.ready.insert(
                    0,
                    crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(vec![1], vec![]))
                        .unwrap(),
                );
                g.ready.insert(
                    1,
                    crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(vec![2], vec![]))
                        .unwrap(),
                );
                g.enqueued = 2;
                g.closed = true;
            }
            inp
        };
        let mut b_corr = batch(12, 12, ordered_in);
        b_corr.streaming = true;
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(b_corr, TaskPriority::Normal);
        }

        // Both 1-core nodes are occupied => real allocate() blocks batch 12 and sets wait_started_at.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let w = s.batches[&12].wait_started_at.unwrap();
            // Subtract 59.5s (avoiding >300.000s wall-clock jitter on the exact 60+240=300s boundary).
            let shifted = w - Duration::from_millis(59_500);
            let b = s.batches.get_mut(&12).unwrap();
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            for a in &inflight {
                let t = &mut nodes.get_mut(&a.worker).unwrap().telemetry;
                t.report_seq += 1;
                t.request_running_ms.insert(a.req_id, 60_000);
            }
        }

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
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

        // Settle both EvalSeeds and verify real allocate() behavior matches!
        for a in &inflight {
            assert!(cluster.scheduler.lock().unwrap().settle(
                a,
                ChunkExecStats::default(),
                true,
                true
            ));
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&a.worker).unwrap();
            n.pending.remove(&a.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.remove(&a.req_id);
        }
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.load.threads, 1, "{label}");
        let second = cluster.allocate(12, None).unwrap();
        if single_two_core_item {
            assert!(
                second.is_none(),
                "{label}: single request cannot split onto 2nd host"
            );
        } else {
            let (a1, _r1) = second.expect("second discrete item must run on 2nd host");
            assert_ne!(a0.worker, a1.worker, "{label}");
            assert_eq!(a1.load.threads, 1, "{label}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_persistent_memory_pressure_counts_newly_admitted_requests_three_way_control() {
    // R7 Blocker 5: aligns solver with `Node::gap()` (`scheduler.rs:740-748`).
    // Single 4C / 22,214 MB host, used=22,080 (avail=134 MB), no cache, RunBacktest 109 MB until t=160s
    // (100s left at t=60s). Ordered RankCorrelation with two 67 MB / 140s diagonal items (sum=134 MB):
    // - Persistent memory_pressure=true: item 0 enters at t=160s, item 1 blocked until t=300s
    //   => ETA=380s, projected=260s, scale_up=1 Spot!
    // - Pressure clears on release (true at t=0 block, false at t=60s/t=160s): both enter together
    //   => ETA=240s, within_target, 0 Spot!
    // - No pressure (always false): both enter together => ETA=240s, within_target, 0 Spot!
    for (
        label,
        initial_pressure,
        active_pressure,
        expected_reason,
        expected_eta,
        expected_proj,
        expected_launches,
    ) in [
        (
            "persistent_memory_pressure_serializes",
            true,
            true,
            "scale_up",
            380.,
            260.,
            1usize,
        ),
        (
            "pressure_clears_on_release_runs_parallel",
            true,
            false,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "no_pressure_control_runs_parallel",
            false,
            false,
            "within_target",
            240.,
            240.,
            0,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 17);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 160. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 140.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 108, "{label}");

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 22_080;
            t.memory_reserved_mb = a_bt.requested_mb;
            t.memory_pressure = initial_pressure;
        }

        let specs: Vec<_> = (0..2)
            .map(|_| qsuite_worker_proto::OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: 1,
                max_parallelism: 1,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            })
            .collect();
        let ordered_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
        if let Some(ordered) = &ordered_in.ordered {
            let mut g = ordered.lock().unwrap();
            g.ready.insert(
                0,
                crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(vec![1], vec![]))
                    .unwrap(),
            );
            g.ready.insert(
                1,
                crate::cluster::batch::ReadyItem::new(make_corr_matrix_req(vec![2], vec![]))
                    .unwrap(),
            );
            g.enqueued = 2;
            g.closed = true;
        }
        let mut b_corr = batch(12, 12, ordered_in);
        b_corr.streaming = true;
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let w = s.batches[&12].wait_started_at.unwrap();
            // Subtract 59.5s (avoiding >300.000s wall-clock jitter on the exact 60+240=300s boundary).
            let shifted = w - Duration::from_millis(59_500);
            let b = s.batches.get_mut(&12).unwrap();
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
            t.memory_pressure = active_pressure;
        }

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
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

        // Verify real allocate() after RunBacktest settles matches all 3 controls!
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
            n.telemetry.memory_reserved_mb = 0;
            n.telemetry.memory_pressure = active_pressure;
        }
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.requested_mb, 67, "{label}");
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_reserved_mb = 67;
        }
        let second = cluster.allocate(12, None).unwrap();
        assert_eq!(
            second.is_some(),
            !active_pressure,
            "{label}: real Node::gap() under active_pressure={active_pressure}"
        );
        if active_pressure {
            assert!(cluster.scheduler.lock().unwrap().settle(
                &a0,
                ChunkExecStats::default(),
                true,
                true
            ));
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a0.req_id);
                n.telemetry.report_seq += 1;
                n.telemetry.memory_reserved_mb = 0;
            }
            assert!(
                cluster.allocate(12, None).unwrap().is_some(),
                "{label}: 2nd item enters once 1st finishes"
            );
        }
    }
}

pub(super) fn build_ordered_rank_corr_batch(
    batch_id: u64,
    items: Vec<(ComputeRequest, usize, usize)>,
) -> ComputeBatch {
    let specs: Vec<_> = items
        .iter()
        .map(
            |(_, work_units, max_par)| qsuite_worker_proto::OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: *work_units,
                max_parallelism: *max_par,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            },
        )
        .collect();
    let ordered_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
    if let Some(ordered) = &ordered_in.ordered {
        let mut g = ordered.lock().unwrap();
        for (idx, (req, _, _)) in items.into_iter().enumerate() {
            g.ready
                .insert(idx, crate::cluster::batch::ReadyItem::new(req).unwrap());
        }
        g.enqueued = g.ready.len();
        g.closed = true;
    }
    let mut b = batch(batch_id as i64, batch_id, ordered_in);
    b.streaming = true;
    b
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_ordered_heterogeneous_31_32_33_34_both_directions_and_positions_matches_allocate()
 {
    // R9 Blocker 1: lossless `ordered_runs` eliminates the 32-item cutoff.
    // 4C / 22,214 MB, used=22,024 (avail=190 MB), no cache, no pressure, 164 MB RunBacktest
    // until t=130s (70s left at t=60s), 10 core-secs/item, built-in estimates, zero explicit_demand,
    // initial wait_started_at = None populated by real allocate().
    // Tests:
    // - Bidirectional 31 / 32 / 33 / 34 cross-threshold (`1x67 + (N-1)x123` vs `1x123 + (N-1)x67`)
    // - Heterogeneous in middle (`16x67 + 1x123 + 16x67`), at tail (`32x67 + 1x123`),
    //   alternating (`[123, 67, ...]`), mixed parallelism (`[1C/10s, 2C/20s, ...]`), and homogeneous controls.
    #[derive(Clone, Copy)]
    enum Pattern {
        OneSmallRestHeavy(usize),
        OneHeavyRestSmall(usize),
        HeavyInMiddle,
        HeavyAtTail,
        Alternating33,
        MixedParallelism33,
        HomogeneousSmall33,
        HomogeneousHeavy33,
    }
    let cases = [
        (
            "small_then_30_heavy",
            Pattern::OneSmallRestHeavy(31),
            "scale_up",
            370.,
            130.,
            1usize,
        ),
        (
            "small_then_31_heavy",
            Pattern::OneSmallRestHeavy(32),
            "scale_up",
            380.,
            130.,
            1,
        ),
        (
            "small_then_32_heavy",
            Pattern::OneSmallRestHeavy(33),
            "scale_up",
            390.,
            130.,
            1,
        ),
        (
            "small_then_33_heavy",
            Pattern::OneSmallRestHeavy(34),
            "scale_up",
            400.,
            130.,
            1,
        ),
        (
            "heavy_then_30_small",
            Pattern::OneHeavyRestSmall(31),
            "within_target",
            230.,
            230.,
            0,
        ),
        (
            "heavy_then_31_small",
            Pattern::OneHeavyRestSmall(32),
            "within_target",
            230.,
            230.,
            0,
        ),
        (
            "heavy_then_32_small",
            Pattern::OneHeavyRestSmall(33),
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "heavy_then_33_small",
            Pattern::OneHeavyRestSmall(34),
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "heavy_in_middle_33",
            Pattern::HeavyInMiddle,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "heavy_at_tail_33",
            Pattern::HeavyAtTail,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "alternating_123_67_33",
            Pattern::Alternating33,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "mixed_par_33",
            Pattern::MixedParallelism33,
            "scale_up",
            250.,
            140.,
            1,
        ),
        (
            "homogeneous_small_33",
            Pattern::HomogeneousSmall33,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "homogeneous_heavy_33",
            Pattern::HomogeneousHeavy33,
            "scale_up",
            400.,
            130.,
            1,
        ),
    ];

    for (label, pattern, expected_reason, expected_eta, expected_proj, expected_launches) in cases {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 130. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 10.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164, "{label}");

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 22_024;
            t.memory_reserved_mb = 164;
        }

        let small = |k: i64| (make_corr_matrix_req(vec![k], vec![]), 1usize, 1usize);
        let heavy = |k: i64| {
            (
                make_corr_matrix_req(vec![k], vec![k + 1000]),
                1usize,
                1usize,
            )
        };
        let items: Vec<_> = match pattern {
            Pattern::OneSmallRestHeavy(n) => (0..n)
                .map(|i| {
                    if i == 0 {
                        small(1)
                    } else {
                        heavy((i + 1) as i64)
                    }
                })
                .collect(),
            Pattern::OneHeavyRestSmall(n) => (0..n)
                .map(|i| {
                    if i == 0 {
                        heavy(1)
                    } else {
                        small((i + 1) as i64)
                    }
                })
                .collect(),
            Pattern::HeavyInMiddle => (0..33)
                .map(|i| {
                    if i == 16 {
                        heavy(17)
                    } else {
                        small((i + 1) as i64)
                    }
                })
                .collect(),
            Pattern::HeavyAtTail => (0..33)
                .map(|i| {
                    if i == 32 {
                        heavy(33)
                    } else {
                        small((i + 1) as i64)
                    }
                })
                .collect(),
            Pattern::Alternating33 => (0..33)
                .map(|i| {
                    if i % 2 == 0 {
                        heavy((i + 1) as i64)
                    } else {
                        small((i + 1) as i64)
                    }
                })
                .collect(),
            // 32 x (1C / 10s / 67 MB => 16 rounds = 160s) + 1 tail (2C / 40 core-secs / 123 MB => 20s) => 70+180 = 250s!
            Pattern::MixedParallelism33 => (0..33)
                .map(|i| {
                    if i == 32 {
                        (make_corr_matrix_req(vec![33], vec![1033]), 4usize, 2usize)
                    } else {
                        small((i + 1) as i64)
                    }
                })
                .collect(),
            Pattern::HomogeneousSmall33 => (0..33).map(|i| small((i + 1) as i64)).collect(),
            Pattern::HomogeneousHeavy33 => (0..33).map(|i| heavy((i + 1) as i64)).collect(),
        };
        let b_corr = build_ordered_rank_corr_batch(12, items);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        // Real allocate() at t=0 blocks batch 12 (busy avail = 26 MB < 67 MB) and sets wait_started_at.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b = s.batches.get_mut(&12).unwrap();
            let w = b.wait_started_at.unwrap_or_else(|| {
                panic!(
                    "{label}: wait_started_at=None blocked={:?} hard_error={:?} retries={} active={}",
                    b.blocked_reason,
                    b.hard_error,
                    b.retries.len(),
                    b.active.len()
                )
            });
            let shifted = w - Duration::from_millis(59_500);
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?} gap={}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs, snap.decision.gap_core_secs
        );
        assert!(
            (snap.decision.eta_secs.unwrap() - expected_eta).abs() < 1.,
            "{label} eta={:?} expected={expected_eta}",
            snap.decision.eta_secs
        );
        assert!(
            (snap.decision.projected_eta_secs.unwrap() - expected_proj).abs() < 1.,
            "{label} proj={:?} expected={expected_proj}",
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

        // For the two signature 33-item directions, drive real allocate/settle on local host
        // all the way to completion and verify exact simulated makespan matches real schedule!
        if matches!(
            pattern,
            Pattern::OneSmallRestHeavy(33) | Pattern::OneHeavyRestSmall(33)
        ) {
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
                n.telemetry.memory_reserved_mb = 0;
            }
            let mut real_clock = 130.0_f64;
            let mut completed = 0usize;
            while completed < 33 {
                let mut round = Vec::new();
                while let Some((a, _r)) = cluster.allocate(12, None).unwrap() {
                    let mut nodes = cluster.nodes.lock().unwrap();
                    let t = &mut nodes.get_mut(&1).unwrap().telemetry;
                    t.report_seq += 1;
                    t.memory_reserved_mb += a.requested_mb;
                    round.push(a);
                }
                assert!(!round.is_empty(), "{label} stuck at completed={completed}");
                real_clock += 10.0;
                for a in round {
                    assert!(cluster.scheduler.lock().unwrap().settle(
                        &a,
                        ChunkExecStats::default(),
                        true,
                        true
                    ));
                    let mut nodes = cluster.nodes.lock().unwrap();
                    let n = nodes.get_mut(&1).unwrap();
                    n.pending.remove(&a.req_id);
                    n.telemetry.report_seq += 1;
                    n.telemetry.memory_reserved_mb = n
                        .telemetry
                        .memory_reserved_mb
                        .saturating_sub(a.requested_mb);
                    completed += 1;
                }
            }
            assert!(
                ((real_clock - 60.) - expected_eta).abs() < 1e-6,
                "{label}: real completion t={real_clock}s vs simulator ETA={expected_eta}s"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_natural_prefetch_17c_33_34_and_head_tail_swap_matches_real_schedule() {
    // 1) Natural prefetch path (backend.rs:1612-1625): 17-core worker => lookahead_want =
    //    (17 * 2).clamp(2, 64) = 34 items, 1,312 MB built-in RunBacktest in-flight until t=130s,
    //    avail = 190 MB after settle, testing 33 and 34 items in both directions.
    // 2) Same-multiset head/tail swap (`order-new.log`): 17-core worker, 164 MB in-flight until
    //    t=130s, 33 items swapping head 123 MB with tail 67 MB => BOTH yield identical ETA=240s, 0 Spot!
    let cases = [
        (
            "prefetch17_33_small_first",
            1_312u64,
            33usize,
            "small_first",
            "scale_up",
            390.,
            130.,
            1usize,
        ),
        (
            "prefetch17_33_heavy_first",
            1_312,
            33,
            "heavy_first",
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "prefetch17_34_small_first",
            1_312,
            34,
            "small_first",
            "scale_up",
            400.,
            130.,
            1,
        ),
        (
            "prefetch17_34_heavy_first",
            1_312,
            34,
            "heavy_first",
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "swap17_33_heavy_head",
            164,
            33,
            "heavy_first",
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "swap17_33_heavy_tail",
            164,
            33,
            "heavy_tail",
            "within_target",
            240.,
            240.,
            0,
        ),
    ];
    for (
        label,
        target_bt_mb,
        total_items,
        order_kind,
        expected_reason,
        expected_eta,
        expected_proj,
        expected_launches,
    ) in cases
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            local.hello.compute_threads = 17;
            local.telemetry.effective_threads = 17;
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }
        // Verify natural prefetch formula from backend.rs:1612-1625 gives lookahead_want == 34.
        let lookahead_want = {
            let nodes = cluster.nodes.lock().unwrap();
            nodes
                .values()
                .filter(|n| n.usable(cluster.local_enabled()))
                .map(Node::effective_threads)
                .sum::<usize>()
                .saturating_mul(2)
                .clamp(2, 64)
        };
        assert_eq!(lookahead_want, 34, "{label}");
        let prefetched = lookahead_want.min(total_items);
        assert_eq!(prefetched, total_items, "{label}");

        // Built-in RunBacktest: lookback=58 => 164 MB; lookback=898 => 1,312 MB (15+898=913 days).
        let lookback = if target_bt_mb == 164 { 58 } else { 898 };
        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", lookback);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 130. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 10.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert!(
            (a_bt.requested_mb as i64 - target_bt_mb as i64).abs() <= 2,
            "{label} got bt mem={} expected~={target_bt_mb}",
            a_bt.requested_mb
        );

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 22_024;
            t.memory_reserved_mb = a_bt.requested_mb;
        }

        let items: Vec<_> = (0..prefetched)
            .map(|i| {
                let is_heavy = match order_kind {
                    "small_first" => i > 0,
                    "heavy_first" => i == 0,
                    "heavy_tail" => i + 1 == prefetched,
                    _ => unreachable!(),
                };
                if is_heavy {
                    (
                        make_corr_matrix_req(vec![(i + 1) as i64], vec![(i + 1001) as i64]),
                        1,
                        1,
                    )
                } else {
                    (make_corr_matrix_req(vec![(i + 1) as i64], vec![]), 1, 1)
                }
            })
            .collect();
        let b_corr = build_ordered_rank_corr_batch(12, items);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b = s.batches.get_mut(&12).unwrap();
            let w = b.wait_started_at.unwrap_or_else(|| {
                panic!(
                    "{label}: wait_started_at=None blocked={:?} hard_error={:?} retries={} active={}",
                    b.blocked_reason,
                    b.hard_error,
                    b.retries.len(),
                    b.active.len()
                )
            });
            let shifted = w - Duration::from_millis(59_500);
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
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
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_ordered_retry_parallelism_and_reverse_shortage_via_settle_and_resource_busy() {
    #[derive(Clone, Copy)]
    enum RetryPath {
        FailedSettle,
        DispatchResourceBusy,
    }

    // --- Part A: Ordered retry parallelism (`1x2`, 200 core-secs, max_par=2, 179 MB) ---
    // 4C / 22,214 MB, used=22,035 (avail=179 MB), 164 MB RunBacktest until t=200s (140s left at t=60s).
    // After real failure settle OR real Dispatch::retry(ResourceBusy), snapshot MUST keep par=2
    // (NOT truncated to range.len()==1): local ETA = 140 + 200/2 = 240s, within_target, 0 Spot!
    // Control on 1C worker: single_host still caps at 1 thread => ETA = 340 -> 220s, scale_up = 1 Spot.
    for (label, retry_path, worker_threads, expected_reason, expected_eta, expected_launches) in [
        (
            "4c_failed_settle_keeps_par2",
            RetryPath::FailedSettle,
            4usize,
            "within_target",
            240.,
            0usize,
        ),
        (
            "4c_resource_busy_keeps_par2",
            RetryPath::DispatchResourceBusy,
            4,
            "within_target",
            240.,
            0,
        ),
        (
            "1c_single_host_retry_control",
            RetryPath::DispatchResourceBusy,
            1,
            "scale_up",
            340.,
            1,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        cluster.set_retry_backoff_base(Duration::from_millis(0));
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            local.hello.compute_threads = worker_threads;
            local.telemetry.effective_threads = worker_threads;
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 200. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 100.);

        // Submit and allocate the 1x2 ordered RankCorrelation item first, then fail it into `retries`.
        let b_corr = build_ordered_rank_corr_batch(
            12,
            vec![(make_corr_matrix_req(vec![1], vec![2, 3]), 2, 2)],
        );
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(b_corr, TaskPriority::Normal);
        }
        let (a_fail, _r_fail) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a_fail.load.threads, worker_threads.min(2), "{label}");
        let item_mem = a_fail.requested_mb;
        if worker_threads == 4 {
            assert_eq!(item_mem, 179, "{label}");
        }
        match retry_path {
            RetryPath::FailedSettle => {
                let mut s = cluster.scheduler.lock().unwrap();
                assert!(s.settle(&a_fail, ChunkExecStats::default(), false, true));
                let mut c = a_fail.chunk;
                c.retry_at = Instant::now() + Duration::from_secs(60);
                s.batches.get_mut(&12).unwrap().retries.push(c);
            }
            RetryPath::DispatchResourceBusy => {
                crate::cluster::backend::retry_resource_busy_for_test(
                    &cluster,
                    WorkloadId::SeedRun(12),
                    a_fail.clone(),
                )
                .unwrap();
                let mut s = cluster.scheduler.lock().unwrap();
                for c in &mut s.batches.get_mut(&12).unwrap().retries {
                    c.retry_at = Instant::now() + Duration::from_secs(60);
                }
            }
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a_fail.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.memory_reserved_mb = 0;
        }

        // Now start 164 MB RunBacktest (200s) and set used so avail == item_mem after settle.
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164, "{label}");
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 22_214 - item_mem;
            t.memory_reserved_mb = 164;
        }
        {
            let mut s = cluster.scheduler.lock().unwrap();
            for c in &mut s.batches.get_mut(&12).unwrap().retries {
                c.retry_at = Instant::now();
            }
        }

        // Real allocate() blocks the retry and populates wait_started_at + shortage.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b = s.batches.get_mut(&12).unwrap();
            let w = b.wait_started_at.unwrap_or_else(|| {
                panic!(
                    "{label}: wait_started_at=None blocked={:?} hard_error={:?} retries={} active={}",
                    b.blocked_reason,
                    b.hard_error,
                    b.retries.len(),
                    b.active.len()
                )
            });
            let shifted = w - Duration::from_millis(59_500);
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }

        let demand = cluster.demand_snapshot();
        let sl = demand.work.iter().find(|w| w.batch_id == Some(12)).unwrap();
        assert_eq!(sl.parallelism, 2, "{label}: ordered retry must keep par=2");
        assert_eq!(sl.ordered_runs[0].parallelism, 2, "{label}");

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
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
    }

    // --- Part B: Reverse-order retry shortage ownership (4-cell matrix + ResourceBusy + retry/cursor coexistence) ---
    // 4C / 22,214 MB, 164 MB RunBacktest until t=160s, ordered (123 MB [idx 0], 67 MB [idx 1]) x 140s:
    // - Reverse fail (67 fails first -> retries[0], 123 fails second -> retries[1]):
    //   `b.retry(now)` selects idx 0 (123 MB), so shortage belongs strictly to idx 0 (NEVER copied to idx 1!).
    // - Forward fail (123 fails first, 67 fails second) & retry+cursor coexistence (123 in retries, 67 at cursor).
    // - used=22,024 (190 MB avail) => ETA=240s, within_target, 0 Spot;
    // - used=22,025 (189 MB avail) => ETA=380 -> 260s, scale_up = 1 Spot.
    #[derive(Clone, Copy)]
    enum RetryScenario {
        ReverseFailSettle,
        ReverseFailBusy,
        ForwardFailSettle,
        RetryAndCursorCoexist,
    }
    for (
        label,
        scenario,
        used_mb,
        expected_reason,
        expected_eta,
        expected_proj,
        expected_launches,
    ) in [
        (
            "rev_settle_190",
            RetryScenario::ReverseFailSettle,
            22_024u64,
            "within_target",
            240.,
            240.,
            0usize,
        ),
        (
            "rev_settle_189",
            RetryScenario::ReverseFailSettle,
            22_025,
            "scale_up",
            380.,
            260.,
            1,
        ),
        (
            "rev_busy_190",
            RetryScenario::ReverseFailBusy,
            22_024,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "rev_busy_189",
            RetryScenario::ReverseFailBusy,
            22_025,
            "scale_up",
            380.,
            260.,
            1,
        ),
        (
            "fwd_settle_190",
            RetryScenario::ForwardFailSettle,
            22_024,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "fwd_settle_189",
            RetryScenario::ForwardFailSettle,
            22_025,
            "scale_up",
            380.,
            260.,
            1,
        ),
        (
            "retry_cursor_190",
            RetryScenario::RetryAndCursorCoexist,
            22_024,
            "within_target",
            240.,
            240.,
            0,
        ),
        (
            "retry_cursor_189",
            RetryScenario::RetryAndCursorCoexist,
            22_025,
            "scale_up",
            380.,
            260.,
            1,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        cluster.set_retry_backoff_base(Duration::from_millis(0));
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 160. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 140.);

        let b_corr = build_ordered_rank_corr_batch(
            12,
            vec![
                (make_corr_matrix_req(vec![1], vec![2]), 1, 1),
                (make_corr_matrix_req(vec![3], vec![]), 1, 1),
            ],
        );
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(b_corr, TaskPriority::Normal);
        }

        // Allocate items onto local worker, then fail them in the requested order.
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.requested_mb, 123, "{label}");
        let fail_one = |a: Attempt, use_busy: bool| {
            if use_busy {
                crate::cluster::backend::retry_resource_busy_for_test(
                    &cluster,
                    WorkloadId::SeedRun(12),
                    a.clone(),
                )
                .unwrap();
            } else {
                let mut s = cluster.scheduler.lock().unwrap();
                assert!(s.settle(&a, ChunkExecStats::default(), false, true));
                let mut c = a.chunk;
                c.retry_at = Instant::now();
                s.batches.get_mut(&12).unwrap().retries.push(c);
            }
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.memory_reserved_mb = 0;
        };
        match scenario {
            RetryScenario::RetryAndCursorCoexist => {
                // Only idx 0 (123 MB) failed into retries; idx 1 (67 MB) stays at b.cursor == 1.
                fail_one(a0, false);
            }
            RetryScenario::ForwardFailSettle => {
                let (a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
                assert_eq!(a1.requested_mb, 67, "{label}");
                fail_one(a0, false);
                fail_one(a1, false);
            }
            RetryScenario::ReverseFailSettle | RetryScenario::ReverseFailBusy => {
                let (a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
                assert_eq!(a1.requested_mb, 67, "{label}");
                let use_busy = matches!(scenario, RetryScenario::ReverseFailBusy);
                // Reverse failure order: 67 MB (idx 1) fails FIRST, 123 MB (idx 0) fails SECOND!
                fail_one(a1, use_busy);
                fail_one(a0, use_busy);
            }
        }
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b = s.batches.get_mut(&12).unwrap();
            b.backpressure_paused = true;
            for c in &mut b.retries {
                c.retry_at = Instant::now() + Duration::from_secs(60);
            }
        }

        // Start 164 MB RunBacktest (160s) and set used_mb.
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164, "{label}");
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = used_mb;
            t.memory_reserved_mb = 164;
        }
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b = s.batches.get_mut(&12).unwrap();
            b.backpressure_paused = false;
            for c in &mut b.retries {
                c.retry_at = Instant::now();
            }
        }

        // Real allocate() blocks batch 12 on idx 0 (123 MB) and populates shortage + wait_started_at.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b = s.batches.get_mut(&12).unwrap();
            let w = b.wait_started_at.unwrap_or_else(|| {
                panic!(
                    "{label}: wait_started_at=None blocked={:?} hard_error={:?} retries={} active={}",
                    b.blocked_reason,
                    b.hard_error,
                    b.retries.len(),
                    b.active.len()
                )
            });
            let shifted = w - Duration::from_millis(59_500);
            b.submitted_at = shifted;
            b.wait_started_at = Some(shifted);
        }
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }

        // Snapshot MUST record exact [123, 67] (NEVER [123, 123])!
        let demand = cluster.demand_snapshot();
        let sl = demand.work.iter().find(|w| w.batch_id == Some(12)).unwrap();
        let mems: Vec<u64> = sl
            .ordered_runs
            .iter()
            .flat_map(|r| std::iter::repeat_n(r.min_memory_mb, r.count))
            .collect();
        assert_eq!(mems, vec![123, 67], "{label}");

        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(60)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let snap = autoscaler.snapshot(&cluster);
        assert_eq!(
            snap.decision.reason, expected_reason,
            "{label} eta={:?} proj={:?}",
            snap.decision.eta_secs, snap.decision.projected_eta_secs
        );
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
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_blocked_cursor_fifo_timeline_and_end_to_end_completion_100s_and_140s() {
    // R9 Cursor FIFO & Delayed/Missed Completion Timeline (`cursor-new.log` + `delayed-new.log`):
    // 4C / 22,214 MB, used=22,025 (189 MB avail after settle), no cache, no pressure,
    // 108 MB built-in RunBacktest until t=160s => initial busy avail = 81 MB (67 MB WOULD fit
    // if jumped ahead, 123 MB is BLOCKED!).
    // Strict FIFO cursor MUST NOT skip blocked 123 MB to start 67 MB:
    // - 100s/item: debounce starts at t=0 (NOT missed), first order at t=60s (300 -> 220s, 1 Spot),
    //   Spot joins at t=60+120=180s, real allocate/settle completes at t=280s (NOT t=360s)!
    // - 140s/item: debounce starts at t=0 (NOT t=25s), first order at t=60s (380 -> 260s, 1 Spot),
    //   Spot joins at t=60+120=180s, real allocate/settle completes at t=320s (NOT t=345s)!
    // - Control (used=22,024 => 190 MB avail after settle, 140s/item): once 123 MB admits at t=160s,
    //   cursor advances immediately and 67 MB runs concurrently => ETA=240s, within_target, 0 Spot!
    for (
        label,
        used_mb,
        item_secs,
        expected_eta60,
        expected_proj60,
        expected_launches,
        expected_done_t,
    ) in [
        (
            "blocked_cursor_100s_end_to_end",
            22_025u64,
            100.,
            300.,
            220.,
            1usize,
            280.,
        ),
        (
            "blocked_cursor_140s_end_to_end",
            22_025,
            140.,
            380.,
            260.,
            1,
            320.,
        ),
        (
            "both_fit_190_140s_concurrent_control",
            22_024,
            140.,
            240.,
            240.,
            0,
            300.,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 17);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 160. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, item_secs);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 108, "{label}");

        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = used_mb;
            t.memory_reserved_mb = a_bt.requested_mb;
        }

        let b_corr = build_ordered_rank_corr_batch(
            12,
            vec![
                (make_corr_matrix_req(vec![1], vec![2]), 1, 1),
                (make_corr_matrix_req(vec![3], vec![]), 1, 1),
            ],
        );
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        // Real allocate() at t=0 blocks batch 12 (busy avail = 81 MB < 123 MB, even though 67 <= 81!).
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        let t0_wait = cluster.scheduler.lock().unwrap().batches[&12]
            .wait_started_at
            .unwrap();

        // Step continuous reconcile timeline from t=0..=65s!
        let mut debounce_started_at: Option<u64> = None;
        let mut first_order_t: Option<u64> = None;
        for step_secs in (0u64..=65).step_by(5) {
            {
                let mut nodes = cluster.nodes.lock().unwrap();
                let t = &mut nodes.get_mut(&1).unwrap().telemetry;
                t.report_seq += 1;
                t.request_running_ms.insert(a_bt.req_id, step_secs * 1000);
            }
            {
                let mut s = cluster.scheduler.lock().unwrap();
                let shifted = if step_secs == 60 && expected_launches == 0 {
                    t0_wait - Duration::from_millis(59_500)
                } else {
                    t0_wait - Duration::from_secs(step_secs)
                };
                let b = s.batches.get_mut(&12).unwrap();
                b.submitted_at = shifted;
                b.wait_started_at = Some(shifted);
            }
            if step_secs > 0
                && let Some(start_t) = debounce_started_at
            {
                let elapsed = step_secs - start_t;
                autoscaler
                    .set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(elapsed)));
            }
            let prev_calls = ecs.lock().unwrap().run_instances_calls;
            autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
            let snap = autoscaler.snapshot(&cluster);
            let now_calls = ecs.lock().unwrap().run_instances_calls;
            if debounce_started_at.is_none() && snap.decision.reason == "debouncing" {
                debounce_started_at = Some(step_secs);
            }
            if first_order_t.is_none() && now_calls > prev_calls {
                first_order_t = Some(step_secs);
            }
            if step_secs == 60 {
                assert!(
                    (snap.decision.eta_secs.unwrap() - expected_eta60).abs() < 1.,
                    "{label} t=60s eta={:?} expected={expected_eta60}",
                    snap.decision.eta_secs
                );
                assert!(
                    (snap.decision.projected_eta_secs.unwrap() - expected_proj60).abs() < 1.,
                    "{label} t=60s proj={:?} expected={expected_proj60}",
                    snap.decision.projected_eta_secs
                );
                assert_eq!(
                    snap.decision.requested_instances, expected_launches,
                    "{label} t=60s"
                );
            }
        }
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_launches,
            "{label}: no duplicate launches after t=60s"
        );
        if expected_launches == 1 {
            assert_eq!(
                debounce_started_at,
                Some(0),
                "{label}: debounce MUST start at t=0 (NOT delayed to t=25s)"
            );
            assert_eq!(
                first_order_t,
                Some(60),
                "{label}: first order MUST occur right at t=60s (NOT t=85s or missed)"
            );
        } else {
            assert_eq!(first_order_t, None, "{label}");
        }

        // Now drive real allocate/settle end-to-end with Spot joining at first_order_t + 120s!
        // At t=160s: RunBacktest settles on local worker.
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
            n.telemetry.memory_reserved_mb = 0;
        }
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.requested_mb, 123, "{label}");
        let item0_done_t = 160. + item_secs;
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_reserved_mb = 123;
        }
        let item1_done_t = if let Some((a1, _r1)) = cluster.allocate(12, None).unwrap() {
            // Concurrent admission at t=160s (avail=190 MB control): no waiting for item 0!
            assert_eq!(a1.requested_mb, 67, "{label}");
            160. + item_secs
        } else {
            // Join the ordered 64C Spot worker at first_order_t + 120s (t=180s)!
            let join_t = first_order_t.expect("must have ordered Spot") as f64 + 120.;
            let (mut spot, _rx_spot) = node(2, 64);
            spot.hello.kind = WorkerKind::Remote;
            spot.hello.total_memory_mb = 262_144;
            spot.hello.memory_limit_mb = 209_715;
            spot.telemetry.memory_safe_limit_mb = 209_715;
            cluster.nodes.lock().unwrap().insert(2, spot);
            let (a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
            assert_eq!(a1.worker, 2, "{label}: item 1 must run on joined 64C Spot");
            assert_eq!(a1.requested_mb, 67, "{label}");
            join_t + item_secs
        };
        let real_done_t = item0_done_t.max(item1_done_t);
        assert!(
            (real_done_t - expected_done_t).abs() < 1e-6,
            "{label}: real completion t={real_done_t}s expected={expected_done_t}s"
        );
    }
}

#[test]
fn autoscaler_retry_backoff_transition_and_prefetch_forecast_conservation_boundaries() {
    // Watch-item A: Ready vs backoff retry candidate order & shortage ownership before/after
    // `retry_at` elapses — verifies zero double counting and zero shortage leakage.
    {
        let (_dir, c) = cluster();
        *c.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        let (mut local, _rx) = node(1, 4);
        local.hello.total_memory_mb = 32_768;
        local.hello.memory_limit_mb = 22_214;
        local.telemetry.report_seq = 1;
        local.telemetry.memory_safe_limit_mb = 22_214;
        local.telemetry.memory_used_mb = 0;
        c.nodes.lock().unwrap().insert(1, local);
        set_unit(&c, ComputeKind::RankCorrelation, 140.);

        let b_corr = build_ordered_rank_corr_batch(
            12,
            vec![
                (make_corr_matrix_req(vec![1], vec![2]), 1, 1),
                (make_corr_matrix_req(vec![3], vec![]), 1, 1),
            ],
        );
        {
            let mut s = c.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(b_corr, TaskPriority::Normal);
        }
        let (a0, _r0) = c.allocate(12, None).unwrap().unwrap();
        let (a1, _r1) = c.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.requested_mb, 123);
        assert_eq!(a1.requested_mb, 67);
        {
            let mut s = c.scheduler.lock().unwrap();
            assert!(s.settle(&a0, ChunkExecStats::default(), false, true));
            assert!(s.settle(&a1, ChunkExecStats::default(), false, true));
            let b = s.batches.get_mut(&12).unwrap();
            // Push idx 1 ready (retry_at <= now) and idx 0 in backoff (retry_at > now).
            let mut c1 = a1.chunk;
            c1.retry_at = Instant::now();
            let mut c0 = a0.chunk;
            c0.retry_at = Instant::now() + Duration::from_secs(60);
            b.retries.push(c1);
            b.retries.push(c0);
        }
        let _busy_rx = {
            let mut nodes = c.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a0.req_id);
            n.pending.remove(&a1.req_id);
            let (tx, rx) = oneshot::channel();
            n.pending.insert(
                999_999,
                Pending {
                    cancel_requested: false,
                    sampled: false,
                    load: None,
                    progress_tx: None,
                    workload: WorkloadId::SeedRun(99),
                    reply: tx,
                },
            );
            n.telemetry.report_seq += 1;
            n.telemetry.memory_used_mb = 22_180; // avail = 34 MB < 67 MB => blocks ready idx 1
            n.telemetry.memory_reserved_mb = 0;
            rx
        };
        // Before idx 0 backoff expires: real allocate() tries ready idx 1 (67 MB) and sets shortage=67.
        assert_eq!(
            c.allocate(12, None)
                .unwrap()
                .map(|(a, _)| (a.chunk.range, a.requested_mb)),
            None
        );
        let snap_backoff = c.demand_snapshot();
        assert!((snap_backoff.unassigned - 280.).abs() < 1e-6);
        let b12_slices: Vec<_> = snap_backoff
            .work
            .iter()
            .filter(|w| w.batch_id == Some(12))
            .collect();
        // 1 ordered_runs slice for ready idx 1 (67 MB) + 1 single_host backoff slice for idx 0 (123 MB).
        assert_eq!(b12_slices.len(), 2);
        let ready_sl = b12_slices
            .iter()
            .find(|w| !w.ordered_runs.is_empty())
            .unwrap();
        let backoff_sl = b12_slices
            .iter()
            .find(|w| w.ordered_runs.is_empty())
            .unwrap();
        assert_eq!(ready_sl.ordered_runs[0].min_memory_mb, 67);
        assert_eq!(backoff_sl.min_memory_mb, 123);
        assert!(backoff_sl.single_host);

        // Once idx 0 backoff expires: real allocate() flips candidate to idx 0 (smallest range.start),
        // snapshot merges both into a single FIFO ordered_runs [(1, 123 MB), (1, 67 MB)] with exact 280s!
        {
            let mut s = c.scheduler.lock().unwrap();
            for ch in &mut s.batches.get_mut(&12).unwrap().retries {
                ch.retry_at = Instant::now();
            }
        }
        assert!(c.allocate(12, None).unwrap().is_none());
        let snap_ready = c.demand_snapshot();
        assert!((snap_ready.unassigned - 280.).abs() < 1e-6);
        let ready_slices: Vec<_> = snap_ready
            .work
            .iter()
            .filter(|w| w.batch_id == Some(12))
            .collect();
        assert_eq!(ready_slices.len(), 1);
        let mems: Vec<u64> = ready_slices[0]
            .ordered_runs
            .iter()
            .flat_map(|r| std::iter::repeat_n(r.min_memory_mb, r.count))
            .collect();
        assert_eq!(mems, vec![123, 67]);
    }

    // Watch-item B: Prefetch window advancement (`ordered_enqueued()`) vs `SupplyForecast` debit
    // — verifies exact conservation (zero premature counting and zero double counting) at 0, 34,
    // and 40 prefetched items out of a 40-item ordered batch.
    {
        let (_dir, c) = cluster();
        *c.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        let (mut local, _rx) = node(1, 17);
        local.hello.total_memory_mb = 32_768;
        local.hello.memory_limit_mb = 22_214;
        local.telemetry.report_seq = 1;
        local.telemetry.memory_safe_limit_mb = 22_214;
        c.nodes.lock().unwrap().insert(1, local);
        set_unit(&c, ComputeKind::RankCorrelation, 10.);

        let total = 40usize;
        let specs: Vec<_> = (0..total)
            .map(|_| qsuite_worker_proto::OrderedItemSpec {
                kind: ComputeKind::RankCorrelation,
                work_units: 1,
                max_parallelism: 1,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            })
            .collect();
        let ordered_in = Arc::new(Input::ordered(ComputeKind::RankCorrelation, specs, None));
        let mut b = batch(20, 20, Arc::clone(&ordered_in));
        b.streaming = true;
        c.forecast(SupplyForecast {
            task_id: 20,
            run_epoch: 1,
            stage: "rank_corr".into(),
            spec: crate::cluster::ComputeDemandSpec {
                feature_millis_per_unit: None,
                kind: ComputeKind::RankCorrelation,
                min_memory_mb: 67,
                requires_lightgbm: false,
                required_gru_backend: None,
                required_target_abi: None,
            },
            seq: 1,
            units: total,
            max_parallelism: total,
            expires_at: Instant::now() + Duration::from_secs(600),
        });
        {
            let mut s = c.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            // Submit ordered batch with enqueued=0: must NOT debit forecast prematurely!
            s.submit(b, TaskPriority::Normal);
        }

        // At enqueued=0: unassigned=0, forecast=400s (40 * 10s), exact total=400s!
        let d0 = c.demand_snapshot();
        assert!((d0.unassigned - 0.).abs() < 1e-6);
        assert!((d0.forecast_core_secs - 400.).abs() < 1e-6);
        assert_eq!(d0.forecast_parallelism, 40);

        // Enqueue 34 items (17C natural lookahead) and debit forecast 1:1 atomically (matching backend.rs:1665-1687).
        for idx in 0..34 {
            let mut s = c.scheduler.lock().unwrap();
            if let Some(ord) = &ordered_in.ordered {
                let mut g = ord.lock().unwrap();
                let req = if idx == 0 {
                    make_corr_matrix_req(vec![1], vec![])
                } else {
                    make_corr_matrix_req(vec![(idx + 1) as i64], vec![(idx + 1001) as i64])
                };
                g.ready
                    .insert(idx, crate::cluster::batch::ReadyItem::new(req).unwrap());
                g.enqueued = idx + 1;
            }
            s.debit_forecast_item(
                WorkloadId::SeedRun(20),
                1,
                ForecastScope::Default,
                ComputeKind::RankCorrelation,
                1,
                1,
            );
        }
        let d34 = c.demand_snapshot();
        assert!((d34.unassigned - 340.).abs() < 1e-6);
        assert!((d34.forecast_core_secs - 60.).abs() < 1e-6);
        assert!(((d34.unassigned + d34.forecast_core_secs) - 400.).abs() < 1e-6);
        assert_eq!(d34.forecast_parallelism, 6);
        let actual_sl = d34.work.iter().find(|w| w.batch_id == Some(20)).unwrap();
        assert_eq!(actual_sl.ordered_runs.len(), 2);
        assert_eq!(actual_sl.ordered_runs[0].count, 1);
        assert_eq!(actual_sl.ordered_runs[0].min_memory_mb, 67);
        assert_eq!(actual_sl.ordered_runs[1].count, 33);
        assert_eq!(actual_sl.ordered_runs[1].min_memory_mb, 123);

        // Enqueue remaining 6 items (34..40): forecast drains to 0, unassigned=400s, zero double count!
        for idx in 34..total {
            let mut s = c.scheduler.lock().unwrap();
            if let Some(ord) = &ordered_in.ordered {
                let mut g = ord.lock().unwrap();
                let req = make_corr_matrix_req(vec![(idx + 1) as i64], vec![(idx + 1001) as i64]);
                g.ready
                    .insert(idx, crate::cluster::batch::ReadyItem::new(req).unwrap());
                g.enqueued = idx + 1;
                if idx + 1 == total {
                    g.closed = true;
                }
            }
            s.debit_forecast_item(
                WorkloadId::SeedRun(20),
                1,
                ForecastScope::Default,
                ComputeKind::RankCorrelation,
                1,
                1,
            );
        }
        let d40 = c.demand_snapshot();
        assert!((d40.unassigned - 400.).abs() < 1e-6);
        assert!((d40.forecast_core_secs - 0.).abs() < 1e-6);
        assert_eq!(d40.forecast_parallelism, 0);
        assert!(
            d40.work
                .iter()
                .all(|w| w.source == crate::DemandSource::Actual)
        );
    }
}
