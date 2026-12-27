use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode},
    routing::get,
};
use chrono::Utc;
use qsuite_jobs::{
    AutoscalerRuntimeSettings, Capacity, DemandSlice, DemandSource, JobManager, JobsConfig,
    ScalingPolicy, SchedulerDemandSnapshot, SupplyForecast, VerifiedInstanceSpec,
    resolve_instance_specs,
};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{AliyunAutoscalerConfig, AutoscalerConfig, WorkerServerConfig},
};
use qsuite_worker_proto::{ComputeKind, GruBackendCapability, WorkerCapabilities, WorkerTargetAbi};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{sleep, timeout},
};

fn prod_settings() -> AutoscalerRuntimeSettings {
    AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        idle_shutdown_secs: 600,
        boot_estimate_secs: 120,
        max_instances: 16,
        ..Default::default()
    }
}

fn prod_local_worker() -> Capacity {
    Capacity {
        worker_id: None,
        threads: 4,
        ready_secs: 0.,
        memory_mb: 22_214,
        capabilities: WorkerCapabilities::new(true),
    }
}

fn prod_spot_specs() -> Vec<VerifiedInstanceSpec> {
    let cfg = AliyunAutoscalerConfig {
        instance_types: vec!["ecs.g8a.16xlarge".into()],
        ..Default::default()
    };
    let (verified, disabled) = resolve_instance_specs(&cfg);
    assert!(disabled.is_empty());
    assert_eq!(verified.len(), 1);
    assert_eq!(verified[0].vcpus, 64);
    assert_eq!(verified[0].safe_memory_mb, 64 * 4096 * 4 / 5);
    verified
}

fn slice(
    task_id: i64,
    kind: ComputeKind,
    core_secs: f64,
    parallelism: usize,
    min_memory_mb: u64,
    queue_wait_secs: f64,
    in_flight: bool,
) -> DemandSlice {
    DemandSlice {
        task_id: Some(task_id),
        kind,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb,
        core_secs,
        parallelism,
        source: DemandSource::Actual,
        stage: None,
        queue_wait_secs,
        in_flight,
        host_worker_id: None,
    }
}

fn prod_mixed_congestion_demand() -> SchedulerDemandSnapshot {
    let work = vec![
        // 2x RankCorrelation: one occupying local 4 cores + 11,849 MB, second queued 311s.
        slice(
            3364,
            ComputeKind::RankCorrelation,
            1_000.,
            4,
            11_849,
            0.,
            true,
        ),
        slice(
            3365,
            ComputeKind::RankCorrelation,
            800.,
            4,
            11_849,
            311.,
            false,
        ),
        // 6x CurateScreen:0 queued 357s (low per-slice parallelism <= 4).
        slice(3370, ComputeKind::CurateScreen, 50., 4, 512, 357., false),
        slice(3371, ComputeKind::CurateScreen, 50., 4, 512, 357., false),
        slice(3372, ComputeKind::CurateScreen, 50., 4, 512, 357., false),
        slice(3373, ComputeKind::CurateScreen, 50., 4, 512, 357., false),
        slice(3374, ComputeKind::CurateScreen, 50., 4, 512, 357., false),
        slice(3375, ComputeKind::CurateScreen, 50., 4, 512, 357., false),
        // 2x EvalCandidates:0 queued 313-342s, peak 4,739 MB.
        slice(
            3380,
            ComputeKind::EvalCandidates,
            160.,
            4,
            4_739,
            342.,
            false,
        ),
        slice(
            3381,
            ComputeKind::EvalCandidates,
            160.,
            4,
            4_739,
            313.,
            false,
        ),
        // 1x EvalGpBatch:19 queued 79s after 300s timeout split, peak 2,892 MB.
        slice(3390, ComputeKind::EvalGpBatch, 220., 4, 2_892, 79., false),
    ];
    let in_flight_remaining: f64 = work
        .iter()
        .filter(|w| w.in_flight)
        .map(|w| w.core_secs)
        .sum();
    let unassigned: f64 = work
        .iter()
        .filter(|w| !w.in_flight)
        .map(|w| w.core_secs)
        .sum();
    SchedulerDemandSnapshot {
        work,
        unassigned,
        in_flight_remaining,
        ..Default::default()
    }
}

#[test]
fn autoscaler_scenario_a_mixed_low_parallelism_congestion_scales_up_reliably() {
    let settings = prod_settings();
    let pool = [prod_local_worker()];
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    for (tick_secs, expected_reason, expected_instances) in [
        (0u64, "debouncing", 0usize),
        (20, "debouncing", 0),
        (40, "debouncing", 0),
        (59, "debouncing", 0),
        (60, "scale_up", 1),
    ] {
        let (decision, launches) = policy.decide_multi_slice(
            start + Duration::from_secs(tick_secs),
            &settings,
            prod_mixed_congestion_demand(),
            &pool,
            &specs,
            vec![],
            0,
        );
        assert_eq!(
            decision.reason, expected_reason,
            "tick={tick_secs}s gap={} eta={:?}",
            decision.gap_core_secs, decision.eta_secs
        );
        assert_eq!(decision.gap_duration_secs, tick_secs);
        assert_eq!(decision.requested_instances, expected_instances);
        assert_eq!(launches.len(), expected_instances);
        if expected_instances > 0 {
            assert_eq!(launches[0].instance_type, "ecs.g8a.16xlarge");
            assert_eq!(launches[0].count, 1);
            assert!(
                decision.projected_eta_secs.unwrap() < decision.eta_secs.unwrap(),
                "projected={:?} must beat local eta={:?}",
                decision.projected_eta_secs,
                decision.eta_secs
            );
            let plan = decision.shadow_plan.as_ref().expect("active plan summary");
            assert_eq!(plan.diff_from_active_launches, 0);
            assert_eq!(plan.shadow_reason, "active_scale_up");
        }
    }
}

#[test]
fn autoscaler_scenario_a_memory_saturated_low_core_secs_does_not_short_circuit() {
    // Total core-secs = 1,000 <= 4 * 300 = 1,200, yet two 11,849 MB RankCorrelation slices
    // cannot run concurrently on a 22,214 MB local node (11,849 * 2 = 23,698 > 22,214).
    let settings = prod_settings();
    let pool = [prod_local_worker()];
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    let make_demand = || SchedulerDemandSnapshot {
        unassigned: 500.,
        in_flight_remaining: 500.,
        work: vec![
            slice(101, ComputeKind::RankCorrelation, 500., 2, 11_849, 0., true),
            slice(
                102,
                ComputeKind::RankCorrelation,
                500.,
                2,
                11_849,
                0.,
                false,
            ),
        ],
        ..Default::default()
    };

    let (t0, _) =
        policy.decide_multi_slice(start, &settings, make_demand(), &pool, &specs, vec![], 0);
    assert_eq!(t0.reason, "debouncing");
    assert_eq!(t0.gap_duration_secs, 0);
    assert!((t0.gap_core_secs - 400.).abs() < 1e-6);
    assert!((t0.eta_secs.unwrap() - 500.).abs() < 1e-6);

    let (t60, launches) = policy.decide_multi_slice(
        start + Duration::from_secs(60),
        &settings,
        make_demand(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(t60.reason, "scale_up");
    assert_eq!(t60.requested_instances, 1);
    assert_eq!(launches[0].instance_type, "ecs.g8a.16xlarge");
    assert!((t60.projected_eta_secs.unwrap() - 370.).abs() < 1e-6);
}

#[test]
fn autoscaler_scenario_b_llm_pulse_dip_preserves_debounce_while_starving_tasks_wait() {
    let settings = prod_settings();
    let pool = [prod_local_worker()];
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    // t=0s, t=20s: 3,260 core-secs peak demand.
    let peak = || {
        let mut d = prod_mixed_congestion_demand();
        d.work.push(slice(
            3400,
            ComputeKind::ScreenTop5,
            620.,
            8,
            2_048,
            120.,
            false,
        ));
        d.unassigned += 620.;
        assert!((d.scalable_core_secs() - 3_260.).abs() < 1e-6);
        d
    };
    let (d0, _) = policy.decide_multi_slice(start, &settings, peak(), &pool, &specs, vec![], 0);
    assert_eq!(d0.reason, "debouncing");
    assert_eq!(d0.gap_duration_secs, 0);

    let (d20, _) = policy.decide_multi_slice(
        start + Duration::from_secs(20),
        &settings,
        peak(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d20.reason, "debouncing");
    assert_eq!(d20.gap_duration_secs, 20);

    // t=40s: brief dip to 587 core-secs (< 4 * 300 = 1,200), while local is still occupied
    // by RankCorrelation (11,849 MB / 4 cores) and 9 starving chunks wait 79-357s.
    let dip_587 = SchedulerDemandSnapshot {
        in_flight_remaining: 280.,
        unassigned: 307.,
        work: vec![
            slice(
                3364,
                ComputeKind::RankCorrelation,
                280.,
                4,
                11_849,
                0.,
                true,
            ),
            slice(3370, ComputeKind::CurateScreen, 20., 4, 512, 357., false),
            slice(3371, ComputeKind::CurateScreen, 20., 4, 512, 357., false),
            slice(3372, ComputeKind::CurateScreen, 20., 4, 512, 357., false),
            slice(3373, ComputeKind::CurateScreen, 20., 4, 512, 357., false),
            slice(3374, ComputeKind::CurateScreen, 20., 4, 512, 357., false),
            slice(3375, ComputeKind::CurateScreen, 20., 4, 512, 357., false),
            slice(
                3380,
                ComputeKind::EvalCandidates,
                60.,
                4,
                4_739,
                342.,
                false,
            ),
            slice(
                3381,
                ComputeKind::EvalCandidates,
                60.,
                4,
                4_739,
                313.,
                false,
            ),
            slice(3390, ComputeKind::EvalGpBatch, 67., 4, 2_892, 79., false),
        ],
        ..Default::default()
    };
    assert!((dip_587.scalable_core_secs() - 587.).abs() < 1e-6);
    let (d40, launches40) = policy.decide_multi_slice(
        start + Duration::from_secs(40),
        &settings,
        dip_587,
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d40.reason, "debouncing");
    assert_eq!(d40.gap_duration_secs, 40);
    assert_eq!(d40.requested_instances, 0);
    assert!(launches40.is_empty());

    // t=50s: transient no_speedup dip (lone overdue in-flight RankCorrelation between LLM rounds)
    // must NOT wipe the already-accumulated 50s debounce timer.
    let transient_serial_dip = SchedulerDemandSnapshot {
        in_flight_remaining: 2_000.,
        work: vec![slice(
            3364,
            ComputeKind::RankCorrelation,
            2_000.,
            4,
            11_849,
            0.,
            true,
        )],
        ..Default::default()
    };
    let (d50, launches50) = policy.decide_multi_slice(
        start + Duration::from_secs(50),
        &settings,
        transient_serial_dip,
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d50.reason, "no_speedup");
    assert_eq!(d50.gap_duration_secs, 50);
    assert_eq!(d50.requested_instances, 0);
    assert!(launches50.is_empty());

    // t=60s: queued tasks resume -> reaches 60s debounce and scales up >= 1 Spot!
    let (d60, launches60) = policy.decide_multi_slice(
        start + Duration::from_secs(60),
        &settings,
        prod_mixed_congestion_demand(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d60.reason, "scale_up");
    assert_eq!(d60.gap_duration_secs, 60);
    assert!(d60.requested_instances >= 1);
    assert_eq!(launches60[0].instance_type, "ecs.g8a.16xlarge");
}

#[test]
fn autoscaler_prolonged_no_speedup_expires_stale_debounce_timer() {
    let settings = prod_settings();
    let pool = [prod_local_worker()];
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    let (d0, _) = policy.decide_multi_slice(
        start,
        &settings,
        prod_mixed_congestion_demand(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d0.reason, "debouncing");

    // All parallel work drains, leaving only a single in-flight task for >= 60s.
    let lone_in_flight = || SchedulerDemandSnapshot {
        in_flight_remaining: 2_400.,
        work: vec![slice(
            1,
            ComputeKind::RankCorrelation,
            2_400.,
            4,
            11_849,
            0.,
            true,
        )],
        ..Default::default()
    };
    let (d10, _) = policy.decide_multi_slice(
        start + Duration::from_secs(10),
        &settings,
        lone_in_flight(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d10.reason, "no_speedup");
    assert_eq!(d10.gap_duration_secs, 10);

    let (d70, _) = policy.decide_multi_slice(
        start + Duration::from_secs(70),
        &settings,
        lone_in_flight(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d70.reason, "no_speedup");
    assert_eq!(d70.gap_duration_secs, 0);

    // Next fresh parallel burst starts cleanly at 0s debounce.
    let (d75, _) = policy.decide_multi_slice(
        start + Duration::from_secs(75),
        &settings,
        prod_mixed_congestion_demand(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d75.reason, "debouncing");
    assert_eq!(d75.gap_duration_secs, 0);
}

#[test]
fn autoscaler_scenario_c_single_serial_task_never_wastes_spot() {
    let settings = prod_settings();
    let pool = [prod_local_worker()];
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    let serial = || SchedulerDemandSnapshot {
        in_flight_remaining: 1_800.,
        work: vec![slice(
            501,
            ComputeKind::EvalSingleFactor,
            1_800.,
            1,
            1_024,
            0.,
            true,
        )],
        ..Default::default()
    };

    for tick_secs in [0u64, 20, 40, 60, 120] {
        let (decision, launches) = policy.decide_multi_slice(
            start + Duration::from_secs(tick_secs),
            &settings,
            serial(),
            &pool,
            &specs,
            vec![],
            0,
        );
        assert_eq!(decision.reason, "no_speedup", "tick={tick_secs}s");
        assert_eq!(decision.requested_instances, 0);
        assert_eq!(decision.gap_duration_secs, 0);
        assert!(launches.is_empty());
    }
}

#[test]
fn autoscaler_scenario_d_light_load_returns_within_target_and_resets_debounce() {
    let settings = prod_settings();
    let pool = [prod_local_worker()];
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    // First start a debounce window under heavy load.
    let (d0, _) = policy.decide_multi_slice(
        start,
        &settings,
        prod_mixed_congestion_demand(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d0.reason, "debouncing");

    // Transition to light load well within target_backlog_secs=300 and no starvation.
    let light = SchedulerDemandSnapshot {
        unassigned: 240.,
        work: vec![
            slice(601, ComputeKind::CurateScreen, 120., 4, 1_024, 0., false),
            slice(602, ComputeKind::EvalCandidates, 120., 4, 2_048, 0., false),
        ],
        ..Default::default()
    };
    let (d20, launches20) = policy.decide_multi_slice(
        start + Duration::from_secs(20),
        &settings,
        light,
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d20.reason, "within_target");
    assert_eq!(d20.requested_instances, 0);
    assert_eq!(d20.gap_duration_secs, 0);
    assert!(launches20.is_empty());

    // Subsequent heavy load must restart debounce cleanly from 0s.
    let (d30, _) = policy.decide_multi_slice(
        start + Duration::from_secs(30),
        &settings,
        prod_mixed_congestion_demand(),
        &pool,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d30.reason, "debouncing");
    assert_eq!(d30.gap_duration_secs, 0);
}

#[derive(Default)]
struct MockEcs {
    instances: BTreeMap<String, Value>,
    launched_types: Vec<String>,
}

async fn mock_ecs_rpc(
    State(mock): State<Arc<Mutex<MockEcs>>>,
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
            let ty = p["InstanceType"].clone();
            ecs.launched_types.push(ty.clone());
            let id = format!("i-{}", ecs.instances.len() + 1);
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

#[tokio::test]
async fn autoscaler_active_multi_slice_launches_cpu_spot_despite_unsolvable_slice() {
    let dir = tempfile::tempdir().unwrap();
    let mock = Arc::new(Mutex::new(MockEcs::default()));
    let router = Router::new()
        .route("/", get(mock_ecs_rpc).post(mock_ecs_rpc))
        .with_state(mock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let layout = StorageLayout::new(dir.path().into(), PathSource::Derived);
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.shutdown_grace_secs = 1;
    cfg.worker_server = Some(WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("worker-token".into()),
        ..Default::default()
    });
    cfg.autoscaler = AutoscalerConfig {
        enabled: true,
        scale_up_debounce_secs: 0,
        target_backlog_secs: 300,
        boot_estimate_secs: 120,
        reconcile_interval_secs: 1,
        max_instances: 4,
        aliyun: Some(AliyunAutoscalerConfig {
            endpoint: Some(endpoint),
            access_key_id: "access-id".into(),
            access_key_secret: "private-key".into(),
            region_id: "cn-test".into(),
            security_group_id: "sg".into(),
            master_private_ip: "10.0.0.1".into(),
            instance_types: vec!["ecs.g8a.16xlarge".into()],
            vswitch_ids: vec!["vsw-a".into()],
            ..Default::default()
        }),
        ..Default::default()
    };

    let manager = JobManager::new(cfg).unwrap();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });

    // Submit an unsolvable macOS/CUDA forecast alongside solvable CPU demand.
    // The legacy single-candidate solver intersected all slices and returned incompatible/0;
    // the active multi-slice planner isolates the unsolvable group and launches ecs.g8a.16xlarge.
    let mut unsolvable = SupplyForecast::legacy(
        1,
        1,
        ComputeKind::RunGruTrain,
        10,
        1,
        Instant::now() + Duration::from_secs(60),
    );
    unsolvable.spec.required_gru_backend = Some(GruBackendCapability::Cuda);
    unsolvable.spec.required_target_abi = Some(WorkerTargetAbi::for_target("macos", "aarch64"));
    manager.report_compute_supply(unsolvable);
    manager.report_compute_supply(SupplyForecast::legacy(
        2,
        1,
        ComputeKind::EvalSeeds,
        2_000,
        64,
        Instant::now() + Duration::from_secs(60),
    ));

    let snap = timeout(Duration::from_secs(10), async {
        loop {
            let s = manager.autoscaler_snapshot().await;
            if !s.instances.is_empty() {
                return s;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("active multi-slice planner must launch Spot instance");

    assert_eq!(snap.instances.len(), 1);
    assert_eq!(snap.instances[0].instance_type, "ecs.g8a.16xlarge");
    assert_eq!(
        mock.lock().unwrap().launched_types,
        vec!["ecs.g8a.16xlarge"]
    );
    let plan = snap.decision.shadow_plan.as_ref().unwrap();
    assert_eq!(plan.unsolvable_groups.len(), 1);
    assert_eq!(plan.diff_from_active_launches, 0);

    let _ = stop.send(true);
    timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[test]
fn autoscaler_booting_cloud_capacity_stops_cross_tick_tardiness_overscale() {
    let settings = prod_settings();
    let specs = prod_spot_specs();
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();

    let make_35_overdue = || {
        let mut work = vec![slice(
            1,
            ComputeKind::RankCorrelation,
            1_000.,
            4,
            11_849,
            0.,
            true,
        )];
        for idx in 0..35i64 {
            work.push(slice(
                100 + idx,
                ComputeKind::CurateScreen,
                64.,
                4,
                512,
                311. + idx as f64,
                false,
            ));
        }
        SchedulerDemandSnapshot {
            in_flight_remaining: 1_000.,
            unassigned: 35. * 64.,
            work,
            ..Default::default()
        }
    };

    let local_only = [prod_local_worker()];
    let (d0, _) = policy.decide_multi_slice(
        start,
        &settings,
        make_35_overdue(),
        &local_only,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d0.reason, "debouncing");

    // t=60s: launches strictly 1 x 64C Spot.
    let (d60, l60) = policy.decide_multi_slice(
        start + Duration::from_secs(60),
        &settings,
        make_35_overdue(),
        &local_only,
        &specs,
        vec![],
        0,
    );
    assert_eq!(d60.reason, "scale_up");
    assert_eq!(d60.requested_instances, 1);
    assert_eq!(l60.len(), 1);
    assert!((d60.projected_eta_secs.unwrap() - 250.).abs() < 1e-6);

    // t=61s and t=65s: 1 x 64C Spot is booting (ready_secs=119s / 115s, managed=1).
    // Forward gap is 0 and ETA=250s <= 300s => within_target, 0 extra launches.
    for (elapsed, ready) in [(61u64, 119.), (65u64, 115.)] {
        let with_booting = [
            prod_local_worker(),
            Capacity {
                worker_id: None,
                threads: 64,
                ready_secs: ready,
                memory_mb: 209_715,
                capabilities: WorkerCapabilities::new(true),
            },
        ];
        let (d, l) = policy.decide_multi_slice(
            start + Duration::from_secs(elapsed),
            &settings,
            make_35_overdue(),
            &with_booting,
            &specs,
            vec![],
            1,
        );
        assert_eq!(d.reason, "within_target", "t={elapsed}s");
        assert_eq!(d.requested_instances, 0, "t={elapsed}s");
        assert_eq!(d.gap_duration_secs, 0, "t={elapsed}s");
        assert!(l.is_empty(), "t={elapsed}s");
        assert!((d.eta_secs.unwrap() - 250.).abs() < 1e-6);
    }
}
