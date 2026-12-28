//! Real factor_corr dispatch, kernel, WebSocket settlement and GETs. Only the
//! reported warm-up core seconds, worker telemetry and ECS endpoint are controlled.
mod common;
#[expect(dead_code, reason = "only the shared market fixture is needed")]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Json, Router,
    extract::Query,
    http::{HeaderMap, Method, StatusCode},
    routing::get,
};
use qsuite_core::{MarketDomain, TradeDate};
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, DuplicatePolicy, FactorCreateOrigin, FactorDefinition,
    StudyFactorOrigin,
};
use qsuite_jobs::{JobManager, JobsConfig, SubmitFactorCorr};
use qsuite_storage::{PathSource, StorageLayout, config::*};
use qsuite_worker_proto::{ws::*, *};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::watch,
    time::{sleep, timeout},
};

const SPEC: &str = "ecs.g8a.16xlarge";

async fn ecs(start: watch::Receiver<usize>, launches: Arc<Mutex<Vec<String>>>) -> String {
    // Serialize each DescribeInstances with the matching telemetry frame.
    let ticks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let instances = Arc::new(Mutex::new(Vec::<Value>::new()));
    let rpc = move |headers: HeaderMap, Query(p): Query<HashMap<String, String>>, body: String| {
        let mut start = start.clone();
        let ticks = ticks.clone();
        let instances = instances.clone();
        let launches = launches.clone();
        async move {
            assert!(body.is_empty());
            match headers["x-acs-action"].to_str().unwrap() {
                "DescribeInstances" => {
                    let n = ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    let _ = start.wait_for(|&v| v >= n).await;
                    let rows = instances.lock().unwrap();
                    Json(json!({"TotalCount":rows.len(), "Instances":{"Instance":*rows}}))
                }
                "RunInstances" => {
                    assert_eq!(p["Amount"], "1");
                    assert_eq!(p["SpotStrategy"], "SpotAsPriceGo");
                    let mut calls = launches.lock().unwrap();
                    calls.push(p["InstanceType"].clone());
                    let id = format!("i-{}", calls.len());
                    instances.lock().unwrap().push(json!({
                        "InstanceId": id, "InstanceName":p["InstanceName"],"HostName":p["HostName"],
                        "InstanceType":p["InstanceType"],"Status":"Running","Cpu":64,"Memory":262144,
                        "InstanceChargeType":"PostPaid","SpotStrategy":p["SpotStrategy"],
                        "CreationTime":chrono::Utc::now().to_rfc3339(),
                        "VpcAttributes":{"VSwitchId":"vsw-a","PrivateIpAddress":{"IpAddress":["127.0.0.1"]}},
                        "Tags":{"Tag":[{"TagKey":"qsuite:managed","TagValue":"cloud-worker"},
                            {"TagKey":"qsuite:cluster","TagValue":"default"},
                            {"TagKey":"qsuite:op_id","TagValue":p["ClientToken"]}]}
                    }));
                    Json(json!({"InstanceIdSets":{"InstanceIdSet":[id]}}))
                }
                op => panic!("unexpected ECS operation {op}"),
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route("/", get(rpc.clone()).post(rpc));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    endpoint
}

async fn seed(
    router: &Router,
    manager: &JobManager,
    days: &[TradeDate],
    blocks: usize,
    warm_pairs: usize,
) -> (String, i64, [i64; 2]) {
    let templates = common::get(router, "/api/study-templates").await;
    let template = templates
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["key"] == "standard_2seg")
        .unwrap();
    let study = common::api(
        router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":"precision", "universe":"000300.SH","neutralize":"market","min_list_days":2,
            "segments":[
                {"name":"research","start_date":days[72],"end_date":days[92]},
                {"name":"holdout","start_date":days[93],"end_date":days[115]}
            ],
            "phases":template["phases"]
        })),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    let store = manager.factor_service();
    let market = MarketDomain::CnA;
    let ids: Vec<_> = (1..=blocks * 4 + 1)
        .map(|i| {
            let expr = format!("[steps]\noutput='close * {i}.0'");
            let checked = qsuite_factor::compile_expr(market, &expr).unwrap();
            let CreateFactorOutcome::Created { factor } = store
                .create_factor(CreateFactorCmd {
                    market,
                    name: None,
                    description: None,
                    definition: FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Manual { watermark: None },
                    on_duplicate: DuplicatePolicy::ReuseOriented,
                })
                .unwrap()
            else {
                panic!("expected distinct factors")
            };
            store
                .attach_factor_to_study(study, factor.id, StudyFactorOrigin::Manual)
                .unwrap();
            factor.id
        })
        .collect();
    let sets = manager.db_pool().write_tx(|tx| {
        let mut sets = [0;2];
        for (i,n) in [warm_pairs,blocks * 4].into_iter().enumerate() {
            tx.execute("INSERT INTO study_factor_sets(study_id,name,source_kind,spec_json,factor_count,created_at,updated_at)
             VALUES(?1,?2,'manual','{}',?3,'2026-01-01','2026-01-01')",
                rusqlite::params![study,format!("targets-{n}"),n])?;
            sets[i]=tx.last_insert_rowid();
            for &id in &ids[1..=n] {
                tx.execute("INSERT INTO study_factor_set_items(set_id,factor_id,folded_count) VALUES(?,?,0)", [sets[i],id])?;
            }
        }
        Ok::<_,rusqlite::Error>(sets)
    }).unwrap();
    (study.to_string(), ids[0], sets)
}

async fn send(ws: &mut WebSocket<TcpStream>, message: WorkerToMaster) {
    ws.send(WsMessage::Binary(message.encode().unwrap()))
        .await
        .unwrap();
}

async fn request(
    ws: &mut WebSocket<TcpStream>,
    pairs: usize,
) -> (u64, ComputeRequest, Option<String>) {
    loop {
        match ws.recv().await.unwrap() {
            WsMessage::Ping(b) => ws.send(WsMessage::Pong(b)).await.unwrap(),
            WsMessage::Binary(bytes) => {
                let MasterToWorker::Request {
                    req_id,
                    payload,
                    manifest_id,
                    ..
                } = MasterToWorker::decode(&bytes).unwrap()
                else {
                    panic!("expected request")
                };
                assert!(matches!(&payload, ComputeRequest::EvalGru(EvalGruRequest{
                    task: GruEvalTask::CorrMatrix{queries,targets}, ..
                }) if queries.len()==1 && targets.len()==pairs));
                return (req_id, payload, manifest_id);
            }
            other => panic!("{other:?}"),
        }
    }
}

#[derive(Clone, Copy)]
struct Case {
    blocks: usize,
    warm_pairs: usize,
    sample: f64,
    ema: f64,
    item: f64,
    remaining: [f64; 2],
    ms: u64,
    target: u64,
    gap: f64,
    buys: usize,
}

async fn connect(manager: &JobManager) -> (WebSocket<TcpStream>, WorkerHello) {
    let addr = loop {
        if let Some(a) = manager.cluster_status().worker_server_addr {
            break a.to_string();
        }
        sleep(Duration::from_millis(5)).await;
    };
    let ws = WebSocket::client_with_headers(
        TcpStream::connect(&addr).await.unwrap(),
        &addr,
        "/internal/v1/ws",
        &[
            ("Authorization", "Bearer test-token"),
            ("X-QSuite-Build-Id", QSUITE_BUILD_ID),
        ],
    )
    .await
    .unwrap();
    let hello = WorkerHello {
        worker_id: "cpu".into(),
        session_id: "session".into(),
        name: "cpu".into(),
        kind: WorkerKind::Remote,
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: 4,
        compute_threads: 4,
        total_memory_mb: 32_768,
        memory_limit_mb: 22_214,
        field_cache_limit_mb: 128,
        dedup_cache_limit_mb: 128,
        cas_disk_limit_mb: 1024,
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
        capabilities: WorkerCapabilities::new(true),
    };

    (ws, hello)
}

struct Observation<'a> {
    manager: &'a JobManager,
    router: &'a Router,
    start: &'a watch::Sender<usize>,
    launches: &'a Mutex<Vec<String>>,
}

impl Observation<'_> {
    async fn check(
        &self,
        case: Case,
        ws: &mut WebSocket<TcpStream>,
        telemetry: &mut WorkerTelemetry,
        req_id: u64,
    ) {
        let Self {
            manager,
            router,
            start,
            launches,
        } = *self;
        let Case {
            blocks,
            sample,
            item,
            remaining,
            ms,
            gap,
            buys,
            ..
        } = case;
        sleep(Duration::from_millis(ms)).await;
        let mut running = telemetry.clone();
        running.busy_threads = 4;
        running.inflight_chunks = 1;
        running.memory_reserved_mb = 1;
        for (elapsed, expected_work) in [(ms, remaining[0]), (ms + 1, remaining[1])] {
            telemetry.report_seq += 1;
            running.report_seq = telemetry.report_seq;
            running.request_running_ms.insert(req_id, elapsed);
            send(ws, WorkerToMaster::Telemetry(running.clone())).await;
            while manager.cluster_status().workers[0].telemetry.report_seq < running.report_seq {
                sleep(Duration::from_millis(1)).await;
            }
            let raw = manager.scheduler_demand();
            assert_eq!(raw.work.len(), 2);
            assert_eq!(raw.work[0].ordered_runs.len(), 1);
            assert_eq!(
                raw.work[0].ordered_runs[0].core_secs.to_bits(),
                item.to_bits()
            );
            assert_eq!(raw.work[1].core_secs.to_bits(), expected_work.to_bits());
            let budget = raw.host_budgets.values().next().unwrap();
            assert_eq!(
                (
                    budget.resident_mem_mb,
                    budget.effective_safe_mb,
                    budget.memory_pressure
                ),
                (128, 22_214, false)
            );
            assert_eq!(raw.work[0].ordered_runs[0].count, blocks - 1);
            assert_eq!(raw.work[0].ordered_runs[0].parallelism, 4);
            assert!(raw.work[1].in_flight);
            assert_eq!(raw.work[0].queue_wait_secs.to_bits(), 0);
            assert_eq!(raw.compute_core_secs.to_bits(), sample.to_bits());
            if elapsed == ms {
                start.send_replace(1);
            } else {
                start.send_replace(usize::MAX);
                manager
                    .update_autoscaler_settings(Default::default())
                    .await
                    .unwrap();
            }
            let snapshot = loop {
                let state = manager.autoscaler_snapshot().await;
                assert_eq!(state.last_error, None);
                if state.decision.demand.in_flight_remaining.to_bits()
                    == raw.in_flight_remaining.to_bits()
                    && state.instances.len()
                        == state.decision.requested_instances.max(if elapsed == ms {
                            0
                        } else {
                            buys
                        })
                {
                    break state;
                }
                sleep(Duration::from_millis(2)).await;
            };
            let d = &snapshot.decision;
            let status = common::get(router, "/api/autoscaler").await;
            let events = common::get(router, "/api/autoscaler/events").await;
            let conn = manager.db_pool().read();
            let row = conn
                .query_row(
                    "SELECT action,reason,gap_core_secs,gap_duration_secs,target_delta
                     FROM autoscaler_events ORDER BY event_id DESC LIMIT 1",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, f64>(2)?,
                            row.get::<_, u64>(3)?,
                            row.get::<_, usize>(4)?,
                        ))
                    },
                )
                .unwrap();
            drop(conn);
            let calls = launches.lock().unwrap().clone();
            eprintln!(
                "blocks={blocks} ms={elapsed} raw={raw:?} ETA={:?} projected={:?} gap={:?} bits={} requests={calls:?} GET={events} SQL={row:?}",
                d.eta_secs,
                d.projected_eta_secs,
                d.gap_core_secs,
                d.gap_core_secs.to_bits()
            );
            assert_eq!(status["decision"]["reason"], d.reason);
            assert_eq!(
                status["decision"]["requested_instances"],
                d.requested_instances
            );
            assert_eq!(
                status["decision"]["gap_core_secs"]
                    .as_f64()
                    .unwrap()
                    .to_bits(),
                d.gap_core_secs.to_bits()
            );
            let event = &events["items"][0];
            assert_eq!(event["action"], row.0);
            assert_eq!(event["reason"], row.1);
            assert_eq!(
                event["gap_core_secs"].as_f64().unwrap().to_bits(),
                row.2.to_bits()
            );
            assert_eq!(event["gap_duration_secs"], row.3);
            assert_eq!(event["target_delta"], row.4);
            let ordered = if elapsed == ms { buys } else { 0 };
            let reason = if ordered > 0 {
                "scale_up"
            } else {
                "within_target"
            };
            assert_eq!(calls, vec![SPEC; buys]);
            assert_eq!(d.reason, reason);
            assert_eq!(d.requested_instances, ordered);
            assert_eq!(row.0, if ordered > 0 { "create" } else { "hold" });
            assert_eq!(row.1, reason);
            assert_eq!((row.3, row.4), (0, ordered));
            assert_eq!(
                events["items"].as_array().unwrap().len(),
                1 + usize::from(elapsed != ms && buys > 0)
            );
            assert_eq!(d.gap_duration_secs, 0);
            assert_eq!(
                d.gap_core_secs.to_bits(),
                if elapsed == ms { gap.to_bits() } else { 0 }
            );
            // Repeated holds are coalesced. The stored first gap remains visible.
            assert_eq!(
                row.2.to_bits(),
                if elapsed == ms || buys == 0 {
                    gap.to_bits()
                } else {
                    0
                }
            );
        }
    }
}

async fn run(case: Case) -> usize {
    let Case {
        blocks,
        warm_pairs,
        sample,
        ema,
        target,
        ..
    } = case;
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let days = workbench::market_fixture(&layout, 12, false);
    let kernel = ComputeKernel::new(
        Arc::new(SharedDataEngine::new(qsuite_store::DataStore::new(
            layout.market_dir(),
        ))),
        Arc::new(ComputePool::new(4)),
        Arc::new(DedupPanelCache::new(64 * 1024 * 1024)),
    );
    let (start, ready) = watch::channel(0);
    let launches = Arc::new(Mutex::new(vec![]));
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("test-token".into()),
        ..Default::default()
    });
    cfg.autoscaler = AutoscalerConfig {
        enabled: true,
        target_backlog_secs: target,
        scale_up_debounce_secs: 0,
        boot_estimate_secs: 20,
        max_instances: 16,
        aliyun: Some(AliyunAutoscalerConfig {
            endpoint: Some(ecs(ready, launches.clone()).await),
            access_key_id: "test-id".into(),
            access_key_secret: "test-secret".into(),
            region_id: "cn-test".into(),
            security_group_id: "sg".into(),
            master_private_ip: "10.0.0.1".into(),
            instance_types: vec![SPEC.into()],
            vswitch_ids: vec!["vsw-a".into()],
            image_id: Some("img-test".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    cfg.autoscaler
        .validate(cfg.worker_server.as_ref(), dir.path())
        .unwrap();
    let manager = JobManager::new(cfg).unwrap();
    let router = qsuited::http::build_router(manager.clone(), dir.path().join("web"));
    let (study, query, sets) = seed(&router, &manager, &days, blocks, warm_pairs).await;
    let (stop, shutdown) = watch::channel(false);
    let m = manager.clone();
    let scheduler = tokio::spawn(async move { m.run_scheduler(shutdown).await });

    let (mut ws, hello) = connect(&manager).await;
    let observation = Observation {
        manager: &manager,
        router: &router,
        start: &start,
        launches: &launches,
    };
    let guard = kernel.memory_guard(&hello);
    let mut telemetry = WorkerTelemetry {
        session_id: hello.session_id.clone(),
        report_seq: 1,
        effective_threads: 4,
        memory_safe_limit_mb: 22_214,
        memory_used_mb: 128,
        non_reclaimable_baseline_mb: 128,
        ..Default::default()
    };
    send(&mut ws, WorkerToMaster::Hello(hello)).await;
    send(&mut ws, WorkerToMaster::Telemetry(telemetry.clone())).await;
    for (phase, set) in sets.into_iter().enumerate() {
        let task = manager
            .submit_factor_corr(
                &study,
                SubmitFactorCorr {
                    factor_ids: vec![query],
                    segment_seq: Some(1),
                    against_set_id: Some(set),
                },
            )
            .unwrap();
        for i in 0..[1, blocks][phase] {
            let (req_id, payload, manifest) =
                request(&mut ws, if phase == 0 { warm_pairs } else { 4 }).await;
            if phase == 1 && i == 0 {
                observation
                    .check(case, &mut ws, &mut telemetry, req_id)
                    .await;
            }
            let mut stats = ChunkExecStats::default();
            let result = kernel
                .execute_chunk(
                    payload,
                    ChunkContext {
                        req_id,
                        guard: guard.clone(),
                        manifest,
                        stop: Default::default(),
                        drain: Default::default(),
                    },
                    None,
                    &mut stats,
                )
                .unwrap();
            assert_eq!(
                stats.completed_units,
                if phase == 0 { warm_pairs as u64 } else { 4 }
            );
            assert!(stats.compute_core_secs > 0.);
            if phase == 0 {
                stats.compute_core_secs = sample;
            }
            telemetry.report_seq += 1;
            send(
                &mut ws,
                WorkerToMaster::Response {
                    req_id,
                    result: Ok(result),
                    stats,
                    telemetry: telemetry.clone(),
                },
            )
            .await;
        }
        loop {
            let completed = manager.get_factor_corr(&study, &task.corr_id).unwrap();
            match completed.status.as_str() {
                "succeeded" => break,
                "running" | "queued" => sleep(Duration::from_millis(2)).await,
                _ => panic!("{completed:?}"),
            }
        }
        if phase == 0 {
            let conn = manager.db_pool().read();
            let persisted = conn
                .query_row(
                    "SELECT ema_core_secs_per_unit FROM compute_cost_stats
                 WHERE compute_kind='EvalGru.Exact' AND sample_count=1",
                    [],
                    |row| row.get::<_, f64>(0),
                )
                .unwrap();
            eprintln!(
                "sample={sample} ema={persisted:?} bits={}",
                persisted.to_bits()
            );
            assert_eq!(persisted.to_bits(), ema.to_bits());
        }
    }

    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
    launches.lock().unwrap().len()
}

async fn exercise(blocks: usize, warm_pairs: usize, ns: u64) -> usize {
    let (ema, item, remaining, ms, target, gap, buys) = match blocks {
        6 => (
            10.033333333749999,
            40.133333334999996,
            [39.333333335, 39.329333334999994],
            200,
            60,
            1.000000082740371e-8,
            1,
        ),
        7 => (
            10.6571428575,
            42.62857143,
            [40.22857143, 40.22457143],
            600,
            74,
            9.999986616548995e-9,
            0,
        ),
        _ => unreachable!(),
    };
    let case = Case {
        blocks,
        warm_pairs,
        sample: Duration::from_nanos(ns).as_secs_f64(),
        ema,
        item,
        remaining,
        ms,
        target,
        gap,
        buys,
    };
    timeout(Duration::from_secs(45), run(case)).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn autoscaler_precision_six_blocks_create() {
    assert_eq!(exercise(6, 4, 401_297_333_350).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn autoscaler_precision_seven_blocks_hold() {
    assert_eq!(exercise(7, 4, 426_249_714_300).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn autoscaler_precision_two_pair_sample_six_blocks_create() {
    assert_eq!(exercise(6, 2, 200_648_666_675).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn autoscaler_precision_two_pair_sample_seven_blocks_hold() {
    assert_eq!(exercise(7, 2, 213_124_857_150).await, 0);
}
