mod common;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    routing::get,
};
use chrono::Utc;
use common::Server;
use hmac::{Hmac, Mac};
use qsuite_factor_service::FactorService;
use qsuite_jobs::{
    AutoscalerRuntimeSettings, AutoscalerSnapshot, Capacity, CloudBillingKind, DemandSlice,
    JobManager, JobStatus, JobsConfig, ScalingPolicy, SchedulerDemandSnapshot, SupplyForecast,
    UpdateAutoscalerSettingsInput,
};
use qsuite_storage::config::{self, AliyunAutoscalerConfig, AutoscalerConfig, WorkerServerConfig};
use qsuite_worker_proto::{ws::*, *};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    time::{sleep, timeout},
};

type Params = HashMap<String, String>;
#[derive(Default)]
struct Ecs {
    instances: BTreeMap<String, Value>,
    launches: Vec<Params>,
    events: Vec<String>,
    images: usize,
    pool: Option<qsuite_storage::sqlite::SqlitePool>,
    lose_response: bool,
    keep_deleting: bool,
    fatal: bool,
    disk_retry: bool,
    spot_available: bool,
    reconciles: usize,
    launch_cycles: Vec<usize>,
}
type Mock = Arc<Mutex<Ecs>>;

fn instance(id: &str, name: &str) -> Value {
    json!({
        "InstanceId":id,"InstanceName":format!("instance-{name}"),"HostName":name,
        "InstanceType":"ecs.c8a.4xlarge","ZoneId":"cn-test-a","Status":"Running",
        "VpcAttributes":{"VSwitchId":"vsw-a","PrivateIpAddress":{"IpAddress":["127.0.0.1"]}},
        "Cpu":16,"Memory":32768,"InstanceChargeType":"PostPaid","SpotStrategy":"SpotAsPriceGo",
        "CreationTime":Utc::now().to_rfc3339(),
        "Tags":{"Tag":[{"TagKey":"qsuite:managed","TagValue":"cloud-worker"},{"TagKey":"qsuite:cluster","TagValue":"default"}]}
    })
}

async fn rpc(
    State(mock): State<Mock>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    Query(p): Query<Params>,
    body: String,
) -> (StatusCode, Json<Value>) {
    let mut ecs = mock.lock().unwrap();
    assert!(body.is_empty());
    let names =
        "host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version";
    let lines: String = names
        .split(';')
        .map(|k| format!("{k}:{}\n", headers[k].to_str().unwrap()))
        .collect();
    let hash = format!("{:x}", Sha256::digest([]));
    let canonical = format!(
        "{method}\n/\n{}\n{lines}\n{names}\n{hash}",
        uri.query().unwrap()
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(b"private-key").unwrap();
    mac.update(format!("ACS3-HMAC-SHA256\n{:x}", Sha256::digest(canonical)).as_bytes());
    assert_eq!(
        headers["authorization"],
        format!(
            "ACS3-HMAC-SHA256 Credential=access-id,SignedHeaders={names},Signature={:x}",
            mac.finalize().into_bytes()
        )
    );
    assert_eq!(headers["x-acs-signature-nonce"].len(), 32);
    assert_eq!(headers["x-acs-version"], "2014-05-26");
    assert_eq!(p["RegionId"], "cn-test");
    let err = |code: &str| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"Code":code,"Message":"private-key worker-token"})),
        )
    };
    let action = headers["x-acs-action"].to_str().unwrap();
    if matches!(action, "DescribeInstances" | "RunInstances") {
        assert_eq!(p["Tag.1.Key"], "qsuite:managed");
        assert_eq!(p["Tag.1.Value"], "cloud-worker");
        assert_eq!(p["Tag.2.Key"], "qsuite:cluster");
        assert_eq!(p["Tag.2.Value"], "default");
    }
    let result = match action {
        "DescribeInstances" => {
            assert_eq!(method, Method::GET);
            assert_eq!(p["PageSize"], "100");
            let page = p["PageNumber"].parse::<usize>().unwrap();
            if page == 1 {
                ecs.reconciles += 1;
            }
            let rows = ecs
                .instances
                .values()
                .skip(page - 1)
                .take(1)
                .collect::<Vec<_>>();
            json!({"TotalCount":ecs.instances.len(),"Instances":{"Instance":rows}})
        }
        "DescribeImages" => {
            assert_eq!(method, Method::GET);
            assert_eq!(p["Architecture"], "x86_64");
            assert_eq!(p["ImageOwnerAlias"], "system");
            ecs.images += 1;
            json!({"Images":{"Image":[
                {"ImageId":"debian_11_latest","CreationTime":"2026-12-01T00:00Z"},
                {"ImageId":"debian_12_old","CreationTime":"2026-01-01T00:00Z"},
                {"ImageId":"img-13","ImageName":"DEBIAN_13_x64","CreationTime":"2026-02-01T00:00:00Z"}
            ]}})
        }
        "RunInstances" => {
            assert_eq!(method, Method::POST);
            assert_eq!(p["ImageId"], "img-13");
            assert_eq!(p["InstanceChargeType"], "PostPaid");
            assert_eq!(p["HostName"], p["InstanceName"]);
            assert_eq!(p["InternetMaxBandwidthOut"], "0");
            assert_eq!(p["Tag.3.Key"], "qsuite:billing");
            assert_eq!(p["Amount"], "1");
            assert_eq!(p["MinAmount"], "1");
            assert_eq!(p["Tag.4.Key"], "qsuite:op_id");
            assert_eq!(p["Tag.4.Value"], p["ClientToken"]);
            if let Some(pool) = &ecs.pool {
                let n:i64=pool.read().query_row("SELECT count(*) FROM cloud_instance_ops WHERE status='pending' AND op_kind='create' AND op_id=? AND instance_type=? AND billing_kind=? AND config_version>0 AND provider='aliyun'",[&p["ClientToken"],&p["InstanceType"],&p["Tag.3.Value"]],|r|r.get(0)).unwrap();
                assert_eq!(n, 1);
            }
            let cycle = ecs.reconciles;
            ecs.launch_cycles.push(cycle);
            ecs.launches.push(p.clone());
            if ecs.fatal {
                return err("InvalidAccountStatus.NotEnoughBalance");
            }
            if ecs.disk_retry && p["SystemDisk.Category"] == "cloud_essd" {
                return err("InvalidSystemDiskCategory.NotSupported");
            }
            if p["SpotStrategy"] == "SpotAsPriceGo" && !ecs.disk_retry && !ecs.spot_available {
                assert_eq!(p["Tag.3.Value"], "spot");
                return err("OperationDenied.NoStock");
            }
            let id = format!("i-{}", ecs.instances.len() + 1);
            let mut vm = instance(&id, &p["HostName"]);
            vm["SpotStrategy"] = json!(p["SpotStrategy"]);
            vm["Tags"]["Tag"]
                .as_array_mut()
                .unwrap()
                .push(json!({"TagKey":"qsuite:op_id","TagValue":p["ClientToken"]}));
            ecs.instances.insert(id.clone(), vm);
            if ecs.lose_response {
                return (StatusCode::OK, Json(json!({})));
            }
            json!({"InstanceIdSets":{"InstanceIdSet":[id]}})
        }
        "DeleteInstances" => {
            assert_eq!(method, Method::POST);
            assert_eq!(p["Force"], "true");
            assert_eq!(p["ForceStop"], "true");
            let id = &p["InstanceId.1"];
            ecs.events.push(format!("delete {id}"));
            if let Some(pool) = &ecs.pool {
                let n:i64=pool.read().query_row("SELECT count(*) FROM cloud_instance_ops WHERE op_kind='delete' AND status='pending' AND cloud_instance_id=?",[id],|r|r.get(0)).unwrap();
                assert_eq!(n, 1);
            }
            if !ecs.keep_deleting {
                ecs.instances.remove(id);
            }
            if id == "stuck" {
                return err("InvalidInstanceId.NotFound");
            }
            json!({})
        }
        _ => panic!("{action}"),
    };
    (StatusCode::OK, Json(result))
}

async fn fixture(server: &Server) -> (JobsConfig, Mock) {
    let mock = Mock::default();
    let router = Router::new()
        .route("/", get(rpc).post(rpc))
        .with_state(mock.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let layout = config::resolve(Some(server.path.clone())).unwrap();
    common::seed_study(
        &FactorService::open_pool_default(layout.db_path()).unwrap(),
        "default",
    );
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
        idle_shutdown_secs: 1,
        reconcile_interval_secs: 1,
        aliyun: Some(AliyunAutoscalerConfig {
            endpoint: Some(endpoint),
            access_key_id: "access-id".into(),
            access_key_secret: "private-key".into(),
            region_id: "cn-test".into(),
            security_group_id: "sg".into(),
            master_private_ip: "10.0.0.1".into(),
            instance_types: vec!["ecs.c8a.4xlarge".into(), "ecs.c8i.4xlarge".into()],
            vswitch_ids: vec!["vsw-a".into(), "vsw-b".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    (cfg, mock)
}

struct Scheduler {
    manager: JobManager,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<qsuite_jobs::Result<()>>,
}

impl Scheduler {
    async fn start(cfg: JobsConfig, server: &Server) -> Self {
        let manager = JobManager::new(cfg).unwrap();
        let mut provider = manager.store().get_provider("deepseek").unwrap().input;
        provider.endpoint.clone_from(&server.endpoint);
        manager
            .store()
            .update_provider("deepseek", &provider)
            .unwrap();
        let (stop, rx) = watch::channel(false);
        let m = manager.clone();
        let task = tokio::spawn(async move { m.run_scheduler(rx).await });
        Self {
            manager,
            stop,
            task,
        }
    }
    async fn finish(self) {
        self.stop.send_replace(true);
        timeout(Duration::from_secs(8), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    async fn wait(&self, done: impl Fn(&AutoscalerSnapshot) -> bool) -> AutoscalerSnapshot {
        for _ in 0..600 {
            let s = self.manager.autoscaler_snapshot().await;
            if done(&s) {
                return s;
            }
            sleep(Duration::from_millis(20)).await;
        }
        panic!(
            "last snapshot {:?}",
            self.manager.autoscaler_snapshot().await
        );
    }
    fn supply(&self, units: usize) {
        self.manager.report_compute_supply(SupplyForecast::legacy(
            999999,
            1,
            ComputeKind::EvalCandidates,
            units,
            128,
            Instant::now() + Duration::from_secs(90),
        ));
    }
    fn submit(&self) -> i64 {
        let store = self.manager.factor_service();
        let range_id = store
            .get_mining_arena("1")
            .map(|d| d.arena.id)
            .unwrap_or_else(|_| {
                common::seed_range(&store, "autoscaler_range", "2024-01-05", "2024-01-24").id
            });
        self.manager
            .submit_mining_job(
                serde_json::from_value(json!({
                    "mining_arena_id": range_id,
                    "config_toml":common::CONFIG.replace("reasoning_effort = \"medium\"",""),
                    "model_id":1,"max_cost_per_factor":"1","max_total_output_tokens":10
                }))
                .unwrap(),
            )
            .unwrap()
            .id
    }
    async fn connect(&self, name: &str) -> WebSocket<TcpStream> {
        let addr = self
            .manager
            .cluster_status()
            .worker_server_addr
            .unwrap()
            .to_string();
        let mut ws = WebSocket::client_with_headers(
            TcpStream::connect(&addr).await.unwrap(),
            &addr,
            "/internal/v1/ws",
            &[
                ("Authorization", "Bearer worker-token"),
                ("X-QSuite-Build-Id", QSUITE_BUILD_ID),
            ],
        )
        .await
        .unwrap();
        let hello = WorkerHello {
            worker_id: name.into(),
            session_id: "test-session".into(),
            memory_limit_mb: 768,
            capabilities: qsuite_worker_proto::WorkerCapabilities::new(true),
            name: name.into(),
            kind: WorkerKind::Remote,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: 100,
            cpu_cores: 16,
            compute_threads: 16,
            total_memory_mb: 32768,
            field_cache_limit_mb: 128,
            dedup_cache_limit_mb: 128,
            cas_disk_limit_mb: 1024,
            combine_slots: 1,
            scratch_volume_id: None,
            scratch_total_bytes: 0,
            scratch_reserve_bytes: 0,
        };
        ws.send(WsMessage::Binary(
            WorkerToMaster::Hello(hello).encode().unwrap(),
        ))
        .await
        .unwrap();
        ws
    }
}

async fn next(ws: &mut WebSocket<TcpStream>) -> MasterToWorker {
    timeout(Duration::from_secs(8), async {
        loop {
            match ws.recv().await.unwrap() {
                WsMessage::Ping(data) => ws.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(bytes) => {
                    return decode_frame::<MasterToWorker>(&bytes).unwrap().0;
                }
                _ => panic!(),
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn spot_fallback_stepwise_scale_and_idle_drain() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.allow_pay_as_you_go_fallback = false;
    cfg.autoscaler.scale_up_debounce_secs = 0;
    let ready = server.dir.path().join("complete");
    let signal = ready.clone();
    cfg.wave_hook = Some(Arc::new(move |ctx| {
        for _ in 0..600 {
            if signal.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        (ctx.progress)(json!({"event":"run_started","run_id":ctx.job.id,"model":ctx.model}));
        (ctx.progress)(
            json!({"event":"round_completed","run_id":ctx.job.id,"round_no":1,"timestamp":Utc::now().to_rfc3339(),"generated":2,"accepted":1,"quality_failed":1,"input_cache_hit_tokens":0,"input_cache_miss_tokens":0,"output_tokens":10,"timing":{"total_ms":10}}),
        );
        0
    }));
    let s = Scheduler::start(cfg, &server).await;
    s.submit();
    s.supply(200);
    let failed = s.wait(|v| v.last_error.is_some()).await;
    assert!(
        failed
            .last_error
            .unwrap()
            .contains("OperationDenied.NoStock")
    );
    {
        let ecs = mock.lock().unwrap();
        let tried = ecs
            .launches
            .iter()
            .map(|p| {
                assert_eq!(p["SpotStrategy"], "SpotAsPriceGo");
                (p["InstanceType"].as_str(), p["VSwitchId"].as_str())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            tried,
            [
                ("ecs.c8a.4xlarge", "vsw-a"),
                ("ecs.c8a.4xlarge", "vsw-b"),
                ("ecs.c8i.4xlarge", "vsw-a"),
                ("ecs.c8i.4xlarge", "vsw-b")
            ]
        );
    }
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            allow_pay_as_you_go_fallback: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    let first = s
        .wait(|v| v.instances.len() == 1 && v.desired_instances == 1)
        .await;
    assert_eq!(first.instances[0].billing, CloudBillingKind::PayAsYouGo);
    assert!(first.last_error.is_none());
    let ws = s.connect(&first.instances[0].name).await;
    s.wait(|v| v.instances[0].worker_connected).await;
    for _ in 0..5 {
        s.submit();
    }
    s.supply(14400);
    let two = s
        .wait(|v| v.instances.len() == 2 && v.desired_instances == 2 && v.demand_cores == 24)
        .await;
    let second = s.connect(&two.instances[1].name).await;
    s.wait(|v| v.instances.iter().all(|n| n.worker_connected))
        .await;
    {
        let ecs = mock.lock().unwrap();
        assert_eq!(ecs.images, 2);
        assert_eq!(ecs.launches.len(), 14);
        for p in [&ecs.launches[8], &ecs.launches[13]] {
            assert_eq!(p["SpotStrategy"], "NoSpot");
            assert_eq!(p["Tag.3.Value"], "pay_as_you_go");
        }
    }
    let mut tasks = vec![];
    for (mut socket, id) in [(ws, "i-1"), (second, "i-2")] {
        let mock = mock.clone();
        tasks.push(tokio::spawn(async move {
            assert!(matches!(
                next(&mut socket).await,
                MasterToWorker::Drain { .. }
            ));
            mock.lock().unwrap().events.push(format!("drain {id}"));
        }));
    }
    s.supply(0);
    std::fs::write(ready, "").unwrap();
    s.wait(|v| v.desired_instances == 0 && v.instances.iter().all(|n| n.idle_secs.is_some()))
        .await;
    for task in tasks {
        task.await.unwrap();
    }
    s.wait(|v| v.instances.is_empty()).await;
    assert_eq!(
        s.manager.store().job_counts().unwrap()[&JobStatus::Completed],
        6
    );
    s.finish().await;
    let ecs = mock.lock().unwrap();
    for id in ["i-1", "i-2"] {
        let pos = |kind: &str| {
            ecs.events
                .iter()
                .position(|e| e == &format!("{kind} {id}"))
                .unwrap()
        };
        assert!(pos("drain") < pos("delete"));
    }
}

#[tokio::test]
async fn disabled_gc_restart_and_release_during_compute() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.enabled = false;
    cfg.autoscaler.idle_shutdown_secs = 600;
    {
        let mut ecs = mock.lock().unwrap();
        let mut stuck = instance("stuck", "stuck");
        stuck["CreationTime"] = json!("2020-01-01T00:00Z");
        stuck["Status"] = json!("Pending");
        ecs.instances.insert("stuck".into(), stuck);
        ecs.instances
            .insert("live".into(), instance("live", "live"));
        ecs.instances.get_mut("live").unwrap()["CreationTime"] = json!("2020-01-01T00:00Z");
        let mut stopped = instance("stopped", "stopped");
        stopped["Status"] = json!("Stopped");
        stopped["CreationTime"] = json!("2020-01-01T00:00Z");
        ecs.instances.insert("stopped".into(), stopped);
    }
    let s = Scheduler::start(cfg.clone(), &server).await;
    s.wait(|v| v.instances.len() == 1 && v.instances[0].instance_id == "live")
        .await;
    let ws = s.connect("live").await;
    s.wait(|v| v.instances[0].worker_connected).await;
    s.finish().await;
    drop(ws);
    {
        let ecs = mock.lock().unwrap();
        assert_eq!(ecs.events, ["delete stopped", "delete stuck"]);
        assert!(ecs.instances.contains_key("live"));
    }
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.instances.len() == 1).await;
    let mut ws = s.connect("instance-live").await;
    s.wait(|v| v.instances[0].worker_connected).await;
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            enabled: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    let id = s.submit();
    common::respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    assert!(matches!(
        next(&mut ws).await,
        MasterToWorker::Request { .. }
    ));
    let live = s.manager.autoscaler_snapshot().await;
    assert!(live.instances[0].worker_connected);
    assert_eq!(live.instances[0].active_batches, 1);
    let preview = s
        .manager
        .release_all(qsuite_jobs::ReleaseAllInput {
            preview: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(preview.release_summary.unwrap().active_batches, 1);
    assert!(s.manager.autoscaler_snapshot().await.settings.enabled);
    let released = s
        .manager
        .release_all(qsuite_jobs::ReleaseAllInput {
            op_id: Some("live-release".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!released.settings.enabled);
    let summary = released.release_summary.unwrap();
    assert_eq!(summary.instance_ids, ["live"]);
    assert_eq!(summary.active_batches, 1);
    assert!(matches!(next(&mut ws).await, MasterToWorker::Drain { .. }));
    s.wait(|v| v.instances.first().is_some_and(|i| i.active_batches > 0))
        .await;
    assert!(mock.lock().unwrap().instances.contains_key("live"));
    s.manager.cancel_job(id).unwrap();
    drop(ws);
    s.wait(|v| v.instances.is_empty()).await;
    s.finish().await;
    assert!(mock.lock().unwrap().instances.is_empty());
}

#[tokio::test]
async fn fatal_errors_stop_fallback_and_disk_retry_stays_on_candidate() {
    let server = Server::new(0).await;
    let (cfg, mock) = fixture(&server).await;
    mock.lock().unwrap().fatal = true;
    let s = Scheduler::start(cfg, &server).await;
    s.submit();
    s.supply(200);
    let failed = s.wait(|v| v.last_error.is_some()).await;
    assert!(failed.last_error.unwrap().contains("NotEnoughBalance"));
    let (alert_status, alert_detail): (String, Option<String>) = s
        .manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT status, detail_json FROM system_alerts WHERE target_kind='autoscaler' AND target_id='aliyun' AND alert_reason='cloud_op_failed' ORDER BY alert_id DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(alert_status, "active");
    let detail_json: serde_json::Value =
        serde_json::from_str(alert_detail.as_deref().unwrap()).unwrap();
    assert!(
        detail_json["error"]
            .as_str()
            .unwrap()
            .contains("InvalidAccountStatus.NotEnoughBalance")
    );
    {
        let mut ecs = mock.lock().unwrap();
        assert_eq!(ecs.launches.len(), 1);
        ecs.fatal = false;
        ecs.disk_retry = true;
    }
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            max_instances: Some(1),
            ..Default::default()
        })
        .await
        .unwrap();
    s.wait(|v| v.instances.len() == 1 && v.last_error.is_none())
        .await;
    let resolved_status: String = s
        .manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT status FROM system_alerts WHERE target_kind='autoscaler' AND target_id='aliyun' AND alert_reason='cloud_op_failed' ORDER BY alert_id DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(resolved_status, "resolved");
    s.finish().await;
    let ecs = mock.lock().unwrap();
    assert_eq!(ecs.launches.len(), 3);
    let (a, b) = (&ecs.launches[1], &ecs.launches[2]);
    assert_eq!(a["SystemDisk.Category"], "cloud_essd");
    assert_eq!(b["SystemDisk.Category"], "cloud_efficiency");
    for key in ["InstanceType", "VSwitchId", "HostName", "SpotStrategy"] {
        assert_eq!(a[key], b[key]);
    }
    assert_ne!(a["ClientToken"], b["ClientToken"]);
}

#[tokio::test]
async fn lower_cap_keeps_connected_worker_and_manual_capacity_covers_demand() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.idle_shutdown_secs = 600;
    cfg.wave_hook = Some(Arc::new(|ctx| {
        for _ in 0..500 {
            if ctx.stop.load(std::sync::atomic::Ordering::Acquire)
                || ctx.drain.load(std::sync::atomic::Ordering::Acquire)
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        1
    }));
    {
        let mut ecs = mock.lock().unwrap();
        ecs.instances.insert("a".into(), instance("a", "a"));
        ecs.instances.insert("b".into(), instance("b", "b"));
    }
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.instances.len() == 2).await;
    let mut b = s.connect("b").await;
    s.wait(|v| v.instances[1].worker_connected).await;
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            max_instances: Some(1),
            ..Default::default()
        })
        .await
        .unwrap();
    s.wait(|v| v.instances.len() == 1 && v.instances[0].name == "b")
        .await;
    let _manual = s.connect("manual").await;
    s.wait(|_| s.manager.cluster_status().remote_capacity == 8)
        .await;
    let id = s.submit();
    s.supply(2400);
    let demand = s.wait(|v| v.demand_cores == 4).await;
    assert_eq!(demand.desired_instances, 0);
    assert!(demand.instances[0].idle_secs.is_some());
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            max_instances: Some(0),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(next(&mut b).await, MasterToWorker::Drain { .. }));
    s.wait(|v| v.instances.is_empty()).await;
    assert_eq!(s.manager.cluster_status().remote_capacity, 4);
    s.manager.cancel_job(id).unwrap();
    s.finish().await;
    let ecs = mock.lock().unwrap();
    assert_eq!(ecs.events, ["delete a", "delete b"]);
    assert!(ecs.launches.is_empty());
}

#[tokio::test]
async fn release_never_deletes_untrusted_instances() {
    let server = Server::new(0).await;
    let (cfg, mock) = fixture(&server).await;
    {
        let mut ecs = mock.lock().unwrap();
        let mut master = instance("master", "master");
        master["VpcAttributes"]["PrivateIpAddress"]["IpAddress"][0] = json!("10.0.0.1");
        ecs.instances.insert("master".into(), master);
        let mut other = instance("other", "other");
        other["Tags"]["Tag"][1]["TagValue"] = json!("another-cluster");
        ecs.instances.insert("other".into(), other);
    }
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.last_error.is_some() && v.instances.is_empty())
        .await;
    s.manager.release_all_autoscaler_instances().await.unwrap();
    s.wait(|v| {
        v.last_error
            .as_deref()
            .is_some_and(|e| e.contains("拒绝释放"))
    })
    .await;
    s.finish().await;
    let ecs = mock.lock().unwrap();
    assert!(ecs.events.is_empty());
    assert_eq!(ecs.instances.len(), 2);
}

#[tokio::test]
async fn young_stopped_and_draining_instances_never_exceed_max_instances() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.max_instances = 1;
    {
        let mut ecs = mock.lock().unwrap();
        let mut fresh = instance("init-1", "init-1");
        fresh["Status"] = json!("Stopped");
        fresh["CreationTime"] = json!(Utc::now().to_rfc3339());
        ecs.instances.insert("init-1".into(), fresh);
    }
    let s = Scheduler::start(cfg, &server).await;
    s.supply(200);
    let snap = s
        .wait(|v| v.desired_instances == 1 && v.instances.len() == 1)
        .await;
    assert_eq!(snap.instances[0].instance_id, "init-1");
    assert_eq!(
        snap.instances[0].lifecycle,
        qsuite_jobs::ManagedInstanceLifecycle::Booting
    );
    sleep(Duration::from_millis(1200)).await;
    {
        let ecs = mock.lock().unwrap();
        assert!(
            ecs.events.is_empty(),
            "young Stopped VM must not be deleted"
        );
        assert!(ecs.launches.is_empty(), "must never exceed max_instances=1");
        assert_eq!(ecs.instances.len(), 1);
    }
    s.finish().await;
}

fn capacity(threads: usize, ready_secs: f64) -> Capacity {
    Capacity::host(threads, ready_secs, 8192, WorkerCapabilities::new(true))
}
fn demand(w: f64, parallelism: usize) -> SchedulerDemandSnapshot {
    SchedulerDemandSnapshot {
        unassigned: w,
        work: vec![DemandSlice {
            task_id: Some(1),
            kind: ComputeKind::EvalCandidates,
            lightgbm: false,
            required_gru_backend: None,
            required_target_abi: None,
            min_memory_mb: 0,
            core_secs: w,
            parallelism,
            source: qsuite_jobs::DemandSource::Actual,
            stage: None,
            queue_wait_secs: 0.,
            in_flight: false,
            host_worker_id: None,
            batch_id: None,
            single_host: false,
            host_mem_mb: Vec::new(),
            chunked: None,
            discrete_requests: Vec::new(),
        }],
        ..Default::default()
    }
}
#[test]
fn rolling_backlog_respects_boot_capacity_and_adds_nodes_for_sustained_work() {
    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        max_instances: 16,
        ..Default::default()
    };
    let start = Instant::now();
    let mut policy = ScalingPolicy::default();
    let candidate = capacity(64, 120.);
    let local = [capacity(4, 0.)];
    let online = [local[0].clone(), capacity(64, 0.), capacity(64, 0.)];
    let mut tick = |t, pool: &[Capacity], queued, in_flight| {
        let mut d = demand(queued, 17_956);
        d.work[0].kind = ComputeKind::ScreenTop5;
        if let Some(core_secs) = in_flight {
            d.in_flight_remaining = core_secs;
            d.work.push(DemandSlice {
                core_secs,
                parallelism: 16,
                ..d.work[0].clone()
            });
        }
        policy.decide(
            start + Duration::from_secs(t),
            &cfg,
            d,
            pool,
            &candidate,
            pool.len() - 1,
        )
    };
    // Model the recorded aggregate as fully parallel work on a homogeneous pool.
    assert_eq!(tick(0, &local, 6_170., None).reason, "debouncing");
    let first = tick(60, &local, 19_820., None);
    assert_eq!(first.requested_instances, 2);
    assert_eq!(first.gap_core_secs, 18_620.);
    assert!((266.0..267.0).contains(&first.projected_eta_secs.unwrap()));
    let booting = [local[0].clone(), candidate.clone(), candidate.clone()];
    assert_eq!(tick(61, &booting, 19_820., None).reason, "within_target");
    let early = estimate_remaining_core_secs(160., 160., Some(1. / 512.), 16);
    assert_eq!(
        tick(180, &online, 38_000., Some(early)).reason,
        "within_target"
    );
    assert_eq!(tick(185, &online, 45_000., None).reason, "debouncing");
    assert_eq!(tick(244, &online, 45_000., None).requested_instances, 0);
    assert_eq!(tick(245, &online, 45_000., None).requested_instances, 1);
}

#[test]
fn local_mining_and_llm_wait_clear_gap_across_task_changes() {
    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        ..Default::default()
    };
    assert_eq!(
        (
            cfg.scale_up_debounce_secs,
            cfg.target_backlog_secs,
            cfg.check_interval_secs,
            cfg.boot_timeout_secs,
            cfg.idle_shutdown_secs
        ),
        (60, 300, 20, 420, 600)
    );
    let mut policy = ScalingPolicy::default();
    let start = Instant::now();
    let mut tick = |t, d| {
        policy.decide(
            start + Duration::from_secs(t),
            &cfg,
            d,
            &[capacity(8, 0.)],
            &capacity(16, 120.),
            0,
        )
    };
    assert_eq!(tick(0, demand(200., 8)).requested_instances, 0);
    assert_eq!(tick(1, demand(7200., 128)).reason, "debouncing");
    assert_eq!(tick(60, demand(7200., 128)).requested_instances, 0);
    let llm = tick(61, Default::default());
    assert_eq!(
        (
            llm.reason.as_str(),
            llm.gap_duration_secs,
            llm.requested_instances
        ),
        ("no_demand", 0, 0)
    );
    assert_eq!(tick(80, demand(20000., 128)).gap_duration_secs, 0);
    assert_eq!(tick(139, demand(7200., 128)).requested_instances, 0);
    let mut changed = demand(7200., 128);
    changed.work[0].task_id = Some(2);
    let d = tick(140, changed);
    assert_eq!(
        (
            d.requested_instances,
            d.gap_duration_secs,
            d.existing_capacity_core_secs as usize,
            d.gap_core_secs as usize
        ),
        (2, 60, 2400, 4800)
    );
    let d = policy.decide(
        start + Duration::from_secs(141),
        &cfg,
        demand(7200., 128),
        &[capacity(8, 0.), capacity(16, 120.)],
        &capacity(16, 120.),
        1,
    );
    assert_eq!((d.requested_instances, d.gap_core_secs as usize), (1, 1920));
}
#[test]
fn release_boundaries_parallel_limits_zero_contribution_and_cap() {
    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        scale_up_debounce_secs: 0,
        ..Default::default()
    };
    let run = |d, pool: &[Capacity], boot, used| {
        ScalingPolicy::default().decide(Instant::now(), &cfg, d, pool, &capacity(16, boot), used)
    };
    let local = [capacity(8, 0.)];
    assert_eq!(
        run(demand(7200., 128), &local, 300., 0).requested_instances,
        1
    );
    assert_eq!(
        run(demand(7200., 128), &local, 950., 0).requested_instances,
        0
    );
    assert_eq!(run(demand(7200., 4), &local, 120., 0).reason, "no_speedup");
    assert_eq!(
        run(demand(7200., 12), &local, 120., 0).requested_instances,
        1
    );
    assert_eq!(
        run(demand(7200., 128), &local, 120., 2).reason,
        "at_capacity"
    );
    assert_eq!(
        run(
            demand(2000., 128),
            &[capacity(4, 0.), capacity(4, 100.)],
            120.,
            0
        )
        .requested_instances,
        0
    );
    assert_eq!(
        run(demand(100., 8), &[capacity(8, 1.)], 120., 0).requested_instances,
        0
    );
    let mut small = capacity(8, 0.);
    small.memory_mb = 128;
    let mut d = demand(100., 8);
    d.work[0].min_memory_mb = 512;
    assert_eq!(run(d, &[small], 120., 0).reason, "cold_start");
}
#[test]
fn idle_requires_continuous_six_hundred_seconds() {
    let mut policy = ScalingPolicy::default();
    let now = Instant::now();
    let mut tick =
        |t, idle| policy.idle_expired("managed", idle, now + Duration::from_secs(t), 600);
    assert!(!tick(0, true));
    assert!(!tick(599, true));
    assert!(!tick(599, false));
    assert!(!tick(600, true));
    assert!(!tick(1199, true));
    assert!(tick(1200, true));
}
#[tokio::test]
async fn first_ready_work_wakes_once_and_restart_recovers_lost_create_reply() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.reconcile_interval_secs = 60;
    let s = Scheduler::start(cfg.clone(), &server).await;
    s.wait(|v| v.decision.reason == "no_demand").await;
    {
        let mut ecs = mock.lock().unwrap();
        ecs.pool = Some(s.manager.store().pool().clone());
        ecs.spot_available = true;
        ecs.lose_response = true;
    }
    s.supply(200);
    s.wait(|v| v.last_error.is_some()).await;
    s.finish().await;
    let s = Scheduler::start(cfg, &server).await;
    s.supply(200);
    s.wait(|v| v.instances.len() == 1 && v.decision.booting_threads == 16)
        .await;
    for units in [100, 200, 300] {
        s.supply(units);
        s.wait(|v| v.decision.demand_core_secs as usize == units / 2)
            .await;
    }
    assert_eq!(mock.lock().unwrap().launches.len(), 1);
    {
        let db = s.manager.store().pool().read();
        let n:i64=db.query_row("SELECT count(*) FROM cloud_instance_ops WHERE status='confirmed' AND cloud_instance_id='i-1'",[],|r|r.get(0)).unwrap();
        assert_eq!(n, 1);
        let n:i64=db.query_row("SELECT count(*) FROM autoscaler_events WHERE reason='cold_start' AND target_delta=1",[],|r|r.get(0)).unwrap();
        assert_eq!(n, 1);
    }
    s.finish().await;
}
#[tokio::test]
async fn retained_fixed_worker_and_demand_spike_resume_cloud() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.idle_shutdown_secs = 600;
    mock.lock()
        .unwrap()
        .instances
        .insert("vm".into(), instance("vm", "elastic"));
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.instances.len() == 1).await;
    let _fixed = s.connect("fixed").await;
    let _elastic = s.connect("elastic").await;
    s.supply(200);
    s.wait(|v| v.instances[0].idle_secs.is_some() && v.decision.scale_down_candidates == ["vm"])
        .await;
    s.supply(14400);
    s.wait(|v| {
        v.instances[0].idle_secs.is_none()
            && v.decision.scale_down_candidates.is_empty()
            && v.decision.online_threads == 32
    })
    .await;
    assert!(mock.lock().unwrap().events.is_empty());
    s.finish().await;
}

#[tokio::test]
async fn release_requires_live_owned_session_and_replays_after_disconnect() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.idle_shutdown_secs = 600;
    mock.lock()
        .unwrap()
        .instances
        .insert("vm".into(), instance("vm", "elastic"));
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.instances.len() == 1).await;
    let _fixed = s.connect("fixed").await;
    let mut socket = s.connect("elastic").await;
    let snapshot = s
        .wait(|v| v.instances[0].worker_connected && s.manager.cluster_status().workers.len() == 2)
        .await;
    let managed = snapshot.instances[0].worker_id.unwrap();
    let fixed = s
        .manager
        .cluster_status()
        .workers
        .into_iter()
        .find(|w| w.hello.name == "fixed")
        .unwrap()
        .worker_id;
    let command = |session: &str, version| qsuite_jobs::WorkerActionInput {
        op_id: Some("release-vm".into()),
        session_id: session.into(),
        state_version: Some(version),
    };
    let live = "test-session";
    assert!(
        s.manager
            .worker_action(fixed, "release", command(live, 1))
            .await
            .is_err()
    );
    assert!(
        s.manager
            .worker_action(managed, "release", command("stale", 1))
            .await
            .is_err()
    );
    s.manager
        .worker_action(managed, "drain", command(live, 1))
        .await
        .unwrap();
    assert!(
        s.manager
            .worker_action(managed, "resume", command(live, 1))
            .await
            .is_err()
    );
    s.manager
        .worker_action(managed, "resume", command(live, 2))
        .await
        .unwrap();
    assert!(mock.lock().unwrap().events.is_empty());
    let release = || {
        s.manager
            .worker_action(managed, "release", command(live, 3))
    };
    release().await.unwrap();
    assert!(matches!(
        next(&mut socket).await,
        MasterToWorker::Drain { .. }
    ));
    drop(socket);
    s.wait(|v| v.instances.is_empty()).await;
    release().await.unwrap();
    assert!(
        s.manager
            .worker_action(fixed, "release", command(live, 1))
            .await
            .is_err()
    );
    assert_eq!(mock.lock().unwrap().events, ["delete vm"]);
    assert!(s.manager.autoscaler_snapshot().await.settings.enabled);
    s.finish().await;
}

#[tokio::test]
async fn release_all_replay_does_not_disable_or_release_new_capacity() {
    let server = Server::new(0).await;
    let (cfg, mock) = fixture(&server).await;
    let s = Scheduler::start(cfg.clone(), &server).await;
    let input = || qsuite_jobs::ReleaseAllInput {
        op_id: Some("once".into()),
        ..Default::default()
    };
    let first = s.manager.release_all(input()).await.unwrap();
    assert!(!first.settings.enabled);
    s.wait(|v| !v.release_pending).await;
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            enabled: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    s.finish().await;
    mock.lock()
        .unwrap()
        .instances
        .insert("new".into(), instance("new", "new"));
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.instances.len() == 1).await;
    let replay = s.manager.release_all(input()).await.unwrap();
    assert!(replay.settings.enabled);
    assert!(replay.release_summary.unwrap().instance_ids.is_empty());
    assert!(!replay.release_pending);
    assert_eq!(replay.instances[0].instance_id, "new");
    s.finish().await;
}

#[tokio::test]
async fn unconfirmed_delete_keeps_quota_even_after_reenable() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.max_instances = 1;
    {
        let mut ecs = mock.lock().unwrap();
        ecs.instances.insert("vm".into(), instance("vm", "elastic"));
        ecs.keep_deleting = true;
        ecs.spot_available = true;
    }
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.instances.len() == 1).await;
    mock.lock().unwrap().pool = Some(s.manager.store().pool().clone());
    let released = s.manager.release_all_autoscaler_instances().await.unwrap();
    assert!(!released.settings.enabled);
    s.wait(|v| v.decision.pending_operations == 1).await;
    s.manager
        .update_autoscaler_settings(UpdateAutoscalerSettingsInput {
            enabled: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    s.supply(200);
    let v = s.wait(|v| v.decision.reason == "at_capacity").await;
    assert_eq!(
        v.instances[0].lifecycle,
        qsuite_jobs::ManagedInstanceLifecycle::Draining
    );
    assert!(mock.lock().unwrap().launches.is_empty());
    mock.lock().unwrap().instances.clear();
    s.supply(202);
    s.wait(|v| v.instances.first().is_some_and(|i| i.instance_id == "i-1"))
        .await;
    s.finish().await;
    assert_eq!(mock.lock().unwrap().launches.len(), 1);
}
#[tokio::test]
async fn mining_waiting_for_llm_does_not_create() {
    let server = Server::new(0).await;
    let (cfg, mock) = fixture(&server).await;
    let s = Scheduler::start(cfg, &server).await;
    let id = s.submit();
    let request = timeout(Duration::from_secs(10), server.request())
        .await
        .unwrap();
    s.supply(0);
    let d = s.wait(|v| v.decision.reason == "no_demand").await;
    assert_eq!(d.decision.gap_duration_secs, 0);
    assert!(mock.lock().unwrap().launches.is_empty());
    s.manager.cancel_job(id).unwrap();
    drop(request);
    s.finish().await;
}

#[tokio::test]
async fn expired_intent_requires_a_second_scoped_absence_check() {
    let server = Server::new(0).await;
    let (cfg, mock) = fixture(&server).await;
    mock.lock().unwrap().spot_available = true;
    let s = Scheduler::start(cfg, &server).await;
    s.wait(|v| v.decision.reason == "no_demand").await;
    s.manager.store().pool().write_tx(|tx|tx.execute(
        "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,status,created_at,updated_at) VALUES('ambiguous',1,'create','aliyun','pending',?,?)",
        [Utc::now().to_rfc3339(),Utc::now().to_rfc3339()]
    )).unwrap();
    s.supply(200);
    s.wait(|v| v.decision.reason == "reconciling").await;
    let before = mock.lock().unwrap().reconciles;
    assert!(mock.lock().unwrap().launches.is_empty());
    s.manager.store().pool().write_tx(|tx|tx.execute("UPDATE cloud_instance_ops SET created_at='2020-01-01T00:00:00Z' WHERE op_id='ambiguous'",[])).unwrap();
    s.supply(300);
    s.wait(|v| !v.instances.is_empty()).await;
    assert!(mock.lock().unwrap().reconciles >= before + 2);
    s.finish().await;
}

#[tokio::test]
async fn scale_down_waits_for_delayed_worker_drain_before_deleting_instance() {
    let server = Server::new(0).await;
    let (mut cfg, mock) = fixture(&server).await;
    cfg.autoscaler.scale_up_debounce_secs = 0;
    mock.lock().unwrap().spot_available = true;
    let s = Scheduler::start(cfg, &server).await;
    let job_id = s.submit();
    s.supply(200);
    let launched = s
        .wait(|v| v.instances.len() == 1 && v.desired_instances == 1)
        .await;
    let mut socket = s.connect(&launched.instances[0].name).await;
    s.wait(|v| v.instances[0].worker_connected).await;

    s.supply(0);
    s.manager.cancel_job(job_id).unwrap();
    s.wait(|v| v.desired_instances == 0 && v.instances[0].idle_secs.is_some())
        .await;

    let reader = {
        let mock = mock.clone();
        tokio::spawn(async move {
            sleep(Duration::from_millis(250)).await;
            assert!(matches!(
                next(&mut socket).await,
                MasterToWorker::Drain { .. }
            ));
            mock.lock().unwrap().events.push("drain i-1".into());
        })
    };
    reader.await.unwrap();
    s.wait(|v| v.instances.is_empty()).await;
    s.finish().await;
    assert_eq!(mock.lock().unwrap().events, ["drain i-1", "delete i-1"]);
}

#[test]
fn solver_rejects_cpu_candidate_for_cuda_demand_and_respects_min_memory_mb() {
    let cpu_candidate = capacity(16, 60.);
    let mut cuda_caps = WorkerCapabilities::new(true);
    cuda_caps.gru_backend = qsuite_worker_proto::GruBackendCapability::Cuda;
    let gpu_candidate = Capacity::host(8, 60., 16384, cuda_caps);
    let cuda_demand = SchedulerDemandSnapshot {
        unassigned: 600.,
        work: vec![DemandSlice {
            task_id: Some(1),
            kind: ComputeKind::RunGruTrain,
            lightgbm: false,
            required_gru_backend: Some(qsuite_worker_proto::GruBackendCapability::Cuda),
            required_target_abi: None,
            min_memory_mb: 0,
            core_secs: 600.,
            parallelism: 1,
            source: qsuite_jobs::DemandSource::Actual,
            stage: None,
            queue_wait_secs: 0.,
            in_flight: false,
            host_worker_id: None,
            batch_id: None,
            single_host: false,
            host_mem_mb: Vec::new(),
            chunked: None,
            discrete_requests: Vec::new(),
        }],
        ..Default::default()
    };
    assert!(!cpu_candidate.supports(&cuda_demand.work[0]));
    assert!(gpu_candidate.supports(&cuda_demand.work[0]));

    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        max_instances: 2,
        scale_up_debounce_secs: 0,
        ..Default::default()
    };
    let mut policy = ScalingPolicy::default();
    let d_cpu = policy.decide(
        Instant::now(),
        &cfg,
        cuda_demand.clone(),
        &[],
        &cpu_candidate,
        0,
    );
    assert_eq!(d_cpu.requested_instances, 0);

    let d_gpu = policy.decide(Instant::now(), &cfg, cuda_demand, &[], &gpu_candidate, 0);
    assert_eq!(d_gpu.requested_instances, 1);

    let big_mem_demand = DemandSlice {
        task_id: Some(2),
        kind: ComputeKind::EvalSeeds,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb: 12000,
        core_secs: 300.,
        parallelism: 4,
        source: qsuite_jobs::DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    assert!(!cpu_candidate.supports(&big_mem_demand));
    assert!(gpu_candidate.supports(&big_mem_demand));
}

#[test]
fn heterogeneous_backtest_demand_never_scales_incompatible_cloud_abi() {
    let mut linux_caps = WorkerCapabilities::new(true);
    linux_caps.target_abi = qsuite_worker_proto::WorkerTargetAbi::for_target("linux", "x86_64");
    if !linux_caps.compute_kinds.contains(&ComputeKind::RunBacktest) {
        linux_caps.compute_kinds.push(ComputeKind::RunBacktest);
    }
    let linux_cloud = Capacity::host(8, 60., 16384, linux_caps);
    let mac_abi = qsuite_worker_proto::WorkerTargetAbi::for_target("macos", "aarch64");
    let bt_demand = SchedulerDemandSnapshot {
        unassigned: 600.,
        work: vec![DemandSlice {
            task_id: Some(7),
            kind: ComputeKind::RunBacktest,
            lightgbm: false,
            required_gru_backend: None,
            required_target_abi: Some(mac_abi),
            min_memory_mb: 0,
            core_secs: 600.,
            parallelism: 1,
            source: qsuite_jobs::DemandSource::Actual,
            stage: None,
            queue_wait_secs: 0.,
            in_flight: false,
            host_worker_id: None,
            batch_id: None,
            single_host: false,
            host_mem_mb: Vec::new(),
            chunked: None,
            discrete_requests: Vec::new(),
        }],
        ..Default::default()
    };
    assert!(!linux_cloud.supports(&bt_demand.work[0]));
    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        max_instances: 2,
        scale_up_debounce_secs: 0,
        ..Default::default()
    };
    let mut policy = ScalingPolicy::default();
    let decision = policy.decide(Instant::now(), &cfg, bt_demand, &[], &linux_cloud, 0);
    assert_eq!(decision.requested_instances, 0);
    assert_eq!(decision.reason, "incompatible");
}

#[test]
fn verified_spec_catalog_disables_unknown_and_conflicting_specs() {
    use qsuite_storage::config::{AliyunAutoscalerConfig, CloudInstanceSpecOverride};
    let mut cfg = AliyunAutoscalerConfig {
        instance_types: vec![
            "ecs.c7.2xlarge".into(),
            "ecs.gn7i.2xlarge".into(),
            "ecs.mystery.2xlarge".into(),
            "ecs.c8y.2xlarge".into(),
            "ecs.custom.4xlarge".into(),
        ],
        image_target_abi: Some("linux/x86_64".into()),
        ..Default::default()
    };
    cfg.instance_specs.insert(
        "ecs.custom.4xlarge".into(),
        CloudInstanceSpecOverride {
            vcpus: Some(16),
            memory_mb: Some(32768),
            gru_backend: Some("cpu".into()),
            target_abi: Some("linux/x86_64".into()),
            lightgbm_available: Some(true),
        },
    );
    let (verified, disabled) = qsuite_jobs::resolve_instance_specs(&cfg);
    let v_names: Vec<_> = verified.iter().map(|s| s.instance_type.as_str()).collect();
    assert_eq!(
        v_names,
        vec!["ecs.c7.2xlarge", "ecs.gn7i.2xlarge", "ecs.custom.4xlarge"]
    );
    assert_eq!(disabled.len(), 2);
    assert!(
        disabled
            .iter()
            .any(|d| d.instance_type == "ecs.mystery.2xlarge")
    );
    assert!(
        disabled
            .iter()
            .any(|d| d.instance_type == "ecs.c8y.2xlarge" && d.reason.contains("conflicts"))
    );
}

#[test]
fn multi_slice_shadow_planner_handles_all_six_permutations_and_isolation() {
    use qsuite_worker_proto::{GruBackendCapability, WorkerTargetAbi};
    let linux_x86 = WorkerTargetAbi::for_target("linux", "x86_64");
    let linux_arm = WorkerTargetAbi::for_target("linux", "aarch64");
    let make_spec = |ty: &str, vcpus, safe_mem, gru, abi: &WorkerTargetAbi| {
        let mut capabilities = WorkerCapabilities::new(true);
        capabilities.gru_backend = gru;
        capabilities.target_abi = abi.clone();
        qsuite_jobs::VerifiedInstanceSpec {
            instance_type: ty.into(),
            vcpus,
            safe_memory_mb: safe_mem,
            capabilities,
        }
    };
    let specs = vec![
        make_spec(
            "ecs.c7.large",
            2,
            4096,
            GruBackendCapability::Cpu,
            &linux_x86,
        ),
        make_spec(
            "ecs.gn7i.2xlarge",
            8,
            32768,
            GruBackendCapability::Cuda,
            &linux_x86,
        ),
        make_spec(
            "ecs.c8y.xlarge",
            4,
            8192,
            GruBackendCapability::Cpu,
            &linux_arm,
        ),
    ];
    let s_cpu = DemandSlice {
        task_id: Some(1),
        kind: ComputeKind::EvalSeeds,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: Some(linux_x86.clone()),
        min_memory_mb: 2048,
        core_secs: 600.,
        parallelism: 2,
        source: qsuite_jobs::DemandSource::Forecast,
        stage: Some("seed".into()),
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let s_gpu = DemandSlice {
        task_id: Some(2),
        kind: ComputeKind::RunGruTrain,
        lightgbm: false,
        required_gru_backend: Some(GruBackendCapability::Cuda),
        required_target_abi: None,
        min_memory_mb: 24576,
        core_secs: 4000.,
        parallelism: 8,
        source: qsuite_jobs::DemandSource::Forecast,
        stage: Some("gru_train".into()),
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let s_arm = DemandSlice {
        task_id: Some(3),
        kind: ComputeKind::EvalSeeds,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: Some(linux_arm.clone()),
        min_memory_mb: 6144,
        core_secs: 600.,
        parallelism: 2,
        source: qsuite_jobs::DemandSource::Forecast,
        stage: Some("arm_seed".into()),
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let settings = AutoscalerRuntimeSettings {
        enabled: true,
        max_instances: 6,
        target_backlog_secs: 600,
        boot_estimate_secs: 60,
        ..Default::default()
    };
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let all = [s_cpu.clone(), s_gpu.clone(), s_arm.clone()];
    for perm in orders {
        let demand = SchedulerDemandSnapshot {
            work: perm.into_iter().map(|i| all[i].clone()).collect(),
            ..Default::default()
        };
        let plan = qsuite_jobs::plan_shadow(&demand, &[], &specs, vec![], &settings, 0, 0);
        assert!(plan.unsolvable_groups.is_empty(), "perm={perm:?}");
        let chosen: Vec<_> = plan
            .recommended_launches
            .iter()
            .map(|l| l.instance_type.as_str())
            .collect();
        for required in ["ecs.c7.large", "ecs.gn7i.2xlarge", "ecs.c8y.xlarge"] {
            assert!(
                chosen.contains(&required),
                "perm={perm:?} missing {required} in {chosen:?}"
            );
        }
    }

    // Consolidation: when GPU only needs 1 vCPU / 600s, reuse the remaining 7 x86_64 vCPUs
    // on ecs.gn7i.2xlarge to absorb s_cpu in 2 total instances instead of over-buying 3.
    let mut s_gpu_light = s_gpu.clone();
    s_gpu_light.core_secs = 600.;
    s_gpu_light.parallelism = 1;
    let consolidated = qsuite_jobs::plan_shadow(
        &SchedulerDemandSnapshot {
            work: vec![s_cpu.clone(), s_gpu_light, s_arm.clone()],
            ..Default::default()
        },
        &[],
        &specs,
        vec![],
        &settings,
        0,
        0,
    );
    assert_eq!(consolidated.total_recommended_instances, 2);

    // Unsolvable group is isolated so solvable groups still get planned.
    let unsolvable = DemandSlice {
        task_id: Some(9),
        kind: ComputeKind::RunBacktest,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: Some(WorkerTargetAbi::for_target("macos", "aarch64")),
        min_memory_mb: 1024,
        core_secs: 600.,
        parallelism: 1,
        source: qsuite_jobs::DemandSource::Forecast,
        stage: Some("bt_mac".into()),
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let mixed = SchedulerDemandSnapshot {
        work: vec![unsolvable, s_cpu.clone()],
        ..Default::default()
    };
    let plan = qsuite_jobs::plan_shadow(&mixed, &[], &specs, vec![], &settings, 0, 0);
    assert_eq!(plan.unsolvable_groups.len(), 1);
    assert_eq!(plan.total_recommended_instances, 1);
    assert_eq!(plan.recommended_launches[0].instance_type, "ecs.c7.large");

    // Quota = 0 produces zero launches cleanly.
    let solvable_only = SchedulerDemandSnapshot {
        work: vec![s_cpu],
        ..Default::default()
    };
    let zero_quota = qsuite_jobs::plan_shadow(&solvable_only, &[], &specs, vec![], &settings, 6, 0);
    assert_eq!(zero_quota.total_recommended_instances, 0);
    assert_eq!(zero_quota.shadow_reason, "quota_exhausted");
}

#[test]
fn mixed_serial_tail_does_not_block_parallel_backlog_scale_up() {
    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        max_instances: 8,
        scale_up_debounce_secs: 0,
        ..Default::default()
    };
    let serial_tail = DemandSlice {
        task_id: Some(1),
        kind: ComputeKind::EvalSeeds,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb: 0,
        core_secs: 1000.,
        parallelism: 1,
        source: qsuite_jobs::DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let parallel_backlog = DemandSlice {
        task_id: Some(2),
        kind: ComputeKind::EvalSeeds,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb: 0,
        core_secs: 12000.,
        parallelism: 256,
        source: qsuite_jobs::DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let pool = [capacity(16, 0.)];
    let candidate = capacity(16, 120.);

    // Pure serial tail still refuses to scale up (no_speedup).
    let serial_only = SchedulerDemandSnapshot {
        unassigned: 1000.,
        work: vec![serial_tail.clone()],
        ..Default::default()
    };
    let d_serial =
        ScalingPolicy::default().decide(Instant::now(), &cfg, serial_only, &pool, &candidate, 0);
    assert_eq!(d_serial.reason, "no_speedup");
    assert_eq!(d_serial.requested_instances, 0);

    // Mixed serial tail + parallel backlog scales enough to clear the parallel gap (3 nodes),
    // stopping cleanly without launching a 4th node for the irreducible serial tail.
    let mixed = SchedulerDemandSnapshot {
        unassigned: 13000.,
        work: vec![serial_tail, parallel_backlog],
        ..Default::default()
    };
    let d_mixed =
        ScalingPolicy::default().decide(Instant::now(), &cfg, mixed, &pool, &candidate, 0);
    assert_eq!(d_mixed.reason, "scale_up");
    assert_eq!(d_mixed.requested_instances, 3);
}

#[test]
fn unsolvable_gpu_slice_does_not_block_cpu_backlog_scale_up() {
    use qsuite_worker_proto::GruBackendCapability;
    let cfg = AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        max_instances: 8,
        scale_up_debounce_secs: 0,
        ..Default::default()
    };
    let gpu_slice = DemandSlice {
        task_id: Some(10),
        kind: ComputeKind::RunGruTrain,
        lightgbm: false,
        required_gru_backend: Some(GruBackendCapability::Cuda),
        required_target_abi: None,
        min_memory_mb: 0,
        core_secs: 5000.,
        parallelism: 1,
        source: qsuite_jobs::DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let cpu_slice = DemandSlice {
        task_id: Some(11),
        kind: ComputeKind::EvalSeeds,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb: 0,
        core_secs: 10000.,
        parallelism: 64,
        source: qsuite_jobs::DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        discrete_requests: Vec::new(),
    };
    let mixed = SchedulerDemandSnapshot {
        unassigned: 15000.,
        work: vec![gpu_slice, cpu_slice],
        ..Default::default()
    };
    let pool = [capacity(16, 0.)];
    let cpu_candidate = capacity(16, 120.);
    let decision =
        ScalingPolicy::default().decide(Instant::now(), &cfg, mixed, &pool, &cpu_candidate, 0);
    assert_eq!(decision.reason, "scale_up");
    assert_eq!(decision.requested_instances, 2);
}
