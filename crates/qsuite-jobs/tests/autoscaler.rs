mod common;
#[path = "common/expressions.rs"]
mod expressions;
use expressions::add_expressions;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode, Uri},
    routing::get,
};
use chrono::Utc;
use common::Server;
use hmac::{Hmac, Mac};
use qsuite_factor_store::{CurationRunMode, FactorStore, StudySeedOptions, StudySeedRunStatus};
use qsuite_jobs::{
    AutoscalerSnapshot, BackgroundTaskKind, CloudBillingKind, JobManager, JobStatus, JobsConfig,
    SubmitBackgroundTaskInput, UpdateAutoscalerSettingsInput,
};
use qsuite_storage::config::{self, AliyunAutoscalerConfig, AutoscalerConfig, WorkerServerConfig};
use qsuite_worker_proto::{ws::*, *};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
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
        "VpcAttributes":{"VSwitchId":"vsw-a","PrivateIpAddress":{"IpAddress":["10.0.0.2"]}},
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
            ecs.instances.insert(id.clone(), vm);
            json!({"InstanceIdSets":{"InstanceIdSet":[id]}})
        }
        "DeleteInstances" => {
            assert_eq!(method, Method::POST);
            assert_eq!(p["Force"], "true");
            assert_eq!(p["ForceStop"], "true");
            let id = &p["InstanceId.1"];
            ecs.events.push(format!("delete {id}"));
            ecs.instances.remove(id);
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
    common::seed_study(&FactorStore::open_cli_default(layout.db_path()), "default");
    let mut cfg = JobsConfig::new(layout);
    cfg.max_concurrent_jobs = 0;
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
    fn submit(&self) -> i64 {
        self.manager
            .submit_mining_job(
                serde_json::from_value(json!({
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
    let released = s.manager.release_all_autoscaler_instances().await.unwrap();
    assert!(!released.settings.enabled);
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
    let failed = s.wait(|v| v.last_error.is_some()).await;
    assert!(failed.last_error.unwrap().contains("NotEnoughBalance"));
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
    s.wait(|_| s.manager.cluster_max_concurrent_jobs() == 8)
        .await;
    let id = s.submit();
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
    assert_eq!(s.manager.cluster_max_concurrent_jobs(), 4);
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
    s.wait(|v| v.instances.len() == 2).await;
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
    s.submit();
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

async fn batch_fixture(server: &Server, count: usize) -> (Scheduler, Mock) {
    let (mut cfg, mock) = fixture(server).await;
    cfg.autoscaler.max_instances = 4;
    cfg.autoscaler.reconcile_interval_secs = 60;
    cfg.autoscaler.allow_pay_as_you_go_fallback = false;
    mock.lock().unwrap().spot_available = true;
    add_expressions(&FactorStore::open_cli_default(cfg.layout.db_path()), count);
    let s = Scheduler::start(cfg, server).await;
    s.wait(|_| mock.lock().unwrap().reconciles > 0).await;
    (s, mock)
}

async fn submit_rebuild(s: &Scheduler, total: usize) {
    let task = s
        .manager
        .submit_background_task(SubmitBackgroundTaskInput {
            kind: BackgroundTaskKind::FactorCuration,
            params: json!({"mode":"full_rebuild"}),
        })
        .await
        .unwrap();
    assert_eq!(task.progress_total, total);
}

async fn assert_four_spot_launches(s: &Scheduler, mock: &Mock) {
    let v = s.wait(|v| v.instances.len() == 4).await;
    assert_eq!((v.demand_cores, v.desired_instances), (50, 4));
    assert!(
        v.instances
            .iter()
            .all(|i| !i.worker_connected && i.billing == CloudBillingKind::Spot)
    );
    let ecs = mock.lock().unwrap();
    assert_eq!(ecs.launches.len(), 4);
    assert!(
        ecs.launches
            .iter()
            .all(|p| p["InstanceType"] == "ecs.c8a.4xlarge")
    );
    assert!(ecs.launch_cycles.iter().all(|c| *c == ecs.launch_cycles[0]));
}

#[tokio::test]
async fn curation_reserves_a_machine_alongside_three_mining_jobs() {
    let server = Server::new(0).await;
    let (s, mock) = batch_fixture(&server, 1).await;
    for _ in 0..3 {
        s.submit();
    }
    let v = s
        .wait(|v| v.demand_cores == 12 && v.instances.len() == 1)
        .await;
    assert_eq!(v.desired_instances, 1);
    submit_rebuild(&s, 1).await;
    let v = s.wait(|v| v.instances.len() == 2).await;
    assert_eq!((v.demand_cores, v.desired_instances), (28, 2));
    assert_eq!(mock.lock().unwrap().launches.len(), 2);
    s.finish().await;
}

#[tokio::test]
async fn full_rebuild_launches_four_spot_instances_in_one_reconcile() {
    let server = Server::new(0).await;
    let (s, mock) = batch_fixture(&server, 400).await;
    submit_rebuild(&s, 400).await;
    assert_four_spot_launches(&s, &mock).await;
    s.finish().await;
}

#[tokio::test]
async fn queued_seed_estimate_launches_four_spot_instances_in_one_reconcile() {
    let server = Server::new(0).await;
    let (s, mock) = batch_fixture(&server, 200).await;
    let store = s.manager.factor_store();
    let study = common::seed_study(&store, "destination");
    assert_eq!(store.estimate_study_seed_candidates(study.id).unwrap(), 200);
    let run = s
        .manager
        .start_study_seed(
            study.name,
            StudySeedOptions {
                auto_curate: false,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
    assert_eq!(run.status, StudySeedRunStatus::Queued);
    assert_eq!(run.candidates_total, 0);
    assert_four_spot_launches(&s, &mock).await;
    s.finish().await;
}

#[tokio::test]
async fn standalone_curation_wakes_autoscaler() {
    let server = Server::new(0).await;
    let (s, _) = batch_fixture(&server, 1).await;
    s.manager
        .trigger_curation(CurationRunMode::Incremental, false)
        .await
        .unwrap();
    let v = s.wait(|v| v.instances.len() == 1).await;
    assert_eq!((v.demand_cores, v.desired_instances), (16, 1));
    s.finish().await;
}
