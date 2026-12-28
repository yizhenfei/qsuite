use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, Method, StatusCode},
    routing::get,
};
use chrono::Utc;
use qsuite_jobs::{AutoscalerSnapshot, JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{AliyunAutoscalerConfig, AutoscalerConfig, WorkerServerConfig},
};
use qsuite_worker_proto::{
    PROTOCOL_VERSION, QSUITE_BUILD_ID, WorkerCapabilities, WorkerHello, WorkerKind, WorkerToMaster,
    ws::{WebSocket, WsMessage},
};
use serde_json::{Value, json};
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
    describe_calls: usize,
    fail_describe: bool,
    /// When set, DescribeInstances paginates 1 item per page and overrides TotalCount per page
    /// (indexed by PageNumber - 1) to simulate mid-pagination TotalCount drift or mismatch.
    paged_totals: Option<Vec<(usize, Vec<Value>)>>,
    delete_calls: Vec<String>,
}

type Mock = Arc<Mutex<Ecs>>;

fn spot_instance(id: &str, name: &str, cluster: &str) -> Value {
    json!({
        "InstanceId": id,
        "InstanceName": format!("instance-{name}"),
        "HostName": name,
        "InstanceType": "ecs.g8a.16xlarge",
        "ZoneId": "cn-test-a",
        "Status": "Running",
        "VpcAttributes": {
            "VSwitchId": "vsw-a",
            "PrivateIpAddress": { "IpAddress": ["127.0.0.1"] }
        },
        "Cpu": 64,
        "Memory": 262144,
        "InstanceChargeType": "PostPaid",
        "SpotStrategy": "SpotAsPriceGo",
        "CreationTime": "2026-12-27T04:00:00Z",
        "Tags": {
            "Tag": [
                { "TagKey": "qsuite:managed", "TagValue": "cloud-worker" },
                { "TagKey": "qsuite:cluster", "TagValue": cluster }
            ]
        }
    })
}

async fn rpc(
    State(mock): State<Mock>,
    _method: Method,
    headers: HeaderMap,
    Query(p): Query<Params>,
    body: String,
) -> (StatusCode, Json<Value>) {
    assert!(body.is_empty());
    let mut ecs = mock.lock().unwrap();
    match headers["x-acs-action"].to_str().unwrap() {
        "DescribeInstances" => {
            let page = p["PageNumber"].parse::<usize>().unwrap_or(1);
            if page == 1 {
                ecs.describe_calls += 1;
            }
            if ecs.fail_describe {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(
                        json!({"Code": "InternalError", "Message": "ecs temporarily unavailable"}),
                    ),
                );
            }
            if let Some(pages) = &ecs.paged_totals {
                let (total, rows) = pages
                    .get(page - 1)
                    .cloned()
                    .unwrap_or_else(|| (0, Vec::new()));
                return (
                    StatusCode::OK,
                    Json(json!({
                        "TotalCount": total,
                        "Instances": { "Instance": rows }
                    })),
                );
            }
            let rows: Vec<&Value> = ecs.instances.values().collect();
            (
                StatusCode::OK,
                Json(json!({
                    "TotalCount": rows.len(),
                    "Instances": { "Instance": rows }
                })),
            )
        }
        "DeleteInstances" => {
            let id = p["InstanceId.1"].clone();
            ecs.delete_calls.push(id.clone());
            ecs.instances.remove(&id);
            (StatusCode::OK, Json(json!({})))
        }
        other => panic!("unexpected ECS action: {other}"),
    }
}

async fn fixture() -> (tempfile::TempDir, JobsConfig, Mock) {
    let dir = tempfile::tempdir().unwrap();
    let mock = Mock::default();
    let router = Router::new()
        .route("/", get(rpc).post(rpc))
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
        enabled: false,
        idle_shutdown_secs: 600,
        boot_timeout_secs: 420,
        reconcile_interval_secs: 1,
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
    (dir, cfg, mock)
}

struct Harness {
    manager: JobManager,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<qsuite_jobs::Result<()>>,
}

impl Harness {
    async fn start(cfg: JobsConfig) -> Self {
        let manager = JobManager::new(cfg).unwrap();
        let (stop, rx) = watch::channel(false);
        let task = tokio::spawn({
            let manager = manager.clone();
            async move { manager.run_scheduler(rx).await }
        });
        Self {
            manager,
            stop,
            task,
        }
    }

    async fn finish(self) {
        let _ = self.stop.send(true);
        timeout(Duration::from_secs(10), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    async fn connect(&self, name: &str) -> WebSocket<TcpStream> {
        let addr = timeout(Duration::from_secs(10), async {
            loop {
                if let Some(a) = self.manager.cluster_status().worker_server_addr {
                    return a.to_string();
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("worker server addr not ready");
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
            session_id: format!("sess-{name}"),
            memory_limit_mb: 768,
            capabilities: WorkerCapabilities::new(true),
            name: name.into(),
            kind: WorkerKind::Remote,
            build_id: QSUITE_BUILD_ID.into(),
            protocol_version: PROTOCOL_VERSION,
            pid: 100,
            cpu_cores: 64,
            compute_threads: 64,
            total_memory_mb: 262_144,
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

    async fn wait_describes(&self, mock: &Mock, min_calls: usize) {
        timeout(Duration::from_secs(15), async {
            loop {
                if mock.lock().unwrap().describe_calls >= min_calls {
                    return;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("timed out waiting for DescribeInstances");
    }

    async fn wait_snapshot(&self, pred: impl Fn(&AutoscalerSnapshot) -> bool) {
        timeout(Duration::from_secs(10), async {
            loop {
                let snap = self.manager.autoscaler_snapshot().await;
                if pred(&snap) {
                    return;
                }
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("timed out waiting for autoscaler snapshot");
    }
}

fn seed_confirmed_create(manager: &JobManager, op_id: &str, instance_id: &str, updated_at: &str) {
    manager
        .store()
        .pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
                 VALUES(?1,1,'create','aliyun','spot','ecs.g8a.16xlarge',?2,'confirmed',NULL,?3,?3)",
                rusqlite::params![op_id, instance_id, updated_at],
            )
        })
        .unwrap();
}

fn count_ops(manager: &JobManager, instance_id: &str, op_kind: &str) -> i64 {
    manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT count(*) FROM cloud_instance_ops WHERE cloud_instance_id=?1 AND op_kind=?2",
            rusqlite::params![instance_id, op_kind],
            |r| r.get(0),
        )
        .unwrap()
}

fn count_reclaim_events(manager: &JobManager) -> i64 {
    manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT count(*) FROM autoscaler_events WHERE action='reclaimed' AND reason='external_reclaim'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn autoscaler_reclaimed_records_spot_preemption_idempotently() {
    let (_dir, cfg, mock) = fixture().await;
    let old_ts = (Utc::now() - chrono::Duration::seconds(120)).to_rfc3339();
    mock.lock().unwrap().instances.insert(
        "i-spot-1".into(),
        spot_instance("i-spot-1", "w1", "default"),
    );

    let h = Harness::start(cfg).await;
    seed_confirmed_create(&h.manager, "create-1", "i-spot-1", &old_ts);
    h.wait_snapshot(|s| s.instances.len() == 1).await;
    assert_eq!(count_ops(&h.manager, "i-spot-1", "reclaimed"), 0);

    // Simulate Aliyun external Spot preemption (instance disappears from DescribeInstances).
    mock.lock().unwrap().instances.remove("i-spot-1");
    let before = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, before + 2).await;

    let (op_id, op_kind, billing, instance_type, status, error_message): (
        String,
        String,
        Option<String>,
        Option<String>,
        String,
        Option<String>,
    ) = h
        .manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT op_id,op_kind,billing_kind,instance_type,status,error_message
             FROM cloud_instance_ops
             WHERE cloud_instance_id='i-spot-1' AND op_kind='reclaimed'",
            [],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(op_id, "reclaim:i-spot-1");
    assert_eq!(op_kind, "reclaimed");
    assert_eq!(billing.as_deref(), Some("spot"));
    assert_eq!(instance_type.as_deref(), Some("ecs.g8a.16xlarge"));
    assert_eq!(status, "confirmed");
    assert!(
        error_message
            .as_deref()
            .is_some_and(|m| m.contains("Spot 抢占或外部释放"))
    );

    let (target_delta, ids_json): (i64, String) = h
        .manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT target_delta, instance_ids_json
             FROM autoscaler_events
             WHERE action='reclaimed' AND reason='external_reclaim'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(target_delta, -1);
    assert_eq!(ids_json, r#"["i-spot-1"]"#);

    // Repeated reconciles must be strictly idempotent: no duplicate rows or events.
    let mid = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, mid + 2).await;
    assert_eq!(count_ops(&h.manager, "i-spot-1", "reclaimed"), 1);
    assert_eq!(count_reclaim_events(&h.manager), 1);

    h.finish().await;
}

#[tokio::test]
async fn autoscaler_reclaimed_reconciles_vanished_instance_after_restart() {
    let (_dir, cfg, mock) = fixture().await;
    let old_ts = (Utc::now() - chrono::Duration::seconds(300)).to_rfc3339();
    mock.lock().unwrap().instances.insert(
        "i-restart".into(),
        spot_instance("i-restart", "w2", "default"),
    );

    // First process lifecycle: instance is live and confirmed.
    let h1 = Harness::start(cfg.clone()).await;
    seed_confirmed_create(&h1.manager, "create-restart", "i-restart", &old_ts);
    h1.wait_snapshot(|s| s.instances.len() == 1).await;
    h1.finish().await;

    // While qsuited is down, Aliyun reclaims the Spot instance.
    mock.lock().unwrap().instances.remove("i-restart");

    // Second process lifecycle (empty in-memory known_instance_names): must reconcile from DB.
    let before = mock.lock().unwrap().describe_calls;
    let h2 = Harness::start(cfg).await;
    h2.wait_describes(&mock, before + 2).await;
    assert_eq!(count_ops(&h2.manager, "i-restart", "reclaimed"), 1);
    assert_eq!(count_reclaim_events(&h2.manager), 1);
    h2.finish().await;
}

#[tokio::test]
async fn autoscaler_reclaimed_respects_grace_period_and_fail_closed_and_existing_delete() {
    let (_dir, cfg, mock) = fixture().await;
    let fresh_ts = Utc::now().to_rfc3339();
    let old_ts = (Utc::now() - chrono::Duration::seconds(180)).to_rfc3339();

    // Start with DescribeInstances failing: must fail-closed and never write reclaimed.
    mock.lock().unwrap().fail_describe = true;
    let h = Harness::start(cfg).await;
    seed_confirmed_create(&h.manager, "create-fresh", "i-fresh", &fresh_ts);
    seed_confirmed_create(&h.manager, "create-fail", "i-fail", &old_ts);
    seed_confirmed_create(&h.manager, "create-deleted", "i-deleted", &old_ts);
    h.manager
        .store()
        .pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
                 VALUES('del-1',1,'delete','aliyun','spot','ecs.g8a.16xlarge','i-deleted','confirmed',NULL,?1,?1)",
                rusqlite::params![old_ts],
            )
        })
        .unwrap();

    h.wait_describes(&mock, 2).await;
    assert_eq!(count_ops(&h.manager, "i-fail", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-fresh", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-deleted", "reclaimed"), 0);
    assert_eq!(count_reclaim_events(&h.manager), 0);

    // Ownership mismatch (cluster != "default") must also fail-closed.
    {
        let mut ecs = mock.lock().unwrap();
        ecs.fail_describe = false;
        ecs.instances.insert(
            "i-foreign".into(),
            spot_instance("i-foreign", "foreign", "other-cluster"),
        );
    }
    let after_err = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, after_err + 2).await;
    assert_eq!(count_ops(&h.manager, "i-fail", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-fresh", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-deleted", "reclaimed"), 0);

    // Clear foreign instance so DescribeInstances is clean:
    // - i-fail (confirmed >= 30s ago, no delete op) MUST be recorded as reclaimed;
    // - i-fresh (confirmed < 30s ago) MUST NOT be recorded as reclaimed (anti-jitter);
    // - i-deleted (already has delete/confirmed) MUST NOT be recorded as reclaimed.
    mock.lock().unwrap().instances.clear();
    let clean_start = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, clean_start + 2).await;
    assert_eq!(count_ops(&h.manager, "i-fail", "reclaimed"), 1);
    assert_eq!(count_ops(&h.manager, "i-fresh", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-deleted", "reclaimed"), 0);
    assert_eq!(count_reclaim_events(&h.manager), 1);

    h.finish().await;
}

#[tokio::test]
async fn autoscaler_reclaimed_preserves_existing_op_id_collision_on_different_instance() {
    let (_dir, cfg, mock) = fixture().await;
    let old_ts = (Utc::now() - chrono::Duration::seconds(180)).to_rfc3339();

    let h = Harness::start(cfg).await;
    seed_confirmed_create(&h.manager, "create-a", "i-A", &old_ts);
    seed_confirmed_create(&h.manager, "create-b", "i-B", &old_ts);
    // Manual release of i-B used op_id = "reclaim:i-A" (colliding with i-A's default reclaim id).
    h.manager
        .store()
        .pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
                 VALUES('reclaim:i-A',1,'delete','aliyun','spot','ecs.g8a.16xlarge','i-B','confirmed',NULL,?1,?1)",
                rusqlite::params![old_ts],
            )
        })
        .unwrap();

    // Run several reconcile rounds with both i-A and i-B gone from ECS.
    let before = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, before + 3).await;

    // 1. i-B's original delete row with op_id = "reclaim:i-A" must remain 100% untouched.
    let (b_kind, b_inst, b_status): (String, Option<String>, String) = h
        .manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT op_kind, cloud_instance_id, status FROM cloud_instance_ops WHERE op_id='reclaim:i-A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(b_kind, "delete");
    assert_eq!(b_inst.as_deref(), Some("i-B"));
    assert_eq!(b_status, "confirmed");

    // 2. i-B must NEVER be misclassified as reclaimed on subsequent ticks.
    assert_eq!(count_ops(&h.manager, "i-B", "reclaimed"), 0);

    // 3. i-A must be recorded once under a collision-free fallback op_id.
    let a_op_id: String = h
        .manager
        .store()
        .pool()
        .read()
        .query_row(
            "SELECT op_id FROM cloud_instance_ops WHERE cloud_instance_id='i-A' AND op_kind='reclaimed'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        a_op_id.starts_with("reclaim:i-A:"),
        "expected suffixed op_id, got {a_op_id}"
    );
    assert_eq!(count_ops(&h.manager, "i-A", "reclaimed"), 1);
    assert_eq!(count_reclaim_events(&h.manager), 1);

    h.finish().await;
}

#[tokio::test]
async fn autoscaler_reclaimed_fails_closed_when_describe_total_count_changes_across_pages() {
    let (_dir, cfg, mock) = fixture().await;
    let old_ts = (Utc::now() - chrono::Duration::seconds(180)).to_rfc3339();
    // Simulate mid-pagination TotalCount shrinking from 2 on page 1 to 1 on page 2,
    // which previously caused the loop to break with only [i-A] and falsely reclaim i-B.
    {
        let mut ecs = mock.lock().unwrap();
        ecs.paged_totals = Some(vec![
            (2, vec![spot_instance("i-A", "wa", "default")]),
            (1, vec![]),
        ]);
    }

    let h = Harness::start(cfg).await;
    seed_confirmed_create(&h.manager, "create-a", "i-A", &old_ts);
    seed_confirmed_create(&h.manager, "create-b", "i-B", &old_ts);

    h.wait_describes(&mock, 3).await;
    assert_eq!(count_ops(&h.manager, "i-A", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-B", "reclaimed"), 0);
    assert_eq!(count_reclaim_events(&h.manager), 0);
    assert!(
        h.manager
            .autoscaler_snapshot()
            .await
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("快照不完整"))
    );

    // Also verify single-page TotalCount < returned rows fails closed.
    {
        let mut ecs = mock.lock().unwrap();
        ecs.paged_totals = Some(vec![(
            1,
            vec![
                spot_instance("i-A", "wa", "default"),
                spot_instance("i-B", "wb", "default"),
            ],
        )]);
    }
    let mid = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, mid + 2).await;
    assert_eq!(count_ops(&h.manager, "i-A", "reclaimed"), 0);
    assert_eq!(count_ops(&h.manager, "i-B", "reclaimed"), 0);
    assert!(
        h.manager
            .autoscaler_snapshot()
            .await
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("总数与实际返回不符"))
    );

    h.finish().await;
}

#[tokio::test]
async fn autoscaler_reconnect_grace_survives_four_failed_cloud_queries_while_online() {
    let (_dir, mut cfg, mock) = fixture().await;
    // reconcile_interval_secs = 1 => reconnect_grace = 6s (clamped floor).
    // Fail 4+ cloud queries across >7s (> 6s grace and startup reconnect_until) while the worker
    // remains connected, then disconnect and restore DescribeInstances to verify zero grace was
    // consumed while online.
    cfg.autoscaler.reconcile_interval_secs = 1;
    let mut inst = spot_instance("i-grace", "w-grace", "default");
    inst["CreationTime"] = json!("2020-01-01T00:00:00Z");
    mock.lock()
        .unwrap()
        .instances
        .insert("i-grace".into(), inst);

    let h = Harness::start(cfg).await;
    let ws = h.connect("w-grace").await;
    h.wait_snapshot(|s| {
        s.instances
            .first()
            .is_some_and(|i| i.instance_id == "i-grace" && i.worker_connected)
    })
    .await;

    // Make DescribeInstances fail for >= 7 seconds (>= 4 consecutive failures, exceeding the 6s
    // reconnect_grace AND startup reconnect_until) while the worker remains ONLINE the entire time.
    mock.lock().unwrap().fail_describe = true;
    let fail_start = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, fail_start + 4).await;
    sleep(Duration::from_secs(3)).await;
    // Worker is still connected throughout all failed cloud queries.
    assert_eq!(h.manager.cluster_status().workers.len(), 1);

    // Now disconnect the worker AND restore DescribeInstances simultaneously.
    drop(ws);
    timeout(Duration::from_secs(5), async {
        loop {
            if h.manager.cluster_status().workers.is_empty() {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker did not unregister after drop");
    mock.lock().unwrap().fail_describe = false;

    // Over the next 2 reconcile cycles (~2s < 6s grace), the instance MUST NOT be force-deleted
    // because grace timing started only at actual disconnect, not during the online period!
    let recovered = mock.lock().unwrap().describe_calls;
    h.wait_describes(&mock, recovered + 2).await;
    assert!(
        mock.lock().unwrap().delete_calls.is_empty(),
        "instance was prematurely deleted right after disconnect: {:?}",
        mock.lock().unwrap().delete_calls
    );

    h.finish().await;
}
