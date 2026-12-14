#![cfg(unix)]
mod common;
use common::*;
use qsuite_factor_store::FactorStore;
use qsuite_jobs::{
    CostPolicy, Job, JobManager, JobStatus, JobsConfig, SubmitMiningJobRequest,
    UpdateSiteSettingsInput,
};
use qsuite_storage::config::WorkerServerConfig;
use qsuite_worker_proto::{ws::*, *};
use rust_decimal::Decimal;
use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    process::{Child, Command},
    sync::watch,
    time::{sleep, timeout},
};
fn binary() -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    exe.ancestors()
        .skip(1)
        .find(|p| p.ends_with("deps") || p.ends_with("build"))
        .and_then(|p| p.parent())
        .map(|p| p.join("qworker"))
        .filter(|p| p.is_file())
        .unwrap_or_else(|| panic!("missing sibling qworker for {}", exe.display()))
}
#[tokio::test]
async fn scheduler_runs_curation_and_seed_without_llm() {
    use qsuite_factor_store::{CurationRunMode, CurationRunStatus, StudySeedOptions};
    use qsuite_jobs::{JobManager, JobsConfig, JobsError};
    let server = Server::new(0).await;
    let mut cfg =
        JobsConfig::new(qsuite_storage::config::resolve(Some(server.path.clone())).unwrap());
    cfg.qworker_bin = binary();
    let store = FactorStore::new(cfg.layout.db_path());
    let study = seed_study(&store, "baseline");
    let stale = store
        .start_curation_run(CurationRunMode::Incremental)
        .unwrap();
    let manager = JobManager::new(cfg).unwrap();
    assert_eq!(
        store.get_curation_run(stale.id).unwrap().status,
        CurationRunStatus::Failed
    );
    let (tx, rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    tokio::task::yield_now().await;
    timeout(Duration::from_secs(30), async {
        let run = manager
            .trigger_curation(CurationRunMode::Incremental, true)
            .await
            .unwrap();
        assert_eq!(run.status, CurationRunStatus::Completed);
        assert_eq!(
            store.get_curation_run(run.id).unwrap().status,
            CurationRunStatus::Completed
        );
        assert!(matches!(
            manager
                .seed_study(
                    study.name.clone(),
                    StudySeedOptions {
                        max_abs_rank_corr: 2.0,
                        ..Default::default()
                    }
                )
                .await,
            Err(JobsError::Invalid(_))
        ));
        let report = manager
            .seed_study(study.name, Default::default())
            .await
            .unwrap();
        assert_eq!(report.study_id, study.id);
    })
    .await
    .unwrap();
    tx.send(true).unwrap();
    scheduler.await.unwrap().unwrap();
}

struct Cluster {
    manager: JobManager,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<qsuite_jobs::Result<()>>,
    addr: String,
}
async fn wait(mut condition: impl FnMut() -> bool) {
    timeout(Duration::from_secs(12), async {
        while !condition() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
impl Cluster {
    async fn start(server: &Server, local: usize) -> Self {
        let layout = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
        seed_study(&FactorStore::new(layout.db_path()), "default");
        let mut cfg = JobsConfig::new(layout);
        cfg.worker_server = Some(WorkerServerConfig {
            bind: Some("127.0.0.1:0".parse().unwrap()),
            auth_token: Some("secret".into()),
            heartbeat_interval_secs: 1,
            heartbeat_timeout_secs: 4,
        });
        cfg.qworker_bin = binary();
        cfg.max_concurrent_jobs = local;
        cfg.worker.compute_threads = Some(2);
        cfg.worker.idle_timeout_secs = 1;
        let manager = JobManager::new(cfg).unwrap();
        let mut provider = manager.store().get_provider("deepseek").unwrap().input;
        provider.endpoint = server.endpoint.clone();
        manager
            .store()
            .update_provider("deepseek", &provider)
            .unwrap();
        let (stop, rx) = watch::channel(false);
        let task = tokio::spawn({
            let m = manager.clone();
            async move { m.run_scheduler(rx).await }
        });
        wait(|| manager.cluster_status().worker_server_addr.is_some()).await;
        let addr = manager
            .cluster_status()
            .worker_server_addr
            .unwrap()
            .to_string();
        Self {
            manager,
            stop,
            task,
            addr,
        }
    }
    async fn finish(self) {
        self.stop.send_replace(true);
        timeout(Duration::from_secs(8), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }
    async fn remote(&self, name: &str, threads: usize) -> Child {
        let root = self.manager.layout().home_dir.join(name);
        let path = root.with_extension("toml");
        qsuite_storage::fs::atomic_write_str(&path,&format!("[node]\nmaster='{}'\nname='{name}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads={threads}\n",self.addr,root.display())).unwrap();
        let child = Command::new(binary())
            .arg("--config")
            .arg(path)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        wait(|| {
            self.manager
                .cluster_status()
                .workers
                .iter()
                .any(|w| w.hello.name == name)
        })
        .await;
        child
    }
    fn submit(&self) -> i64 {
        self.job(1, Some(Decimal::ONE))
    }
    fn job(&self, model_id: i64, limit: Option<Decimal>) -> i64 {
        let manager = &self.manager;

        manager
            .submit_mining_job(SubmitMiningJobRequest {
                study_id: None,
                title: None,
                model_id,
                config_toml: Some(
                    format!("{CONFIG}\n[window_probe]\nenabled=true\ngrid=[1,2,3]\n")
                        .replace("[eval]", "[eval]\nend_date = ''")
                        .replace("max_rounds = 2", "max_rounds = 3")
                        .replace("reasoning_effort = \"medium\"", ""),
                ),
                config_path: None,
                extra_prompt: None,
                cost_policy: CostPolicy {
                    max_cost_per_factor: Some(Decimal::ONE),
                    window_secs: 3600,
                    max_total_cost: limit,
                    max_total_output_tokens: None,
                },
            })
            .unwrap()
            .id
    }

    async fn terminal(&self, id: i64) -> Job {
        if timeout(
            Duration::from_secs(10),
            wait(|| {
                !matches!(
                    self.manager.store().get_job(id).unwrap().status,
                    JobStatus::Queued | JobStatus::Running
                )
            }),
        )
        .await
        .is_err()
        {
            panic!(
                "job {id} stalled: {:?}",
                self.manager.read_logs(id, 0, 6000).await.unwrap().content
            )
        }
        let job = self.manager.store().get_job(id).unwrap();
        if job.status == JobStatus::Failed {
            eprintln!(
                "job {id} failed: {:?} {}",
                job.error_message,
                self.manager.read_logs(id, 0, 6000).await.unwrap().content
            );
        }
        job
    }
    async fn connect(&self, build: &str, key: &str) -> Result<WebSocket<TcpStream>, ProtoError> {
        WebSocket::client_with_headers(
            TcpStream::connect(&self.addr).await?,
            &self.addr,
            "/internal/v1/ws",
            &[
                ("Authorization", &format!("Bearer {key}")),
                ("X-QSuite-Build-Id", build),
            ],
        )
        .await
    }
}

#[tokio::test]
async fn remote_fanout_cas_and_capacity() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 1).await;
    assert!(matches!(
        cluster.connect("wrong", "secret").await,
        Err(ProtoError::UpgradeRequired { status: 426, .. })
    ));
    assert!(matches!(
        cluster.connect(QSUITE_BUILD_ID, "bad").await,
        Err(ProtoError::Unauthorized)
    ));
    let _a = cluster.remote("a", 8).await;
    let _b = cluster.remote("b", 2).await;
    let m = &cluster.manager;
    assert_eq!(m.cluster_max_concurrent_jobs(), 4);
    let id = cluster.submit();
    let (socket, body) = server.request().await;
    assert!(!body.to_string().contains("mock-toml-key"));
    respond(
        socket,
        &[
            "to_raw_number(volume)",
            "-to_raw_number(volume)",
            "[params]\nwin=1\n[steps]\noutput='-ts_ret(close, win)'",
            "[params]\nwin=1\n[steps]\noutput='-ts_ret(open, win)'",
        ],
    )
    .await;
    let job = cluster.terminal(id).await;
    assert_eq!(
        job.status,
        JobStatus::Completed,
        "{:?}",
        m.read_logs(id, 0, 64000).await.unwrap().content
    );
    assert_eq!(job.total_generated, 4);
    assert!(m.active_workers(id).is_empty());
    let metrics = m.store().metrics(id, None, None, 10, 0).unwrap();
    assert_eq!(
        (
            metrics[0].input_cache_hit_tokens,
            metrics[0].input_cache_miss_tokens,
            metrics[0].output_tokens
        ),
        (30, 25, 10)
    );
    let home = &m.layout().home_dir;
    assert!(!home.join(".local-qworker.toml").exists());
    for name in ["a", "b"] {
        let cache = home.join(name);
        let manifest = qsuite_store::DataStore::new(&cache)
            .read_manifest()
            .unwrap();
        assert!(
            cache
                .join(&manifest.tables.daily_bar.unwrap().partitions[0].path)
                .exists()
        );
        assert!(
            !cache
                .join(&manifest.tables.index_daily_bar.unwrap().path)
                .exists()
        );
    }
    assert!(
        m.cluster_status()
            .workers
            .iter()
            .all(|w| w.telemetry.field_cache_blocks > 0)
    );
    cluster.finish().await;
}

#[tokio::test]
async fn queued_control_plane_wakes_on_remote_hello() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let id = cluster.submit();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        cluster.manager.store().get_job(id).unwrap().status,
        JobStatus::Queued
    );
    let _a = cluster.remote("spot", 2).await;
    respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    let job = cluster.terminal(id).await;
    assert_eq!(job.total_accepted, 1);
    assert_eq!(job.status, JobStatus::Completed);
    assert!(
        !cluster
            .manager
            .layout()
            .home_dir
            .join(".local-qworker.toml")
            .exists()
    );
    cluster.finish().await;
}
async fn mock_worker(cluster: &Cluster) -> WebSocket<TcpStream> {
    let mut spot = cluster.connect(QSUITE_BUILD_ID, "secret").await.unwrap();
    let hello = WorkerHello {
        name: "spot".into(),
        kind: WorkerKind::Remote,
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 100,
        cpu_cores: 4,
        compute_threads: 4,
        total_memory_mb: 4096,
        field_cache_limit_mb: 128,
        dedup_cache_limit_mb: 128,
        cas_disk_limit_mb: 1024,
    };
    spot.send(WsMessage::Binary(
        WorkerToMaster::Hello(hello).encode().unwrap(),
    ))
    .await
    .unwrap();

    spot
}
#[tokio::test]
async fn cancellation_reaches_worker_and_heartbeat_removes_an_unresponsive_peer() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let mut spot = mock_worker(&cluster).await;
    wait(|| cluster.manager.cluster_max_concurrent_jobs() == 1).await;
    let id = cluster.submit();
    respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    timeout(Duration::from_secs(8), async {
        let mut active = None;
        loop {
            match spot.recv().await.unwrap() {
                WsMessage::Ping(data) => spot.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(bytes) => match decode_frame::<MasterToWorker>(&bytes).unwrap().0
                {
                    MasterToWorker::Request { req_id, .. } => {
                        assert!(active.replace(req_id).is_none());
                        cluster.manager.cancel_job(id).unwrap();
                    }
                    MasterToWorker::Cancel { req_id } => {
                        assert_eq!(active, Some(req_id));
                        break;
                    }
                    _ => panic!(),
                },
                _ => panic!(),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(cluster.terminal(id).await.status, JobStatus::Cancelled);
    wait(|| cluster.manager.cluster_status().workers.is_empty()).await;
    assert_eq!(cluster.manager.cluster_max_concurrent_jobs(), 0);
    cluster.finish().await;
}
#[tokio::test]
async fn interrupted_batch_waits_for_capacity_and_resumes_on_settings_change() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let mut spot = mock_worker(&cluster).await;
    let id = cluster.submit();
    respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    timeout(Duration::from_secs(8), async {
        loop {
            match spot.recv().await.unwrap() {
                WsMessage::Ping(data) => spot.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(_) => break,
                _ => panic!(),
            }
        }
    })
    .await
    .unwrap();
    drop(spot);
    wait(|| cluster.manager.cluster_status().workers.is_empty()).await;
    assert_eq!(
        cluster.manager.store().get_job(id).unwrap().status,
        JobStatus::Running
    );
    cluster
        .manager
        .update_site_settings(UpdateSiteSettingsInput {
            max_concurrent_jobs: Some(1),
            usd_to_cny: None,
        })
        .unwrap();
    let job = cluster.terminal(id).await;
    assert_eq!((job.total_accepted, job.consecutive_failures), (1, 0));
    assert!(
        timeout(Duration::from_millis(100), server.listener.accept())
            .await
            .is_err()
    );
    cluster.finish().await
}
#[tokio::test]
async fn spot_disconnect_replays_eval_without_repeating_llm() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 1).await;
    let mut spot = mock_worker(&cluster).await;
    wait(|| cluster.manager.cluster_max_concurrent_jobs() == 2).await;
    let id = cluster.submit();
    respond(
        server.request().await.0,
        &["to_raw_number(volume)", "-to_raw_number(volume)"],
    )
    .await;
    let kernel = ComputeKernel::new(
        Arc::new(qsuite_data_engine::SharedDataEngine::new(
            qsuite_store::DataStore::new(cluster.manager.layout().market_dir()),
        )),
        Arc::new(qsuite_eval::ComputePool::new(2)),
        Arc::new(qsuite_eval::DedupPanelCache::default()),
    );
    timeout(Duration::from_secs(10), async {
        loop {
            match spot.recv().await.unwrap() {
                WsMessage::Ping(data) => spot.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(data) => {
                    let (
                        MasterToWorker::Request {
                            req_id, payload, ..
                        },
                        _,
                    ) = decode_frame(&data).unwrap()
                    else {
                        panic!()
                    };
                    if matches!(payload, ComputeRequest::EvalCandidates(_)) {
                        break;
                    }
                    let result = kernel
                        .execute(payload, &AtomicBool::new(false))
                        .map_err(Into::into);
                    spot.send(WsMessage::Binary(
                        WorkerToMaster::Response {
                            req_id,
                            result,
                            telemetry: kernel.telemetry(),
                        }
                        .encode()
                        .unwrap(),
                    ))
                    .await
                    .unwrap();
                }
                _ => panic!(),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(cluster.manager.active_workers(id), ["spot"]);
    drop(spot);
    let job = cluster.terminal(id).await;
    assert_eq!(
        (
            job.total_rounds,
            job.total_accepted,
            job.total_quality_failed,
            job.consecutive_failures
        ),
        (1, 1, 1, 0)
    );
    assert!(
        timeout(Duration::from_millis(100), server.listener.accept())
            .await
            .is_err()
    );
    let path = cluster
        .manager
        .layout()
        .home_dir
        .join(".local-qworker.toml");
    assert!(qsuite_storage::fs::check_config_permissions(&path).is_none());
    assert!(
        !std::fs::read_to_string(path)
            .unwrap()
            .contains("mock-cli-key")
    );
    cluster
        .manager
        .update_site_settings(UpdateSiteSettingsInput {
            max_concurrent_jobs: Some(0),
            usd_to_cny: None,
        })
        .unwrap();
    wait(|| cluster.manager.cluster_status().workers.is_empty()).await;
    assert_eq!(cluster.manager.cluster_max_concurrent_jobs(), 0);
    cluster.finish().await
}
#[tokio::test]
async fn local_reuse_cancel_idle_and_daemon_drain() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 2).await;
    let manager = cluster.manager.clone();
    let first = cluster.job(1, None);
    respond(
        server.request().await.0,
        &["to_raw_number(volume)", "-to_raw_number(volume)"],
    )
    .await;
    let (_blocked, _) = server.request().await;
    let pid = manager.cluster_status().workers[0].hello.pid;
    let second = cluster.submit();
    let (socket, body) = server.request().await;
    assert!(!body.to_string().contains("mock-toml-key"));
    manager.cancel_job(first).unwrap();
    assert_eq!(cluster.terminal(first).await.status, JobStatus::Cancelled);
    respond(
        socket,
        &[
            "ts_mean(to_raw_number(volume), 2)",
            "abs(to_raw_number(volume))",
        ],
    )
    .await;
    assert_eq!(cluster.terminal(second).await.status, JobStatus::Completed);
    let timing = &manager.store().metrics(second, None, None, 5, 0).unwrap()[0].timing;
    assert!(timing["data_engine"]["fields_reused"].as_u64().unwrap() > 0);
    assert!(
        timing["dedup_breakdown"]["panel_cache_hits"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(manager.cluster_status().workers[0].hello.pid, pid);
    wait(|| manager.cluster_status().workers.is_empty()).await;
    let third = cluster.job(1, None);
    let (socket, _) = server.request().await;
    cluster.stop.send_replace(true);
    sleep(Duration::from_millis(50)).await;
    respond(socket, &["ts_ret(low, 2)"]).await;
    cluster.finish().await;
    let job = manager.store().get_job(third).unwrap();
    assert_eq!(job.status, JobStatus::Running);
    assert_eq!(job.total_rounds, 1);
    assert_eq!(job.waves_completed, 0);
    let log = manager.read_logs(third, 0, 64000).await.unwrap().content;
    assert!(log.contains("daemon shutting down"));
    assert!(!log.contains("mock-cli-key"));
}
#[cfg(unix)]
#[tokio::test]
async fn codex_wave_reports_cache_usage_and_stops_on_quota() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let server = Server::new(0).await;

    let binary = server.dir.path().join("mock-codex");
    let state = server.dir.path().join("resumed");
    fs::write(&binary, format!(r#"#!/bin/sh
case "$1" in
features|delete) exit 0 ;;
esac
cat >/dev/null
if [ "$2" = resume ]; then
    if [ -e "{}" ]; then
        echo '{{"type":"turn.failed","error":{{"message":"429 usage limit"}}}}'
        exit 1
    fi
    touch "{}"
    echo '{{"type":"item.completed","item":{{"type":"agent_message","text":"{{\"candidates\":[]}}"}}}}'
    echo '{{"type":"turn.completed","usage":{{"input_tokens":125,"cached_input_tokens":80,"output_tokens":24}}}}'
    exit 0
fi
echo '{{"type":"thread.started","thread_id":"run"}}'
echo '{{"type":"item.completed","item":{{"type":"agent_message","text":"{{\"candidates\":[]}}"}}}}'
echo '{{"type":"turn.completed","usage":{{"input_tokens":55,"cached_input_tokens":30,"output_tokens":10}}}}'
"#, state.display(), state.display())).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();

    let cluster = Cluster::start(&server, 1).await;
    let store = cluster.manager.store();
    let mut provider = store.get_provider("codex").unwrap().input;
    provider.endpoint = binary.display().to_string();
    store.update_provider("codex", &provider).unwrap();
    let mut model = store.get_model(1).unwrap().input;
    model.provider_id = "codex".into();
    model.pricing_source_id = None;
    let model = store.create_model(&model).unwrap();
    let id = cluster.job(model.id, None);
    let job = cluster.terminal(id).await;
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.consecutive_failures, 0);
    let metrics = store.metrics(id, None, None, 5, 0).unwrap();
    assert_eq!(
        metrics
            .iter()
            .rev()
            .map(|v| (
                v.input_cache_hit_tokens,
                v.input_cache_miss_tokens,
                v.output_tokens
            ))
            .collect::<Vec<_>>(),
        [(30, 25, 10), (50, 20, 14)]
    );
    cluster.finish().await;
}
