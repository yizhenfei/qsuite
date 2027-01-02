#![cfg(unix)]
mod common;
#[path = "distributed_cluster/curation.rs"]
mod curation;
#[path = "common/expressions.rs"]
mod expressions;
#[path = "common/long_tail.rs"]
mod long_tail;
#[path = "distributed_cluster/remote_worker.rs"]
mod remote_worker;
#[path = "distributed_cluster/rolling_reuse.rs"]
mod rolling_reuse;
use common::*;
use expressions::add_expressions;
use qsuite_factor_service::FactorService;
use qsuite_jobs::{
    CostPolicy, Job, JobManager, JobStatus, JobsConfig, SubmitMiningJobRequest,
    UpdateSiteSettingsInput,
};
use qsuite_research::{FactorResearchExt, test_support::FactorResearchTestExt};
use qsuite_storage::config::WorkerServerConfig;
use qsuite_worker_proto::{ws::*, *};
use remote_worker::RemoteWorker;
use rust_decimal::Decimal;
use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::watch,
    time::{sleep, timeout},
};
#[path = "distributed_cluster/mining_wave_cursor.rs"]
mod mining_wave_cursor;
#[path = "common/worker.rs"]
mod worker;
use worker::binary;
#[tokio::test]
async fn scheduler_runs_curation_and_seed_without_llm() {
    use qsuite_factor_service::{CurationRunMode, CurationRunStatus};
    use qsuite_jobs::{JobManager, JobsConfig};
    let server = Server::new(0).await;
    let mut cfg =
        JobsConfig::new(qsuite_storage::config::resolve(Some(server.path.clone())).unwrap());
    cfg.qworker_bin = binary();
    let store = FactorService::open_pool_default(cfg.layout.db_path()).unwrap();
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
        assert_eq!(run.status, qsuite_jobs::BackgroundTaskStatus::Completed);
        assert_eq!(
            store
                .get_curation_run(run.curation_run_id.unwrap())
                .unwrap()
                .status,
            CurationRunStatus::Completed
        );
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
        Self::start_with(server, local, |_| {}).await
    }
    async fn start_with(
        server: &Server,
        local: usize,
        configure: impl FnOnce(&mut JobsConfig),
    ) -> Self {
        let layout = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
        let store = FactorService::open_pool_default(layout.db_path()).unwrap();
        if matches!(
            store.resolve_study(Some("default")),
            Err(qsuite_factor_service::FactorServiceError::StudyNotFound(_))
        ) {
            seed_study(&store, "default");
        }
        if store.get_mining_arena("default").is_err() {
            common::seed_range(&store, "default", "2024-01-05", "2024-01-24");
        }
        let mut cfg = JobsConfig::new(layout);
        cfg.worker_server = Some(WorkerServerConfig {
            bind: Some("127.0.0.1:0".parse().unwrap()),
            auth_token: Some("secret".into()),
            heartbeat_interval_secs: 1,
            heartbeat_timeout_secs: 4,
            ..Default::default()
        });
        cfg.qworker_bin = binary();
        cfg.worker.local_enabled = local > 0;
        cfg.worker.compute_threads = Some(2);
        cfg.worker.idle_timeout_secs = 1;
        configure(&mut cfg);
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
        self.finish_with(std::future::ready(())).await
    }
    async fn finish_with(self, drained: impl Future<Output = ()>) {
        self.stop.send_replace(true);
        timeout(Duration::from_secs(8), async {
            self.task.await.unwrap().unwrap();
            drained.await;
        })
        .await
        .unwrap()
    }
    async fn remote(&self, name: &str, threads: usize) -> RemoteWorker {
        self.remote_with_limits(name, threads, None, None).await
    }
    async fn remote_with_limits(
        &self,
        name: &str,
        threads: usize,
        memory_limit_mb: Option<u64>,
        max_combine_slots: Option<usize>,
    ) -> RemoteWorker {
        let root = self.manager.layout().home_dir.join(name);
        let path = root.with_extension("toml");
        let mut worker_cfg = format!("[worker]\ncompute_threads={threads}\n");
        if let Some(mb) = memory_limit_mb {
            worker_cfg.push_str(&format!("memory_limit_mb={mb}\n"));
        }
        if let Some(slots) = max_combine_slots {
            worker_cfg.push_str(&format!("max_combine_slots={slots}\n"));
        }
        qsuite_storage::fs::atomic_write_str(
            &path,
            &format!(
                "[node]\nmaster='{}'\nname='{name}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n{worker_cfg}",
                self.addr,
                root.display()
            ),
        )
        .unwrap();
        let child = RemoteWorker::spawn(&path);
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
                mining_arena_id: 1,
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
    let a = cluster.remote("a", 8).await;
    let b = cluster.remote("b", 2).await;
    let m = &cluster.manager;
    assert_eq!(m.cluster_status().workers.len(), 2);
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
    assert!(m.layout().local_worker_config_path().exists());
    let manifest_id = qsuite_store::DataStore::new(m.layout().market_dir())
        .current_manifest_id()
        .unwrap()
        .unwrap();
    for name in ["a", "b"] {
        let cache = home.join(name);
        assert!(!cache.join("manifest.json").exists());
        let cached_manifest = cache.join("manifests").join(format!("{manifest_id}.json"));
        assert!(cached_manifest.is_file());
        let manifest: qsuite_store::Manifest =
            serde_json::from_slice(&std::fs::read(&cached_manifest).unwrap()).unwrap();
        let sha = &manifest.tables.daily_bar.unwrap().partitions[0].sha256;
        assert!(
            cache
                .join("blobs")
                .join(&sha[..2])
                .join(format!("{sha}.parquet"))
                .exists()
        );
        assert!(
            !cache
                .join(&manifest.tables.index_daily_bar.unwrap().path)
                .exists()
        );
    }
    let workers = m.cluster_status().workers;
    assert!(
        workers.iter().all(|w| w.telemetry.field_cache_blocks > 0),
        "expected field_cache_blocks > 0 on all workers: {:?}",
        workers
            .iter()
            .map(|w| (
                &w.hello.name,
                w.telemetry.report_seq,
                w.telemetry.field_cache_blocks,
                w.telemetry.field_cache_bytes,
                w.telemetry.memory_pressure,
                &w.telemetry.warm_scopes,
            ))
            .collect::<Vec<_>>()
    );
    cluster.finish().await;
    tokio::join!(a.stop(), b.stop());
}

#[tokio::test]
async fn mining_releases_provider_before_waiting_for_compute() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let mut settings = m.store().get_provider("deepseek").unwrap().input;
    settings.max_concurrent_requests = Some(1);
    m.store().update_provider("deepseek", &settings).unwrap();
    let first = cluster.submit();
    let (one, _) = server.request().await;
    let second = cluster.submit();
    wait(|| m.store().get_job(second).unwrap().current_run_id.is_some()).await;
    assert!(
        timeout(Duration::from_millis(100), server.listener.accept())
            .await
            .is_err()
    );
    respond(one, &["to_raw_number(volume)"]).await;
    let (two, _) = server.request().await;
    assert_eq!(m.store().get_job(first).unwrap().total_rounds, 0);
    respond(two, &["ts_ret(low, 2)"]).await;
    assert!(
        timeout(Duration::from_millis(150), server.listener.accept())
            .await
            .is_err()
    );
    for id in [first, second] {
        m.cancel_job(id).unwrap();
        assert_eq!(cluster.terminal(id).await.status, JobStatus::Cancelled);
    }
    cluster.finish().await;
}

#[tokio::test]
async fn running_control_plane_wakes_on_remote_hello() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let id = cluster.submit();
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        cluster.manager.store().get_job(id).unwrap().status,
        JobStatus::Running
    );
    let spot = cluster.remote("spot", 2).await;
    respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    let job = cluster.terminal(id).await;
    assert_eq!(job.total_accepted, 1);
    let (sum, fitness): (f64, f64) = cluster
        .manager
        .db_pool()
        .read()
        .query_row(
            "SELECT j.total_fitness, e.fitness FROM jobs j
         JOIN mining_round_metrics m ON m.job_id=j.task_id
         JOIN mining_attempts a ON a.run_id=m.run_id AND a.round_no=m.round_no
         JOIN factor_evals e ON e.factor_id=a.factor_id
         WHERE j.task_id=?1 AND a.outcome='accepted'",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(sum, fitness);
    assert_eq!(job.status, JobStatus::Completed);
    assert!(!cluster.manager.layout().local_worker_config_path().exists());
    cluster.finish().await;
    spot.stop().await;
}
async fn mock_worker(cluster: &Cluster) -> WebSocket<TcpStream> {
    named_mock_worker(cluster, "spot").await
}
async fn named_mock_worker(cluster: &Cluster, name: &str) -> WebSocket<TcpStream> {
    let mut spot = cluster.connect(QSUITE_BUILD_ID, "secret").await.unwrap();
    let hello = WorkerHello {
        worker_id: name.into(),
        session_id: format!("test-session-{name}"),
        memory_limit_mb: 768,
        capabilities: qsuite_worker_proto::WorkerCapabilities::new(true),
        name: name.into(),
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
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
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
    wait(|| cluster.manager.cluster_status().remote_capacity == 1).await;
    let id = cluster.submit();
    respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    timeout(Duration::from_secs(8), async {
        let mut active = None;
        loop {
            match spot.recv().await.unwrap() {
                WsMessage::Ping(data) => spot.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(bytes) => match MasterToWorker::decode(&bytes).unwrap() {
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
    assert_eq!(cluster.manager.cluster_status().remote_capacity, 0);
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
            local_enabled: Some(true),
            ..Default::default()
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
    wait(|| {
        let cs = cluster.manager.cluster_status();
        cs.local_enabled && cs.remote_capacity == 1
    })
    .await;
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
                            stats: Default::default(),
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
    assert!(
        cluster
            .manager
            .active_workers(id)
            .iter()
            .any(|name| name == "spot")
    );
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
    let path = cluster.manager.layout().local_worker_config_path();
    assert!(qsuite_storage::fs::check_config_permissions(&path).is_none());
    assert!(
        !std::fs::read_to_string(path)
            .unwrap()
            .contains("mock-cli-key")
    );
    cluster
        .manager
        .update_site_settings(UpdateSiteSettingsInput {
            local_enabled: Some(false),
            ..Default::default()
        })
        .unwrap();
    wait(|| cluster.manager.cluster_status().workers.is_empty()).await;
    assert!(!cluster.manager.cluster_status().local_enabled);
    cluster.finish().await
}
#[tokio::test]
async fn hot_update_replaces_local_session_with_new_thread_count() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 2).await;
    let manager = &cluster.manager;
    manager
        .update_site_settings(UpdateSiteSettingsInput {
            idle_timeout_secs: Some(60),
            ..Default::default()
        })
        .unwrap();
    let id = cluster.submit();
    respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    assert_eq!(cluster.terminal(id).await.status, JobStatus::Completed);
    let previous = manager.cluster_status().workers[0].clone();
    assert_eq!(previous.hello.compute_threads, 2);
    manager
        .update_site_settings(UpdateSiteSettingsInput {
            compute_threads: Some(Some(1)),
            ..Default::default()
        })
        .unwrap();
    wait(|| {
        let workers = manager.cluster_status().workers;
        workers.len() == 1
            && workers[0].hello.session_id != previous.hello.session_id
            && workers[0].hello.compute_threads == 1
    })
    .await;
    cluster.finish().await;
}

#[tokio::test]
async fn local_reuse_cancel_idle_and_daemon_drain() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 2).await;
    let manager = cluster.manager.clone();
    manager
        .update_site_settings(UpdateSiteSettingsInput {
            memory_limit_mb: Some(Some(1024)),
            field_cache_mb: Some(Some(256)),
            dedup_panel_cache_mb: Some(Some(256)),
            ..Default::default()
        })
        .unwrap();
    let first = cluster.job(1, None);
    respond(
        server.request().await.0,
        &["to_raw_number(volume)", "-to_raw_number(volume)"],
    )
    .await;
    let (_blocked, _) = server.request().await;
    let worker = &manager.cluster_status().workers[0].hello;
    assert_eq!(worker.memory_limit_mb, 1024);
    let pid = worker.pid;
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
        [(30, 25, 10), (50, 20, 14), (30, 25, 10), (30, 25, 10)]
    );
    cluster.finish().await;
}

use qsuite_factor_service::{
    CurateOptions, CurationRunMode, CurationRunStatus, StudySeedOptions, StudySeedRunStatus,
};
use qsuite_jobs::BackgroundTaskStatus as BgStatus;
async fn poll_background<T>(
    mut check: impl FnMut() -> Option<T>,
) -> Result<T, tokio::time::error::Elapsed> {
    timeout(Duration::from_secs(30), async {
        loop {
            if let Some(result) = check() {
                break result;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

async fn wait_background(
    m: &JobManager,
    id: i64,
    condition: impl Fn(&qsuite_jobs::TaskViewDto) -> bool,
) -> qsuite_jobs::TaskViewDto {
    poll_background(|| {
        let task = m.task_view(id).unwrap();
        assert_ne!(
            task.status,
            qsuite_storage::tasks::TaskStatus::Failed,
            "{task:?}"
        );
        condition(&task).then_some(task)
    })
    .await
    .unwrap()
}
fn waiting(task: &qsuite_jobs::TaskViewDto) -> bool {
    task.status == qsuite_storage::tasks::TaskStatus::Running
        && task.wait_reason.as_deref() == Some("worker")
        && task.stage.as_deref() != Some("等待算力节点接入")
}
fn check_cache(manager: &JobManager, names: [&str; 2]) {
    let home = &manager.layout().home_dir;
    assert!(!manager.layout().local_worker_config_path().exists());
    let manifest_id = qsuite_store::DataStore::new(manager.layout().market_dir())
        .current_manifest_id()
        .unwrap()
        .unwrap();
    for name in names {
        let cache = home.join(name);
        assert!(!cache.join("manifest.json").exists());
        let cached_manifest = cache.join("manifests").join(format!("{manifest_id}.json"));
        assert!(cached_manifest.is_file());
        let manifest: qsuite_store::Manifest =
            serde_json::from_slice(&std::fs::read(&cached_manifest).unwrap()).unwrap();
        let sha = &manifest.tables.daily_bar.unwrap().partitions[0].sha256;
        assert!(
            cache
                .join("blobs")
                .join(&sha[..2])
                .join(format!("{sha}.parquet"))
                .exists()
        );
    }
}

#[tokio::test]
async fn background_zero_slots_drain_while_waiting() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = cluster.manager.clone();
    let id = m
        .trigger_curation_with_batch_size(CurationRunMode::FullRebuild, Some(1), false)
        .await
        .unwrap()
        .task_id;
    wait_background(&m, id, waiting).await;
    cluster.finish().await;
    let task = m.get_curation_task(id).unwrap();
    assert_eq!(task.status, BgStatus::Queued);
    assert_eq!(
        m.task_view(id).unwrap().stage.as_deref(),
        Some("服务重启待自动续跑")
    );
    let store = FactorService::open_pool_default(m.layout().db_path()).unwrap();
    let partial = &store.list_curation_runs(1).unwrap()[0];
    assert_eq!(partial.status, CurationRunStatus::Failed);
    assert_eq!(partial.error_message.as_deref(), Some("drain_requested"));
    assert_eq!(partial.scanned_count, 0);
}

#[tokio::test]
async fn two_workers_run_curation_with_forecast_and_core_accounting() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let manager = &cluster.manager;
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    add_expressions(&store, 62);
    // Seed 2 algebraically equivalent expressions so wave 1 defers 1 colliding
    // `oriented_canonical_hash` item to wave 2, keeping forecast supply > 0 during wave 1.
    store
        .write_tx(|tx| {
            for raw in ["ts_corr(close,volume,3)", "ts_corr(volume,close,3)"] {
                let checked = qsuite_factor::compile_expr(
                    qsuite_core::MarketDomain::CnA,
                    &format!("[steps]\noutput='{raw}'"),
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO factors(market,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES('cn_a','expr',?1,?2,?3,?4,'manual','2025-01-01','2025-01-01')",
                    rusqlite::params![
                        checked.expr_toml,
                        checked.expr_hash,
                        checked.canonical_hash,
                        checked.oriented_canonical_hash,
                    ],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let (a, b) = tokio::join!(cluster.remote("curate-a", 2), cluster.remote("curate-b", 2));
    let id = manager
        .trigger_curation_with_batch_size(CurationRunMode::FullRebuild, Some(1), false)
        .await
        .unwrap()
        .task_id;
    let mut active = std::collections::HashSet::new();
    let mut forecast = false;
    let completed = timeout(Duration::from_secs(30), async {
        loop {
            let demand = manager.scheduler_demand();
            forecast |= demand.forecast_core_secs > 0.0
                && demand.forecast_parallelism > 0
                && demand
                    .work
                    .iter()
                    .any(|w| w.task_id == Some(id) && w.kind == ComputeKind::CurateInspect);
            for worker in manager.cluster_status().workers {
                if worker.active_batches > 0 {
                    active.insert(worker.hello.name);
                }
            }
            let task = manager.get_curation_task(id).unwrap();
            assert_ne!(task.status, BgStatus::Failed, "{task:?}");
            if task.status == BgStatus::Completed {
                break task;
            }
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed.scanned_count, 64);
    assert_eq!(
        active,
        ["curate-a".to_string(), "curate-b".to_string()].into()
    );
    assert!(forecast);
    assert_eq!(manager.scheduler_demand().forecast_parallelism, 0);
    let seconds: f64 = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(seconds > 0.0);
    cluster.finish().await;
    tokio::join!(a.stop(), b.stop());
}

#[tokio::test]
async fn distributed_background_curation_wait_pause_drain_and_resume() {
    use curation::wait_for;
    use qsuite_storage::tasks::TaskStatus;

    const TOTAL: usize = 64;
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = cluster.manager.clone();
    let store = FactorService::open_pool_default(m.layout().db_path()).unwrap();
    add_expressions(&store, TOTAL);
    let id = m
        .trigger_curation_with_batch_size(CurationRunMode::FullRebuild, Some(1), false)
        .await
        .unwrap()
        .task_id;
    let initial = wait_for(&m, id, "initial running worker wait", waiting).await;
    let ver = m.task(id).unwrap().state_version;
    let paused = m.pause(id, ver).unwrap();
    assert!(matches!(
        paused.status,
        TaskStatus::Pausing | TaskStatus::Paused
    ));
    wait_for(&m, id, "paused before resume", |t| {
        t.status == TaskStatus::Paused
    })
    .await;
    let paused_run = &store.list_curation_runs(1).unwrap()[0];
    assert_eq!(paused_run.status, CurationRunStatus::Failed);
    assert_eq!(paused_run.error_message.as_deref(), Some("paused"));
    assert_eq!(paused_run.scanned_count, 0);
    let checkpoint = |id| {
        m.db_pool()
            .read()
            .query_row(
                "SELECT commit_seq FROM task_checkpoints WHERE task_id=?",
                [id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    let before = checkpoint(id);
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Paused);
    let ver = m.task(id).unwrap().state_version;
    assert_eq!(m.resume(id, ver).unwrap().task_id, id);
    let resumed = wait_for(&m, id, "running worker wait after resume", waiting).await;
    assert!(resumed.run_epoch > initial.run_epoch);
    assert!(checkpoint(id) > before);
    let (a, b) = curation::drain(cluster, id, TOTAL).await;
    let drained = m.task_view(id).unwrap();
    assert_eq!(drained.status, TaskStatus::Queued);
    assert_eq!(drained.run_epoch, resumed.run_epoch);
    assert_eq!(drained.stage.as_deref(), Some("服务重启待自动续跑"));
    let drained_done = drained.progress.done as usize;
    assert!((1..TOTAL).contains(&drained_done));
    let partial = &store.list_curation_runs(1).unwrap()[0];
    assert_eq!(partial.status, CurationRunStatus::Failed);
    assert_eq!(partial.error_message.as_deref(), Some("drain_requested"));
    assert_eq!(partial.scanned_count, drained_done);
    tokio::join!(a.stop(), b.stop());
    drop(m);
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let restarted = wait_for(m, id, "running worker wait after restart", waiting).await;
    assert!(restarted.run_epoch > drained.run_epoch);
    assert_eq!(restarted.progress.done as usize, drained_done);
    let (a, b) = tokio::join!(cluster.remote("resume-a", 2), cluster.remote("resume-b", 2));
    let completed = wait_for(m, id, "completed after restart", |t| {
        t.status == TaskStatus::Completed
    })
    .await;
    assert_eq!(
        (
            completed.progress.done as usize,
            completed.progress.total.unwrap() as usize,
        ),
        (TOTAL, TOTAL)
    );
    assert_eq!(store.curation_stats().unwrap().pending_factors, 0);
    assert_eq!(completed.run_epoch, restarted.run_epoch);
    let final_run = &store.list_curation_runs(1).unwrap()[0];
    assert_eq!(final_run.status, CurationRunStatus::Completed);
    assert_eq!(final_run.scanned_count, TOTAL - drained_done);
    check_cache(m, ["resume-a", "resume-b"]);
    let reference = FactorService::open_pool_default(server.dir.path().join("single.db")).unwrap();
    seed_study(&reference, "default");
    add_expressions(&reference, TOTAL);
    let mut data =
        qsuite_data_engine::DataEngine::new(qsuite_store::DataStore::new(m.layout().market_dir()));
    let single = reference
        .curate_factors(
            &mut data,
            None,
            &CurateOptions {
                mode: CurationRunMode::FullRebuild,
                batch_size: Some(4),
                compute_threads: Some(2),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        completed.curation_summary.as_ref().unwrap()["detail"],
        serde_json::to_value(&single.detail).unwrap()
    );
    for n in 1..=TOTAL {
        let get = |s: &FactorService| s.get_factor_curation(&n.to_string()).unwrap().unwrap();
        let actual = get(&store);
        let expected = get(&reference);
        assert_eq!(actual.verdict, expected.verdict, "factor {n}");
        assert_eq!(actual.canonical_factor_id, expected.canonical_factor_id);
        assert_eq!(actual.fp_config_hash, expected.fp_config_hash);
    }
    cluster.finish().await;
    tokio::join!(a.stop(), b.stop());
}

#[tokio::test]
async fn failed_factor_set_retry_inherits_only_matching_committed_waves() {
    use qsuite_factor_service::FactorServiceError;
    use qsuite_storage::tasks::TaskStatus;
    let server = Server::with_stocks(0, 40).await;
    let layout = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
    let store = FactorService::open_pool_default(layout.db_path()).unwrap();
    let study = seed_study(&store, "default");
    store.write_tx(|tx| {
        for id in 1..=258 {
            tx.execute("INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                VALUES(?1,'expr',?2,?3,?3,?3,'manual','d','d')",
                rusqlite::params![id,format!("[steps]\noutput='close * {id}'"),format!("hash{id}")])?;
            tx.execute("INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                VALUES(?,?,'evaluated','manual','d','d')",[study.id,id])?;
        }
        Ok(())
    }).unwrap();
    let mut backend = seed_kernel(&server);
    let mut cases = Vec::new();
    for name in ["match", "changed"] {
        let input = serde_json::from_value(
            serde_json::json!({"name":name,"spec":{"max_abs_rank_corr":0.6}}),
        )
        .unwrap();
        let detail = store
            .create_study_factor_set(Some("default"), &input)
            .unwrap();
        let id = detail.set.build_task_id.unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET status='running',run_epoch=1 WHERE task_id=?",
                    [id],
                )?;
                Ok(())
            })
            .unwrap();
        let result = store.execute_study_factor_set_build_with_backend(
            id,
            &mut backend,
            None,
            &mut |stage, done, _| {
                if stage == "正交去重" && done == 256 {
                    return Err(FactorServiceError::Storage("test failure".into()));
                }
                Ok(())
            },
        );
        assert!(matches!(result,Err(FactorServiceError::Storage(s)) if s=="test failure"));
        let cursor=store.write_tx(|tx| {
            tx.execute("UPDATE tasks SET status='failed' WHERE task_id=?",[id])?;
            if name=="changed" {
                tx.execute("UPDATE task_checkpoints SET cursor_json=json_set(cursor_json,'$.orthogonal.input_digest','stale') WHERE task_id=?",[id])?;
            }
            Ok(tx.query_row("SELECT cursor_json FROM task_checkpoints WHERE task_id=?",[id],|r|r.get::<_,String>(0))?)
        }).unwrap();
        cases.push((name, id, detail.set.id, cursor));
    }
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let worker = cluster.remote("retry-worker", 2).await;
    let mut outputs = Vec::new();
    for (name, source, set_id, cursor) in cases {
        let retry = m.retry(source, "resume").unwrap();
        assert_eq!(retry.source_task_id, Some(source));
        assert_eq!(m.retry(source, "resume").unwrap().task_id, retry.task_id);
        assert!(m.retry(source, "duplicate").is_err());
        wait(|| {
            matches!(
                m.task(retry.task_id).unwrap().status,
                TaskStatus::Completed | TaskStatus::Failed
            )
        })
        .await;
        let state = m.task(retry.task_id).unwrap();
        assert_eq!(state.status, TaskStatus::Completed, "{state:?}");
        assert_eq!(state.progress_done, 258);
        let plan = store.prepare_factor_set_build(retry.task_id).unwrap();
        assert_eq!(plan.commit_seq, if name == "match" { 3 } else { 4 });
        assert!(plan.retry_progress.is_none());
        let saved = plan.progress.unwrap();
        assert_eq!(saved.processed, 258);
        assert_eq!(m.task(source).unwrap().status, TaskStatus::Failed);
        let previous: String = m
            .db_pool()
            .read()
            .query_row(
                "SELECT cursor_json FROM task_checkpoints WHERE task_id=?",
                [source],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(previous, cursor);
        let result = store.get_study_factor_set(Some("default"), set_id).unwrap();
        outputs.push((result.factor_ids, saved.representatives));
    }
    assert_eq!(outputs[0], outputs[1]);
    cluster.finish().await;
    worker.stop().await;
}

#[tokio::test]
async fn factor_set_distributed_exact_matches_single_worker_history_and_fold_counts() {
    use qsuite_storage::tasks::TaskStatus;
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = FactorService::open_pool_default(m.layout().db_path()).unwrap();
    add_expressions(&store, 24);
    seed_study(&store, "orthogonal");
    let (a, b) = tokio::join!(
        cluster.remote("orthogonal-a", 2),
        cluster.remote("orthogonal-b", 2)
    );
    let run = m
        .start_study_seed(
            "orthogonal".into(),
            StudySeedOptions { auto_curate: false },
            true,
        )
        .await
        .unwrap();
    assert_eq!(run.status, StudySeedRunStatus::Completed);
    let input = |name: &str| {
        serde_json::from_value(serde_json::json!({"name":name,"spec":{"max_abs_rank_corr":0.99}}))
            .unwrap()
    };
    let submitted = m
        .create_study_factor_set("orthogonal".into(), input("distributed"))
        .await
        .unwrap();
    let task = submitted.set.build_task_id.unwrap();
    wait(|| {
        matches!(
            m.task(task).unwrap().status,
            TaskStatus::Completed | TaskStatus::Failed
        )
    })
    .await;
    let state = m.task(task).unwrap();
    assert_eq!(state.status, TaskStatus::Completed, "{state:?}");
    assert_eq!(state.progress_total, Some(state.progress_done));
    let actual = store
        .get_study_factor_set(Some("orthogonal"), submitted.set.id)
        .unwrap();
    let samples: i64 = m
        .db_pool()
        .read()
        .query_row(
            "SELECT sample_count FROM compute_cost_stats WHERE compute_kind='ExactDedup'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(samples > 1);
    let saved = store
        .prepare_factor_set_build(task)
        .unwrap()
        .progress
        .unwrap();
    assert_eq!(saved.processed, 24);
    assert!(saved.exact_pairs > 0);
    assert_eq!(m.scheduler_demand().forecast_core_secs, 0.);
    cluster.finish().await;
    tokio::join!(a.stop(), b.stop());
    let reference = store
        .create_study_factor_set(Some("orthogonal"), &input("reference"))
        .unwrap();
    let id = reference.set.build_task_id.unwrap();
    store
        .write_tx(|tx| {
            tx.execute("UPDATE tasks SET status='running' WHERE task_id=?", [id])?;
            Ok(())
        })
        .unwrap();
    let mut data = qsuite_data_engine::DataEngine::new(qsuite_store::DataStore::new(
        server.dir.path().join("market"),
    ));
    let expected = store
        .execute_study_factor_set_build(
            id,
            &mut data,
            Some(&qsuite_eval::ComputePool::new(1)),
            None,
        )
        .unwrap()
        .unwrap();
    assert_eq!(actual.factor_ids, expected.factor_ids);
    assert!(
        actual
            .items
            .iter()
            .map(|item| item.folded_count)
            .eq(expected.items.iter().map(|item| item.folded_count))
    );
}

async fn rolling_server() -> (Server, qsuite_store::DataStore) {
    use qsuite_core::TradingCalendar;
    let server = Server::with_stocks(0, 40).await;
    let market = qsuite_store::DataStore::new(server.dir.path().join("market"));
    // Four extra calendar dates before the bars give 29 - 20 - 1 = 8 windows.
    let mut dates = market.read_trading_calendar().unwrap().dates().to_vec();
    dates.splice(
        1..1,
        (28..=31).map(|d| format!("2023-12-{d}").parse().unwrap()),
    );
    market
        .publish_trading_calendar(&TradingCalendar::new(dates).unwrap())
        .unwrap();
    (server, market)
}

fn rolling_input(store: &FactorService) -> qsuite_factor_service::CreateStudyFactorSetInput {
    // Close and volume pass the gate with identical ranks. The fourth
    // window adds a forced member, so correlation also runs against it.
    add_expressions(store, 3);
    let study = store.resolve_study(Some("default")).unwrap();
    let included = __test_create_in_study(
        store,
        study.id,
        None,
        None,
        "[steps]\noutput='ts_delta(volume, 1)'",
        &[],
    );
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET discovery_end_date =
                     CASE WHEN id = ? THEN '2024-01-18' ELSE '2024-01-01' END",
                [included.id],
            )?;
            Ok(())
        })
        .unwrap();
    serde_json::from_value(serde_json::json!({
        "name": "rolling",
        "spec": {
            "rolling": {"window_bars": 20, "step_bars": 1, "eval_horizon": 1},
            "min_top5_ir": 0.0, "include_ids": [included.id], "max_abs_rank_corr": 0.9
        }
    }))
    .unwrap()
}

#[tokio::test]
async fn rolling_factor_set_restart_preserves_six_windows_while_waiting_for_a_worker() {
    use qsuite_factor_service::FactorServiceError;
    use qsuite_storage::tasks::TaskStatus;
    let (server, _market) = rolling_server().await;
    let layout = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
    let store = FactorService::open_pool_default(layout.db_path()).unwrap();
    seed_study(&store, "default");
    let created = store
        .create_study_factor_set(Some("default"), &rolling_input(&store))
        .unwrap();
    let id = created.set.build_task_id.unwrap();
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='running',run_epoch=1 WHERE task_id=?",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
    let result = store.execute_study_factor_set_build_with_backend(
        id,
        &mut seed_kernel(&server),
        None,
        &mut |_, done, total| {
            assert_eq!(total, 8);
            if done == 6 {
                return Err(FactorServiceError::Interrupted(
                    "interrupted after 6/8".into(),
                ));
            }
            Ok(())
        },
    );
    assert!(matches!(result, Err(FactorServiceError::Interrupted(_))));
    let before = store.prepare_factor_set_build(id).unwrap();
    let prefix = before.rolling_progress.unwrap().completed;
    assert_eq!(prefix.len(), 6);
    assert!(
        store
            .get_study_factor_set(None, created.set.id)
            .unwrap()
            .slices
            .is_empty()
    );
    drop(store);

    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let state = wait_background(m, id, waiting).await;
    assert_eq!((state.progress_done, state.progress_total), (6, Some(8)));
    assert_eq!(state.progress_unit.as_deref(), Some("切片"));
    let worker = cluster.remote("rolling-restart", 2).await;
    let state = wait_background(m, id, |t| {
        assert!(t.progress_done >= 6);
        t.status == TaskStatus::Completed
    })
    .await;
    assert_eq!((state.progress_done, state.progress_total), (8, Some(8)));
    let after = m.factor_service().prepare_factor_set_build(id).unwrap();
    assert!(after.run_epoch > before.run_epoch);
    let completed = after.rolling_progress.unwrap().completed;
    assert_eq!(completed.len(), 8);
    assert_eq!(completed[..6], prefix);
    assert_eq!(
        m.factor_service()
            .get_study_factor_set(None, created.set.id)
            .unwrap()
            .slices
            .len(),
        8
    );
    cluster.finish().await;
    worker.stop().await;
}

fn assert_rolling_evals_match(actual: &FactorService, expected: &FactorService) {
    use rusqlite::{Connection, OpenFlags, types::ValueRef};

    let open = |store: &FactorService| {
        Connection::open_with_flags(store.path(), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    };
    let actual_db = open(actual);
    let expected_db = open(expected);
    let sql = "SELECT * FROM factor_evals ORDER BY factor_id, eval_config_hash";
    let mut actual_stmt = actual_db.prepare(sql).unwrap();
    let mut expected_stmt = expected_db.prepare(sql).unwrap();
    assert!(actual_stmt.column_names().eq(expected_stmt.column_names()));
    let mut actual_rows = actual_stmt.query([]).unwrap();
    let mut expected_rows = expected_stmt.query([]).unwrap();
    let mut count = 0;
    while let Some(expected) = expected_rows.next().unwrap() {
        let actual = actual_rows.next().unwrap().expect("missing factor_eval");
        let factor = expected.get::<_, i64>("factor_id").unwrap();
        let hash = expected.get::<_, String>("eval_config_hash").unwrap();
        for (i, name) in expected.as_ref().column_names().enumerate() {
            if matches!(name, "id" | "evaluated_at") {
                continue;
            }
            let a = actual.get_ref(i).unwrap();
            let b = expected.get_ref(i).unwrap();
            // ValueRef compares Text and Blob as raw bytes, including JSON.
            match (a, b) {
                (ValueRef::Real(x), ValueRef::Real(y)) => {
                    assert_eq!(x.to_bits(), y.to_bits(), "{factor}/{hash}: {name}");
                }
                _ => assert_eq!(a, b, "{factor}/{hash}: {name}"),
            }
        }
        count += 1;
    }
    assert!(actual_rows.next().unwrap().is_none(), "extra factor_eval");
    // Close and volume in all eight windows, plus the forced member in the last five.
    assert!(count >= 2 * 8 + 5, "only {count} factor_evals");
}

#[tokio::test]
async fn rolling_factor_set_distributed_matches_single_worker_and_tracks_slice_progress() {
    use qsuite_storage::tasks::{TaskStatus, TaskStore};

    let (server, market) = rolling_server().await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let (a, b) = tokio::join!(
        cluster.remote("rolling-a", 2),
        cluster.remote("rolling-b", 2)
    );
    let submitted = m
        .create_study_factor_set("default".into(), rolling_input(&store))
        .await
        .unwrap();
    let task = submitted.set.build_task_id.unwrap();
    let state = wait_background(m, task, |t| t.status == TaskStatus::Completed).await;
    assert_eq!((state.progress_done, state.progress_total), (8, Some(8)));
    assert_eq!(state.progress_unit.as_deref(), Some("切片"));
    assert!(state.total_core_secs > 0.0);
    let costs =
        TaskStore::get_compute_cost_stats_in(&m.db_pool().read().transaction().unwrap()).unwrap();
    for (kind, unit) in [("ScreenTop5", "factor"), ("EvalGru.Exact", "comparison")] {
        assert!(
            costs.iter().any(|c| c.compute_kind == kind
                && c.work_unit == unit
                && c.sample_count > 0
                && c.ema_core_secs_per_unit > 0.0),
            "{kind}: {costs:?}"
        );
    }
    let mut actual = store
        .get_study_factor_set(Some("default"), submitted.set.id)
        .unwrap();
    let sizes: Vec<_> = actual.slices.iter().map(|s| s.factor_ids.len()).collect();
    assert_eq!(sizes, [1, 1, 1, 2, 2, 2, 2, 2]);
    assert_eq!(actual.slices[3].replaced_count, 1);
    assert_eq!(actual.slices[3].jaccard_prev, Some(0.5));
    // A calendar request and eight foreground prepares are mandatory. Each
    // non-final window may also prefetch unless resource pressure prevents it.
    let prepare = &state.biz_counters["compute"]["PrepareSeedEval"];
    let retries =
        prepare["failures"].as_u64().unwrap() + prepare["resource_rejections"].as_u64().unwrap();
    let prepared = prepare["attempts"].as_u64().unwrap() - retries;
    assert!((10..=16).contains(&prepared), "{prepare}");
    cluster.finish().await;
    tokio::join!(a.stop(), b.stop());

    // Keep the reference cold so it cannot reuse the distributed screens or reports.
    let reference =
        FactorService::open_pool_default(server.dir.path().join("reference.db")).unwrap();
    seed_study(&reference, "default");
    let set = reference
        .create_study_factor_set(Some("default"), &rolling_input(&reference))
        .unwrap();
    let id = set.set.build_task_id.unwrap();
    reference
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='running',run_epoch=1 WHERE task_id=?",
                [id],
            )?;
            Ok(())
        })
        .unwrap();
    let mut expected = reference
        .execute_study_factor_set_build(
            id,
            &mut qsuite_data_engine::DataEngine::new(market),
            Some(&qsuite_eval::ComputePool::new(1)),
            None,
        )
        .unwrap()
        .unwrap();
    assert_rolling_evals_match(&store, &reference);
    let completed = |db: &FactorService, task_id| {
        db.prepare_factor_set_build(task_id)
            .unwrap()
            .rolling_progress
            .unwrap()
            .completed
    };
    let actual_windows = completed(&store, task);
    let expected_windows = completed(&reference, id);
    assert_eq!(actual_windows.len(), 8);
    assert_eq!(actual_windows, expected_windows);
    for slice in actual.slices.iter_mut().chain(&mut expected.slices) {
        slice.created_at.clear();
    }
    assert_eq!(actual.factor_ids, expected.factor_ids);
    assert_eq!(actual.slices, expected.slices);
    for (window, slice) in actual_windows.iter().zip(&actual.slices) {
        assert_eq!(window.selected, slice.factor_ids);
    }
    assert_eq!(
        serde_json::to_string(&actual.slices).unwrap(),
        serde_json::to_string(&expected.slices).unwrap()
    );
}

#[tokio::test]
async fn distributed_seed_fanout_and_spot_disconnect() {
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = FactorService::open_pool_default(m.layout().db_path()).unwrap();
    const TOTAL: usize = 48;
    add_expressions(&store, TOTAL);
    seed_study(&store, "destination");
    let (a, b) = tokio::join!(cluster.remote("seed-a", 2), cluster.remote("seed-b", 2));
    let run = m
        .start_study_seed(
            "destination".into(),
            StudySeedOptions { auto_curate: false },
            false,
        )
        .await
        .unwrap();
    wait(|| {
        m.cluster_status()
            .workers
            .iter()
            .all(|w| !w.telemetry.warm_scopes.is_empty())
    })
    .await;
    check_cache(m, ["seed-a", "seed-b"]);
    assert!(
        m.cluster_status()
            .workers
            .iter()
            .all(|w| w.active_jobs.is_empty())
    );
    a.stop().await;
    wait(|| {
        matches!(
            store.get_study_seed_run(run.id).unwrap().status,
            StudySeedRunStatus::Completed | StudySeedRunStatus::Failed
        )
    })
    .await;
    let saved = store.get_study_seed_run(run.id).unwrap();
    assert_eq!(saved.status, StudySeedRunStatus::Completed, "{saved:?}");
    assert!(saved.synced_count > 0, "{saved:?}");
    assert_eq!(saved.evaluated_count, TOTAL);
    assert_eq!(saved.consecutive_failures, 0);
    let rows: usize = rusqlite::Connection::open(store.path())
        .unwrap()
        .query_row(
            "SELECT count(*) FROM study_seed_run_items WHERE run_id=?",
            [run.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, TOTAL);
    cluster.finish().await;
    b.stop().await;
}

#[tokio::test]
async fn seed_task_records_worker_wait_reason_until_remote_worker_connects() {
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = FactorService::open_pool_default(m.layout().db_path()).unwrap();
    add_expressions(&store, 12);
    seed_study(&store, "destination");
    let run = m
        .start_study_seed(
            "destination".into(),
            StudySeedOptions { auto_curate: false },
            false,
        )
        .await
        .unwrap();
    wait(|| {
        let task = m.task(run.id).unwrap();
        task.stage.as_deref() == Some("selecting")
            && task.wait_reason.as_deref() == Some("worker")
            && task.wait_started_at.is_some()
    })
    .await;
    let spot = cluster.remote("seed-spot", 2).await;
    wait(|| {
        matches!(
            store.get_study_seed_run(run.id).unwrap().status,
            StudySeedRunStatus::Completed | StudySeedRunStatus::Failed
        )
    })
    .await;
    let task = m.task(run.id).unwrap();
    assert_eq!(
        task.status,
        qsuite_storage::tasks::TaskStatus::Completed,
        "{task:?}"
    );
    assert!(task.wait_reason.is_none(), "{task:?}");
    assert!(task.wait_started_at.is_none(), "{task:?}");
    let wait_events: Vec<Option<String>> = m
        .db_pool()
        .read()
        .prepare("SELECT wait_reason FROM task_events WHERE task_id=? AND event_kind='wait' ORDER BY event_id")
        .unwrap()
        .query_map([run.id], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(wait_events, vec![Some("worker".to_string()), None]);
    cluster.finish().await;
    spot.stop().await;
}

fn seed_kernel(server: &Server) -> ComputeKernel {
    use qsuite_eval::{ComputePool, DedupPanelCache};
    ComputeKernel::new(
        Arc::new(qsuite_data_engine::SharedDataEngine::new(
            qsuite_store::DataStore::new(server.dir.path().join("market")),
        )),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(1024 * 1024)),
    )
}

#[tokio::test]
async fn seed_batches_are_independent_of_thread_capacity() {
    struct ResizingBackend {
        kernel: ComputeKernel,
        sizes: Vec<usize>,
        forecast: Vec<usize>,
    }
    impl KernelBackend for ResizingBackend {
        fn report_supply(&mut self, kind: ComputeKind, units: usize, parallel: usize) {
            assert_eq!(kind, ComputeKind::EvalSeeds);
            assert_eq!(units, parallel);
            self.forecast.push(units);
        }

        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            if let ComputeRequest::EvalSeeds(batch) = &req {
                self.sizes.push(batch.items.len());
            }
            self.kernel.execute_request(req, stop)
        }
    }
    let server = Server::with_stocks(0, 40).await;
    let store = FactorService::open_pool_default(server.dir.path().join("resize.db")).unwrap();
    seed_study(&store, "source");
    add_expressions(&store, 325);
    seed_study(&store, "target");
    let run = store
        .create_study_seed_run(Some("target"), &StudySeedOptions { auto_curate: false })
        .unwrap();
    let mut backend = ResizingBackend {
        kernel: seed_kernel(&server),
        sizes: Vec::new(),
        forecast: Vec::new(),
    };
    store
        .execute_study_seed_run_with_backend(run.id, &mut backend, None)
        .unwrap();
    assert_eq!(backend.sizes, [256, 69]);
    assert_eq!(backend.forecast, vec![325, 0]);
}

#[tokio::test]
async fn cached_sync_requests_only_missing_outputs() {
    use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
    use qsuite_factor_service::StudySeedExecutionOutcome;
    use qsuite_mining::ShardedComputeBackend;
    struct Recording {
        inner: ShardedComputeBackend,
        batches: Vec<EvalSeedBatch>,
        finalized: bool,
    }
    impl KernelBackend for Recording {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match &req {
                ComputeRequest::EvalSeeds(batch) => self.batches.push(batch.clone()),
                ComputeRequest::FinalizeRound(batch) => {
                    self.finalized |= !batch.clear_stash_hashes.is_empty()
                }
                _ => {}
            }
            self.inner.execute_request(req, stop)
        }
    }

    let server = Server::with_stocks(0, 40).await;
    let store = FactorService::open_pool_default(server.dir.path().join("cache.db")).unwrap();
    seed_study(&store, "source");
    add_expressions(&store, 4);
    let mut backend = Recording {
        inner: ShardedComputeBackend::new(vec![
            (1, seed_kernel(&server)),
            (1, seed_kernel(&server)),
        ]),
        batches: Vec::new(),
        finalized: false,
    };

    let mut eval = EvalConfig::new("2024-01-05".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::None);
    let request = EvalCandidatesBatch {
        eval,
        fp: Default::default(),
        quality_gate: QualityGateConfig {
            auto_flip_sign: false,
            ..Default::default()
        },
        warmup_days: 0,
        probe: false,
        extra_fields: vec![],
        items: ["close", "-close"]
            .into_iter()
            .enumerate()
            .map(|(i, expr)| EvalCandidateItem {
                key_id: i + 1,
                candidate_index: i,
                expr_toml: format!("[steps]\noutput='{expr}'"),
                unflipped_toml: None,
            })
            .collect(),
    };
    let ComputeResponse::CandidatesEvaluated(scores) = backend
        .execute_request(
            ComputeRequest::EvalCandidates(request),
            &AtomicBool::new(false),
        )
        .unwrap()
    else {
        panic!()
    };
    for score in scores.items {
        let report = score.evaluation.unwrap().unwrap().report;
        store
            .save_factor_eval(&score.key_id.to_string(), &report)
            .unwrap();
    }
    seed_study(&store, "target");
    let run = store
        .create_study_seed_run(Some("target"), &StudySeedOptions { auto_curate: false })
        .unwrap();
    let StudySeedExecutionOutcome::Completed(done) = store
        .execute_study_seed_run_with_backend(run.id, &mut backend, None)
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(done.eval_cache_hits, 2);
    assert_eq!(done.evaluated_count, 4);
    assert_eq!(backend.batches.len(), 1);
    let batch = &backend.batches[0];
    assert_eq!(batch.items.len(), 4);
    assert_eq!(batch.warmup_days, 5);
    assert_eq!(
        batch
            .items
            .iter()
            .map(|i| (i.factor_id, i.need_eval, i.need_fingerprint))
            .collect::<Vec<_>>(),
        [
            (1, false, true),
            (2, false, true),
            (3, true, true),
            (4, true, true)
        ]
    );
    assert!(!backend.finalized);
    let db = rusqlite::Connection::open(store.path()).unwrap();
    assert!(db.prepare("SELECT 1 FROM study_seed_run_items WHERE run_id=? AND factor_id=1 AND eval_cache_hit AND cached_eval_id IS NOT NULL").unwrap().exists([run.id]).unwrap());
    assert!(db.prepare("SELECT 1 FROM study_seed_run_items WHERE run_id=? AND factor_id=2 AND eval_cache_hit AND cached_eval_id IS NOT NULL").unwrap().exists([run.id]).unwrap());
}

#[tokio::test]
async fn remote_combine_progress_and_holdout_use_cas_without_local_capacity() {
    use qsuite_factor_service::*;
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "combo",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-11".into(),
                    end_date: Some("2024-01-17".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2024-01-18".into(),
                    end_date: None,
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
        })
        .unwrap();
    for expr in ["close", "ts_ret(close, 2)"] {
        __test_create_in_study(
            &store,
            study.id,
            None,
            None,
            &format!("[steps]\noutput = '{expr}'"),
            &[],
        );
    }
    let db = rusqlite::Connection::open(store.path()).unwrap();
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?",
        [study.id],
    )
    .unwrap();
    db.execute_batch(
        "CREATE TABLE streamed(done INTEGER, total INTEGER);
         CREATE TRIGGER track_progress AFTER UPDATE OF progress_done ON tasks
         WHEN NEW.kind='combine' AND NEW.status='running' AND coalesce(NEW.progress_total, 0)>0
         BEGIN INSERT INTO streamed VALUES(NEW.progress_done, NEW.progress_total); END;",
    )
    .unwrap();
    let mut input = CreateStudyCombineRunInput::default();
    input.combine_config.train_window = 4;
    input.combine_config.valid_window = 0;
    input.combine_config.label_horizon = 1;
    input.combine_config.retrain_every = 2;
    input.combine_config.lgbm.num_boost_round = 4;
    input.combine_config.lgbm.min_data_in_leaf = 2;
    let waiting = |id| {
        store
            .get_study_combine_run(id)
            .unwrap()
            .log_text
            .contains("正在等待 qworker")
    };
    let first = m
        .start_study_combine(study.name.clone(), input.clone(), false)
        .await
        .unwrap();
    wait(|| waiting(first.id)).await;
    wait(|| m.scheduler_demand().scalable_core_secs() > 0.).await;
    let cancelled = m
        .cancel_study_combine_run(study.name.clone(), first.id)
        .await
        .unwrap();
    assert!(matches!(
        cancelled.status,
        StudyCombineRunStatus::Running | StudyCombineRunStatus::Cancelled
    ));
    wait(|| {
        store.get_study_combine_run(first.id).unwrap().run.status
            == StudyCombineRunStatus::Cancelled
    })
    .await;
    wait(|| m.scheduler_demand().scalable_core_secs() <= 0.).await;
    let run = m
        .start_study_combine(study.name.clone(), input, false)
        .await
        .unwrap();
    wait(|| waiting(run.id)).await;
    let detail = || store.get_study_combine_run(run.id).unwrap();
    let mut spot = mock_worker(&cluster).await;
    let req_id = timeout(Duration::from_secs(8), async {
        loop {
            match spot.recv().await.unwrap() {
                WsMessage::Ping(data) => spot.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(bytes) => {
                    let MasterToWorker::Request {
                        req_id,
                        payload: ComputeRequest::RunCombine(_),
                        ..
                    } = MasterToWorker::decode(&bytes).unwrap()
                    else {
                        panic!("expected RunCombine")
                    };
                    break req_id;
                }
                _ => panic!("unexpected frame"),
            }
        }
    })
    .await
    .unwrap();
    spot.send(WsMessage::Binary(
        WorkerToMaster::Progress {
            req_id,
            stage: None,
            done: 1,
            total: 99,
            line: "interrupted fold\n".into(),
            fraction: None,
        }
        .encode()
        .unwrap(),
    ))
    .await
    .unwrap();
    wait(|| detail().run.done_folds == 1).await;
    assert_eq!(detail().run.status, StudyCombineRunStatus::Running);
    assert_eq!(detail().run.total_folds, 99);
    drop(spot);
    wait(|| m.cluster_status().workers.is_empty()).await;
    let worker = cluster.remote("training", 4).await;
    wait(|| {
        !matches!(
            detail().run.status,
            StudyCombineRunStatus::Queued | StudyCombineRunStatus::Running
        )
    })
    .await;
    let StudyCombineRunDetail { run, log_text, .. } = detail();
    assert_eq!(run.status, StudyCombineRunStatus::Completed, "{log_text}");
    let combine_task_view = m.task_view(run.id).unwrap();
    assert_eq!(
        combine_task_view.status,
        qsuite_storage::tasks::TaskStatus::Completed
    );
    assert_eq!(combine_task_view.stage.as_deref(), Some("归档"));
    assert_eq!(combine_task_view.progress.done, run.total_folds as i64);
    assert_eq!(
        combine_task_view.progress.total,
        Some(run.total_folds as i64)
    );
    assert_eq!(combine_task_view.progress.unit.as_deref(), Some("折"));
    let combine_events = m
        .task_event_page_for(&qsuite_jobs::TaskActor::Admin, run.id, &Default::default())
        .unwrap();
    let combine_stages: Vec<_> = combine_events
        .items
        .iter()
        .filter(|e| e.event_kind == "stage")
        .filter_map(|e| e.stage.as_deref())
        .collect();
    for expected in ["样本准备", "训练", "评估", "归档"] {
        assert!(
            combine_stages.contains(&expected),
            "missing combine stage {expected} in {combine_stages:?}"
        );
    }
    assert!(run.done_folds > 1);
    assert_eq!(run.total_folds, run.done_folds);
    // The two input columns only need two feature threads. Once the window
    // is ready the remote worker can use all four slots for concurrent folds.
    assert!(
        log_text.contains("正在使用 2 线程并行计算 2 项入模特征"),
        "{log_text}"
    );
    assert!(
        log_text.contains(&format!("初始并发 {} 折", run.total_folds.min(4))),
        "{log_text}"
    );
    assert!(log_text.contains("Fold 1/"));
    assert_eq!(log_text.matches("正在等待 qworker").count(), 1);
    // One disconnected worker, then a real qworker. The durable totals must
    // include both attempts, and the measured peak comes from the successful
    // worker rather than the admission estimate.
    let (attempts, failures, bytes, peak, worker_ms, round_trip_ms): (
        u64,
        u64,
        u64,
        u64,
        u64,
        u64,
    ) = db
        .query_row(
            "SELECT json_extract(biz_counters_json, '$.compute.RunCombine.attempts'),
                    json_extract(biz_counters_json, '$.compute.RunCombine.failures'),
                    json_extract(biz_counters_json, '$.compute.RunCombine.request_bytes'),
                    json_extract(biz_counters_json, '$.compute.RunCombine.peak_reserved_bytes'),
                    json_extract(stage_durations_json, '$.compute.RunCombine.worker_elapsed_ms'),
                    json_extract(stage_durations_json, '$.compute.RunCombine.round_trip_ms')
               FROM task_stats WHERE task_id=?",
            [run.id],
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
    assert_eq!((attempts, failures), (2, 1));
    assert!(bytes > 0 && peak > 0);
    assert!(round_trip_ms >= worker_ms);
    let streamed: Vec<usize> = db
        .prepare("SELECT done FROM streamed WHERE total=? ORDER BY rowid")
        .unwrap()
        .query_map([run.total_folds], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        streamed,
        [0, 0]
            .into_iter()
            .chain(1..=run.total_folds)
            .collect::<Vec<_>>()
    );
    let id = run.result_factor_id.unwrap().to_string();
    let retry = m.retry(run.id, "retry-archived-combination");
    assert!(matches!(
        retry,
        Err(qsuite_jobs::JobsError::Conflict(message))
            if message.contains(&format!("model #{id}"))
    ));
    assert_eq!(detail().run.result_factor_id, run.result_factor_id);
    let factor = || {
        store
            .get_factor_detail_in_study(Some(study.id), &id)
            .unwrap()
    };
    let spec = factor().lgbm_spec.unwrap();
    let blob =
        qsuite_storage::blobs::read_blob(&m.layout().blobs_dir(), &spec.model_blob_sha256).unwrap();
    assert_eq!(
        qsuite_factor_types::combine::decode_fold_models_blob(&blob)
            .unwrap()
            .len(),
        run.total_folds
    );
    store
        .update_factor_status_in_study(
            study.id,
            UpdateStatusInput {
                target: &id,
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();
    worker.stop().await;
    wait(|| m.cluster_status().workers.is_empty()).await;
    assert_eq!(m.advance_study(&study.name).unwrap().current_segment_seq, 2);
    wait(|| m.scheduler_demand().scalable_core_secs() > 0.).await;
    assert_eq!(factor().segment_history.len(), 1);
    let eval = cluster.remote("holdout", 2).await;
    wait(|| factor().segment_history.len() == 2 && m.scheduler_demand().scalable_core_secs() <= 0.)
        .await;
    check_cache(m, ["training", "holdout"]);
    cluster.finish().await;
    eval.stop().await;
}

#[tokio::test]
async fn post_advance_lgbm_eval_recovers_after_daemon_restart_without_workers() {
    use qsuite_factor_service::*;
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "combo_restart",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-11".into(),
                    end_date: Some("2024-01-17".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2024-01-18".into(),
                    end_date: None,
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
        })
        .unwrap();
    for expr in ["close", "ts_ret(close, 2)"] {
        __test_create_in_study(
            &store,
            study.id,
            None,
            None,
            &format!("[steps]\noutput = '{expr}'"),
            &[],
        );
    }
    rusqlite::Connection::open(store.path())
        .unwrap()
        .execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();

    let worker = cluster.remote("training", 2).await;
    wait(|| m.cluster_status().workers.len() == 1).await;

    let mut model_ids = Vec::new();
    for (name, rounds) in [("lgbm_a", 4), ("lgbm_b", 5)] {
        let mut input = CreateStudyCombineRunInput {
            target_name: Some(name.into()),
            ..Default::default()
        };
        input.combine_config.train_window = 4;
        input.combine_config.valid_window = 0;
        input.combine_config.label_horizon = 1;
        input.combine_config.retrain_every = 2;
        input.combine_config.lgbm.num_boost_round = rounds;
        input.combine_config.lgbm.min_data_in_leaf = 2;
        let run = m
            .start_study_combine(study.name.clone(), input, true)
            .await
            .unwrap();
        assert_eq!(run.status, StudyCombineRunStatus::Completed);
        let fid = run.result_factor_id.unwrap().to_string();
        store
            .update_factor_status_in_study(
                study.id,
                UpdateStatusInput {
                    target: &fid,
                    new_status: FactorStatus::Accepted,
                    status_note: None,
                    name: None,
                    description: None,
                },
            )
            .unwrap();
        model_ids.push(fid);
    }

    worker.stop().await;
    wait(|| m.cluster_status().workers.is_empty()).await;
    assert_eq!(m.advance_study(&study.name).unwrap().current_segment_seq, 2);
    wait(|| m.scheduler_demand().scalable_core_secs() > 0.).await;
    for fid in &model_ids {
        assert_eq!(
            store
                .get_factor_detail_in_study(Some(study.id), fid)
                .unwrap()
                .segment_history
                .len(),
            1
        );
    }

    cluster.finish().await;

    let restarted = Cluster::start(&server, 0).await;
    let rm = &restarted.manager;
    let rstore = rm.factor_service();
    wait(|| rm.scheduler_demand().scalable_core_secs() > 0.).await;

    let holdout_worker = restarted.remote("holdout_recovered", 2).await;
    wait(|| {
        model_ids.iter().all(|fid| {
            rstore
                .get_factor_detail_in_study(Some(study.id), fid)
                .unwrap()
                .segment_history
                .len()
                == 2
        }) && rm.scheduler_demand().scalable_core_secs() <= 0.
    })
    .await;
    holdout_worker.stop().await;
    restarted.finish().await;
}

#[tokio::test]
async fn worker_ids_and_metrics_persist_per_node_across_daemon_restarts() {
    use chrono::Timelike as _;
    use std::collections::BTreeMap;

    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;

    let node_a = cluster.remote("node-a", 2).await;
    wait(|| m.cluster_status().workers.len() == 1).await;
    let id_a = m.cluster_status().workers[0].worker_id;
    assert_eq!(id_a, 1);

    // Anchor sample timestamps relative to Utc::now() (within the 1d/7d retention window)
    // so the background monitor's wall-clock cleanup never purges t0's 1h rollup bucket.
    let base_hour = chrono::Utc::now() - chrono::Duration::hours(3);
    let t0 = base_hour
        .date_naive()
        .and_hms_opt(base_hour.hour(), 26, 30)
        .unwrap()
        .and_utc();
    m.sample_worker_metrics_at(t0).unwrap();
    let q_1m = BTreeMap::from([("granularity".to_string(), "1m".to_string())]);
    let series_a = m.metric_series(&id_a.to_string(), &q_1m).unwrap();
    assert_eq!(series_a.items.len(), 1);

    node_a.stop().await;
    wait(|| m.cluster_status().workers.is_empty()).await;
    cluster.finish().await;

    let restarted = Cluster::start(&server, 0).await;
    let rm = &restarted.manager;
    let node_b = restarted.remote("node-b", 1).await;
    wait(|| rm.cluster_status().workers.len() == 1).await;
    let id_b = rm.cluster_status().workers[0].worker_id;
    assert_ne!(id_b, id_a);
    assert_eq!(id_b, 2);

    let before_b_sample = rm.metric_series(&id_b.to_string(), &q_1m).unwrap();
    assert_eq!(before_b_sample.items.len(), 0);

    let t1 = t0 + chrono::Duration::minutes(35);
    let expected_b_bucket = t1.format("%Y-%m-%dT%H:%M:00Z").to_string();
    rm.sample_worker_metrics_at(t1).unwrap();
    let q_1h = BTreeMap::from([("granularity".to_string(), "1h".to_string())]);
    let series_b_1m = rm.metric_series(&id_b.to_string(), &q_1m).unwrap();
    assert_eq!(series_b_1m.items.len(), 1);
    assert_eq!(series_b_1m.items[0].bucket_utc, expected_b_bucket);
    let series_b_1h = rm.metric_series(&id_b.to_string(), &q_1h).unwrap();
    assert_eq!(series_b_1h.items.len(), 0);
    let series_a_1h = rm.metric_series(&id_a.to_string(), &q_1h).unwrap();
    assert_eq!(series_a_1h.items.len(), 1);

    node_b.stop().await;
    wait(|| rm.cluster_status().workers.is_empty()).await;

    let node_a_rejoined = restarted.remote("node-a", 2).await;
    wait(|| rm.cluster_status().workers.len() == 1).await;
    assert_eq!(rm.cluster_status().workers[0].worker_id, id_a);
    node_a_rejoined.stop().await;
    restarted.finish().await;
}

#[tokio::test]
async fn seed_stream_commits_prefix_while_second_worker_is_busy() {
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let m = &cluster.manager;
    let store = FactorService::open_pool_default(m.layout().db_path()).unwrap();
    let db = rusqlite::Connection::open(store.path()).unwrap();
    add_expressions(&store, 325);
    seed_study(&store, "stream");
    let mut workers = [
        named_mock_worker(&cluster, "first").await,
        named_mock_worker(&cluster, "second").await,
    ];
    wait(|| m.cluster_status().workers.len() == 2).await;
    let run = m
        .start_study_seed(
            "stream".into(),
            StudySeedOptions { auto_curate: false },
            false,
        )
        .await
        .unwrap();
    let kernel = seed_kernel(&server);
    let mut head = None;
    let mut held = None;
    let mut saw_refill = false;
    let [first, second] = &mut workers;
    timeout(Duration::from_secs(15), async {
        loop {
            let (idx, msg) = tokio::select! {
                m=first.recv()=>(0,m.unwrap()),
                m=second.recv()=>(1,m.unwrap()),
            };
            let socket = if idx == 0 { &mut *first } else { &mut *second };
            match msg {
                WsMessage::Ping(data) => socket.send(WsMessage::Pong(data)).await.unwrap(),
                WsMessage::Binary(bytes) => {
                    let MasterToWorker::Request {
                        req_id, payload, ..
                    } = MasterToWorker::decode(&bytes).unwrap()
                    else {
                        continue;
                    };
                    if let ComputeRequest::EvalSeeds(b) = &payload {
                        if b.items[0].factor_id == 1 {
                            head = Some(idx);
                        } else if held.is_none() && head != Some(idx) {
                            held = Some((idx, req_id, payload));
                            continue;
                        } else if head == Some(idx) {
                            saw_refill = true;
                        }
                    }
                    let result = kernel.execute(payload, &AtomicBool::new(false)).unwrap();
                    socket
                        .send(WsMessage::Binary(
                            WorkerToMaster::Response {
                                req_id,
                                result: Ok(result),
                                telemetry: Default::default(),
                                stats: Default::default(),
                            }
                            .encode()
                            .unwrap(),
                        ))
                        .await
                        .unwrap();
                    if saw_refill && held.is_some() {
                        break;
                    }
                }
                _ => panic!(),
            }
        }
    })
    .await
    .unwrap();
    let (idx, req_id, payload) = held.unwrap();
    assert_ne!(Some(idx), head);
    wait(|| {
        let rows: usize = db
            .query_row(
                "SELECT count(*) FROM study_seed_run_items WHERE run_id=?",
                [run.id],
                |r| r.get(0),
            )
            .unwrap();
        (1..325).contains(&rows)
    })
    .await;
    let result = kernel.execute(payload, &AtomicBool::new(false)).unwrap();
    workers[idx]
        .send(WsMessage::Binary(
            WorkerToMaster::Response {
                req_id,
                result: Ok(result),
                telemetry: Default::default(),
                stats: Default::default(),
            }
            .encode()
            .unwrap(),
        ))
        .await
        .unwrap();
    drop(workers);
    let finisher = cluster.remote("finisher", 2).await;
    wait(|| store.get_study_seed_run(run.id).unwrap().status == StudySeedRunStatus::Completed)
        .await;
    assert_eq!(
        store.get_study_seed_run(run.id).unwrap().evaluated_count,
        325
    );
    cluster.finish().await;
    finisher.stop().await;
}

#[tokio::test]
async fn auto_flip_sign_negative_rank_ic_completes_over_worker_cluster() {
    let server = Server::new(0).await;
    let cluster = Cluster::start(&server, 1).await;
    let id = cluster
        .manager
        .submit_mining_job(SubmitMiningJobRequest {
            mining_arena_id: 1,
            title: None,
            model_id: 1,
            config_toml: Some(
                CONFIG
                    .replace("[eval]", "[eval]\nend_date = ''")
                    .replace("auto_flip_sign = false", "auto_flip_sign = true")
                    .replace("max_rounds = 2", "max_rounds = 1")
                    .replace("reasoning_effort = \"medium\"", ""),
            ),
            config_path: None,
            extra_prompt: None,
            cost_policy: CostPolicy {
                max_cost_per_factor: None,
                window_secs: 3600,
                max_total_cost: Some(Decimal::ONE),
                max_total_output_tokens: None,
            },
        })
        .unwrap()
        .id;
    respond(server.request().await.0, &["-to_raw_number(volume)"]).await;
    let job = cluster.terminal(id).await;
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(
        (
            job.total_rounds,
            job.total_accepted,
            job.consecutive_failures
        ),
        (1, 1, 0)
    );
    cluster.finish().await;
}

#[tokio::test]
async fn tight_memory_worker_queues_concurrent_backtests_bit_exact() {
    use qsuite_factor_service::*;
    // Offline distributed_cluster.rs has no compiled strategy cdylib fixture, so this
    // exercises 8 concurrent RunCombine tasks through the full JobManager + WorkerCluster
    // + real 512 MiB / 1-slot qworker admission path and checks bit-exact parity.
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let worker = cluster
        .remote_with_limits("tight512", 2, Some(512), Some(1))
        .await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let db = rusqlite::Connection::open(store.path()).unwrap();

    let make_study = |name: &str| {
        let study = store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name,
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "market",
                exec_price: "open",
                ignore_discovery_watermark: false,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: false,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-11".into(),
                    end_date: Some("2024-01-17".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
            })
            .unwrap();
        for expr in ["close", "ts_ret(close, 2)"] {
            __test_create_in_study(
                &store,
                study.id,
                None,
                None,
                &format!("[steps]\noutput = '{expr}'"),
                &[],
            );
        }
        db.execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
        study
    };

    let mut input = CreateStudyCombineRunInput::default();
    input.combine_config.train_window = 4;
    input.combine_config.valid_window = 0;
    input.combine_config.label_horizon = 1;
    input.combine_config.retrain_every = 2;
    input.combine_config.lgbm.num_boost_round = 4;
    input.combine_config.lgbm.min_data_in_leaf = 2;

    let metrics = |run_id: i64| -> (usize, usize, Vec<Option<u64>>) {
        let detail = store.get_study_combine_run(run_id).unwrap();
        assert_eq!(
            detail.run.status,
            StudyCombineRunStatus::Completed,
            "{}",
            detail.log_text
        );
        assert!(
            !detail.log_text.contains("InsufficientMemory"),
            "unexpected InsufficientMemory: {}",
            detail.log_text
        );
        let fid = detail.run.result_factor_id.expect("result factor id");
        let row = db
            .query_row(
                "SELECT ic_mean, rank_ic_mean, rank_ic_ir, excess_pnl, total_excess_return, ann_excess_return, ann_raw_return
                 FROM factor_evals WHERE factor_id=? LIMIT 1",
                [fid],
                |r| {
                    Ok(vec![
                        r.get::<_, Option<f64>>(0)?.map(f64::to_bits),
                        r.get::<_, Option<f64>>(1)?.map(f64::to_bits),
                        r.get::<_, Option<f64>>(2)?.map(f64::to_bits),
                        Some(r.get::<_, f64>(3)?.to_bits()),
                        Some(r.get::<_, f64>(4)?.to_bits()),
                        Some(r.get::<_, f64>(5)?.to_bits()),
                        Some(r.get::<_, f64>(6)?.to_bits()),
                    ])
                },
            )
            .unwrap();
        (detail.run.done_folds, detail.run.total_folds, row)
    };

    // Serial baseline.
    let base_study = make_study("serial-base");
    let base_run = m
        .start_study_combine(base_study.name.clone(), input.clone(), false)
        .await
        .unwrap();
    timeout(
        Duration::from_secs(30),
        wait(|| {
            !matches!(
                store.get_study_combine_run(base_run.id).unwrap().run.status,
                StudyCombineRunStatus::Queued | StudyCombineRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    let expected = metrics(base_run.id);

    // 8 concurrent runs queued through the single 512 MiB / 1-slot qworker.
    let mut ids = Vec::new();
    for i in 0..8 {
        let s = make_study(&format!("conc-{i}"));
        let r = m
            .start_study_combine(s.name.clone(), input.clone(), false)
            .await
            .unwrap();
        ids.push(r.id);
    }
    timeout(
        Duration::from_secs(90),
        wait(|| {
            ids.iter().all(|&id| {
                !matches!(
                    store.get_study_combine_run(id).unwrap().run.status,
                    StudyCombineRunStatus::Queued | StudyCombineRunStatus::Running
                )
            })
        }),
    )
    .await
    .unwrap();
    for id in ids {
        assert_eq!(
            metrics(id),
            expected,
            "combine run {id} diverged from serial baseline"
        );
    }
    wait(|| {
        let workers = m.cluster_status().workers;
        workers.len() == 1
            && workers[0].telemetry.memory_reserved_mb == 0
            && workers[0].telemetry.combine_slots_used == 0
    })
    .await;
    worker.stop().await;
    cluster.finish().await;
}

#[tokio::test]
async fn sharded_combine_across_two_workers_matches_single_worker_bit_for_bit() {
    use qsuite_factor_service::*;
    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let w1 = cluster.remote("shard-a", 4).await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let db = rusqlite::Connection::open(store.path()).unwrap();

    let make_study = |name: &str| {
        let study = store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name,
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "market",
                exec_price: "open",
                ignore_discovery_watermark: false,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: false,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-12".into(),
                    end_date: Some("2024-01-24".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
            })
            .unwrap();
        for expr in ["close", "ts_ret(close, 2)"] {
            __test_create_in_study(
                &store,
                study.id,
                None,
                None,
                &format!("[steps]\noutput = '{expr}'"),
                &[],
            );
        }
        db.execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
        study
    };

    let mut input = CreateStudyCombineRunInput::default();
    input.combine_config.train_window = 4;
    input.combine_config.valid_window = 0;
    input.combine_config.label_horizon = 1;
    input.combine_config.retrain_every = 1;
    input.combine_config.ensemble_seeds = Some(vec![42, 1024]);
    input.combine_config.signal_ema_halflife = Some(2.0);
    input.combine_config.lgbm.num_boost_round = 4;
    input.combine_config.lgbm.min_data_in_leaf = 2;
    input.combine_config.lgbm.num_threads = 1;

    let metrics = |run_id: i64| -> (usize, usize, String, Vec<Option<u64>>) {
        let detail = store.get_study_combine_run(run_id).unwrap();
        assert_eq!(
            detail.run.status,
            StudyCombineRunStatus::Completed,
            "{}",
            detail.log_text
        );
        let fid = detail.run.result_factor_id.expect("result factor id");
        let (combo_hash, row) = db
            .query_row(
                "SELECT f.expr_hash, e.ic_mean, e.rank_ic_mean, e.rank_ic_ir, e.excess_pnl, e.total_excess_return, e.ann_excess_return, e.ann_raw_return
                 FROM factors f JOIN factor_evals e ON e.factor_id = f.id WHERE f.id=? LIMIT 1",
                [fid],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        vec![
                            r.get::<_, Option<f64>>(1)?.map(f64::to_bits),
                            r.get::<_, Option<f64>>(2)?.map(f64::to_bits),
                            r.get::<_, Option<f64>>(3)?.map(f64::to_bits),
                            Some(r.get::<_, f64>(4)?.to_bits()),
                            Some(r.get::<_, f64>(5)?.to_bits()),
                            Some(r.get::<_, f64>(6)?.to_bits()),
                            Some(r.get::<_, f64>(7)?.to_bits()),
                        ],
                    ))
                },
            )
            .unwrap();
        (
            detail.run.done_folds,
            detail.run.total_folds,
            combo_hash,
            row,
        )
    };

    // Single-worker baseline (sharded across 1 worker).
    let s1 = make_study("single-worker-sharded");
    let r1 = m
        .start_study_combine(s1.name.clone(), input.clone(), false)
        .await
        .unwrap();
    timeout(
        Duration::from_secs(60),
        wait(|| {
            !matches!(
                store.get_study_combine_run(r1.id).unwrap().run.status,
                StudyCombineRunStatus::Queued | StudyCombineRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    let d1 = store.get_study_combine_run(r1.id).unwrap();
    assert!(
        d1.log_text.contains("折分片并发派发"),
        "expected sharded dispatch log, got: {}",
        d1.log_text
    );
    let baseline = metrics(r1.id);
    assert_eq!(baseline.0, baseline.1);
    assert!(baseline.1 >= 8);

    // Two-worker sharded execution.
    let w2 = cluster.remote("shard-b", 4).await;
    wait(|| m.cluster_status().workers.len() == 2).await;
    let s2 = make_study("two-worker-sharded");
    let r2 = m
        .start_study_combine(s2.name.clone(), input, false)
        .await
        .unwrap();
    timeout(
        Duration::from_secs(60),
        wait(|| {
            !matches!(
                store.get_study_combine_run(r2.id).unwrap().run.status,
                StudyCombineRunStatus::Queued | StudyCombineRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    let two_worker = metrics(r2.id);
    assert_eq!(two_worker, baseline);
    wait(|| {
        let workers = m.cluster_status().workers;
        workers.len() == 2
            && workers
                .iter()
                .all(|w| w.telemetry.memory_reserved_mb == 0 && w.telemetry.combine_slots_used == 0)
    })
    .await;
    tokio::join!(w1.stop(), w2.stop());
    cluster.finish().await;
}

#[tokio::test]
async fn sharded_gru_across_two_workers_matches_single_worker_bit_for_bit() {
    use qsuite_factor_service::*;
    use qsuite_factor_types::gru::{
        BuiltinFeatureSet, DevicePreference, FeaturePreprocess, GruHyperParams, GruLoss,
        GruTrainConfig, LabelMode, WindowMode,
    };

    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let w1 = cluster.remote("gru-shard-a", 4).await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let db = rusqlite::Connection::open(store.path()).unwrap();

    let make_study = |name: &str| -> (StudyRecord, i64) {
        let study = store
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name,
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "market",
                exec_price: "open",
                ignore_discovery_watermark: false,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: false,
                segments: &[StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-12".into(),
                    end_date: Some("2024-01-24".into()),
                }],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorCombine,
                        segment_seq: 1,
                    },
                ],
            })
            .unwrap();
        let created = __test_create_in_study(
            &store,
            study.id,
            None,
            None,
            "[steps]\noutput = 'close'",
            &[],
        );
        db.execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
        let fs_input: CreateStudyFactorSetInput = serde_json::from_value(serde_json::json!({
            "name": "gru-extra",
            "factor_ids": [created.id],
        }))
        .unwrap();
        let fs = store
            .create_study_factor_set(Some(&study.id.to_string()), &fs_input)
            .unwrap();
        (study, fs.set.id)
    };

    let train_cfg = GruTrainConfig {
        feature_neutralize: None,
        scope_universe: None,
        window_mode: WindowMode::Rolling,
        train_window: 3,
        valid_window: 0,
        retrain_every: 1,
        embargo_days: None,
        label_horizon: 1,
        label_mode: LabelMode::CsRank,
        preprocess: FeaturePreprocess::CsZscore,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 2,
        min_valid_steps_ratio: 0.5,
        sample_filter: None,
        rank_within_filtered: None,
        predict_scope: Default::default(),
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            layer_norm: true,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 2,
            early_stopping_patience: 2,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
    };

    let make_input = |fs_id: i64| -> qsuite_jobs::StartGruRun {
        serde_json::from_value(serde_json::json!({
            "mode": "train",
            "train_config": train_cfg,
            "factor_set_id": fs_id,
            "device": "cpu",
            "name": "gru_sharded_test",
        }))
        .unwrap()
    };

    let metrics = |run_id: i64| -> (String, Vec<Option<u64>>) {
        let run = store.get_gru_mining_run(run_id).unwrap();
        assert_eq!(
            run.status,
            GruMiningRunStatus::Completed,
            "{:?}",
            run.error_message
        );
        let attempts = store.list_gru_mining_attempts(run_id).unwrap();
        assert_eq!(attempts.len(), 1);
        let fid = attempts[0].factor_id.expect("gru factor id");
        let (model_sha, folds_json, row) = db
            .query_row(
                "SELECT g.model_blob_sha256, g.folds_json, e.ic_mean, e.rank_ic_mean, e.rank_ic_ir, e.excess_pnl, e.total_excess_return, e.ann_excess_return, e.ann_raw_return
                 FROM factor_gru_specs g JOIN factor_evals e ON e.factor_id = g.factor_id WHERE g.factor_id=? LIMIT 1",
                [fid],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        vec![
                            r.get::<_, Option<f64>>(2)?.map(f64::to_bits),
                            r.get::<_, Option<f64>>(3)?.map(f64::to_bits),
                            r.get::<_, Option<f64>>(4)?.map(f64::to_bits),
                            Some(r.get::<_, f64>(5)?.to_bits()),
                            Some(r.get::<_, f64>(6)?.to_bits()),
                            Some(r.get::<_, f64>(7)?.to_bits()),
                            Some(r.get::<_, f64>(8)?.to_bits()),
                        ],
                    ))
                },
            )
            .unwrap();
        let folds_val: serde_json::Value = serde_json::from_str(&folds_json).unwrap();
        let fold_count = folds_val.as_array().map_or(0, Vec::len);
        assert!(
            fold_count >= 8,
            "expected >= 8 folds to trigger GRU sharding, got {fold_count}: {folds_json}"
        );
        (model_sha, row)
    };

    let (s1, fs1) = make_study("gru-single-worker-sharded");
    let r1 = m
        .start_study_gru_combine(s1.name.clone(), make_input(fs1))
        .await
        .unwrap();
    timeout(
        Duration::from_secs(90),
        wait(|| {
            !matches!(
                store.get_gru_mining_run(r1.id).unwrap().status,
                GruMiningRunStatus::Queued | GruMiningRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    let baseline = metrics(r1.id);

    let w2 = cluster.remote("gru-shard-b", 4).await;
    wait(|| m.cluster_status().workers.len() == 2).await;
    let (s2, fs2) = make_study("gru-two-worker-sharded");
    let r2 = m
        .start_study_gru_combine(s2.name.clone(), make_input(fs2))
        .await
        .unwrap();
    timeout(
        Duration::from_secs(90),
        wait(|| {
            !matches!(
                store.get_gru_mining_run(r2.id).unwrap().status,
                GruMiningRunStatus::Queued | GruMiningRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    let two_worker = metrics(r2.id);
    assert_eq!(two_worker, baseline);
    wait(|| {
        let workers = m.cluster_status().workers;
        workers.len() == 2 && workers.iter().all(|w| w.telemetry.memory_reserved_mb == 0)
    })
    .await;
    tokio::join!(w1.stop(), w2.stop());
    cluster.finish().await;
}

#[tokio::test]
async fn sharded_gru_and_combine_validate_checkpoints_across_restart() {
    use qsuite_factor_service::*;
    use qsuite_factor_types::gru::{
        BuiltinFeatureSet, DevicePreference, FeaturePreprocess, GruHyperParams, GruLoss,
        GruTrainConfig, LabelMode, WindowMode,
    };
    use qsuite_storage::tasks::TaskStore;

    let server = Server::with_stocks(0, 40).await;
    let cluster = Cluster::start(&server, 0).await;
    let w1 = cluster.remote("ckpt-w1", 4).await;
    let m = &cluster.manager;
    let store = m.factor_service();
    let db = rusqlite::Connection::open(store.path()).unwrap();

    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "ckpt-restart-study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-12".into(),
                end_date: Some("2024-01-24".into()),
            }],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
        })
        .unwrap();
    let mut fids = Vec::new();
    for expr in ["close", "ts_ret(close, 2)"] {
        let created = __test_create_in_study(
            &store,
            study.id,
            None,
            None,
            &format!("[steps]\noutput = '{expr}'"),
            &[],
        );
        fids.push(created.id);
    }
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?",
        [study.id],
    )
    .unwrap();
    let fs_input: CreateStudyFactorSetInput = serde_json::from_value(serde_json::json!({
        "name": "ckpt-fs",
        "factor_ids": [fids[0]],
    }))
    .unwrap();
    let fs = store
        .create_study_factor_set(Some(&study.id.to_string()), &fs_input)
        .unwrap();

    let train_cfg = GruTrainConfig {
        feature_neutralize: None,
        scope_universe: None,
        window_mode: WindowMode::Rolling,
        train_window: 3,
        valid_window: 0,
        retrain_every: 1,
        embargo_days: None,
        label_horizon: 1,
        label_mode: LabelMode::CsRank,
        preprocess: FeaturePreprocess::CsZscore,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 2,
        min_valid_steps_ratio: 0.5,
        sample_filter: None,
        rank_within_filtered: None,
        predict_scope: Default::default(),
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            layer_norm: true,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 2,
            early_stopping_patience: 2,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
    };
    let gru_input: qsuite_jobs::StartGruRun = serde_json::from_value(serde_json::json!({
        "mode": "train",
        "train_config": train_cfg,
        "factor_set_id": fs.set.id,
        "device": "cpu",
        "name": "gru_ckpt_cluster",
    }))
    .unwrap();
    let gru_run = m
        .start_study_gru_combine(study.name.clone(), gru_input)
        .await
        .unwrap();
    timeout(
        Duration::from_secs(90),
        wait(|| {
            !matches!(
                store.get_gru_mining_run(gru_run.id).unwrap().status,
                GruMiningRunStatus::Queued | GruMiningRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        store.get_gru_mining_run(gru_run.id).unwrap().status,
        GruMiningRunStatus::Completed
    );

    // Verify GRU validate_checkpoint strips shard_checkpoint and tolerates legacy rows missing mining_arena_id.
    let raw_cursor: String = db
        .query_row(
            "SELECT cursor_json FROM task_checkpoints WHERE task_id=?",
            [gru_run.id],
            |r| r.get(0),
        )
        .unwrap();
    let mut legacy: serde_json::Value = serde_json::from_str(&raw_cursor).unwrap();
    legacy.as_object_mut().unwrap().remove("mining_range_id");
    legacy["shard_checkpoint"] = serde_json::json!({"version": 1, "completed": {}});
    let legacy_json = legacy.to_string();
    db.execute(
        "UPDATE task_checkpoints SET cursor_json=?1 WHERE task_id=?2",
        rusqlite::params![legacy_json, gru_run.id],
    )
    .unwrap();
    let cp_check = m
        .db_pool()
        .write_tx(|tx| TaskStore::get_checkpoint_in(tx, gru_run.id))
        .unwrap()
        .unwrap();
    assert_eq!(cp_check.task_id, gru_run.id);

    // Also run a sharded Linear Combine job end-to-end on real qworker and verify shard_checkpoint is cleared
    // and intermediate shard blobs are absent from active_blob_hashes_in once completed.
    let mut combine_input = CreateStudyCombineRunInput::default();
    combine_input.combine_config.train_window = 3;
    combine_input.combine_config.valid_window = 0;
    combine_input.combine_config.label_horizon = 1;
    combine_input.combine_config.retrain_every = 1;
    combine_input.combine_config.signal_ema_halflife = Some(2.0);
    combine_input.combine_config.linear = Some(qsuite_factor_types::combine::LinearTrainParams {
        loss: qsuite_factor_types::combine::LinearLoss::Huber,
        huber_delta: Some(1.35),
        alpha: 1.0,
        valid_metric: qsuite_factor_types::combine::LinearValidMetric::RankIc,
        l1_ratio: 0.3,
        min_valid_feature_ratio: 0.5,
        ..Default::default()
    });
    let c_run = m
        .start_study_combine(study.name.clone(), combine_input, false)
        .await
        .unwrap();
    timeout(
        Duration::from_secs(90),
        wait(|| {
            !matches!(
                store.get_study_combine_run(c_run.id).unwrap().run.status,
                StudyCombineRunStatus::Queued | StudyCombineRunStatus::Running
            )
        }),
    )
    .await
    .unwrap();
    let c_detail = store.get_study_combine_run(c_run.id).unwrap();
    assert_eq!(
        c_detail.run.status,
        StudyCombineRunStatus::Completed,
        "{}",
        c_detail.log_text
    );
    assert!(
        store
            .load_shard_checkpoint(c_run.id)
            .unwrap()
            .unwrap()
            .payload
            .is_none()
    );
    assert!(
        active_shard_checkpoint_blob_hashes_in(&db)
            .unwrap()
            .is_empty()
    );

    w1.stop().await;
    cluster.finish().await;
}

#[tokio::test]
async fn qa_restart_partial_recovers_usage_and_enforces_output_token_cap() {
    use qsuite_factor_service::{
        CreateMiningAttemptInput, CreateMiningMessageInput, CreateMiningRunInput,
        MiningMessageRole, MiningOutcome,
    };
    use qsuite_jobs::{ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, TaskActor};

    let server = Server::new(0).await;
    let layout_seed = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
    let store_seed = FactorService::open_pool_default(layout_seed.db_path()).unwrap();
    seed_study(&store_seed, "default");
    common::seed_range(&store_seed, "default", "2024-01-05", "2024-01-24");
    drop(store_seed);

    let mut cfg_seed = JobsConfig::new(layout_seed);
    cfg_seed
        .llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let m2 = JobManager::new(cfg_seed).unwrap();
    let mut prov_input = m2.store().get_provider("deepseek").unwrap().input;
    prov_input.endpoint = server.endpoint.clone();
    m2.store().update_provider("deepseek", &prov_input).unwrap();

    let proposal = m2
        .create_llm_mining_proposal(
            &TaskActor::Research {
                principal_id: "pid-qa-partial".into(),
            },
            "qa",
            "1",
            CreateLlmMiningProposalInput {
                title: Some("qa_restart_partial".into()),
                topic: "partial restart recovery".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 16,
                max_rounds: Some(4),
                max_total_cost: None,
                max_total_output_tokens: Some(10),
                requested_model_id: Some(1),
                reasoning_effort: None,
                temperature: None,
                batch_size: None,
                excluded_field_groups: vec![],
                auto_flip_sign: None,
                min_corr_vol: None,
                min_corr_size: None,
                max_corr_vol: None,
                max_abs_corr_vol: None,
                max_corr_size: None,
                max_abs_corr_size: None,
            },
        )
        .unwrap();
    let approved = m2
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            proposal.id,
            ApproveLlmMiningProposalInput::default(),
        )
        .unwrap();
    let job_id = approved.job_id.unwrap();

    // Seed the exact post-crash DB state while no scheduler is running:
    // status = queued (ready for restart recovery), rounds_completed = 0, 8-candidate assistant
    // message + confirmed mining_requests (output_tokens = 10, reported_cost = 1.25), and
    // 4 of 8 mining_attempts already persisted.
    let job = m2.store().get_job(job_id).unwrap();
    let mut parsed_cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    let model = m2.store().get_model(job.model_id).unwrap();
    let provider = m2.store().get_provider(&model.provider_id).unwrap();
    parsed_cfg.llm.protocol = provider.protocol.clone();
    parsed_cfg.llm.model = model.api_model.clone();
    parsed_cfg.llm.endpoint = provider.endpoint.clone();
    if !model.supports_temperature {
        parsed_cfg.llm.temperature = None;
    }
    if !model.supports_json_object {
        parsed_cfg.llm.supports_json_object = false;
    }
    let config_hash = parsed_cfg.config_hash();
    let fs = m2.factor_service();
    let run = fs
        .create_mining_run_in_arena(
            job.mining_arena_id,
            CreateMiningRunInput {
                model: &parsed_cfg.llm.model,
                endpoint: &parsed_cfg.llm.endpoint,
                config_hash: &config_hash,
                config_toml: &job.config_toml,
            },
        )
        .unwrap();
    let exprs: Vec<String> = (1..=8)
        .map(|k| format!("[steps]\noutput = 'ts_ret(close, {k})'"))
        .collect();
    let cands_json: Vec<serde_json::Value> = exprs
        .iter()
        .enumerate()
        .map(|(i, e)| {
            serde_json::json!({
                "name": format!("p_{i}"),
                "hypothesis": "h",
                "expr_toml": e,
                "parent_refs": []
            })
        })
        .collect();
    let assistant_content = serde_json::json!({ "candidates": cands_json }).to_string();
    fs.record_mining_message(CreateMiningMessageInput {
        run_id: run.id,
        round_no: 0,
        seq: 1,
        role: MiningMessageRole::System,
        content: "sys",
        reasoning_content: None,
        parse_error: None,
        prompt_tokens: None,
        cached_tokens: None,
        completion_tokens: None,
        llm_ms: None,
    })
    .unwrap();
    fs.record_mining_message(CreateMiningMessageInput {
        run_id: run.id,
        round_no: 0,
        seq: 2,
        role: MiningMessageRole::User,
        content: "opening",
        reasoning_content: None,
        parse_error: None,
        prompt_tokens: None,
        cached_tokens: None,
        completion_tokens: None,
        llm_ms: None,
    })
    .unwrap();
    fs.record_mining_message(CreateMiningMessageInput {
        run_id: run.id,
        round_no: 1,
        seq: 3,
        role: MiningMessageRole::Assistant,
        content: &assistant_content,
        reasoning_content: None,
        parse_error: None,
        prompt_tokens: Some(55),
        cached_tokens: Some(30),
        completion_tokens: Some(10),
        llm_ms: Some(12),
    })
    .unwrap();
    for (idx, e) in exprs.iter().take(4).enumerate() {
        fs.record_mining_attempt(CreateMiningAttemptInput {
            run_id: run.id,
            round_no: 1,
            candidate_index: idx,
            factor_id: None,
            expr_hash: Some(&format!("partial_h_{idx}")),
            canonical_hash: None,
            hypothesis: Some("h"),
            raw_expr_toml: e,
            repair_count: 0,
            outcome: MiningOutcome::QualityFailed,
            diagnostic_json: &serde_json::json!({
                "feedback": {
                    "candidate_index": idx,
                    "name": format!("p_{idx}"),
                    "outcome": {"kind": "quality_failed", "reason": "mock"}
                }
            })
            .to_string(),
        })
        .unwrap();
    }
    let resp_json = serde_json::json!({
        "content": assistant_content,
        "reasoning_content": null,
        "usage": {
            "prompt_tokens": 55,
            "cached_tokens": 30,
            "prompt_cache_miss_tokens": 25,
            "completion_tokens": 10,
            "reported_cost": "1.25"
        }
    })
    .to_string();
    m2.db_pool()
        .write_tx(|tx| {
            tx.execute(
                "DELETE FROM mining_requests WHERE task_id = ?1",
                [job_id],
            )?;
            tx.execute(
                "DELETE FROM mining_round_metrics WHERE job_id = ?1",
                [job_id],
            )?;
            tx.execute(
                "INSERT INTO mining_requests(task_id, run_id, round_no, digest, response_json, reconcile_status, updated_at)
                 VALUES (?1, ?2, 1, 'd1', ?3, 'confirmed', '2026-01-01T00:00:00Z')",
                rusqlite::params![job_id, run.id, resp_json],
            )?;
            tx.execute(
                "UPDATE jobs SET current_run_id = ?2, waves_completed = 0, total_rounds = 0,
                 total_generated = 0, total_accepted = 0, total_cost = '0', total_output_tokens = 0
                 WHERE task_id = ?1",
                rusqlite::params![job_id, run.id],
            )?;
            tx.execute(
                "UPDATE tasks SET status = 'queued', stop_reason = NULL, error_message = NULL,
                 finished_at = NULL WHERE task_id = ?1",
                [job_id],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    drop(m2);

    // Restart cluster (scheduler + local worker) on the exact same DB and verify:
    // 1) remaining 4 candidates are evaluated (total 8 attempts),
    // 2) output_tokens = 10 & total_cost = 1.25 recovered from mining_requests,
    // 3) max_total_output_tokens = 10 triggers stop_reason = total_output_tokens_exceeded,
    // 4) zero extra LLM HTTP requests are issued to `server`.
    let cluster2 = Cluster::start(&server, 1).await;
    let state = cluster2.terminal(job_id).await;
    assert_eq!(
        state.status,
        JobStatus::Completed,
        "logs={:?}",
        cluster2
            .manager
            .read_logs(job_id, 0, 64000)
            .await
            .unwrap()
            .content
    );
    assert_eq!(
        state.stop_reason.as_deref(),
        Some("total_output_tokens_exceeded")
    );
    assert_eq!(state.total_generated, 8);
    assert_eq!(state.total_output_tokens, 10);
    assert_eq!(state.total_cost, Decimal::from_str_exact("1.25").unwrap());
    assert_eq!(
        cluster2
            .manager
            .factor_service()
            .list_mining_attempts(run.id)
            .unwrap()
            .len(),
        8
    );
    // Ensure server received NO extra LLM request during partial recovery.
    assert!(
        timeout(Duration::from_millis(200), server.request())
            .await
            .is_err(),
        "must not issue a round 2 LLM request after recovered output_tokens hit cap"
    );
    cluster2.finish().await;
}

#[tokio::test]
async fn qa_abrupt_crash_after_summary_reconciles_tokens_cost_and_max_candidates() {
    use qsuite_factor_service::{
        CreateMiningAttemptInput, CreateMiningMessageInput, CreateMiningRunInput,
        MiningMessageRole, MiningOutcome, MiningRunStatus, UpdateMiningRunInput,
    };
    use qsuite_jobs::{
        ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JobStatus, TaskActor,
        UpdateSiteSettingsInput,
    };
    use rust_decimal::Decimal;

    struct Case {
        label: &'static str,
        max_candidates: usize,
        max_total_output_tokens: Option<u64>,
        max_total_cost: Option<&'static str>,
        expected_stop: &'static str,
    }

    let cases = [
        Case {
            label: "qa_abrupt_tokens",
            max_candidates: 16,
            max_total_output_tokens: Some(10),
            max_total_cost: None,
            expected_stop: "total_output_tokens_exceeded",
        },
        Case {
            label: "qa_abrupt_cost",
            max_candidates: 16,
            max_total_output_tokens: None,
            max_total_cost: Some("0.18"),
            expected_stop: "total_cost_exceeded",
        },
        Case {
            label: "qa_abrupt_max_candidates_8",
            max_candidates: 8,
            max_total_output_tokens: None,
            max_total_cost: None,
            expected_stop: "max_candidates_reached",
        },
    ];

    for case in cases {
        let server = Server::new(0).await;
        let layout_seed = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
        let store_seed = FactorService::open_pool_default(layout_seed.db_path()).unwrap();
        seed_study(&store_seed, "default");
        common::seed_range(&store_seed, "default", "2024-01-05", "2024-01-24");
        drop(store_seed);

        let mut cfg_seed = JobsConfig::new(layout_seed);
        cfg_seed
            .llm_api_keys
            .insert("deepseek".into(), "test-key".into());
        let m2 = JobManager::new(cfg_seed).unwrap();
        let mut prov_input = m2.store().get_provider("deepseek").unwrap().input;
        prov_input.endpoint = server.endpoint.clone();
        m2.store().update_provider("deepseek", &prov_input).unwrap();
        // Set USD->CNY rate = 6.68 so 0.18 USD = 1.2024 CNY <= 1.25 CNY reported_cost.
        m2.update_site_settings(UpdateSiteSettingsInput {
            usd_to_cny: Some(Decimal::from_str_exact("6.68").unwrap()),
            ..Default::default()
        })
        .unwrap();

        let proposal = m2
            .create_llm_mining_proposal(
                &TaskActor::Research {
                    principal_id: format!("pid-{}", case.label),
                },
                "qa",
                "1",
                CreateLlmMiningProposalInput {
                    title: Some(case.label.into()),
                    topic: format!("abrupt crash reconcile {}", case.label),
                    preferred_field_groups: vec![],
                    guidance_notes: None,
                    max_two_sided_turnover: None,
                    max_ast_nodes: None,
                    max_ast_depth: None,
                    max_candidates: case.max_candidates,
                    max_rounds: Some(4),
                    max_total_cost: case
                        .max_total_cost
                        .map(|s| Decimal::from_str_exact(s).unwrap()),
                    max_total_output_tokens: case.max_total_output_tokens,
                    requested_model_id: Some(1),
                    reasoning_effort: None,
                    temperature: None,
                    batch_size: None,
                    excluded_field_groups: vec![],
                    auto_flip_sign: None,
                    min_corr_vol: None,
                    min_corr_size: None,
                    max_corr_vol: None,
                    max_abs_corr_vol: None,
                    max_corr_size: None,
                    max_abs_corr_size: None,
                },
            )
            .unwrap();
        let approved = m2
            .approve_llm_mining_proposal(
                &TaskActor::Admin,
                "admin",
                proposal.id,
                ApproveLlmMiningProposalInput::default(),
            )
            .unwrap();
        let job_id = approved.job_id.unwrap();

        let job = m2.store().get_job(job_id).unwrap();
        let mut parsed_cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
        let model = m2.store().get_model(job.model_id).unwrap();
        let provider = m2.store().get_provider(&model.provider_id).unwrap();
        parsed_cfg.llm.protocol = provider.protocol.clone();
        parsed_cfg.llm.model = model.api_model.clone();
        parsed_cfg.llm.endpoint = provider.endpoint.clone();
        if !model.supports_temperature {
            parsed_cfg.llm.temperature = None;
        }
        if !model.supports_json_object {
            parsed_cfg.llm.supports_json_object = false;
        }
        let config_hash = parsed_cfg.config_hash();
        let fs = m2.factor_service();
        let run = fs
            .create_mining_run_in_arena(
                job.mining_arena_id,
                CreateMiningRunInput {
                    model: &parsed_cfg.llm.model,
                    endpoint: &parsed_cfg.llm.endpoint,
                    config_hash: &config_hash,
                    config_toml: &job.config_toml,
                },
            )
            .unwrap();
        let exprs: Vec<String> = (1..=8)
            .map(|k| format!("[steps]\noutput = 'ts_ret(close, {k})'"))
            .collect();
        let cands_json: Vec<serde_json::Value> = exprs
            .iter()
            .enumerate()
            .map(|(i, e)| {
                serde_json::json!({
                    "name": format!("a_{i}"),
                    "hypothesis": "h",
                    "expr_toml": e,
                    "parent_refs": []
                })
            })
            .collect();
        let assistant_content = serde_json::json!({ "candidates": cands_json }).to_string();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 3,
            role: MiningMessageRole::Assistant,
            content: &assistant_content,
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: Some(80),
            cached_tokens: Some(30),
            completion_tokens: Some(10),
            llm_ms: Some(15),
        })
        .unwrap();
        for (idx, e) in exprs.iter().enumerate() {
            fs.record_mining_attempt(CreateMiningAttemptInput {
                run_id: run.id,
                round_no: 1,
                candidate_index: idx,
                factor_id: None,
                expr_hash: Some(&format!("abrupt_h_{idx}")),
                canonical_hash: None,
                hypothesis: Some("h"),
                raw_expr_toml: e,
                repair_count: 0,
                outcome: MiningOutcome::QualityFailed,
                diagnostic_json: &serde_json::json!({
                    "feedback": {
                        "candidate_index": idx,
                        "name": format!("a_{idx}"),
                        "outcome": {"kind": "quality_failed", "reason": "mock"}
                    }
                })
                .to_string(),
            })
            .unwrap();
        }
        // Simulate abrupt exit AFTER mining_runs.rounds_completed = 1 was committed,
        // BEFORE wave.rs callback / store.record_round wrote mining_round_metrics.
        fs.update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Running,
            rounds_completed: 1,
            total_generated: 8,
            total_accepted: 0,
            prompt_tokens: 80,
            completion_tokens: 10,
        })
        .unwrap();
        let resp_json = serde_json::json!({
            "content": assistant_content,
            "reasoning_content": null,
            "usage": {
                "prompt_tokens": 80,
                "cached_tokens": 30,
                "prompt_cache_miss_tokens": 50,
                "completion_tokens": 10,
                "reported_cost": "1.25"
            }
        })
        .to_string();
        m2.db_pool()
            .write_tx(|tx| {
                tx.execute("DELETE FROM mining_requests WHERE task_id = ?1", [job_id])?;
                tx.execute(
                    "DELETE FROM mining_round_metrics WHERE job_id = ?1",
                    [job_id],
                )?;
                tx.execute(
                    "INSERT INTO mining_requests(task_id, run_id, round_no, digest, response_json, reconcile_status, updated_at)
                     VALUES (?1, ?2, 1, 'd1', ?3, 'confirmed', '2026-01-01T00:00:00Z')",
                    rusqlite::params![job_id, run.id, resp_json],
                )?;
                tx.execute(
                    "UPDATE jobs SET current_run_id = ?2, waves_completed = 0, total_rounds = 0,
                     total_generated = 0, total_accepted = 0, total_cost = '0', total_output_tokens = 0
                     WHERE task_id = ?1",
                    rusqlite::params![job_id, run.id],
                )?;
                tx.execute(
                    "UPDATE tasks SET status = 'queued', stop_reason = NULL, error_message = NULL,
                     finished_at = NULL WHERE task_id = ?1",
                    [job_id],
                )?;
                Ok::<_, qsuite_jobs::JobsError>(())
            })
            .unwrap();
        drop(m2);

        let cluster2 = Cluster::start(&server, 1).await;
        let state = cluster2.terminal(job_id).await;
        assert_eq!(state.status, JobStatus::Completed, "case={}", case.label);
        assert_eq!(
            state.stop_reason.as_deref(),
            Some(case.expected_stop),
            "case={}",
            case.label
        );
        assert_eq!(state.total_rounds, 1, "case={}", case.label);
        assert_eq!(state.total_generated, 8, "case={}", case.label);
        assert_eq!(state.total_output_tokens, 10, "case={}", case.label);
        assert_eq!(
            state.total_cost,
            Decimal::from_str_exact("1.25").unwrap(),
            "case={}",
            case.label
        );
        assert!(
            timeout(Duration::from_millis(200), server.request())
                .await
                .is_err(),
            "case={} must not issue any new LLM request after reconciling round 1",
            case.label
        );
        let run_after = cluster2
            .manager
            .factor_service()
            .get_mining_run(run.id)
            .unwrap();
        let expected_run_status = if case.expected_stop == "max_candidates_reached" {
            MiningRunStatus::Completed
        } else {
            MiningRunStatus::Stopped
        };
        assert_eq!(
            run_after.status, expected_run_status,
            "case={} must finalize mining_runs status instead of leaving it running",
            case.label
        );
        assert_eq!(run_after.total_generated, 8, "case={}", case.label);
        assert_eq!(run_after.prompt_tokens, 80, "case={}", case.label);
        assert_eq!(run_after.completion_tokens, 10, "case={}", case.label);
        cluster2.finish().await;
    }
}

#[tokio::test]
async fn qa_abrupt_parse_restart_keeps_single_assistant_and_single_billing() {
    use qsuite_factor_service::{
        CreateMiningMessageInput, CreateMiningRunInput, MiningMessageRole, MiningRunStatus,
        UpdateMiningRunInput,
    };
    use qsuite_jobs::{
        ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JobStatus, TaskActor,
    };
    use rust_decimal::Decimal;

    let server = Server::new(0).await;
    let layout_seed = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
    let store_seed = FactorService::open_pool_default(layout_seed.db_path()).unwrap();
    seed_study(&store_seed, "default");
    common::seed_range(&store_seed, "default", "2024-01-05", "2024-01-24");
    drop(store_seed);

    let mut cfg_seed = JobsConfig::new(layout_seed);
    cfg_seed
        .llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let m2 = JobManager::new(cfg_seed).unwrap();
    let mut prov_input = m2.store().get_provider("deepseek").unwrap().input;
    prov_input.endpoint = server.endpoint.clone();
    m2.store().update_provider("deepseek", &prov_input).unwrap();

    let proposal = m2
        .create_llm_mining_proposal(
            &TaskActor::Research {
                principal_id: "pid-qa-abrupt-parse".into(),
            },
            "qa",
            "1",
            CreateLlmMiningProposalInput {
                title: Some("qa_abrupt_parse".into()),
                topic: "abrupt parse crash recovery".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 8,
                max_rounds: Some(1),
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: Some(1),
                reasoning_effort: None,
                temperature: None,
                batch_size: None,
                excluded_field_groups: vec![],
                auto_flip_sign: None,
                min_corr_vol: None,
                min_corr_size: None,
                max_corr_vol: None,
                max_abs_corr_vol: None,
                max_corr_size: None,
                max_abs_corr_size: None,
            },
        )
        .unwrap();
    let approved = m2
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            proposal.id,
            ApproveLlmMiningProposalInput::default(),
        )
        .unwrap();
    let job_id = approved.job_id.unwrap();

    let job = m2.store().get_job(job_id).unwrap();
    let mut parsed_cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    let model = m2.store().get_model(job.model_id).unwrap();
    let provider = m2.store().get_provider(&model.provider_id).unwrap();
    parsed_cfg.llm.protocol = provider.protocol.clone();
    parsed_cfg.llm.model = model.api_model.clone();
    parsed_cfg.llm.endpoint = provider.endpoint.clone();
    if !model.supports_temperature {
        parsed_cfg.llm.temperature = None;
    }
    if !model.supports_json_object {
        parsed_cfg.llm.supports_json_object = false;
    }
    let config_hash = parsed_cfg.config_hash();
    let fs = m2.factor_service();
    let run = fs
        .create_mining_run_in_arena(
            job.mining_arena_id,
            CreateMiningRunInput {
                model: &parsed_cfg.llm.model,
                endpoint: &parsed_cfg.llm.endpoint,
                config_hash: &config_hash,
                config_toml: &job.config_toml,
            },
        )
        .unwrap();
    fs.record_mining_message(CreateMiningMessageInput {
        run_id: run.id,
        round_no: 0,
        seq: 1,
        role: MiningMessageRole::System,
        content: "sys",
        reasoning_content: None,
        parse_error: None,
        prompt_tokens: None,
        cached_tokens: None,
        completion_tokens: None,
        llm_ms: None,
    })
    .unwrap();
    fs.record_mining_message(CreateMiningMessageInput {
        run_id: run.id,
        round_no: 0,
        seq: 2,
        role: MiningMessageRole::User,
        content: "opening",
        reasoning_content: None,
        parse_error: None,
        prompt_tokens: None,
        cached_tokens: None,
        completion_tokens: None,
        llm_ms: None,
    })
    .unwrap();
    fs.record_mining_message(CreateMiningMessageInput {
        run_id: run.id,
        round_no: 1,
        seq: 3,
        role: MiningMessageRole::Assistant,
        content: "{not valid json",
        reasoning_content: None,
        parse_error: Some("invalid json"),
        prompt_tokens: Some(80),
        cached_tokens: Some(0),
        completion_tokens: Some(10),
        llm_ms: Some(8),
    })
    .unwrap();
    fs.update_mining_run(UpdateMiningRunInput {
        run_id: run.id,
        status: MiningRunStatus::Running,
        rounds_completed: 0,
        total_generated: 0,
        total_accepted: 0,
        prompt_tokens: 80,
        completion_tokens: 10,
    })
    .unwrap();
    let resp_json = serde_json::json!({
        "content": "{not valid json",
        "reasoning_content": null,
        "usage": {
            "prompt_tokens": 80,
            "cached_tokens": 0,
            "prompt_cache_miss_tokens": 80,
            "completion_tokens": 10,
            "reported_cost": "0.50"
        }
    })
    .to_string();
    m2.db_pool()
        .write_tx(|tx| {
            tx.execute("DELETE FROM mining_requests WHERE task_id = ?1", [job_id])?;
            tx.execute(
                "DELETE FROM mining_round_metrics WHERE job_id = ?1",
                [job_id],
            )?;
            tx.execute(
                "INSERT INTO mining_requests(task_id, run_id, round_no, digest, response_json, reconcile_status, updated_at)
                 VALUES (?1, ?2, 1, 'd1', ?3, 'confirmed', '2026-01-01T00:00:00Z')",
                rusqlite::params![job_id, run.id, resp_json],
            )?;
            tx.execute(
                "UPDATE jobs SET current_run_id = ?2, waves_completed = 0, total_rounds = 0,
                 total_generated = 0, total_accepted = 0, total_cost = '0', total_output_tokens = 0
                 WHERE task_id = ?1",
                rusqlite::params![job_id, run.id],
            )?;
            tx.execute(
                "UPDATE tasks SET status = 'queued', stop_reason = NULL, error_message = NULL,
                 finished_at = NULL WHERE task_id = ?1",
                [job_id],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    drop(m2);

    let cluster2 = Cluster::start(&server, 1).await;
    let state = cluster2.terminal(job_id).await;
    assert_eq!(state.status, JobStatus::Completed);
    assert_eq!(state.total_rounds, 1);
    assert_eq!(state.total_output_tokens, 10);
    assert_eq!(state.total_cost, Decimal::from_str_exact("0.50").unwrap());
    let fs2 = cluster2.manager.factor_service();
    let run_after = fs2.get_mining_run(run.id).unwrap();
    assert_eq!(run_after.prompt_tokens, 80);
    assert_eq!(run_after.completion_tokens, 10);
    assert_eq!(fs2.sum_mining_message_tokens(run.id).unwrap(), (80, 10));
    let (msgs, _) = fs2
        .list_recent_mining_messages_for_resume(run.id, 1, 4)
        .unwrap();
    assert_eq!(
        msgs.iter()
            .filter(|m| m.round_no == 1 && m.role == MiningMessageRole::Assistant)
            .count(),
        1
    );
    assert!(
        timeout(Duration::from_millis(200), server.request())
            .await
            .is_err(),
        "must not replay or send extra LLM requests on parse-error crash recovery"
    );
    cluster2.finish().await;
}

#[tokio::test]
async fn qa_crypto_proposal_executes_end_to_end_over_worker_cluster() {
    use qsuite_core::{
        BarInterval, CryptoExchange, CryptoInstrument, CryptoInstrumentId, CryptoKline,
        CryptoMarkIndexKline, CryptoProductKind, CryptoTradeStatus,
    };
    use qsuite_factor_service::{CreateMiningArenaInput, MiningOutcome};
    use qsuite_jobs::{
        ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JobStatus, TaskActor,
    };
    use qsuite_store::{CryptoDataStore, CryptoSnapshotInput};
    use rust_decimal::Decimal;
    use std::collections::BTreeMap;

    let server = Server::new(0).await;
    let layout = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
    let crypto_store = CryptoDataStore::new(layout.market_dir().join("crypto"));
    let start_ms = chrono::NaiveDate::from_ymd_opt(2024, 1, 1)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis();
    let h1_ms = 3_600_000_i64;
    let hours = 30 * 24_i64;
    let perp_id = CryptoInstrumentId::new(
        "BTCUSDT",
        CryptoProductKind::UsdtPerp,
        CryptoExchange::Binance,
    )
    .unwrap();
    let perp = CryptoInstrument {
        instrument_id: perp_id,
        product_kind: CryptoProductKind::UsdtPerp,
        exchange: CryptoExchange::Binance,
        symbol: "BTCUSDT".into(),
        base_asset: "BTC".into(),
        quote_asset: "USDT".into(),
        list_time_ms: start_ms - h1_ms * 100,
        delist_time_ms: None,
        tick_size: Decimal::from_str_exact("0.01").unwrap(),
        min_order_qty: Decimal::from_str_exact("0.001").unwrap(),
        order_qty_step: Decimal::from_str_exact("0.001").unwrap(),
        default_maker_fee_rate: Decimal::from_str_exact("0.0002").unwrap(),
        default_taker_fee_rate: Decimal::from_str_exact("0.0005").unwrap(),
        maintenance_margin_rate: Decimal::from_str_exact("0.005").unwrap(),
    };
    let mut klines_2024 = Vec::new();
    let mut marks_2024 = Vec::new();
    for i in 0..hours {
        let t = start_ms + i * h1_ms;
        let price = Decimal::from(50_000 + (i % 37) * 15 + (i / 12) * 3);
        let close = price + Decimal::from(((i % 5) - 2) * 10);
        let vol = Decimal::from(100 + (i % 19) * 10);
        klines_2024.push(CryptoKline {
            instrument_id: perp_id,
            open_time_ms: t,
            open: price,
            high: price.max(close) + Decimal::from(20),
            low: price.min(close) - Decimal::from(20),
            close,
            volume: vol,
            quote_amount: vol * close,
            trade_count: 100,
            taker_buy_volume: vol / Decimal::from(2),
            taker_buy_quote_amount: (vol / Decimal::from(2)) * close,
            trade_status: CryptoTradeStatus::Trading,
        });
        marks_2024.push(CryptoMarkIndexKline {
            instrument_id: perp_id,
            open_time_ms: t,
            mark_open: price,
            mark_high: price.max(close) + Decimal::from(20),
            mark_low: price.min(close) - Decimal::from(20),
            mark_close: close,
            index_open: Some(price),
            index_high: Some(price.max(close) + Decimal::from(20)),
            index_low: Some(price.min(close) - Decimal::from(20)),
            index_close: Some(close),
        });
    }
    crypto_store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: start_ms + hours * h1_ms,
            instruments: vec![perp],
            funding_rates: Vec::new(),
            klines: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2024, klines_2024)]))]),
            mark_index: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2024, marks_2024)]))]),
            oi_metrics: BTreeMap::new(),
        })
        .unwrap();

    let cluster = Cluster::start(&server, 1).await;
    let m = &cluster.manager;
    let arena = m
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "qa_crypto_cluster",
            description: "btc perp 1h",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-30",
            ..Default::default()
        })
        .unwrap();

    let proposal = m
        .create_llm_mining_proposal(
            &TaskActor::Research {
                principal_id: "pid-crypto-cluster".into(),
            },
            "qa",
            &arena.id.to_string(),
            CreateLlmMiningProposalInput {
                title: Some("crypto cluster test".into()),
                topic: "funding rate and volume breakout".into(),
                preferred_field_groups: vec!["crypto_perp".into(), "crypto_orderflow".into()],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 1,
                max_rounds: Some(1),
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: Some(1),
                reasoning_effort: None,
                temperature: None,
                batch_size: None,
                excluded_field_groups: vec![],
                auto_flip_sign: None,
                min_corr_vol: None,
                min_corr_size: None,
                max_corr_vol: None,
                max_abs_corr_vol: None,
                max_corr_size: None,
                max_abs_corr_size: None,
            },
        )
        .unwrap();
    let approved = m
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            proposal.id,
            ApproveLlmMiningProposalInput::default(),
        )
        .unwrap();
    let job_id = approved.job_id.unwrap();

    let (socket, body_json) = server.request().await;
    let msgs = body_json["messages"].as_array().unwrap();
    let sys_text = msgs[0]["content"].as_str().unwrap();
    let user_text = msgs[1]["content"].as_str().unwrap();
    assert!(sys_text.contains("funding_rate"));
    assert!(user_text.contains("funding_rate"));
    assert!(!user_text.contains("\"cap\""));
    assert!(!user_text.contains("cap/industry"));
    assert!(!user_text.contains("pe_ttm"));
    assert!(!user_text.contains("cs_rank"));
    respond(socket, &["to_raw_number(volume)"]).await;

    let state = cluster.terminal(job_id).await;
    assert_eq!(
        state.status,
        JobStatus::Completed,
        "logs={:?}",
        m.read_logs(job_id, 0, 64000).await.unwrap().content
    );
    assert_eq!(state.total_rounds, 1);
    assert_eq!(state.total_generated, 1);
    let run_id: i64 = m
        .db_pool()
        .read()
        .query_row(
            "SELECT id FROM mining_runs WHERE mining_arena_id = ?1 ORDER BY id DESC LIMIT 1",
            [arena.id],
            |r| r.get(0),
        )
        .unwrap();
    let attempts = m.factor_service().list_mining_attempts(run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert!(matches!(
        attempts[0].outcome,
        MiningOutcome::Accepted | MiningOutcome::QualityFailed
    ));
    cluster.finish().await;
}

#[tokio::test]
async fn qa_abrupt_stopped_reconciles_before_stop_reason_and_resets_inflated_tokens() {
    use qsuite_factor_service::{
        CreateMiningAttemptInput, CreateMiningMessageInput, CreateMiningRunInput,
        MiningMessageRole, MiningOutcome, MiningRunStatus, UpdateMiningRunInput,
    };
    use qsuite_jobs::{
        ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JobStatus, TaskActor,
    };
    use rust_decimal::Decimal;

    for stop_reason in ["total_output_tokens_exceeded", "total_cost_exceeded"] {
        let server = Server::new(0).await;
        let layout_seed = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
        let store_seed = FactorService::open_pool_default(layout_seed.db_path()).unwrap();
        seed_study(&store_seed, "default");
        common::seed_range(&store_seed, "default", "2024-01-05", "2024-01-24");
        drop(store_seed);

        let mut cfg_seed = JobsConfig::new(layout_seed);
        cfg_seed
            .llm_api_keys
            .insert("deepseek".into(), "test-key".into());
        let m2 = JobManager::new(cfg_seed).unwrap();
        let mut prov_input = m2.store().get_provider("deepseek").unwrap().input;
        prov_input.endpoint = server.endpoint.clone();
        m2.store().update_provider("deepseek", &prov_input).unwrap();

        let proposal = m2
            .create_llm_mining_proposal(
                &TaskActor::Research {
                    principal_id: format!("pid-stopped-{stop_reason}"),
                },
                "qa",
                "1",
                CreateLlmMiningProposalInput {
                    title: Some(format!("qa_abrupt_stopped_{stop_reason}")),
                    topic: "abrupt stop_reason already set before reconcile".into(),
                    preferred_field_groups: vec![],
                    guidance_notes: None,
                    max_two_sided_turnover: None,
                    max_ast_nodes: None,
                    max_ast_depth: None,
                    max_candidates: 16,
                    max_rounds: Some(4),
                    max_total_cost: None,
                    max_total_output_tokens: Some(10),
                    requested_model_id: Some(1),
                    reasoning_effort: None,
                    temperature: None,
                    batch_size: None,
                    excluded_field_groups: vec![],
                    auto_flip_sign: None,
                    min_corr_vol: None,
                    min_corr_size: None,
                    max_corr_vol: None,
                    max_abs_corr_vol: None,
                    max_corr_size: None,
                    max_abs_corr_size: None,
                },
            )
            .unwrap();
        let approved = m2
            .approve_llm_mining_proposal(
                &TaskActor::Admin,
                "admin",
                proposal.id,
                ApproveLlmMiningProposalInput::default(),
            )
            .unwrap();
        let job_id = approved.job_id.unwrap();

        let job = m2.store().get_job(job_id).unwrap();
        let mut parsed_cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
        let model = m2.store().get_model(job.model_id).unwrap();
        let provider = m2.store().get_provider(&model.provider_id).unwrap();
        parsed_cfg.llm.protocol = provider.protocol.clone();
        parsed_cfg.llm.model = model.api_model.clone();
        parsed_cfg.llm.endpoint = provider.endpoint.clone();
        if !model.supports_temperature {
            parsed_cfg.llm.temperature = None;
        }
        if !model.supports_json_object {
            parsed_cfg.llm.supports_json_object = false;
        }
        let fs = m2.factor_service();
        let run = fs
            .create_mining_run_in_arena(
                job.mining_arena_id,
                CreateMiningRunInput {
                    model: &parsed_cfg.llm.model,
                    endpoint: &parsed_cfg.llm.endpoint,
                    config_hash: &parsed_cfg.config_hash(),
                    config_toml: &job.config_toml,
                },
            )
            .unwrap();
        let exprs: Vec<String> = (1..=8)
            .map(|k| format!("[steps]\noutput = 'ts_ret(close, {k})'"))
            .collect();
        let cands_json: Vec<serde_json::Value> = exprs
            .iter()
            .enumerate()
            .map(|(i, e)| {
                serde_json::json!({
                    "name": format!("s_{i}"),
                    "hypothesis": "h",
                    "expr_toml": e,
                    "parent_refs": []
                })
            })
            .collect();
        let assistant_content = serde_json::json!({ "candidates": cands_json }).to_string();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 1,
            seq: 3,
            role: MiningMessageRole::Assistant,
            content: &assistant_content,
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: Some(80),
            cached_tokens: Some(30),
            completion_tokens: Some(10),
            llm_ms: Some(15),
        })
        .unwrap();
        for (idx, e) in exprs.iter().enumerate() {
            fs.record_mining_attempt(CreateMiningAttemptInput {
                run_id: run.id,
                round_no: 1,
                candidate_index: idx,
                factor_id: None,
                expr_hash: Some(&format!("stopped_h_{idx}")),
                canonical_hash: None,
                hypothesis: Some("h"),
                raw_expr_toml: e,
                repair_count: 0,
                outcome: MiningOutcome::QualityFailed,
                diagnostic_json: &serde_json::json!({
                    "feedback": {
                        "candidate_index": idx,
                        "name": format!("s_{idx}"),
                        "outcome": {"kind": "quality_failed", "reason": "mock"}
                    }
                })
                .to_string(),
            })
            .unwrap();
        }
        // Inflate mining_runs tokens to 800/100 and leave status='running', while stop_reason
        // is already persisted on tasks BEFORE mining_round_metrics was written.
        fs.update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Running,
            rounds_completed: 1,
            total_generated: 8,
            total_accepted: 0,
            prompt_tokens: 800,
            completion_tokens: 100,
        })
        .unwrap();
        let resp_json = serde_json::json!({
            "content": assistant_content,
            "reasoning_content": null,
            "usage": {
                "prompt_tokens": 80,
                "cached_tokens": 30,
                "prompt_cache_miss_tokens": 50,
                "completion_tokens": 10,
                "reported_cost": "1.25"
            }
        })
        .to_string();
        m2.db_pool()
            .write_tx(|tx| {
                tx.execute("DELETE FROM mining_requests WHERE task_id = ?1", [job_id])?;
                tx.execute(
                    "DELETE FROM mining_round_metrics WHERE job_id = ?1",
                    [job_id],
                )?;
                tx.execute(
                    "INSERT INTO mining_requests(task_id, run_id, round_no, digest, response_json, reconcile_status, updated_at)
                     VALUES (?1, ?2, 1, 'd1', ?3, 'confirmed', '2026-01-01T00:00:00Z')",
                    rusqlite::params![job_id, run.id, resp_json],
                )?;
                tx.execute(
                    "UPDATE jobs SET current_run_id = ?2, waves_completed = 0, total_rounds = 0,
                     total_generated = 0, total_accepted = 0, total_cost = '0', total_output_tokens = 0
                     WHERE task_id = ?1",
                    rusqlite::params![job_id, run.id],
                )?;
                tx.execute(
                    "UPDATE tasks SET status = 'queued', stop_reason = ?2, error_message = NULL,
                     finished_at = NULL WHERE task_id = ?1",
                    rusqlite::params![job_id, stop_reason],
                )?;
                Ok::<_, qsuite_jobs::JobsError>(())
            })
            .unwrap();
        drop(m2);

        let cluster2 = Cluster::start(&server, 1).await;
        let state = cluster2.terminal(job_id).await;
        assert_eq!(
            state.status,
            JobStatus::Completed,
            "stop_reason={stop_reason}"
        );
        assert_eq!(state.stop_reason.as_deref(), Some(stop_reason));
        assert_eq!(
            state.total_rounds, 1,
            "must reconcile unbilled round even when stop_reason is pre-set"
        );
        assert_eq!(state.total_generated, 8);
        assert_eq!(state.total_output_tokens, 10);
        assert_eq!(state.total_cost, Decimal::from_str_exact("1.25").unwrap());
        let run_after = cluster2
            .manager
            .factor_service()
            .get_mining_run(run.id)
            .unwrap();
        assert_eq!(run_after.status, MiningRunStatus::Stopped);
        assert_eq!(
            run_after.prompt_tokens, 80,
            "inflated 800 prompt_tokens must be overwritten by authoritative persisted sum 80"
        );
        assert_eq!(
            run_after.completion_tokens, 10,
            "inflated 100 completion_tokens must be overwritten by authoritative persisted sum 10"
        );
        assert!(
            timeout(Duration::from_millis(200), server.request())
                .await
                .is_err()
        );
        cluster2.finish().await;
    }
}

#[tokio::test]
async fn qa_abrupt_parse3_auto_stops_terminally_without_backoff_and_retry_job_advances() {
    use qsuite_factor_service::{
        CreateMiningMessageInput, CreateMiningRunInput, MiningMessageRole, MiningRunStatus,
        UpdateMiningRunInput,
    };
    use qsuite_jobs::{
        ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JobStatus, TaskActor,
    };

    for window in [1usize, 3usize] {
        let server = Server::new(0).await;
        let layout_seed = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
        let store_seed = FactorService::open_pool_default(layout_seed.db_path()).unwrap();
        seed_study(&store_seed, "default");
        common::seed_range(&store_seed, "default", "2024-01-05", "2024-01-24");
        drop(store_seed);

        let mut cfg_seed = JobsConfig::new(layout_seed);
        cfg_seed
            .llm_api_keys
            .insert("deepseek".into(), "test-key".into());
        let m2 = JobManager::new(cfg_seed).unwrap();
        let mut prov_input = m2.store().get_provider("deepseek").unwrap().input;
        prov_input.endpoint = server.endpoint.clone();
        m2.store().update_provider("deepseek", &prov_input).unwrap();

        let proposal = m2
            .create_llm_mining_proposal(
                &TaskActor::Research {
                    principal_id: format!("pid-parse3-w{window}"),
                },
                "qa",
                "1",
                CreateLlmMiningProposalInput {
                    title: Some(format!("qa_abrupt_parse3_auto{window}")),
                    topic: "3rd consecutive parse error must fail terminally without backoff"
                        .into(),
                    preferred_field_groups: vec![],
                    guidance_notes: None,
                    max_two_sided_turnover: None,
                    max_ast_nodes: None,
                    max_ast_depth: None,
                    max_candidates: 8,
                    max_rounds: Some(6),
                    max_total_cost: None,
                    max_total_output_tokens: None,
                    requested_model_id: Some(1),
                    reasoning_effort: None,
                    temperature: None,
                    batch_size: None,
                    excluded_field_groups: vec![],
                    auto_flip_sign: None,
                    min_corr_vol: None,
                    min_corr_size: None,
                    max_corr_vol: None,
                    max_abs_corr_vol: None,
                    max_corr_size: None,
                    max_abs_corr_size: None,
                },
            )
            .unwrap();
        let approved = m2
            .approve_llm_mining_proposal(
                &TaskActor::Admin,
                "admin",
                proposal.id,
                ApproveLlmMiningProposalInput::default(),
            )
            .unwrap();
        let job_id = approved.job_id.unwrap();

        // Set feedback_window_rounds = window on job config_toml.
        let orig_job = m2.store().get_job(job_id).unwrap();
        let mut toml_val: toml::Table = toml::from_str(&orig_job.config_toml).unwrap();
        toml_val["llm"].as_table_mut().unwrap().insert(
            "feedback_window_rounds".into(),
            toml::Value::Integer(window as i64),
        );
        let updated_toml = toml::to_string(&toml_val).unwrap();
        m2.db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE jobs SET config_toml = ?2 WHERE task_id = ?1",
                    rusqlite::params![job_id, updated_toml],
                )?;
                Ok::<_, qsuite_jobs::JobsError>(())
            })
            .unwrap();

        let job = m2.store().get_job(job_id).unwrap();
        let mut parsed_cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
        let model = m2.store().get_model(job.model_id).unwrap();
        let provider = m2.store().get_provider(&model.provider_id).unwrap();
        parsed_cfg.llm.protocol = provider.protocol.clone();
        parsed_cfg.llm.model = model.api_model.clone();
        parsed_cfg.llm.endpoint = provider.endpoint.clone();
        if !model.supports_temperature {
            parsed_cfg.llm.temperature = None;
        }
        if !model.supports_json_object {
            parsed_cfg.llm.supports_json_object = false;
        }
        let fs = m2.factor_service();
        let run = fs
            .create_mining_run_in_arena(
                job.mining_arena_id,
                CreateMiningRunInput {
                    model: &parsed_cfg.llm.model,
                    endpoint: &parsed_cfg.llm.endpoint,
                    config_hash: &parsed_cfg.config_hash(),
                    config_toml: &job.config_toml,
                },
            )
            .unwrap();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 1,
            role: MiningMessageRole::System,
            content: "sys",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
        fs.record_mining_message(CreateMiningMessageInput {
            run_id: run.id,
            round_no: 0,
            seq: 2,
            role: MiningMessageRole::User,
            content: "opening",
            reasoning_content: None,
            parse_error: None,
            prompt_tokens: None,
            cached_tokens: None,
            completion_tokens: None,
            llm_ms: None,
        })
        .unwrap();
        for r in 1..=3usize {
            fs.record_mining_message(CreateMiningMessageInput {
                run_id: run.id,
                round_no: r,
                seq: 2 + r,
                role: MiningMessageRole::Assistant,
                content: "{bad-json",
                reasoning_content: None,
                parse_error: Some("invalid json"),
                prompt_tokens: Some(80),
                cached_tokens: Some(0),
                completion_tokens: Some(10),
                llm_ms: Some(5),
            })
            .unwrap();
        }
        fs.update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Running,
            rounds_completed: 2,
            total_generated: 0,
            total_accepted: 0,
            prompt_tokens: 240,
            completion_tokens: 30,
        })
        .unwrap();
        m2.db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE jobs SET current_run_id = ?2, waves_completed = 0, total_rounds = 0
                     WHERE task_id = ?1",
                    rusqlite::params![job_id, run.id],
                )?;
                tx.execute(
                    "UPDATE tasks SET status = 'queued', stop_reason = NULL, error_message = NULL,
                     finished_at = NULL WHERE task_id = ?1",
                    [job_id],
                )?;
                Ok::<_, qsuite_jobs::JobsError>(())
            })
            .unwrap();
        drop(m2);

        // Restart cluster WITHOUT calling retry_job: MUST transition terminally to Failed (no backoff),
        // and MUST NOT issue a 4th LLM request!
        let cluster2 = Cluster::start(&server, 1).await;
        let state = cluster2.terminal(job_id).await;
        assert_eq!(
            state.status,
            JobStatus::Failed,
            "window={window}: 3 consecutive parse errors must fail terminally without backoff"
        );
        let run_after = cluster2
            .manager
            .factor_service()
            .get_mining_run(run.id)
            .unwrap();
        assert_eq!(run_after.status, MiningRunStatus::Failed);
        assert_eq!(run_after.rounds_completed, 3);
        assert!(
            timeout(Duration::from_millis(1200), server.request())
                .await
                .is_err(),
            "window={window}: must NOT auto-retry with a 4th LLM request"
        );

        // Explicit retry_job on the failed job creates a fresh retried job that advances cleanly.
        let retried = cluster2.manager.retry_job(job_id).unwrap();
        assert_ne!(retried.id, job_id);
        let (socket, _) = timeout(Duration::from_secs(10), server.request())
            .await
            .expect("explicit retry_job must issue a fresh LLM request");
        respond(socket, &["to_raw_number(volume)"]).await;
        // Cancel or let it finish; single candidate with max_candidates=8 would ask round 2, so pause/cancel cleanly.
        let _ = cluster2.manager.cancel_job(retried.id);
        let _ = cluster2.terminal(retried.id).await;
        cluster2.finish().await;
    }
}

fn __test_create_in_study(
    store: &qsuite_factor_service::FactorService,
    study_id: i64,
    name: Option<&str>,
    description: Option<&str>,
    expr_toml: &str,
    parents: &[String],
) -> qsuite_factor_service::FactorRecord {
    let study = store.resolve_study(Some(&study_id.to_string())).unwrap();
    let market = study.market.parse::<qsuite_core::MarketDomain>().unwrap();
    let checked = qsuite_factor::compile_expr(market, expr_toml).unwrap();
    let parent_ids: Vec<i64> = parents
        .iter()
        .map(|p| store.resolve_factor_id(market, p).unwrap())
        .collect();
    let outcome = store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market,
            name,
            description,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked,
                parents: &parent_ids,
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::ReuseOriented,
        })
        .unwrap();
    let id = match outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    store
        .attach_factor_to_study(
            study_id,
            id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap()
}
