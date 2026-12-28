#[path = "../../../crates/qsuite-jobs/tests/common/mod.rs"]
mod fixture;
#[path = "maintenance_window/offline.rs"]
mod offline;
#[path = "../../../crates/qsuite-jobs/tests/common/worker.rs"]
mod worker;

use axum::{Json, Router, http::HeaderMap, routing::any};
use fixture::{CONFIG, Server, respond, seed_range, seed_study};
use qsuite_jobs::{
    CostPolicy, JobManager, JobsConfig, StartGpRun, SubmitMiningJobRequest, TaskActor,
};
use qsuite_storage::{config, fs::atomic_write_str, sqlite};
use qsuite_worker_proto::{PROTOCOL_VERSION, QSUITE_BUILD_ID};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    process::Child,
    time::{sleep, timeout},
};

const BIN: &str = env!("CARGO_BIN_EXE_qsuited");

struct Home {
    server: Server,
    config: PathBuf,
    db: PathBuf,
    http: SocketAddr,
    rpc: SocketAddr,
    cloud: Arc<Mutex<Vec<String>>>,
    job: i64,
    gp: i64,
}

impl Home {
    async fn new() -> Self {
        let server = Server::new(0).await;
        let root = server.path.parent().unwrap();
        // Give the GP training/holdout split a full year, including the
        // 45-day minimum for its independent validation interval.
        fixture::market::fixture_days(&root.join("market-year"), 10, 366);
        let config = root.join("qsuited.toml");
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        let rpc = TcpListener::bind("127.0.0.1:0").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let cloud = Arc::new(Mutex::new(Vec::new()));
        let calls = cloud.clone();
        let mock = Router::new().route(
            "/",
            any(move |h: HeaderMap| async move {
                calls
                    .lock()
                    .unwrap()
                    .push(h["x-acs-action"].to_str().unwrap().to_owned());
                Json(json!({"TotalCount": 0, "Instances": {"Instance": []}}))
            }),
        );
        tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        let http = http.local_addr().unwrap();
        let rpc = rpc.local_addr().unwrap();
        fs::write(root.join("index.html"), "console").unwrap();
        let data = format!(
            r#"[paths]
home_dir = '{}'
market_dir = 'market-year'
[server]
bind = '{http}'
web_dir = '{}'
[worker_server]
bind = '{rpc}'
auth_token = 'secret'
[worker]
local_enabled = false
compute_threads = 1
[binaries]
qworker = '{}'
[scheduler]
shutdown_grace_secs = 8
[llm.api_keys]
deepseek = 'mock-cli-key'
[autoscaler]
enabled = true
[autoscaler.aliyun]
endpoint = 'http://{}'
access_key_id = 'test-id'
access_key_secret = 'private-key'
region_id = 'cn-test'
security_group_id = 'sg'
master_private_ip = '10.0.0.1'
instance_types = ['ecs.c8a.4xlarge']
vswitch_ids = ['vsw-a']
"#,
            root.display(),
            root.display(),
            worker::binary().display(),
            endpoint
        );
        atomic_write_str(&config, &data).unwrap();
        let layout = config::resolve(Some(config.clone())).unwrap();
        let db = layout.db_path();
        let mut jobs = JobsConfig::new(layout);
        jobs.worker.local_enabled = false;
        jobs.qworker_bin = worker::binary();
        let manager = JobManager::new(jobs).unwrap();
        manager.disable_auto_dispatch();
        let factors = manager.factor_service();
        seed_study(&factors, "default");
        let arena = seed_range(&factors, "default", "2024-01-05", "2024-01-24");
        let mut provider = manager.store().get_provider("deepseek").unwrap().input;
        provider.endpoint = server.endpoint.clone();
        manager
            .store()
            .update_provider("deepseek", &provider)
            .unwrap();
        let job = manager
            .submit_mining_job(SubmitMiningJobRequest {
                mining_arena_id: arena.id,
                model_id: 1,
                title: None,
                config_toml: Some(CONFIG.replace("reasoning_effort = \"medium\"", "")),
                config_path: None,
                extra_prompt: None,
                cost_policy: CostPolicy {
                    max_cost_per_factor: None,
                    window_secs: 3600,
                    max_total_cost: None,
                    max_total_output_tokens: Some(10),
                },
            })
            .unwrap()
            .id;
        let gp_arena = seed_range(&factors, "long-history", "2024-01-05", "2024-12-31");
        let mut gp_run = StartGpRun::default();
        gp_run.config.name = "recovery".into();
        gp_run.config.evolution.population_size = 12;
        gp_run.config.evolution.generations = 2;
        let gp = manager
            .start_range_gp_run_for_actor(&TaskActor::Admin, gp_arena.name, gp_run)
            .await
            .unwrap()
            .task_id;
        manager.db_pool().write_tx(|tx| {
            tx.execute("UPDATE pricing_sources SET auto_sync_enabled=0",[])?;
            tx.execute("UPDATE tasks SET status='running',run_epoch=7,state_version=state_version+1 WHERE task_id IN (?1,?2)",[gp, job])?;
            Ok::<_,qsuite_jobs::JobsError>(())
        }).unwrap();
        Self {
            server,
            config,
            db,
            http,
            rpc,
            cloud,
            job,
            gp,
        }
    }

    fn ctl(&self, args: &[&str], input: &[u8]) -> Output {
        let mut child = Command::new(BIN)
            .arg("--config")
            .arg(&self.config)
            .arg("maintenance")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        child.wait_with_output().unwrap()
    }

    fn database_digest(&self) -> String {
        let output = Command::new("python3")
            .args([
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../scripts/maintenance-handoff.py"
                ),
                "snapshot",
            ])
            .current_dir(self.config.parent().unwrap())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{:?}",
            String::from_utf8_lossy(&output.stderr)
        );
        let receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
        receipt["database_sha256"].as_str().unwrap().to_owned()
    }

    fn prepare(&self, digest: &str) -> Output {
        self.ctl(
            &[
                "prepare",
                "--build-id",
                QSUITE_BUILD_ID,
                "--database-sha256",
                digest,
            ],
            &[],
        )
    }

    fn arm(&self) {
        let out = self.prepare(&self.database_digest());
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn start(&self) -> Child {
        tokio::process::Command::new(BIN)
            .arg("--config")
            .arg(&self.config)
            .env("QSUITE_LOCAL_CONTROL", "1")
            .env("CANDLE_NUM_THREADS", "1")
            .env("RAYON_NUM_THREADS", "1")
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    async fn status(&self, expected: &str) -> Value {
        let start = Instant::now();
        loop {
            let out = self.ctl(&["status"], &[]);
            if out.status.success() {
                let value: Value = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(value["state"], expected);
                let id = value["instance_id"].as_str().unwrap();
                assert_eq!(id.len(), 32);
                assert!(!id.starts_with('-'));
                assert_eq!(value["build_id"], QSUITE_BUILD_ID);
                assert_eq!(value["protocol_version"], PROTOCOL_VERSION);
                assert_eq!(value["schemas"]["jobs"], qsuite_jobs::JOBS_MIGRATIONS.len());
                assert_eq!(
                    value["schemas"]["factor"],
                    qsuite_factor_service::FACTOR_MIGRATIONS.len()
                );
                assert!(value.get("proof").is_none());
                return value;
            }
            assert!(
                start.elapsed() < Duration::from_secs(15),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    fn proof(&self, action: &str) -> Vec<u8> {
        let out = self.ctl(&["status", "--issue-for", action], &[]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    }

    fn apply(&self, action: &str, status: &Value, proof: &[u8]) -> Output {
        self.ctl(
            &[
                action,
                "--instance-id",
                status["instance_id"].as_str().unwrap(),
                "--build-id",
                QSUITE_BUILD_ID,
            ],
            proof,
        )
    }

    fn change(&self, action: &str, status: &Value) {
        let out = self.apply(action, status, &self.proof(action));
        assert!(
            out.status.success(),
            "{action}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn snapshot(&self) -> (Vec<u8>, Option<Vec<u8>>, bool) {
        (
            fs::read(&self.db).unwrap(),
            fs::read(self.db.with_extension("db-wal")).ok(),
            self.db.with_extension("db-shm").exists(),
        )
    }

    async fn isolated(&self, original: &(Vec<u8>, Option<Vec<u8>>, bool)) {
        assert!(self.cloud.lock().unwrap().is_empty());
        self.isolated_after_drain(original).await;
    }

    async fn isolated_after_drain(&self, original: &(Vec<u8>, Option<Vec<u8>>, bool)) {
        let n = self.cloud.lock().unwrap().len();
        assert!(TcpStream::connect(self.http).is_err());
        assert!(TcpStream::connect(self.rpc).is_err());
        assert!(
            timeout(Duration::from_millis(125), self.server.listener.accept())
                .await
                .is_err()
        );
        assert_eq!(self.cloud.lock().unwrap().len(), n);
        assert!(
            self.snapshot() == *original,
            "database, WAL contents or sidecar presence changed"
        );
    }

    fn remote(&self) -> Child {
        let root = self.server.dir.path();
        let path = root.join("qworker.toml");
        atomic_write_str(&path,&format!("[node]\nmaster='{}'\nname='test-remote'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\n",self.rpc,root.join("cas").display())).unwrap();
        tokio::process::Command::new(worker::binary())
            .arg("--config")
            .arg(path)
            .env("CANDLE_NUM_THREADS", "1")
            .env("RAYON_NUM_THREADS", "1")
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }
}

fn http_response(address: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut data = String::new();
    stream.read_to_string(&mut data).unwrap();
    data
}

fn get(address: SocketAddr, path: &str) -> Value {
    let data = http_response(address, path);
    assert!(data.starts_with("HTTP/1.1 200"), "{data}");
    serde_json::from_str(data.split_once("\r\n\r\n").unwrap().1).unwrap()
}

async fn exited(child: &mut Child) -> bool {
    timeout(Duration::from_secs(20), child.wait())
        .await
        .unwrap()
        .unwrap()
        .success()
}

fn inode(path: &Path) -> u64 {
    fs::metadata(path).unwrap().ino()
}

#[tokio::test]
async fn held_boot_preserves_work_then_recovers_once_and_rearms_after_normal_restart() {
    let home = Home::new().await;
    let data = home.snapshot();
    let original = fs::read(&home.config).unwrap();
    let identity = inode(&home.config);
    home.arm();
    let mut first = home.start();
    let held = home.status("held").await;
    assert_eq!(
        held["loaded_sha256"],
        format!("{:x}", Sha256::digest(fs::read(&home.config).unwrap()))
    );
    assert_eq!(
        held["original"]["sha256"],
        format!("{:x}", Sha256::digest(&original))
    );
    let stale = home.proof("activate");
    let mut worker = home.remote();
    home.isolated(&data).await;
    first.kill().await.unwrap();
    let mut second = home.start();
    let now = home.status("held").await;
    assert_ne!(held["instance_id"], now["instance_id"]);
    assert!(!home.apply("activate", &now, &stale).status.success());
    assert!(
        !home
            .apply("activate", &held, &home.proof("activate"))
            .status
            .success()
    );
    assert!(
        !home
            .apply("activate", &now, &home.proof("finish"))
            .status
            .success()
    );
    assert!(!home.apply("activate", &now, b"{}").status.success());
    home.isolated(&data).await;
    let fresh = home.proof("activate");
    assert!(home.apply("activate", &now, &fresh).status.success());
    let active = home.status("active").await;
    assert_eq!(active["instance_id"], now["instance_id"]);
    assert!(!home.apply("activate", &active, &fresh).status.success());
    assert_eq!(get(home.http, "/api/health")["build_id"], QSUITE_BUILD_ID);
    assert_eq!(
        get(home.http, "/api/capabilities")["mining_arenas"]["supported_ic_horizons"],
        json!([1, 5])
    );
    let (socket, body) = home.server.request().await;
    assert!(!body.to_string().contains("mock-toml-key"));
    respond(socket, &["to_raw_number(volume)"]).await;
    timeout(Duration::from_secs(10), async {
        while !home
            .cloud
            .lock()
            .unwrap()
            .iter()
            .any(|a| a == "DescribeInstances")
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let db = sqlite::open_read_only(&home.db, &Default::default()).unwrap();
    let task = |id| {
        db.query_row(
            "SELECT run_epoch,status FROM tasks WHERE task_id=?",
            [id],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )
        .unwrap()
    };
    timeout(Duration::from_secs(30), async {
        while task(home.job).1 == "running" || task(home.gp).0 < 9 || task(home.gp).1 == "running" {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(task(home.job), (9, "completed".into()));
    assert_eq!(
        task(home.gp),
        (9, "completed".into()),
        "{:?}",
        db.query_row(
            "SELECT error_message FROM tasks WHERE task_id=?",
            [home.gp],
            |row| row.get::<_, Option<String>>(0)
        )
        .unwrap()
    );
    assert_eq!(
        db.query_row(
            "SELECT COUNT(*) FROM mining_round_metrics WHERE job_id=?",
            [home.job],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    assert!(home.server.dir.path().join("cas/manifests").is_dir());
    home.change("finish", &active);
    assert_eq!(home.status("active").await["armed"], false);
    assert_eq!(inode(&home.config), identity);
    assert_eq!(fs::read(&home.config).unwrap(), original);
    assert!(!home.config.with_extension("toml.normal").exists());
    assert!(
        Command::new("kill")
            .args(["-TERM", &second.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(exited(&mut second).await);
    worker.kill().await.unwrap();
    let mut normal = home.start();
    let restarted = home.status("active").await;
    assert_ne!(restarted["instance_id"], active["instance_id"]);
    assert_eq!(restarted["loaded_sha256"], held["original"]["sha256"]);
    assert_eq!(get(home.http, "/api/health")["status"], "ok");
    home.change("drain", &restarted);
    assert!(exited(&mut normal).await);
    assert!(!exited(&mut home.start()).await);
    home.arm();
    let mut next = home.start();
    assert_eq!(home.status("held").await["armed"], true);
    assert!(TcpStream::connect(home.http).is_err());
    let socket = home.server.dir.path().join("qsuited.control");
    fs::remove_file(&socket).unwrap();
    fs::write(&socket, "preserve replacement").unwrap();
    assert!(
        Command::new("kill")
            .args(["-TERM", &next.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(exited(&mut next).await);
    assert_eq!(fs::read_to_string(socket).unwrap(), "preserve replacement");
    assert_eq!(task(home.job), (9, "completed".into()));
}

#[tokio::test]
async fn dependency_failure_config_drift_and_bind_failure_never_autostart() {
    let home = Home::new().await;
    let data = home.snapshot();
    let saved = home.config.with_extension("toml.normal");
    fs::hard_link(&home.config, &saved).unwrap();
    assert!(!home.prepare(&home.database_digest()).status.success());
    assert!(!exited(&mut home.start()).await);
    fs::remove_file(&saved).unwrap();
    home.arm();
    assert!(
        !Command::new(BIN)
            .arg("--config")
            .arg(&home.config)
            .args(["storage", "gc"])
            .status()
            .unwrap()
            .success()
    );
    let mut daemon = home.start();
    let status = home.status("held").await;
    let page = home.server.dir.path().join("index.html");
    fs::remove_file(&page).unwrap();
    assert!(!home.ctl(&["status"], &[]).status.success());
    fs::write(page, "console").unwrap();
    let proof = home.proof("activate");
    let bytes = fs::read(&saved).unwrap();
    fs::write(&saved, b"# modified").unwrap();
    assert!(!home.apply("activate", &status, &proof).status.success());
    fs::write(&saved, &bytes).unwrap();
    assert!(!home.apply("activate", &status, &proof).status.success());
    let _busy = TcpListener::bind(home.rpc).unwrap();
    home.change("activate", &status);
    assert!(!exited(&mut daemon).await);
    drop(_busy);
    home.isolated(&data).await;
    fs::remove_file(&saved).unwrap();
    assert!(!exited(&mut home.start()).await);
    assert!(TcpStream::connect(home.http).is_err());
    assert!(
        Command::new(BIN)
            .args(["maintenance", "--help"])
            .output()
            .unwrap()
            .stdout
            .windows(8)
            .any(|w| w == b"activate")
    );
}

#[tokio::test]
async fn reverse_drain_stops_admission_and_settles_an_accepted_round() {
    let home = Home::new().await;
    let mut daemon = home.start();
    let active = home.status("active").await;
    let mut worker = home.remote();
    let (socket, _) = home.server.request().await;
    timeout(Duration::from_secs(10), async {
        while get(home.http, "/api/workers")["node_count"] != 1 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    home.change("drain", &active);
    assert!(http_response(home.rpc, "/internal/v1/ws").starts_with("HTTP/1.1 503"));
    timeout(Duration::from_secs(3), async {
        while TcpStream::connect(home.http).is_ok() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    respond(socket, &["to_raw_number(volume)"]).await;
    assert!(exited(&mut daemon).await);
    worker.kill().await.unwrap();
    home.arm();
    let db = sqlite::open_read_only(&home.db, &Default::default()).unwrap();
    let count = || {
        db.query_row(
            "SELECT count(*) FROM mining_round_metrics WHERE job_id=?",
            [home.job],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(count(), 1);
    let data = home.snapshot();
    let mut held = home.start();
    let status = home.status("held").await;
    assert_ne!(active["instance_id"], status["instance_id"]);
    home.isolated_after_drain(&data).await;
    assert_eq!(count(), 1);
    held.kill().await.unwrap();
}

#[tokio::test]
async fn plain_start_still_runs_without_the_control_socket_and_honors_auth_and_logs() {
    let home = Home::new().await;
    let root = home.server.dir.path();
    let original = fs::read_to_string(&home.config).unwrap();
    let cfg = format!(
        "{}\n[[auth.api_tokens]]\nname='read'\nrole='readonly'\ntoken_hash='sha256:{}'\n",
        original.replace("[paths]", "[paths]\nlog_dir='service-logs'"),
        "a".repeat(64)
    );
    atomic_write_str(&home.config, &cfg).unwrap();
    let mut ordinary = tokio::process::Command::new(BIN)
        .env_remove("QSUITE_LOCAL_CONTROL")
        .env("RUST_LOG", "info")
        .arg("--config")
        .arg(&home.config)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(10), async {
        while TcpStream::connect(home.http).is_err() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(get(home.http, "/api/health")["build_id"], QSUITE_BUILD_ID);
    assert!(http_response(home.http, "/api/workers").starts_with("HTTP/1.1 401"));
    assert!(root.join("auth_session.key").is_file());
    assert!(!root.join("qsuited.control").exists());
    assert!(!home.ctl(&["status"], &[]).status.success());
    assert!(
        Command::new("kill")
            .args(["-TERM", &ordinary.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(exited(&mut ordinary).await);
    assert!(fs::read_dir(root.join("service-logs")).unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("qsuited.log.")
    }));
    assert_eq!(fs::read_to_string(&home.config).unwrap(), cfg);
}

#[tokio::test]
async fn prepare_rejects_wrong_version_uninitialized_store_and_invalid_dependencies() {
    let home = Home::new().await;
    let root = home.server.dir.path();
    let digest = home.database_digest();
    let prepare = [
        "prepare",
        "--build-id",
        QSUITE_BUILD_ID,
        "--database-sha256",
        &digest,
    ];
    assert!(!home.ctl(&prepare[..3], &[]).status.success());
    assert!(
        !home
            .ctl(
                &[
                    "prepare",
                    "--build-id",
                    "wrong-build",
                    "--database-sha256",
                    &digest
                ],
                &[]
            )
            .status
            .success()
    );
    let original = fs::read_to_string(&home.config).unwrap();
    let other = root.join("other.toml");
    atomic_write_str(&other, &original).unwrap();
    assert!(
        !Command::new(BIN)
            .arg("--config")
            .arg(other)
            .arg("maintenance")
            .args(prepare)
            .status()
            .unwrap()
            .success()
    );
    let invalid = original.replace(
        &worker::binary().display().to_string(),
        &root.join("index.html").display().to_string(),
    );
    atomic_write_str(&home.config, &invalid).unwrap();
    assert!(!home.ctl(&prepare, &[]).status.success());
    atomic_write_str(
        &home.config,
        &format!(
            "{original}\n[lightgbm]\nlibrary_path='{}'\n",
            root.join("missing.so").display()
        ),
    )
    .unwrap();
    assert!(!home.ctl(&prepare, &[]).status.success());
    let empty = root.join("empty");
    fs::create_dir(&empty).unwrap();
    atomic_write_str(
        &home.config,
        &format!("[paths]\nhome_dir='{}'\n", root.display()),
    )
    .unwrap();
    let old_db = root.join("db");
    fs::rename(&old_db, empty.join("db")).unwrap();
    fs::create_dir(&old_db).unwrap();
    fs::write(&home.db, []).unwrap();
    assert!(!home.ctl(&prepare, &[]).status.success());
    assert_eq!(fs::metadata(&home.db).unwrap().len(), 0);
    assert!(!root.join("qsuited.toml.normal").exists());
}

#[tokio::test]
async fn tamper_missing_configuration_and_invalid_socket_input_cannot_open_admission() {
    use std::os::unix::net::UnixStream;
    let home = Home::new().await;
    let data = home.snapshot();
    let root = home.server.dir.path();
    let saved = root.join("qsuited.toml.normal");
    fs::copy(&home.config, &saved).unwrap();
    assert!(!exited(&mut home.start()).await);
    fs::remove_file(&saved).unwrap();
    home.arm();
    let mut daemon = home.start();
    let held = home.status("held").await;
    assert!(
        !home
            .apply("finish", &held, &home.proof("finish"))
            .status
            .success()
    );
    let lock = root.join("qsuited.lock");
    let owner = fs::read(&lock).unwrap();
    fs::write(&lock, b"{}").unwrap();
    assert!(!home.ctl(&["status"], &[]).status.success());
    fs::write(&lock, owner).unwrap();
    for raw in [
        br#"{"Prepare":{"build_id":"offline"}}"#.as_slice(),
        &[b'x'; 8192],
    ] {
        let mut socket = UnixStream::connect(root.join("qsuited.control")).unwrap();
        socket.write_all(raw).unwrap();
        socket.shutdown(std::net::Shutdown::Write).unwrap();
        let mut reply = String::new();
        socket.read_to_string(&mut reply).unwrap();
        assert!(reply.is_empty() || reply.contains("rejected"));
    }
    let temporary = fs::read(&home.config).unwrap();
    fs::write(
        &home.config,
        [temporary.as_slice(), b"\n# changed"].concat(),
    )
    .unwrap();
    assert!(!home.ctl(&["status"], &[]).status.success());
    daemon.kill().await.unwrap();
    assert!(!exited(&mut home.start()).await);
    fs::write(&home.config, &temporary).unwrap();
    let old = root.join("held-original");
    fs::rename(&saved, &old).unwrap();
    fs::copy(&old, &saved).unwrap();
    assert_ne!(inode(&saved), inode(&old));
    assert!(!exited(&mut home.start()).await);
    fs::remove_file(&home.config).unwrap();
    assert!(!exited(&mut home.start()).await);
    home.isolated(&data).await;
}
