//! Exercise the production wave via HTTP. The local model stops at the
//! response boundary so that publication can win the first binding race.
mod common;
#[path = "mining_market_lock/drained_cancel.rs"]
mod drained_cancel;
#[path = "mining_market_lock/gp_lock.rs"]
mod gp_lock;
#[path = "mining_market_lock/gru_lock.rs"]
mod gru_lock;
#[path = "../../../crates/qsuite-jobs/tests/common/market.rs"]
mod market;
#[path = "mining_market_lock/outer_retry.rs"]
mod outer_retry;
#[path = "mining_market_lock/wave_cursor.rs"]
mod wave_cursor;

use axum::{
    Json, Router,
    http::{Method, StatusCode},
};
use common::{api, get, worker};
use qsuite_factor_service::{FactorService, MiningRunStatus};
use qsuite_jobs::{JobManager, JobsConfig, UpdateSiteSettingsInput};
use qsuite_storage::{
    config,
    tasks::{MARKET_LOCK_WAIT, TaskStatus, TaskStore},
};
use qsuite_store::DataStore;
use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot, watch},
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(45);
type Scheduler = (
    watch::Sender<bool>,
    tokio::task::JoinHandle<qsuite_jobs::Result<()>>,
);
struct Fixture {
    dir: tempfile::TempDir,
    path: PathBuf,
    store: DataStore,
    endpoint: String,
    calls: Arc<AtomicUsize>,
    responses: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new() -> Self {
        Self::with_stocks(10).await
    }
    async fn with_stocks(stocks: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("isolated.toml");
        qsuite_storage::fs::atomic_write_str(
            &path,
            "[paths]\nhome_dir='home'\nmarket_dir='market'\n[worker]\ncompute_threads=2\n[llm.api_keys]\ndeepseek='mock-cli-key'\n",
        )
        .unwrap();
        let store = market::fixture(&dir.path().join("market"), stocks);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let (tx, responses) = mpsc::unbounded_channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let received = calls.clone();
        let router = Router::new().fallback(move || {
            let call = received.fetch_add(1, Ordering::SeqCst);
            let tx = tx.clone();
            async move {
                let (release, ready) = oneshot::channel();
                tx.send(release).unwrap();
                ready.await.unwrap();
                let expressions = if call == 0 {
                    [
                        "to_raw_number(volume)",
                        "ts_ret(close, 1)",
                        "ts_ret(open, 2)",
                        "ts_mean(to_raw_number(volume), 2)",
                    ]
                } else {
                    // Distinct inputs force evaluation again in wave two.
                    [
                        "ts_ret(open, 1)",
                        "ts_ret(close, 2)",
                        "ts_ret(open, 3)",
                        "ts_ret(close, 3)",
                    ]
                };
                let candidates = expressions.map(|expr| {
                    json!({
                        "hypothesis": "offline",
                        "expr_toml": format!("[steps]\noutput = '{expr}'")
                    })
                });
                Json(json!({
                    "choices": [{"message": {"content": json!({"candidates": candidates}).to_string()}}],
                    "usage": {
                        "prompt_tokens": 11004, "prompt_cache_hit_tokens": 0,
                        "prompt_cache_miss_tokens": 11004, "completion_tokens": 820, "cost": "1.25"
                    }
                }))
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self {
            dir,
            path,
            store,
            endpoint,
            calls,
            responses,
            server,
        }
    }
    fn open(&self, local: bool) -> (JobManager, Router) {
        let mut cfg = JobsConfig::new(config::resolve(Some(self.path.clone())).unwrap());
        cfg.qworker_bin = worker::binary();
        cfg.worker.local_enabled = local;
        cfg.shutdown_grace_secs = 2;
        cfg.llm_api_keys
            .insert("deepseek".into(), "mock-cli-key".into());
        let m = JobManager::new(cfg).unwrap();
        m.disable_auto_dispatch();
        let mut provider = m.store().get_provider("deepseek").unwrap().input;
        provider.endpoint = self.endpoint.clone();
        m.store().update_provider("deepseek", &provider).unwrap();
        if local {
            m.update_site_settings(UpdateSiteSettingsInput {
                local_enabled: Some(true),
                ..Default::default()
            })
            .unwrap();
        }
        let router = qsuited::http::build_router(m.clone(), self.dir.path().join("web"));
        (m, router)
    }
    async fn request(&mut self) -> oneshot::Sender<()> {
        timeout(LIMIT, self.responses.recv())
            .await
            .unwrap()
            .unwrap()
    }
    fn assert_calls(&self, expected: usize) {
        assert_eq!(self.calls.load(Ordering::SeqCst), expected);
        assert!(self.responses.is_empty());
    }
}

// Drop a real HTTP observer after the status line, then reconnect over a
// distinct socket. Neither connection owns the asynchronously submitted job.
async fn disconnect_and_reconnect(router: Router, id: i64) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    timeout(LIMIT, async {
        for disconnect in [true, false] {
            let mut socket = TcpStream::connect(address).await.unwrap();
            let request = format!(
                "GET /api/tasks/{id} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
            );
            socket.write_all(request.as_bytes()).await.unwrap();
            let mut status = [0; 12];
            socket.read_exact(&mut status).await.unwrap();
            assert_eq!(&status, b"HTTP/1.1 200");
            if !disconnect {
                let mut reply = String::new();
                socket.read_to_string(&mut reply).await.unwrap();
                assert!(reply.contains("\"wait_reason\":\"backoff\""), "{reply}");
            }
        }
    })
    .await
    .unwrap();
    server.abort();
    let _ = server.await;
}
async fn create_arena(router: &Router) -> i64 {
    let arena = api(
        router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market":"cn_a","name":"market_lock","universe":"all-stock","benchmark":"000300.SH",
            "neutralize":"none","start_date":"2024-01-05","end_date":"2024-01-24","ic_horizon":5
        })),
        StatusCode::CREATED,
    )
    .await;
    arena["id"].as_i64().unwrap()
}
async fn submit(router: &Router) -> (i64, i64, i64) {
    let aid = create_arena(router).await;
    let proposal = api(
        router,
        Method::POST,
        &format!("/api/mining-arenas/{aid}/llm-proposals"),
        Some(
            json!({"topic":"offline","requested_model_id":1,"max_candidates":4,
                    "batch_size":4,"max_rounds":1,"auto_flip_sign":false}),
        ),
        StatusCode::CREATED,
    )
    .await;
    let pid = proposal["id"].as_i64().unwrap();
    let approved = api(
        router,
        Method::POST,
        &format!("/api/llm-proposals/{pid}/approve"),
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    (approved["job_id"].as_i64().unwrap(), aid, pid)
}
async fn wait(mut condition: impl FnMut() -> bool) {
    timeout(LIMIT, async {
        while !condition() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn start(m: &JobManager) -> Scheduler {
    let (stop, rx) = watch::channel(false);
    let manager = m.clone();
    let handle = tokio::spawn(async move { manager.run_scheduler(rx).await });
    wait(|| m.is_scheduler_running()).await;
    (stop, handle)
}
async fn shutdown((stop, handle): Scheduler) {
    stop.send_replace(true);
    timeout(LIMIT, handle).await.unwrap().unwrap().unwrap();
}
async fn waiting(m: &JobManager, id: i64, reason: &str) -> i64 {
    wait(|| m.task(id).unwrap().wait_reason.as_deref() == Some(reason)).await;
    m.store().get_job(id).unwrap().current_run_id.unwrap()
}
fn check_unsettled(m: &JobManager, id: i64, run: i64, status: MiningRunStatus) {
    let store = m.factor_service();
    let r = store.get_mining_run(run).unwrap();
    assert_eq!(r.status, status);
    assert_eq!(
        (r.rounds_completed, r.total_generated, r.total_accepted),
        (0, 0, 0)
    );
    assert_eq!((r.prompt_tokens, r.completion_tokens), (11004, 820));
    assert_eq!(store.count_mining_attempts(run).unwrap(), (0, 0));
    let job = m.store().get_job(id).unwrap();
    assert_eq!(job.current_run_id, Some(run));
    assert_eq!(
        (
            job.total_rounds,
            job.total_generated,
            job.total_output_tokens
        ),
        (0, 0, 0)
    );
    assert!(job.total_cost.is_zero());
    let ledger: (i64, i64, i64) = m.db_pool().read().query_row(
        "SELECT (SELECT count(*) FROM mining_requests WHERE task_id=?1 AND run_id=?2 AND reconcile_status='confirmed' AND response_json IS NOT NULL),
                (SELECT count(*) FROM mining_messages WHERE run_id=?2 AND role='assistant' AND cached_tokens=0),
                (SELECT count(*) FROM mining_round_metrics WHERE job_id=?1)",
        [id, run], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    assert_eq!(ledger, (1, 1, 0));
    assert!(m.task(id).unwrap().wait_reason.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn confirmed_cancellation_closes_the_current_run_even_across_shutdown() {
    for edge in [
        "cancel_then_drain",
        "drain_then_cancel",
        "archive",
        "bound",
        "proposal",
    ] {
        let mut f = Fixture::new().await;
        let (m, router) = f.open(false);
        let (id, arena, proposal) = submit(&router).await;
        let scheduler = start(&m).await;
        let response = f.request().await;
        let writer = (edge != "bound").then(|| f.store.begin_publish().unwrap());
        response.send(()).unwrap();
        let run = waiting(
            &m,
            id,
            if writer.is_some() {
                "backoff"
            } else {
                "worker"
            },
        )
        .await;
        if edge == "drain_then_cancel" {
            scheduler.0.send_replace(true);
            wait(|| {
                std::fs::read_to_string(m.layout().task_log_path(id))
                    .is_ok_and(|s| s.contains("daemon shutting down"))
            })
            .await;
        }
        match edge {
            "archive" => {
                api(
                    &router,
                    Method::PUT,
                    &format!("/api/mining-arenas/{arena}"),
                    Some(json!({"status":"archived"})),
                    StatusCode::OK,
                )
                .await
            }
            "proposal" => {
                api(
                    &router,
                    Method::POST,
                    &format!("/api/llm-proposals/{proposal}/cancel"),
                    Some(json!({})),
                    StatusCode::OK,
                )
                .await
            }
            _ => {
                api(
                    &router,
                    Method::POST,
                    &format!("/api/jobs/{id}/cancel"),
                    None,
                    StatusCode::OK,
                )
                .await
            }
        };
        shutdown(scheduler).await;
        assert_eq!(m.task(id).unwrap().status, TaskStatus::Cancelled, "{edge}");
        let log = std::fs::read_to_string(m.layout().task_log_path(id)).unwrap();
        assert!(!log.contains("Query returned no rows"), "{log}");
        check_unsettled(&m, id, run, MiningRunStatus::Stopped);
        drop((router, m, writer));
        let (m, _) = f.open(false);
        assert_eq!(m.task(id).unwrap().status, TaskStatus::Cancelled);
        check_unsettled(&m, id, run, MiningRunStatus::Stopped);
        f.assert_calls(1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn confirmed_restart_uses_first_lock_time_and_reports_typed_timeout() {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(false);
    let (id, _, _) = submit(&router).await;
    let scheduler = start(&m).await;
    let response = f.request().await;
    let writer = f.store.begin_publish().unwrap();
    response.send(()).unwrap();
    let run = waiting(&m, id, "backoff").await;
    shutdown(scheduler).await;
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Running);
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);
    let n = m.db_pool().write_tx(|tx| tx.execute(
        "UPDATE task_events SET created_at='2000-01-01T00:00:00Z' WHERE task_id=?1 AND detail_json=?2",
        rusqlite::params![id, MARKET_LOCK_WAIT],
    )).unwrap();
    assert_eq!(n, 1);
    drop((m, router));
    let (m, router) = f.open(false);
    let scheduler = start(&m).await;
    wait(|| m.task(id).unwrap().status == TaskStatus::Failed).await;
    shutdown(scheduler).await;
    drop(writer);
    let message = "market snapshot binding timed out after 1800s (data store lock busy)";
    for endpoint in ["jobs", "tasks"] {
        let view = get(&router, &format!("/api/{endpoint}/{id}")).await;
        assert_eq!(view["error_message"], message);
    }
    check_unsettled(&m, id, run, MiningRunStatus::Failed);
    f.assert_calls(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn corrupt_publication_fails_binding_without_retry_or_parse_error() {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(false);
    let (id, _, _) = submit(&router).await;
    let scheduler = start(&m).await;
    let request = f.request().await;
    let writer = f.store.begin_publish().unwrap();
    request.send(()).unwrap();
    let run = waiting(&m, id, "backoff").await;
    std::fs::write(f.store.manifest_path(), b"{").unwrap();
    drop(writer);
    wait(|| m.task(id).unwrap().status == TaskStatus::Failed).await;
    shutdown(scheduler).await;
    for endpoint in ["jobs", "tasks"] {
        let view = get(&router, &format!("/api/{endpoint}/{id}")).await;
        assert_eq!(view["error_message"], "mining storage error");
    }
    check_unsettled(&m, id, run, MiningRunStatus::Failed);
    f.assert_calls(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn bound_restart_cannot_replace_a_lost_snapshot_even_under_publish_lock() {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(false);
    let (id, _, _) = submit(&router).await;
    let scheduler = start(&m).await;
    f.request().await.send(()).unwrap();
    let run = waiting(&m, id, "worker").await;
    shutdown(scheduler).await;
    let stopped = m.factor_service().get_mining_run(run).unwrap();
    assert_eq!(stopped.status, MiningRunStatus::Stopped);
    drop((router, m));

    let pinned = f.store.current_manifest_id().unwrap().unwrap();
    let mut manifest = f.store.read_manifest().unwrap();
    manifest.generated_at = "2026-04-03T00:00:00Z".into();
    f.store.begin_publish().unwrap().commit(manifest).unwrap();
    assert_ne!(f.store.current_manifest_id().unwrap().unwrap(), pinned);
    let writer = f.store.begin_publish().unwrap();
    let archived = f
        .store
        .root()
        .join(format!("manifest.history/{pinned}.json"));
    assert!(archived.is_file());
    std::fs::write(archived, b"{}").unwrap();
    let (m, router) = f.open(false);
    let scheduler = start(&m).await;
    wait(|| m.task(id).unwrap().status == TaskStatus::Failed).await;
    shutdown(scheduler).await;
    drop(writer);
    let view = get(&router, &format!("/api/jobs/{id}")).await;
    // Checkpoint validation fails before a new wave can even start.
    let error = view["error_message"].as_str().unwrap();
    assert!(
        error.contains("missing or corrupt pinned market snapshot"),
        "{error}"
    );
    assert_eq!(m.factor_service().get_mining_run(run).unwrap(), stopped);
    let checkpoint: String = m
        .db_pool()
        .read()
        .query_row(
            "SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(checkpoint, pinned);
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);
    f.assert_calls(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancellation_recovery_is_epoch_fenced_and_preserves_finished_runs() {
    // Stand in for the two sides of the writer race. Once completion or
    // failure has committed, later parent cancellation must not rewrite it.
    for status in ["running", "completed", "failed", "race"] {
        let f = Fixture::new().await;
        let (m, router) = f.open(false);
        let (id, arena, _) = submit(&router).await;
        let store = m.factor_service();
        let create = || qsuite_factor_service::CreateMiningRunInput {
            model: "local",
            endpoint: "",
            config_hash: "test",
            config_toml: "",
        };
        let prior = store.create_mining_run_in_arena(arena, create()).unwrap();
        let job = m.store().get_job(id).unwrap();
        assert!(
            m.store()
                .create_mining_run_for_job(&m.task(id).unwrap(), &job, create())
                .is_err()
        );
        let claimed = m
            .db_pool()
            .write_tx(|tx| TaskStore::claim_next_task_in(tx, 1, "2025-01-01T00:00:00Z"))
            .unwrap()
            .unwrap();
        assert_eq!(claimed.task_id, id);
        let run = m
            .store()
            .create_mining_run_for_job(&claimed, &job, create())
            .unwrap();
        assert!(
            m.store()
                .create_mining_run_for_job(&claimed, &job, create())
                .is_err()
        );
        let epoch = claimed.run_epoch;
        if status == "race" {
            let scoped = FactorService::from_pool(m.db_pool().for_task(id, epoch));
            let barrier = std::sync::Barrier::new(2);
            let completed = std::thread::scope(|threads| {
                let writer = threads.spawn(|| {
                    barrier.wait();
                    scoped.update_mining_run(qsuite_factor_service::UpdateMiningRunInput {
                        run_id: run.id,
                        status: MiningRunStatus::Completed,
                        rounds_completed: 0,
                        total_generated: 0,
                        total_accepted: 0,
                        prompt_tokens: 0,
                        completion_tokens: 0,
                    })
                });
                barrier.wait();
                m.cancel(id, claimed.state_version).unwrap();
                writer.join().unwrap()
            });
            let current = store.get_mining_run(run.id).unwrap();
            if let Ok(finished) = completed {
                assert_eq!(current, finished);
            } else {
                assert_eq!(current.status, MiningRunStatus::Stopped);
            }
            assert_eq!(m.task(id).unwrap().status, TaskStatus::Cancelled);
            assert_eq!(store.get_mining_run(prior.id).unwrap(), prior);
            f.assert_calls(0);
            continue;
        }
        m.db_pool()
            .write_tx(|tx| -> qsuite_jobs::Result<()> {
                tx.execute(
                    "UPDATE mining_runs SET status=?1 WHERE id=?2",
                    rusqlite::params![status, run.id],
                )?;
                TaskStore::cancel_task_in(
                    tx,
                    id,
                    None,
                    None,
                    Some("user_stopped"),
                    "2025-01-01T00:00:01Z",
                )?;
                FactorService::stop_cancelled_mining_run_in(tx, id, epoch - 1)?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store.get_mining_run(run.id).unwrap().status.to_string(),
            status
        );
        assert!(
            m.db_pool()
                .for_task(id, epoch)
                .write_tx(|_| Ok::<_, rusqlite::Error>(()))
                .is_err()
        );
        drop((m, router, store));
        let (m, _) = f.open(false);
        let current = m.task(id).unwrap();
        assert_eq!(current.status, TaskStatus::Cancelled);
        assert_eq!(current.run_epoch, epoch + 1);
        let fs = m.factor_service();
        assert_eq!(fs.get_mining_run(prior.id).unwrap(), prior);
        let after = fs.get_mining_run(run.id).unwrap();
        assert_eq!(
            after.status.to_string(),
            if status == "running" {
                "stopped"
            } else {
                status
            }
        );
        m.recover_running_jobs().unwrap();
        assert_eq!(fs.get_mining_run(run.id).unwrap(), after);
        assert_eq!(
            m.db_pool()
                .read()
                .query_row("SELECT count(*) FROM mining_runs", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            2
        );
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn queued_cancel_and_idempotent_retry_never_resurrect_the_original() {
    let mut f = Fixture::new().await;
    let (m, router) = f.open(false);
    let (id, _, _) = submit(&router).await;
    let first = start(&m).await;
    let request = f.request().await;
    let writer = f.store.begin_publish().unwrap();
    request.send(()).unwrap();
    let run = waiting(&m, id, "backoff").await;
    shutdown(first).await;
    drop((m, router));
    let (m, _) = f.open(true);
    let queued = m.task(id).unwrap();
    assert_eq!(queued.status, TaskStatus::Queued);
    m.cancel(id, queued.state_version).unwrap();
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);
    let retry = m.retry(id, "retry-once").unwrap();
    assert_eq!(m.retry(id, "retry-once").unwrap().task_id, retry.task_id);
    assert_ne!(retry.task_id, id);
    drop(writer);
    let second = start(&m).await;
    f.request().await.send(()).unwrap();
    wait(|| m.task(retry.task_id).unwrap().status == TaskStatus::Completed).await;
    shutdown(second).await;
    assert_eq!(m.task(id).unwrap().status, TaskStatus::Cancelled);
    check_unsettled(&m, id, run, MiningRunStatus::Stopped);
    let done = m.store().get_job(retry.task_id).unwrap();
    assert_eq!((done.total_rounds, done.total_output_tokens), (1, 820));
    assert_eq!(done.total_cost.to_string(), "1.25");
    f.assert_calls(2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn released_after_restart_matches_unlocked_candidates_without_another_request() {
    let mut reference = None;
    for interrupted in [false, true] {
        let mut f = Fixture::new().await;
        let (m, router) = f.open(true);
        let (id, _, _) = submit(&router).await;
        let scheduler = start(&m).await;
        let request = f.request().await;
        let writer = interrupted.then(|| f.store.begin_publish().unwrap());
        let run = m.store().get_job(id).unwrap().current_run_id.unwrap();
        request.send(()).unwrap();
        let (m, scheduler) = if let Some(writer) = writer {
            assert_eq!(waiting(&m, id, "backoff").await, run);
            disconnect_and_reconnect(router.clone(), id).await;
            assert_eq!(m.task(id).unwrap().status, TaskStatus::Running);
            f.assert_calls(1);
            shutdown(scheduler).await;
            check_unsettled(&m, id, run, MiningRunStatus::Stopped);
            drop((router, m));
            let (m, _) = f.open(true);
            let scheduler = start(&m).await;
            assert_eq!(waiting(&m, id, "backoff").await, run);
            let mut manifest = f.store.read_manifest().unwrap();
            manifest.generated_at = "2026-04-02T00:00:00Z".into();
            writer.commit(manifest).unwrap();
            (m, scheduler)
        } else {
            (m, scheduler)
        };
        wait(|| m.task(id).unwrap().status == TaskStatus::Completed).await;
        shutdown(scheduler).await;
        let job = m.store().get_job(id).unwrap();
        assert_eq!(
            (
                job.total_rounds,
                job.total_generated,
                job.total_output_tokens
            ),
            (1, 4, 820)
        );
        assert_eq!(job.total_cost.to_string(), "1.25");
        let fs = m.factor_service();
        let result = fs.get_mining_run(run).unwrap();
        assert_eq!(result.status, MiningRunStatus::Completed);
        assert_eq!(
            (
                result.total_generated,
                result.prompt_tokens,
                result.completion_tokens
            ),
            (4, 11004, 820)
        );
        let rows = fs
            .list_mining_attempts(run)
            .unwrap()
            .into_iter()
            .map(|a| (a.candidate_index, a.expr_hash, a.outcome))
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 4);
        if let Some(previous) = reference.replace(rows.clone()) {
            assert_eq!(previous, rows);
        }
        let summary: (i64, i64, i64, i64, i64, i64, String) = m
            .db_pool()
            .read()
            .query_row(
                "SELECT input_cache_hit_tokens,input_cache_miss_tokens,output_tokens,
             (SELECT count(*) FROM mining_requests WHERE task_id=?1),
             (SELECT count(*) FROM task_events WHERE task_id=?1 AND event_kind='snapshot_bound'),
             (SELECT count(*) FROM mining_round_metrics WHERE job_id=?1),
             (SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?1)
             FROM mining_round_metrics WHERE job_id=?1",
                [id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            summary,
            (
                0,
                11004,
                820,
                1,
                1,
                1,
                f.store.current_manifest_id().unwrap().unwrap()
            )
        );
        f.assert_calls(1);
    }
}
