mod common;
#[expect(dead_code, reason = "only the synthetic market is needed here")]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, get};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    tasks::{TaskCheckpoint, TaskStatus},
};
use qsuited::http::build_router;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

const RUNS: &str = "/api/mining-arenas/offline/gp-runs";

struct Service {
    manager: JobManager,
    router: Router,
    stop: watch::Sender<bool>,
    scheduler: JoinHandle<qsuite_jobs::Result<()>>,
}

impl Service {
    async fn start(dir: &tempfile::TempDir) -> Self {
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        let mut config = JobsConfig::new(layout);
        config.qworker_bin = common::worker::binary();
        config.worker.local_enabled = false;
        config.worker.compute_threads = Some(1);
        let manager = JobManager::new(config).unwrap();
        let router = build_router(manager.clone(), dir.path().join("web"));
        let (stop, shutdown) = watch::channel(false);
        let (notify, ready) = oneshot::channel();
        let owner = manager.clone();
        let scheduler =
            tokio::spawn(
                async move { owner.run_scheduler_with_ready(shutdown, Some(notify)).await },
            );
        ready.await.unwrap();
        Self {
            manager,
            router,
            stop,
            scheduler,
        }
    }

    async fn submit(&self) -> i64 {
        workbench::market_fixture(self.manager.layout(), 72, true);
        api(
            &self.router,
            Method::POST,
            "/api/mining-arenas",
            Some(json!({
                "name": "offline", "universe": "all-stock", "benchmark": "000300.SH",
                "start_date": "2024-01-04", "end_date": "2024-06-18",
                "neutralize": "none", "ic_horizon": 5
            })),
            StatusCode::CREATED,
        )
        .await;
        let run = api(
            &self.router,
            Method::POST,
            RUNS,
            Some(json!({"config": {"name": "pause", "evolution": {
                "population_size": 12, "generations": 4, "rng_seed": 42
            }}})),
            StatusCode::ACCEPTED,
        )
        .await;
        let id = run["task_id"].as_i64().unwrap();
        self.wait(id, TaskStatus::Running).await;
        id
    }

    async fn command(&self, id: i64, action: &str) -> Value {
        api(
            &self.router,
            Method::POST,
            &format!("{RUNS}/{id}/{action}"),
            None,
            StatusCode::OK,
        )
        .await
    }

    async fn enable_worker(&self) {
        api(
            &self.router,
            Method::PUT,
            "/api/settings/site",
            Some(json!({"local_enabled": true})),
            StatusCode::OK,
        )
        .await;
    }

    async fn wait(&self, id: i64, status: TaskStatus) {
        let deadline = if status == TaskStatus::Cancelled {
            10
        } else {
            30
        };
        timeout(Duration::from_secs(deadline), async {
            loop {
                let t = self.manager.task(id).unwrap();
                if t.status == status
                    && (status != TaskStatus::Running || t.wait_reason.as_deref() == Some("worker"))
                {
                    if status == TaskStatus::Running {
                        assert!(self.manager.scheduler_demand().forecast_core_secs > 0.0);
                    }
                    return;
                }
                assert_ne!(t.status, TaskStatus::Failed, "{t:?}");
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("waiting for {status:?}: {:?}", self.manager.task(id)));
    }

    async fn pause_waiting(&self, id: i64) {
        let task = get(&self.router, &format!("/api/tasks/{id}")).await;
        assert_eq!(task["stage"], "gp_evolving");
        assert_eq!(task["wait_reason"], "worker");
        let forecast = self.manager.scheduler_demand().forecast_core_secs;
        assert_eq!(self.command(id, "pause").await["status"], "pausing");
        // Let the executor observe Pause before sending a distinct second signal.
        tokio::task::yield_now().await;
        let detail = get(&self.router, &format!("{RUNS}/{id}")).await;
        assert_eq!(detail["run"]["status"], "pausing");
        assert_eq!(detail["live_progress"]["generation"], 0);
        assert_eq!(self.manager.scheduler_demand().forecast_core_secs, forecast);
    }

    fn checkpoint(&self, id: i64) -> TaskCheckpoint {
        self.manager
            .db_pool()
            .read()
            .query_row(
                "SELECT * FROM task_checkpoints WHERE task_id=?",
                [id],
                TaskCheckpoint::from_row,
            )
            .unwrap()
    }

    async fn settled(&self, id: i64, status: &str, generations: i64) -> Value {
        let task = get(&self.router, &format!("/api/tasks/{id}")).await;
        let detail = get(&self.router, &format!("{RUNS}/{id}")).await;
        let run = &detail["run"];
        assert_eq!(task["status"], status);
        for field in [
            "status",
            "stage",
            "wait_reason",
            "progress_done",
            "progress_total",
            "error_message",
        ] {
            assert_eq!(task[field], run[field], "{field}");
        }
        assert!(task["error_message"].is_null());
        assert!(task["wait_reason"].is_null() && task["wait_started_at"].is_null());
        assert!(detail.get("live_progress").is_none());
        assert_eq!(run["generations_completed"], generations);
        assert_eq!(run["progress_done"], generations);
        assert_eq!(run["total_evaluated"], 12 * generations);
        assert_eq!(
            detail["generations"].as_array().unwrap().len() as i64,
            generations
        );
        assert_eq!(run["core_secs"], task["total_core_secs"]);
        // Each generation fits one request on this single-threaded worker.
        // Cost samples include a batch finished while pausing. Task counters
        // only accrue while running, so check those separately on resume.
        let samples: i64 = self
            .manager
            .db_pool()
            .read()
            .query_row(
                "SELECT coalesce(sum(sample_count), 0) FROM compute_cost_stats
             WHERE compute_kind='EvalGpBatch'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(samples, generations);
        let compute = &task["biz_counters"]["compute"];
        if generations == 0 {
            assert!(compute.is_null());
            assert_eq!(run["core_secs"], 0.0);
        } else if status == "completed" {
            assert!(run["core_secs"].as_f64().unwrap() > 0.0);
            assert_eq!(compute["EvalGpBatch"]["failures"], 0);
        }
        let demand = self.manager.scheduler_demand();
        assert!(
            demand.work.is_empty() && demand.releases.is_empty(),
            "{demand:?}"
        );
        assert_eq!(demand.scalable_core_secs().to_bits(), 0);
        assert_eq!(demand.forecast_core_secs.to_bits(), 0);
        assert_eq!(demand.forecast_parallelism, 0);
        for worker in self.manager.cluster_status().workers {
            assert_eq!(worker.active_batches, 0);
            assert!(worker.active_task_ids.is_empty());
        }
        task
    }

    async fn shutdown(&mut self) {
        self.stop.send_replace(true);
        timeout(Duration::from_secs(10), &mut self.scheduler)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!self.manager.is_scheduler_running());
    }
}

#[tokio::test]
async fn cancel_interrupts_gp_pause_without_a_worker() {
    let dir = tempfile::tempdir().unwrap();
    let mut service = Service::start(&dir).await;
    let id = service.submit().await;
    let pin = service.checkpoint(id);
    service.pause_waiting(id).await;
    service.command(id, "cancel").await;
    service.wait(id, TaskStatus::Cancelled).await;
    let cancelled = service.settled(id, "cancelled", 0).await;
    assert_eq!(service.command(id, "cancel").await["status"], "cancelled");
    assert_eq!(service.settled(id, "cancelled", 0).await, cancelled);
    assert_eq!(service.checkpoint(id), pin);
    service.shutdown().await;
}

#[tokio::test]
async fn cancel_racing_with_shutdown_wins_over_gp_pause() {
    let dir = tempfile::tempdir().unwrap();
    let mut service = Service::start(&dir).await;
    let id = service.submit().await;
    service.pause_waiting(id).await;
    let pin = service.checkpoint(id);
    let (reply, ()) = tokio::join!(service.command(id, "cancel"), async {
        service.stop.send_replace(true);
    });
    assert!(matches!(
        reply["status"].as_str(),
        Some("cancelling" | "cancelled")
    ));
    service.shutdown().await;
    assert_eq!(service.settled(id, "cancelled", 0).await["run_epoch"], 1);
    assert_eq!(service.checkpoint(id), pin);
}

#[tokio::test]
async fn shutdown_interrupts_gp_pause_and_preserves_the_input_cursor_for_resume() {
    let dir = tempfile::tempdir().unwrap();
    let mut service = Service::start(&dir).await;
    let id = service.submit().await;
    let pin = service.checkpoint(id);
    assert_eq!(pin.commit_seq, 1);
    assert!(pin.snapshot_ref.is_some());
    service.pause_waiting(id).await;
    service.shutdown().await;
    service.settled(id, "paused", 0).await;
    drop(service);

    let mut service = Service::start(&dir).await;
    assert_eq!(service.checkpoint(id), pin);
    assert_eq!(service.settled(id, "paused", 0).await["run_epoch"], 1);
    service.command(id, "resume").await;
    service.wait(id, TaskStatus::Running).await;
    service.enable_worker().await;
    service.wait(id, TaskStatus::Completed).await;
    let task = service.settled(id, "completed", 4).await;
    assert_eq!(task["run_epoch"], 2);
    assert_eq!(
        task["biz_counters"]["compute"]["EvalGpBatch"]["attempts"],
        4
    );
    let completed = service.checkpoint(id);
    assert_eq!(completed.commit_seq, 5);
    assert_eq!(completed.snapshot_ref, pin.snapshot_ref);
    service.shutdown().await;
}

#[tokio::test]
async fn pause_alone_finishes_the_admitted_generation_and_resumes_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut service = Service::start(&dir).await;
    let id = service.submit().await;
    service.pause_waiting(id).await;
    service.enable_worker().await;
    service.wait(id, TaskStatus::Paused).await;
    let task = service.settled(id, "paused", 1).await;
    let prior_attempts = task["biz_counters"]["compute"]["EvalGpBatch"]["attempts"]
        .as_i64()
        .unwrap_or(0);
    let paused = service.checkpoint(id);
    let state: qsuite_research::gp::GpCheckpointState =
        serde_json::from_str(&paused.cursor_json).unwrap();
    assert_eq!(
        (paused.commit_seq, state.generation, state.total_evaluated),
        (2, 1, 12)
    );
    assert_eq!(state.pending_population.len(), 12);
    service.command(id, "resume").await;
    service.wait(id, TaskStatus::Completed).await;
    let task = service.settled(id, "completed", 4).await;
    assert_eq!(
        task["biz_counters"]["compute"]["EvalGpBatch"]["attempts"],
        prior_attempts + 3
    );
    let resumed = service.checkpoint(id);
    service.shutdown().await;

    let reference = tempfile::tempdir().unwrap();
    let mut control = Service::start(&reference).await;
    let id = control.submit().await;
    control.enable_worker().await;
    control.wait(id, TaskStatus::Completed).await;
    let task = control.settled(id, "completed", 4).await;
    assert_eq!(
        task["biz_counters"]["compute"]["EvalGpBatch"]["attempts"],
        4
    );
    let continuous = control.checkpoint(id);
    assert_eq!(resumed.commit_seq, continuous.commit_seq);
    assert_eq!(resumed.cursor_json, continuous.cursor_json);
    control.shutdown().await;
}
