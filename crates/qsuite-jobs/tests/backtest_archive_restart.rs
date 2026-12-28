#[path = "common/market.rs"]
mod market;
#[path = "common/worker.rs"]
mod worker;

use qsuite_backtest_store::{BacktestTaskStatus, CreateStrategyInput};
use qsuite_factor_service::{
    CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{PathSource, StorageLayout, tasks::TaskStats};
use std::time::Duration;
use tokio::sync::{oneshot, watch};

async fn start(manager: JobManager) -> (watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let (stop, shutdown) = watch::channel(false);
    let (ready, started) = oneshot::channel();
    let scheduler = tokio::spawn(async move {
        manager
            .run_scheduler_with_ready(shutdown, Some(ready))
            .await
            .unwrap();
    });
    started.await.unwrap();
    (stop, scheduler)
}

async fn completed(manager: &JobManager, id: i64) -> i64 {
    let store = manager.backtest_store();
    let mut changes = manager.backtest_updates();
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let task = store.get_backtest_task(id).unwrap();
            match task.status {
                BacktestTaskStatus::Queued | BacktestTaskStatus::Running => {
                    changes.changed().await.unwrap()
                }
                BacktestTaskStatus::Completed => return task.run_id.unwrap(),
                _ => panic!("unexpected backtest outcome: {task:?}"),
            }
        }
    })
    .await
    .unwrap()
}

fn stats(manager: &JobManager, id: i64) -> TaskStats {
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT * FROM task_stats WHERE task_id=?",
            [id],
            TaskStats::from_row,
        )
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_preserves_result_and_charges_but_explicit_retry_runs_once() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let market = market::fixture(&layout.market_dir(), 4);
    let first_pin = market.current_manifest_id().unwrap().unwrap();
    let mut cfg = JobsConfig::new(layout.clone());
    cfg.qworker_bin = worker::binary();
    cfg.worker.compute_threads = Some(2);
    let m = JobManager::new(cfg.clone()).unwrap();
    m.factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "test",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "test".into(),
                start_date: "2024-01-05".into(),
                end_date: Some("2024-01-20".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let template = qsuite_strategy_compiler::builtin_strategy_templates()
        .into_iter()
        .find(|t| t.key == "blank_skeleton")
        .unwrap();
    m.backtest_store()
        .create_strategy(&CreateStrategyInput {
            name: "demo".into(),
            source_code: template.source_code.into(),
            param_specs: template.param_specs,
            ..Default::default()
        })
        .unwrap();
    let detail = m.compile_strategy("demo".into(), None).await.unwrap();
    assert!(detail.latest_build.is_some(), "{detail:?}");
    let (stop, scheduler) = start(m.clone()).await;
    let task = m
        .submit_backtest_tasks(
            "test".into(),
            Some("trial".into()),
            "demo".into(),
            None,
            Default::default(),
            None,
        )
        .await
        .unwrap()
        .remove(0);
    let run = completed(&m, task.id).await;
    stop.send_replace(true);
    scheduler.await.unwrap();

    let original = m.backtest_store().get_run(&run.to_string()).unwrap();
    let charged = stats(&m, task.id);
    let done = m.task(task.id).unwrap();
    assert!(charged.is_finalized && charged.total_wall_ms > 0);
    assert!(charged.total_core_secs > 0.0);
    assert_eq!(charged.llm_cost_usd, "0");
    drop(m);

    let second_pin = market::fixture(&layout.market_dir(), 5)
        .current_manifest_id()
        .unwrap()
        .unwrap();
    assert_ne!(first_pin, second_pin);
    let m = JobManager::new(cfg).unwrap();
    let (stop, scheduler) = start(m.clone()).await;
    let retry = m.retry(task.id, "repeat").unwrap();
    assert_eq!(retry.source_task_id, Some(task.id));
    assert_eq!(m.retry(task.id, "repeat").unwrap().task_id, retry.task_id);
    let second = completed(&m, retry.task_id).await;
    stop.send_replace(true);
    scheduler.await.unwrap();

    assert_ne!(run, second);
    assert_eq!(m.backtest_store().list_runs(None).unwrap().len(), 2);
    assert_eq!(
        m.backtest_store().get_run(&run.to_string()).unwrap(),
        original
    );
    assert_eq!(m.task(task.id).unwrap(), done);
    assert_eq!(stats(&m, task.id), charged);
    for (id, pin) in [(task.id, first_pin), (retry.task_id, second_pin)] {
        let db = m.db_pool().read();
        let counts: (i64, i64, i64, String) = db.query_row(
            "SELECT (SELECT count(*) FROM task_events WHERE task_id=?1 AND to_status='running'),
                    (SELECT count(*) FROM task_events WHERE task_id=?1 AND to_status='completed'),
                    json_extract(s.biz_counters_json,'$.compute.RunBacktest.attempts'),c.snapshot_ref
               FROM task_stats s JOIN task_checkpoints c USING(task_id) WHERE s.task_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap();
        assert_eq!(counts, (1, 1, 1, pin));
    }
}
