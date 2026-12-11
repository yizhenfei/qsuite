use qsuite_backtest_store::BacktestStore;
use qsuite_factor_store::{CreateMiningRunInput, FactorStore};
use qsuite_jobs::{
    CostPolicy, Job, JobManager, JobStatus, JobsConfig, JobsError, PricingSourceInput, Store,
    SubmitMiningJobRequest,
};
use qsuite_llm::{CompletionResponse, LlmError, LlmProvider, TokenUsage};
use qsuite_pricing::{ModelPriceSchedule, ParserLlmConfig, default_deepseek_schedules};
use qsuite_storage::{PathSource, StorageLayout};
use rusqlite::Connection;
use rust_decimal::Decimal;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tempfile::TempDir;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

const CONFIG: &str = "[llm]\nmodel = 'other-model'\napi_key = 'inline-test-secret'\n";
const CLI_KEY: &str = "cli-test-secret";

const SCRIPT: &str = r#"#!/bin/sh
set -eu
cd "${0%/*}"
start_run() {
    run_id=$1
    printf '{"event":"run_started","run_id":%s,"model":"deepseek-flash","timestamp":"2026-12-12T07:00:00Z"}\n' "$run_id" >&2
}
round() {
    printf '{"event":"round_completed","run_id":%s,"round_no":%s,"timestamp":"2026-12-12T07:00:00Z","generated":2,"accepted":%s,"gate1_failed":1,"input_cache_hit_tokens":0,"input_cache_miss_tokens":0,"output_tokens":%s,"timing":{"total_ms":10}}\n' "$run_id" "$1" "$2" "$3" >&2
}
wait_for_term() {
    while :; do /bin/sleep 0.02; done
}
trap 'printf "graceful TERM\n" >&2; exit 0' TERM
"#;

fn fixture(script: &str) -> (TempDir, JobsConfig) {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("qfactor");
    fs::write(&binary, format!("{SCRIPT}\n{script}\n")).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let config = JobsConfig {
        qfactor_bin: binary,
        cancel_grace_secs: 1,
        default_llm_api_key: Some(CLI_KEY.into()),
        ..JobsConfig::new(StorageLayout::new(dir.path().join("home"), PathSource::Cli))
    };
    (dir, config)
}

fn mining_request(window_secs: u64, max_total_cost: Option<i64>) -> SubmitMiningJobRequest {
    SubmitMiningJobRequest {
        title: Some("Mining test".into()),
        config_toml: Some(CONFIG.into()),
        config_path: None,
        cost_policy: CostPolicy {
            pricing_model: "deepseek-flash".into(),
            max_cost_per_factor: Decimal::ONE,
            window_secs,
            max_total_cost: max_total_cost.map(Decimal::from),
        },
    }
}

fn submit(manager: &JobManager, window_secs: u64, max_total_cost: Option<i64>) -> Job {
    manager
        .submit_mining_job(mining_request(window_secs, max_total_cost))
        .unwrap()
}

fn scheduler(manager: &JobManager) -> (watch::Sender<bool>, JoinHandle<qsuite_jobs::Result<()>>) {
    let (stop, rx) = watch::channel(false);
    let manager = manager.clone();
    let task = tokio::spawn(async move { manager.run_scheduler(rx).await });
    (stop, task)
}

async fn stop_scheduler(stop: watch::Sender<bool>, task: JoinHandle<qsuite_jobs::Result<()>>) {
    stop.send_replace(true);
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn wait_for(manager: &JobManager, id: i64, predicate: impl Fn(&Job) -> bool) -> Job {
    timeout(Duration::from_secs(5), async {
        loop {
            let job = manager.store().get_job(id).unwrap();
            if predicate(&job) {
                return job;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn terminal(manager: &JobManager, id: i64) -> Job {
    wait_for(manager, id, |job| {
        !matches!(job.status, JobStatus::Queued | JobStatus::Running)
    })
    .await
}

#[test]
fn file_submissions_keep_an_independent_config_snapshot() {
    let (dir, config) = fixture("exit 1");
    let manager = JobManager::new(config).unwrap();
    let source = dir.path().join("source.toml");
    fs::write(&source, CONFIG).unwrap();
    let job = manager
        .submit_mining_job(SubmitMiningJobRequest {
            config_toml: None,
            config_path: Some(source.clone()),
            ..mining_request(3600, None)
        })
        .unwrap();
    let job_dir = dir.path().join("home/jobs").join(job.id.to_string());
    assert_eq!(job.config_toml_path, job_dir.join("config.toml"));
    assert_eq!(job.log_path, job_dir.join("run.log"));
    fs::remove_file(source).unwrap();

    let snapshot = fs::read_to_string(&job.config_toml_path).unwrap();
    assert!(snapshot.contains("model = \"deepseek-flash\""));
    let public = manager.public_mining_config(&job).unwrap();
    assert!(public.contains("api_key = \"***\""));
    assert!(!public.contains("inline-test-secret"));
}

#[test]
fn submission_reuses_job_id_with_an_orphan_snapshot() {
    let (_dir, config) = fixture("exit 1");
    let manager = JobManager::new(config).unwrap();
    let job_dir = manager.layout().job_dir(1);
    let snapshot_path = manager.layout().job_config_path(1);
    let unrelated = job_dir.join("keep.txt");
    fs::create_dir(&job_dir).unwrap();
    fs::write(&snapshot_path, "orphaned snapshot").unwrap();
    fs::write(&unrelated, "keep").unwrap();

    let job = submit(&manager, 3600, None);
    assert_eq!(job.id, 1);
    assert_eq!(job.config_toml_path, snapshot_path);
    let snapshot = fs::read_to_string(snapshot_path).unwrap();
    assert!(snapshot.contains("model = \"deepseek-flash\""));
    assert!(!snapshot.contains("orphaned snapshot"));
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");
}

#[test]
fn failed_submission_commit_removes_its_job_directory() {
    let (_dir, config) = fixture("exit 1");
    let manager = JobManager::new(config).unwrap();
    let db = Connection::open(manager.layout().db_path()).unwrap();
    db.execute_batch(
        "CREATE TABLE rejected_jobs (job_id INTEGER REFERENCES jobs(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER reject_job AFTER INSERT ON jobs BEGIN
             INSERT INTO rejected_jobs VALUES (-NEW.id);
         END;",
    )
    .unwrap();

    assert!(matches!(
        manager.submit_mining_job(mining_request(3600, None)),
        Err(JobsError::Database(_))
    ));
    assert!(manager.store().list_jobs(None, 10, 0).unwrap().is_empty());
    let job_dir = manager.layout().job_dir(1);
    assert!(!job_dir.exists());

    fs::create_dir(&job_dir).unwrap();
    let unrelated = job_dir.join("keep.txt");
    fs::write(&unrelated, "keep").unwrap();
    assert!(matches!(
        manager.submit_mining_job(mining_request(3600, None)),
        Err(JobsError::Database(_))
    ));
    assert!(!manager.layout().job_config_path(1).exists());
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");

    db.execute_batch("DROP TRIGGER reject_job;").unwrap();
    let job = submit(&manager, 3600, None);
    assert_eq!(job.id, 1);
    assert!(job.config_toml_path.is_file());
}

#[test]
fn jobs_share_the_database_with_factor_and_backtest_stores() {
    fn migration_records(path: &Path) -> Vec<(String, i64, String, String, String)> {
        let conn = Connection::open(path).unwrap();
        conn.prepare(
            "SELECT namespace, version, name, checksum_sha256, applied_at
                      FROM schema_migrations ORDER BY namespace, version",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    for (jobs_first, backtest_first) in [(true, false), (true, true), (false, false), (false, true)]
    {
        let (_dir, config) = fixture("exit 1");
        let db_path = config.layout.db_path();
        let manager = jobs_first.then(|| JobManager::new(config.clone()).unwrap());
        let backtests = backtest_first.then(|| BacktestStore::open(&db_path).unwrap());
        let factors = FactorStore::new(db_path.clone());
        let run = factors
            .create_mining_run(CreateMiningRunInput {
                model: "deepseek-flash",
                endpoint: "https://example.test",
                config_hash: "test-config",
                config_toml: "[llm]",
            })
            .unwrap();
        let backtests = backtests.unwrap_or_else(|| BacktestStore::open(&db_path).unwrap());
        let manager = manager.unwrap_or_else(|| JobManager::new(config.clone()).unwrap());
        let job = submit(&manager, 3600, None);
        let before = migration_records(&db_path);
        let names: Vec<_> = before
            .iter()
            .map(|(namespace, version, name, _, _)| (namespace.as_str(), *version, name.as_str()))
            .collect();
        assert_eq!(
            names,
            [
                ("backtest", 1, "init_backtests"),
                ("factor", 1, "init_factors"),
                ("factor", 2, "factor_fingerprints"),
                ("factor", 3, "mining_runs_and_attempts"),
                ("jobs", 1, "init_jobs"),
            ]
        );
        let reopened = Store::open(&config.layout, &config.storage, true).unwrap();
        assert_eq!(reopened.get_job(job.id).unwrap().status, JobStatus::Queued);
        assert_eq!(factors.get_mining_run(run.id).unwrap(), run);
        assert!(
            factors
                .list_factors(&Default::default())
                .unwrap()
                .is_empty()
        );
        assert!(backtests.list_runs(None).unwrap().is_empty());
        assert!(backtests.list_runs(None).unwrap().is_empty());
        assert!(
            BacktestStore::open(&db_path)
                .unwrap()
                .list_runs(None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(migration_records(&db_path), before);
    }
}

#[tokio::test]
async fn pricing_parser_settings_live_in_memory() {
    let (_dir, mut config) = fixture("exit 1");
    config.pricing_parser_llm = Some(ParserLlmConfig {
        endpoint: "https://example.test/v1".into(),
        model: "test-parser".into(),
        api_key: "parser-test-secret".into(),
    });
    let manager = JobManager::new(config.clone()).unwrap();
    assert_eq!(manager.pricing_parser_llm().unwrap().model, "test-parser");
    let db = Connection::open(manager.layout().db_path()).unwrap();
    let settings: u64 = db
        .query_row("SELECT count(*) FROM settings", [], |row| row.get(0))
        .unwrap();
    assert_eq!(settings, 0);

    config.pricing_parser_llm = None;
    let restarted = JobManager::new(config).unwrap();
    assert!(restarted.pricing_parser_llm().is_none());
    let source = &restarted.store().list_sources().unwrap()[0];
    assert!(matches!(
        restarted.sync_pricing_source(source.id).await,
        Err(JobsError::Conflict(_))
    ));
}

#[tokio::test]
async fn successful_wave_handoff_and_total_cost_stop_with_redacted_logs() {
    let (dir, mut config) = fixture(
        r#"
        [ "$1" = --home ]
        [ -f "$2/db/qsuite.db" ]
        [ -d "$2/market" ]
        [ "$3" = --config ]
        [ "$4" = "${0%/*}/qsuited.toml" ]
        [ "$5" = mine ]
        shift 5
        while [ "$#" -gt 0 ]; do
            case "$1" in
                --api-key) printf 'key: %s\n' "$2" >&2; shift ;;
                --mine-config) grep -q 'model = "deepseek-flash"' "$2"; grep 'api_key' "$2" >&2; shift ;;
                --model) [ "$2" = deepseek-flash ]; shift ;;
                --config|--db|--data-root|--state-dir|--resume) exit 1 ;;
            esac
            shift
        done
        if [ ! -f wave ]; then
            : > wave
            start_run 41
            round 1 1 100000
            round 2 1 100000
            exit 0
        fi
        start_run 42
        round 1 1 100000
        wait_for_term
    "#,
    );
    let daemon_config = dir.path().join("qsuited.toml");
    fs::write(&daemon_config, "").unwrap();
    config.layout.config_path = Some(daemon_config);
    let manager = JobManager::new(config).unwrap();
    let job = submit(&manager, 3600, Some(1));
    let (stop, worker) = scheduler(&manager);
    let job = terminal(&manager, job.id).await;
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.stop_reason.as_deref(), Some("total_cost_exceeded"));
    assert_eq!(job.waves_completed, 1);
    assert_eq!(job.current_run_id, Some(42));
    assert_eq!(
        (job.total_rounds, job.total_generated, job.total_accepted),
        (3, 6, 3)
    );
    assert_eq!(job.total_cost, Decimal::new(12, 1));
    let rounds = manager.store().metrics(job.id, None, None, 20, 0).unwrap();
    assert_eq!(
        rounds.iter().map(|round| round.wave_no).collect::<Vec<_>>(),
        [2, 1, 1]
    );
    assert!(rounds.iter().all(|round| round.pricing_tier == "off_peak" && round.round_cost == Decimal::new(4, 1)));
    let head = manager.read_logs(job.id, 0, 20).await.unwrap();
    let tail = manager
        .read_logs(job.id, head.next_offset, 99_999)
        .await
        .unwrap();
    assert_eq!(head.next_offset, 20);
    assert!(tail.eof);
    let log = head.content + &tail.content;
    assert!(log.contains("graceful TERM"), "{log}");
    assert!(log.contains("\"--api-key\", \"***\""));
    assert!(log.contains("key: ***"));
    assert!(log.contains("api_key = \"***\""));
    assert!(!log.contains(CLI_KEY));
    assert!(!log.contains("inline-test-secret"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn marginal_window_excludes_early_factors_and_stops_after_warmup() {
    let (_dir, config) = fixture(
        r#"
        start_run 51
        round 1 1 0
        /bin/sleep 1.2
        round 2 0 10
        wait_for_term
    "#,
    );
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let job = terminal(&manager, submit(&manager, 1, None).id).await;
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.stop_reason.as_deref(), Some("marginal_cost_exceeded"));
    assert_eq!(job.total_rounds, 2);
    assert_eq!(job.total_accepted, 1);
    assert_eq!(job.window.window_accepted, 0);
    assert_eq!(job.window.cost_per_factor, None);
    assert!(job.active_secs >= 1);
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn deterministic_exit_fails_without_retry() {
    let (_dir, config) = fixture("exit 1");
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let job = terminal(&manager, submit(&manager, 3600, None).id).await;
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.consecutive_failures, 0);
    assert!(job.error_message.unwrap().contains("exit status: 1"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn transient_error_resumes_and_backoff_does_not_consume_active_time() {
    let (_dir, mut config) = fixture(
        r#"
        if [ ! -f retry ]; then
            : > retry
            start_run 61
            round 1 1 100000
            exit 3
        fi
        while [ "$#" -gt 0 ]; do
            if [ "$1" = --resume ]; then
                [ "$2" = 61 ]
                start_run 61
                round 1 1 100000
                round 2 1 200000
                wait_for_term
            fi
            shift
        done
        exit 1
    "#,
    );
    config.retry_backoff_secs = vec![2];
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let start = Instant::now();
    let job = terminal(&manager, submit(&manager, 3600, Some(1)).id).await;
    let elapsed_ms = start.elapsed().as_millis();
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.stop_reason.as_deref(), Some("total_cost_exceeded"));
    assert_eq!(job.consecutive_failures, 1);
    assert_eq!(job.total_rounds, 2);
    assert_eq!(job.total_cost, Decimal::new(12, 1));
    let metrics = manager.store().metrics(job.id, None, None, 10, 0).unwrap();
    assert!(elapsed_ms.saturating_sub(u128::from(metrics[0].active_ms)) >= 1900);
    assert_eq!(metrics[0].id, metrics[1].id + 1);
    assert_eq!(
        metrics
            .iter()
            .map(|metric| metric.round_no)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    let log = manager.read_logs(job.id, 0, 64_000).await.unwrap().content;
    assert!(log.contains("retrying in 2s"));
    assert!(log.contains("\"--resume\", \"61\""));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn cancellation_interrupts_a_long_backoff() {
    let (_dir, mut config) = fixture("exit 3");
    config.retry_backoff_secs = vec![600];
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let id = submit(&manager, 3600, None).id;
    wait_for(&manager, id, |job| job.consecutive_failures == 1).await;
    manager.cancel_job(id).unwrap();
    let job = terminal(&manager, id).await;
    assert_eq!(job.status, JobStatus::Cancelled);
    assert_eq!(job.stop_reason.as_deref(), Some("user_stopped"));
    assert_eq!(job.consecutive_failures, 1);
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn restart_requeues_and_resumes_running_job() {
    let (_dir, config) = fixture(
        r#"
        while [ "$#" -gt 0 ]; do
            if [ "$1" = --resume ]; then
                [ "$2" = 99 ]
                start_run 99
                round 1 1 400000
                wait_for_term
            fi
            shift
        done
        start_run 99
        wait_for_term
    "#,
    );
    let manager = JobManager::new(config.clone()).unwrap();
    let (stop, worker) = scheduler(&manager);
    let id = submit(&manager, 3600, Some(1)).id;
    wait_for(&manager, id, |job| job.current_run_id == Some(99)).await;
    stop_scheduler(stop, worker).await;
    assert_eq!(
        manager.store().get_job(id).unwrap().status,
        JobStatus::Running
    );
    drop(manager);

    let restarted = JobManager::new(config).unwrap();
    assert_eq!(restarted.recover_running_jobs().unwrap(), 1);
    let queued = restarted.store().get_job(id).unwrap();
    assert_eq!(queued.status, JobStatus::Queued);
    assert_eq!(queued.current_run_id, Some(99));
    assert_eq!(queued.current_pid, None);
    let (stop, worker) = scheduler(&restarted);
    let job = terminal(&restarted, id).await;
    assert_eq!(job.status, JobStatus::Completed);
    let log = restarted.read_logs(id, 0, 64_000).await.unwrap().content;
    assert!(log.contains("Daemon restart: requeued"));
    assert!(log.contains("\"--resume\", \"99\""));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn cancellation_falls_back_to_kill_when_term_is_ignored() {
    let (_dir, mut config) = fixture("trap '' TERM\nstart_run 80\nwait_for_term");
    config.cancel_grace_secs = 0;
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let id = submit(&manager, 3600, None).id;
    wait_for(&manager, id, |job| job.current_run_id == Some(80)).await;
    manager.cancel_job(id).unwrap();
    let job = terminal(&manager, id).await;
    assert_eq!(job.status, JobStatus::Cancelled);
    assert_eq!(job.current_pid, None);
    assert!(matches!(
        manager.cancel_job(id),
        Err(JobsError::Conflict(_))
    ));
    stop_scheduler(stop, worker).await;
}

struct MockProvider<'a>(&'a [ModelPriceSchedule]);

impl LlmProvider for MockProvider<'_> {
    fn complete(&self, _: &str, page: &str) -> std::result::Result<CompletionResponse, LlmError> {
        assert!(page.contains("stub pricing page"));
        Ok(CompletionResponse {
            content: serde_json::json!({"schedules": self.0}).to_string(),
            usage: TokenUsage::default(),
        })
    }
}

#[test]
fn pricing_checks_verify_supersede_approve_and_reject() {
    let (_dir, config) = fixture("exit 1");
    let manager = JobManager::new(config).unwrap();
    let store = manager.store();
    let sources = store.list_sources().unwrap();
    assert_eq!(sources.len(), 1);
    let source = &sources[0];
    assert_eq!(source.input.name, "DeepSeek Official");
    assert!(source.input.auto_sync_enabled);
    assert_eq!(source.input.sync_interval_secs, 86400);
    let sync = |models: &[ModelPriceSchedule]| {
        manager
            .sync_pricing_source_with_fetcher(
                source.id,
                |url, _| {
                    assert_eq!(url, source.input.url);
                    Ok("stub pricing page".into())
                },
                &MockProvider(models),
            )
            .unwrap()
    };
    let original = default_deepseek_schedules();
    let verified = sync(&original);
    assert_eq!(verified.status, "verified");
    assert_eq!(store.pending_count().unwrap(), 0);
    let checked = store.get_source(source.id).unwrap();
    assert_eq!(checked.last_checked_at, checked.last_verified_at);

    let mut changed = original.clone();
    changed[0].default_tier.output_per_1m = Decimal::new(125, 1);
    changed[1].default_tier.output_per_1m = Decimal::new(155, 1);
    let first = sync(&changed);
    assert_eq!(first.status, "pending");
    assert_eq!(first.payload.diffs.len(), 2);
    assert_eq!(first.payload.before, original);
    let second = sync(&changed);
    let superseded = store.list_events(Some("superseded"), 10, 0).unwrap();
    assert_eq!(superseded[0].id, first.id);
    assert_eq!(store.pending_count().unwrap(), 1);
    assert!(matches!(
        store.approve_event(first.id),
        Err(JobsError::Conflict(_))
    ));
    assert_eq!(
        store.get_model(&original[0].model).unwrap().schedule,
        original[0]
    );
    let approved = store.approve_event(second.id).unwrap();
    assert_eq!(approved.status, "approved");
    assert_eq!(store.pending_count().unwrap(), 0);
    for schedule in &changed {
        assert_eq!(
            store.get_model(&schedule.model).unwrap().schedule,
            *schedule
        );
    }

    let pending = sync(&original);
    assert_eq!(store.reject_event(pending.id).unwrap().status, "rejected");
    assert_eq!(
        store.get_model(&changed[0].model).unwrap().schedule,
        changed[0]
    );
}

#[test]
fn approval_rolls_back_when_a_later_model_conflicts_and_seeding_is_one_time() {
    let (_dir, config) = fixture("exit 1");
    let manager = JobManager::new(config.clone()).unwrap();
    let store = manager.store();
    let source = store
        .create_source(&PricingSourceInput {
            name: "new".into(),
            url: "https://new.example.test/prices".into(),
            auto_sync_enabled: false,
            sync_interval_secs: 90,
        })
        .unwrap();
    let mut candidate = default_deepseek_schedules();
    candidate[1].model = "new-model".into();
    candidate.swap(0, 1);
    candidate[1].currency = "USD".into();
    let job = submit(&manager, 3600, None);
    let pending = manager
        .sync_pricing_source_with_fetcher(
            source.id,
            |_, _| Ok("stub pricing page".into()),
            &MockProvider(&candidate),
        )
        .unwrap();
    assert!(matches!(
        store.approve_event(pending.id),
        Err(JobsError::Conflict(_))
    ));
    assert!(matches!(
        store.get_model("new-model"),
        Err(JobsError::NotFound(_))
    ));
    assert_eq!(store.pending_count().unwrap(), 1);
    manager.cancel_job(job.id).unwrap();
    for source in store.list_sources().unwrap() {
        store.delete_source(source.id).unwrap();
    }
    for model in store.list_models().unwrap() {
        store.delete_model(&model.schedule.model).unwrap();
    }
    drop(manager);
    let reopened = Store::open(&config.layout, &config.storage, true).unwrap();
    assert!(reopened.list_sources().unwrap().is_empty());
    assert!(reopened.list_models().unwrap().is_empty());
}

#[tokio::test]
async fn each_round_uses_current_pricing_and_the_local_cn_calendar() {
    use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
    use qsuite_store::DataStore;

    let (dir, config) = fixture(
        r#"
        start_run 100
        printf '%s\n' '{"event":"round_completed","run_id":100,"round_no":1,"timestamp":"2026-12-07T06:00:00Z","generated":1,"accepted":1,"input_cache_hit_tokens":0,"input_cache_miss_tokens":0,"output_tokens":1000000}' >&2
        while [ ! -f proceed ]; do /bin/sleep 0.02; done
        printf '%s\n' '{"event":"round_completed","run_id":100,"round_no":2,"timestamp":"2026-12-08T06:00:00Z","generated":1,"accepted":1,"input_cache_hit_tokens":0,"input_cache_miss_tokens":0,"output_tokens":1000000}' >&2
        wait_for_term
    "#,
    );
    let data = DataStore::new(config.layout.market_dir());
    let manager = JobManager::new(config).unwrap();
    data.publish_trading_calendar(
        &TradingCalendar::new(vec![
            CALENDAR_START_DATE,
            "2026-12-04".parse().unwrap(),
            "2026-12-08".parse().unwrap(),
        ])
        .unwrap(),
    )
    .unwrap();
    let id = submit(&manager, 3600, Some(14)).id;
    let (stop, worker) = scheduler(&manager);
    wait_for(&manager, id, |job| job.total_rounds == 1).await;
    let mut schedule = manager
        .store()
        .get_model("deepseek-flash")
        .unwrap()
        .schedule;
    schedule.override_rules[0].rates.output_per_1m = Decimal::TEN;
    manager
        .store()
        .update_model("deepseek-flash", &schedule)
        .unwrap();
    fs::write(dir.path().join("proceed"), "").unwrap();
    let job = terminal(&manager, id).await;
    assert_eq!(job.stop_reason.as_deref(), Some("total_cost_exceeded"));
    assert_eq!(job.total_cost, Decimal::new(14, 0));
    let rounds = manager.store().metrics(id, None, None, 10, 0).unwrap();
    assert_eq!(
        (&*rounds[0].pricing_tier, rounds[0].round_cost),
        ("peak", Decimal::TEN)
    );
    assert_eq!(
        (&*rounds[1].pricing_tier, rounds[1].round_cost),
        ("off_peak", Decimal::new(4, 0))
    );
    stop_scheduler(stop, worker).await;
}
