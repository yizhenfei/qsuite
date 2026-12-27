use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
use qsuite_backtest_store::BacktestStore;
use qsuite_factor_service::{CreateMiningRunInput, FactorService};
use qsuite_jobs::{
    CostPolicy, JOBS_MIGRATIONS, Job, JobManager, JobSortField, JobSortOrder, JobStatus,
    JobsConfig, JobsError, PricingSourceInput, Store, SubmitMiningJobRequest, maintain_job_logs,
};
use qsuite_llm_client::{CompletionResponse, LlmError, LlmProvider, TokenUsage};
use qsuite_mining::MineConfig;
use qsuite_pricing::{ModelPriceSchedule, default_deepseek_schedules};
use qsuite_storage::{StorageSettings, config, sqlite};
use rusqlite::{Connection, params};
use rust_decimal::Decimal;
use std::{
    fs::{self, File, FileTimes},
    io::{Read, Write},
    os::unix::fs::symlink,
    path::Path,
    sync::Barrier,
    time::{Duration, SystemTime},
};
use tempfile::TempDir;
use tokio::{
    sync::watch,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

const CONFIG: &str = "[llm]\nmodel = 'other-model'\napi_key = 'inline-test-secret'\n";
const CLI_KEY: &str = "cli-test-secret";
const JOB_TIMEOUT: Duration = Duration::from_secs(15);

use qsuite_jobs::config::WaveContext;
use std::sync::atomic::Ordering;
struct Wave<'a> {
    ctx: WaveContext<'a>,
    dir: &'a Path,
    run: i64,
}
impl Wave<'_> {
    fn log(&self, line: &str) {
        (self.ctx.log)(line.to_owned())
    }
    fn start(&mut self, id: i64) {
        self.run = id;
        (self.ctx.progress)(
            serde_json::json!({"event":"run_started","run_id":id,"model":self.ctx.model}),
        );
    }
    fn round(&self, n: u64, accepted: u64, tokens: u64) {
        self.at(n, accepted, tokens, "2026-12-12T07:00:00Z")
    }
    fn at(&self, n: u64, accepted: u64, tokens: u64, date: &str) {
        (self.ctx.progress)(
            serde_json::json!({"event":"round_completed","run_id":self.run,"round_no":n,"timestamp":date,"generated":2,"accepted":accepted,"quality_failed":1,"input_cache_hit_tokens":0,"input_cache_miss_tokens":0,"output_tokens":tokens,"timing":{"total_ms":10}}),
        )
    }
    fn wait(&self, ready: impl Fn() -> bool) {
        let start = Instant::now();
        while !ready()
            && !self.ctx.stop.load(Ordering::Acquire)
            && !self.ctx.drain.load(Ordering::Acquire)
        {
            assert!(start.elapsed() < JOB_TIMEOUT);
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
fn fixture(run: fn(&mut Wave<'_>) -> i32) -> (TempDir, JobsConfig) {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().to_owned();
    let path = dir.path().join("qsuited.toml");
    fs::write(
        &path,
        format!("[paths]\nhome_dir = 'home'\nmarket_dir = 'shared'\nmarket_read_only = true\n[llm.api_keys]\ndeepseek='{CLI_KEY}'\nother='other-secret-4567'"),
    )
    .unwrap();
    let layout = config::resolve(Some(path)).unwrap();
    let config = JobsConfig {
        wave_hook: Some(std::sync::Arc::new(move |ctx| {
            let mut wave = Wave {
                ctx,
                dir: &base,
                run: 0,
            };
            let code = run(&mut wave);
            if wave.ctx.stop.load(Ordering::Acquire) {
                wave.log("graceful cancel");
                wave.log("stdout-final");
            }
            code
        })),

        ..JobsConfig::new(layout)
    };
    (dir, config)
}

fn seed_range(
    store: &FactorService,
    name: &str,
    start_date: &str,
    end_date: &str,
) -> qsuite_factor_service::MiningArenaRecord {
    use qsuite_factor_service::*;
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date,
            end_date,
            ..Default::default()
        })
        .unwrap()
}

fn ensure_default_range(manager: &JobManager) -> i64 {
    let store = manager.factor_service();
    if let Ok(detail) = store.get_mining_arena("1") {
        return detail.arena.id;
    }
    seed_range(&store, "default_range", "2024-01-05", "2024-12-31").id
}

fn mining_request(window_secs: u64, max_total_cost: Option<i64>) -> SubmitMiningJobRequest {
    SubmitMiningJobRequest {
        mining_arena_id: 1,
        title: Some("Mining test".into()),
        config_toml: Some(CONFIG.into()),
        config_path: None,
        extra_prompt: None,
        model_id: 1,
        cost_policy: CostPolicy {
            max_cost_per_factor: Some(Decimal::ONE),
            window_secs,
            max_total_cost: max_total_cost.map(Decimal::from),
            max_total_output_tokens: None,
        },
    }
}

fn submit(manager: &JobManager, window_secs: u64, max_total_cost: Option<i64>) -> Job {
    let range_id = ensure_default_range(manager);
    let mut req = mining_request(window_secs, max_total_cost);
    req.mining_arena_id = range_id;
    manager.submit_mining_job(req).unwrap()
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
    timeout(JOB_TIMEOUT, async {
        loop {
            let job = manager.store().get_job(id).unwrap();
            if predicate(&job) {
                return job;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for job {id}: {:?}",
            manager.store().get_job(id)
        )
    })
}

async fn terminal(manager: &JobManager, id: i64) -> Job {
    wait_for(manager, id, |job| {
        !matches!(job.status, JobStatus::Queued | JobStatus::Running)
    })
    .await
}

#[test]
fn mining_defaults_survive_restart_and_apply_to_file_submissions() {
    let (dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config.clone()).unwrap();
    let mut settings = manager.store().mining_defaults().unwrap();
    settings.config_toml = "[llm]\nbatch_size = 11\n[eval]\nstart_date = '2022-01-01'\n[window_probe]\ngrid = [7, 15, 30]".into();
    settings.window_secs = 1800;
    let saved = manager.store().set_mining_defaults(settings).unwrap();
    drop(manager);
    let reopened = JobManager::new(config).unwrap();
    ensure_default_range(&reopened);
    let current = reopened.store().mining_defaults().unwrap();
    assert_eq!(current.config_toml, saved.config_toml);
    assert_eq!(current.window_secs, 1800);
    let path = dir.path().join("input.toml");
    fs::write(&path, "[llm]\n[eval]\ndecay=3").unwrap();
    let job = reopened
        .submit_mining_job(SubmitMiningJobRequest {
            config_toml: None,
            config_path: Some(path),
            ..mining_request(3600, None)
        })
        .unwrap();
    let cfg = MineConfig::deserialize_toml(&job.config_toml).unwrap();
    assert_eq!(cfg.llm.batch_size, 11);
    assert_eq!(cfg.eval.start_date, "2024-01-05");
    assert_eq!(cfg.eval.end_date.as_deref(), Some("2024-12-31"));
    assert_eq!(cfg.eval.decay, 3);
    assert_eq!(cfg.window_probe.grid, vec![7, 15, 30]);
}

#[test]
fn model_defaults_are_snapshotted_and_task_overrides_win() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let store = manager.store();
    let mut model = store.get_model(1).unwrap().input;
    model.reasoning_efforts = vec!["high".into()];
    model.default_reasoning_effort = Some("high".into());
    model.supports_temperature = true;
    model.default_temperature = Some(0.0);
    model.default_max_tokens = Some(8000);
    model.default_batch_size = Some(6);
    model.timeout_secs = Some(145);
    model.max_retries = Some(0);
    store.update_model(1, &model).unwrap();
    let job = submit(&manager, 3600, None);
    assert_eq!(job.reasoning_effort.as_deref(), Some("high"));
    let custom = manager.submit_mining_job(SubmitMiningJobRequest {
        config_toml: Some(format!("{CONFIG}reasoning_effort = ''\nbatch_size = 3\ntemperature = 0.7\nmax_tokens = 9000\ntimeout_secs = 17\nmax_retries = 1")),
        ..mining_request(3600, None)
    }).unwrap();
    model.default_batch_size = Some(12);
    store.update_model(1, &model).unwrap();
    let snapshot =
        |job: &Job| toml::from_str::<toml::Table>(&job.config_toml).unwrap()["llm"].clone();
    let defaults = snapshot(&job);
    assert_eq!(defaults["reasoning_effort"].as_str(), Some("high"));
    assert_eq!(defaults["temperature"].as_float(), Some(0.0));
    let explicit = snapshot(&custom);
    assert!(explicit.get("reasoning_effort").is_none());
    assert_eq!(explicit["temperature"].as_float(), Some(0.7));
    for (key, base, value) in [
        ("max_tokens", 8000, 9000),
        ("batch_size", 6, 3),
        ("timeout_secs", 145, 17),
        ("max_retries", 0, 1),
    ] {
        assert_eq!(defaults[key].as_integer(), Some(base));
        assert_eq!(explicit[key].as_integer(), Some(value));
    }
    assert_eq!(
        snapshot(&submit(&manager, 3600, None))["batch_size"].as_integer(),
        Some(12)
    );
}

#[test]
fn model_validation_and_provider_group_order() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let store = manager.store();
    let mut provider = store.get_provider("kimi").unwrap().input;
    provider.sort_order = -5;
    store.update_provider("kimi", &provider).unwrap();
    assert_eq!(store.list_providers().unwrap()[0].id, "kimi");
    let models = store.list_models().unwrap();
    assert_eq!(models[0].provider_id, "kimi");
    let id = models[1].id;
    let mut model = models[1].input.clone();
    model.sort_order = -9;
    model.display_name = "Custom (OpenRouter)".into();
    store.update_model(id, &model).unwrap();
    let first = &store.list_models().unwrap()[0];
    assert_eq!(first.id, id);
    assert_eq!(first.display_name, "Custom (OpenRouter)");
    let invalid = |input: &qsuite_jobs::LlmModelInput| {
        assert!(matches!(
            store.update_model(id, input),
            Err(JobsError::Invalid(_))
        ))
    };
    model.default_temperature = Some(0.7);
    invalid(&model);
    model.supports_temperature = true;
    model.default_temperature = Some(2.1);
    invalid(&model);
    model.default_temperature = None;
    model.default_reasoning_effort = Some("missing".into());
    invalid(&model);
    model.default_reasoning_effort = None;
    model.timeout_secs = Some(0);
    invalid(&model);
}

#[test]
fn submissions_persist_optional_reasoning_effort() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let store = manager.store();
    let mut model = store.get_model(1).unwrap().input;
    model.reasoning_efforts = vec!["high".into()];
    store.update_model(1, &model).unwrap();
    for (value, expected) in [
        ("high", Some("high")),
        (" high ", Some("high")),
        ("  ", None),
    ] {
        let job = manager
            .submit_mining_job(SubmitMiningJobRequest {
                config_toml: Some(format!("{CONFIG}reasoning_effort = '{value}'")),
                ..mining_request(3600, None)
            })
            .unwrap();
        assert_eq!(job.reasoning_effort.as_deref(), expected);
        let listed = store.list_jobs(None, 1, 0).unwrap();
        assert_eq!(listed[0].id, job.id);
        assert_eq!(listed[0].reasoning_effort.as_deref(), expected);
    }
}

#[test]
fn startup_backfills_missing_reasoning_effort_from_snapshots() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config.clone()).unwrap();
    let job = submit(&manager, 3600, None);
    assert_eq!(job.reasoning_effort, None);
    let missing = submit(&manager, 3600, None);
    manager
        .db_pool()
        .write_tx(move |tx| {
            tx.execute(
                "UPDATE jobs SET config_toml=?1 WHERE task_id=?2",
                params!["[llm]\nreasoning_effort = 'medium'", job.id],
            )?;
            tx.execute(
                "UPDATE jobs SET config_toml='' WHERE task_id=?1",
                [missing.id],
            )?;
            Ok::<_, JobsError>(())
        })
        .unwrap();
    drop(manager);
    let reopened = JobManager::new(config).unwrap();
    let store = reopened.store();
    assert_eq!(
        store.get_job(job.id).unwrap().reasoning_effort.as_deref(),
        Some("medium")
    );
    assert_eq!(store.get_job(missing.id).unwrap().reasoning_effort, None);
}

#[test]
fn file_submissions_keep_an_independent_config_snapshot() {
    let (dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let source = dir.path().join("source.toml");
    fs::write(&source, CONFIG).unwrap();
    let job = manager
        .submit_mining_job(SubmitMiningJobRequest {
            config_toml: None,
            config_path: Some(source.clone()),
            extra_prompt: Some("  优先探索成交量结构因子  ".into()),
            ..mining_request(3600, None)
        })
        .unwrap();
    assert!(!manager.layout().home_dir.join("jobs").exists());
    assert!(!manager.layout().task_log_dir(job.id).exists());
    assert!(
        serde_json::to_value(&job)
            .unwrap()
            .get("config_toml")
            .is_none()
    );
    fs::remove_file(source).unwrap();

    let snapshot = &job.config_toml;
    assert!(!snapshot.contains("model ="));
    assert!(snapshot.contains("extra_prompt = \"优先探索成交量结构因子\""));
    let public = manager.public_mining_config(&job).unwrap();
    assert!(public.contains("api_key = \"***\""));
    assert!(!public.contains("inline-test-secret"));
}

#[test]
fn fitness_cost_sorts_in_cny_before_pagination_and_keeps_missing_last() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let usd = submit(&manager, 3600, None);
    let cny = submit(&manager, 3600, None);
    let empty = submit(&manager, 3600, None);
    manager.db_pool().write_tx(|tx| -> rusqlite::Result<()> {
        tx.execute("UPDATE jobs SET total_cost='3',currency='USD',total_accepted=2,total_fitness=2.5 WHERE task_id=?1",[usd.id])?;
        tx.execute("UPDATE jobs SET total_cost='6',currency='CNY',total_accepted=1,total_fitness=1 WHERE task_id=?1",[cny.id])?;
        Ok(())
    }).unwrap();
    let page = |order, offset| {
        manager
            .store()
            .list_jobs_filtered(
                None,
                JobSortField::FitnessCost,
                Some(order),
                Decimal::from(7),
                1,
                offset,
            )
            .unwrap()
            .pop()
            .unwrap()
    };
    assert_eq!(page(JobSortOrder::Asc, 0).id, cny.id);
    let second = page(JobSortOrder::Asc, 1);
    assert_eq!(second.id, usd.id);
    assert_eq!(second.fitness_cost, Some(Decimal::new(12, 1)));
    assert_eq!(page(JobSortOrder::Desc, 0).id, usd.id);
    assert_eq!(page(JobSortOrder::Desc, 2).id, empty.id);
    assert_eq!(page(JobSortOrder::Asc, 2).fitness_cost, None);
}

#[test]
fn fitness_backfill_uses_only_accepted_mining_segment_scores_for_recorded_rounds() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "
        CREATE TABLE jobs(id,study_id,total_accepted);
        INSERT INTO jobs VALUES(1,7,2),(2,7,1);
        CREATE TABLE mining_round_metrics(job_id,run_id,round_no,accepted);
        INSERT INTO mining_round_metrics VALUES(1,8,1,2),(2,8,2,1);
        CREATE TABLE mining_runs(id,study_id);
        INSERT INTO mining_runs VALUES(8,7);
        CREATE TABLE mining_attempts(run_id,round_no,factor_id,outcome);
        INSERT INTO mining_attempts VALUES(8,1,1,'accepted'),(8,1,2,'accepted'),
            (8,1,1,'hash_dup'),(8,2,3,'accepted'),(8,3,1,'accepted');
        CREATE TABLE study_phases(study_id,phase_kind,segment_seq);
        INSERT INTO study_phases VALUES(7,'factor_mining',1),(7,'holdout_audit',2);
        CREATE TABLE study_segment_evals(study_id,factor_id,segment_seq,eval_id);
        INSERT INTO study_segment_evals VALUES(7,1,1,1),(7,2,1,2),(7,1,2,3),(9,1,1,3);
        CREATE TABLE factor_evals(id,fitness);
        INSERT INTO factor_evals VALUES(1,1.25),(2,1.5),(3,100);
    ",
    )
    .unwrap();
    db.execute_batch(JOBS_MIGRATIONS[12].sql).unwrap();
    let sum = |id: i64| {
        db.query_row("SELECT total_fitness FROM jobs WHERE id=?1", [id], |row| {
            row.get::<_, Option<f64>>(0)
        })
        .unwrap()
    };
    assert_eq!(sum(1), Some(2.75));
    assert_eq!(sum(2), None);
}

#[test]
fn submission_reuses_job_id_with_an_orphan_snapshot() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let job_dir = manager.layout().home_dir.join("jobs/1");
    let snapshot_path = job_dir.join("config.toml");
    let unrelated = job_dir.join("keep.txt");
    fs::create_dir_all(&job_dir).unwrap();
    fs::write(&snapshot_path, "orphaned snapshot").unwrap();
    fs::write(&unrelated, "keep").unwrap();

    let job = submit(&manager, 3600, None);
    assert_eq!(job.id, 1);
    assert_eq!(
        fs::read_to_string(snapshot_path).unwrap(),
        "orphaned snapshot"
    );
    let snapshot = &job.config_toml;
    assert!(!snapshot.contains("model ="));
    assert!(!snapshot.contains("orphaned snapshot"));
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");
}

#[test]
fn failed_submission_commit_leaves_no_task_or_config() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let db = Connection::open(manager.layout().db_path()).unwrap();
    db.execute_batch(
        "CREATE TABLE rejected_jobs (job_id INTEGER REFERENCES jobs(task_id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER reject_job AFTER INSERT ON jobs BEGIN
             INSERT INTO rejected_jobs VALUES (-NEW.task_id);
         END;",
    )
    .unwrap();

    assert!(matches!(
        manager.submit_mining_job(mining_request(3600, None)),
        Err(JobsError::Database(_))
    ));
    assert!(manager.store().list_jobs(None, 10, 0).unwrap().is_empty());
    let job_dir = manager.layout().home_dir.join("jobs/1");
    assert!(!job_dir.exists());

    fs::create_dir_all(&job_dir).unwrap();
    let unrelated = job_dir.join("keep.txt");
    fs::write(&unrelated, "keep").unwrap();
    assert!(matches!(
        manager.submit_mining_job(mining_request(3600, None)),
        Err(JobsError::Database(_))
    ));
    assert!(!job_dir.join("config.toml").exists());
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");

    db.execute_batch("DROP TRIGGER reject_job;").unwrap();
    let job = submit(&manager, 3600, None);
    assert_eq!(job.id, 1);
    assert!(!job.config_toml.is_empty());
}

#[test]
fn deployed_jobs_v12_keeps_its_checksum_and_upgrades_background_statuses() {
    let (_dir, config) = fixture(|_| 1);
    let path = config.layout.db_path();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut db = Connection::open(&path).unwrap();
    sqlite::migrate(
        &mut db,
        "factor",
        &qsuite_factor_service::FACTOR_MIGRATIONS[..9],
    )
    .unwrap();
    sqlite::migrate(&mut db, "jobs", &JOBS_MIGRATIONS[..12]).unwrap();
    let checksum: String = db
        .query_row(
            "SELECT checksum_sha256 FROM schema_migrations WHERE namespace='jobs' AND version=12",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        checksum,
        "1387573aff8caf7bf13f0efead9bf3ae209ea16b03a7f0f27f8e441fffcf4095"
    );
    db.execute_batch(
        "INSERT INTO background_tasks(kind,title,status,progress_done,progress_total,active_ms,created_at,updated_at)
         VALUES('curation','existing','paused',2,7,1234,'t','t')",
    ).unwrap();
    drop(db);

    for status in ["pausing", "cancelling"] {
        drop(Store::open(&config.layout, &config.storage, true).unwrap());
        let mut db = Connection::open(&path).unwrap();
        sqlite::validate_migrations(&mut db, "jobs", JOBS_MIGRATIONS).unwrap();
        db.execute("UPDATE tasks SET status=? WHERE kind='curation'", [status])
            .unwrap();
        let row: (String, i64, i64, i64) = db
            .query_row(
                "SELECT t.status, t.progress_done, coalesce(t.progress_total, 0), ct.active_ms
             FROM curation_tasks ct INNER JOIN tasks t ON t.task_id=ct.task_id
             WHERE t.title='existing'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(row, (status.to_owned(), 2, 7, 1234));
        assert!(
            !db.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
}

#[test]
fn manager_upgrades_populated_factor_v8_before_binding_v10_jobs() {
    let (_dir, config) = fixture(|_| 1);
    let path = config.layout.db_path();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut db = Connection::open(&path).unwrap();
    sqlite::migrate(
        &mut db,
        "factor",
        &qsuite_factor_service::FACTOR_MIGRATIONS[..8],
    )
    .unwrap();
    sqlite::migrate(&mut db, "jobs", &JOBS_MIGRATIONS[..10]).unwrap();
    db.execute_batch("INSERT INTO factors(id,expr_toml,expr_hash,canonical_hash,status,source,created_at,updated_at)
      VALUES(17,'legacy','hash','canonical','accepted','manual','start','end');
      INSERT INTO jobs(id,title,pricing_model,currency,max_cost_per_factor,window_secs,created_at,updated_at)
      VALUES(42,'existing','model','CNY','10',60,'2024-01-01T00:00:00Z','2024-01-01T00:00:00Z');").unwrap();
    drop(db);
    let manager = JobManager::new(config).unwrap();
    let job = manager.store().get_job(42).unwrap();
    assert_eq!(job.mining_arena_id, 1);
    assert_eq!(job.title, "existing");
    let db = Connection::open(path).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT MAX(version) FROM schema_migrations WHERE namespace='factor'",
            [],
            |r| r.get::<_, i32>(0)
        )
        .unwrap(),
        qsuite_factor_service::CURRENT_DB_VERSION
    );
    assert!(db.prepare("SELECT 1 FROM studies s JOIN study_factors sf ON s.id=sf.study_id JOIN factors f ON f.id=sf.factor_id
       WHERE s.id=1 AND s.name='legacy_baseline' AND sf.status='accepted' AND f.id=17 AND f.canonical_hash='canonical'").unwrap().exists([]).unwrap());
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
        let (_dir, config) = fixture(|_| 1);
        let db_path = config.layout.db_path();
        let manager = jobs_first.then(|| JobManager::new(config.clone()).unwrap());
        let backtests = backtest_first.then(|| BacktestStore::open_cli(&db_path).unwrap());
        let factors = FactorService::open_pool_default(db_path.clone()).unwrap();
        seed_study(&factors, "default");
        let range = seed_range(&factors, "default_range", "2024-01-05", "2024-12-31");
        let run = factors
            .create_mining_run_in_arena(
                range.id,
                CreateMiningRunInput {
                    model: "deepseek-flash",
                    endpoint: "https://example.test",
                    config_hash: "test-config",
                    config_toml: "[llm]",
                },
            )
            .unwrap();
        let backtests = backtests.unwrap_or_else(|| BacktestStore::open_cli(&db_path).unwrap());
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
                ("backtest", 2, "backtest_study_binding"),
                ("backtest", 3, "strategy_workbench"),
                (
                    "backtest",
                    4,
                    qsuite_backtest_store::BACKTEST_MIGRATIONS[3].name
                ),
                (
                    "backtest",
                    5,
                    qsuite_backtest_store::BACKTEST_MIGRATIONS[4].name
                ),
                ("backtest", 6, "backtest_archive_chunks"),
                ("backtest", 7, "converge_backtest_tasks"),
                ("backtest", 8, "backtest_tasks_run_lookup"),
                (
                    "backtest",
                    9,
                    qsuite_backtest_store::BACKTEST_MIGRATIONS[8].name
                ),
                (
                    "backtest",
                    10,
                    qsuite_backtest_store::BACKTEST_MIGRATIONS[9].name
                ),
                (
                    "backtest",
                    11,
                    qsuite_backtest_store::BACKTEST_MIGRATIONS[10].name
                ),
                (
                    "backtest",
                    12,
                    qsuite_backtest_store::BACKTEST_MIGRATIONS[11].name
                ),
                ("factor", 1, "init_factors"),
                ("factor", 2, "factor_fingerprints"),
                ("factor", 3, "mining_runs_and_attempts"),
                ("factor", 4, "mining_messages"),
                ("factor", 5, "factor_lgbm_specs"),
                ("factor", 6, "rename_mining_outcomes"),
                ("factor", 7, "factor_source_model"),
                ("factor", 8, "factor_canonical_hashes"),
                ("factor", 9, "research_studies"),
                ("factor", 10, "factor_curation"),
                ("factor", 11, "study_seed_runs"),
                ("factor", 12, "study_combine_runs"),
                ("factor", 13, "study_factor_sets"),
                (
                    "factor",
                    14,
                    qsuite_factor_service::FACTOR_MIGRATIONS[13].name
                ),
                (
                    "factor",
                    15,
                    qsuite_factor_service::FACTOR_MIGRATIONS[14].name
                ),
                (
                    "factor",
                    16,
                    qsuite_factor_service::FACTOR_MIGRATIONS[15].name
                ),
                (
                    "factor",
                    17,
                    qsuite_factor_service::FACTOR_MIGRATIONS[16].name
                ),
                ("factor", 18, "converge_factor_tasks"),
                (
                    "factor",
                    19,
                    qsuite_factor_service::FACTOR_MIGRATIONS[18].name
                ),
                (
                    "factor",
                    20,
                    qsuite_factor_service::FACTOR_MIGRATIONS[19].name
                ),
                (
                    "factor",
                    21,
                    qsuite_factor_service::FACTOR_MIGRATIONS[20].name
                ),
                (
                    "factor",
                    22,
                    qsuite_factor_service::FACTOR_MIGRATIONS[21].name
                ),
                (
                    "factor",
                    23,
                    qsuite_factor_service::FACTOR_MIGRATIONS[22].name
                ),
                (
                    "factor",
                    24,
                    qsuite_factor_service::FACTOR_MIGRATIONS[23].name
                ),
                (
                    "factor",
                    25,
                    qsuite_factor_service::FACTOR_MIGRATIONS[24].name
                ),
                (
                    "factor",
                    26,
                    qsuite_factor_service::FACTOR_MIGRATIONS[25].name
                ),
                (
                    "factor",
                    27,
                    qsuite_factor_service::FACTOR_MIGRATIONS[26].name
                ),
                (
                    "factor",
                    28,
                    qsuite_factor_service::FACTOR_MIGRATIONS[27].name
                ),
                (
                    "factor",
                    29,
                    qsuite_factor_service::FACTOR_MIGRATIONS[28].name
                ),
                (
                    "factor",
                    30,
                    qsuite_factor_service::FACTOR_MIGRATIONS[29].name
                ),
                (
                    "factor",
                    31,
                    qsuite_factor_service::FACTOR_MIGRATIONS[30].name
                ),
                (
                    "factor",
                    32,
                    qsuite_factor_service::FACTOR_MIGRATIONS[31].name
                ),
                (
                    "factor",
                    33,
                    qsuite_factor_service::FACTOR_MIGRATIONS[32].name
                ),
                (
                    "factor",
                    34,
                    qsuite_factor_service::FACTOR_MIGRATIONS[33].name
                ),
                (
                    "factor",
                    35,
                    qsuite_factor_service::FACTOR_MIGRATIONS[34].name
                ),
                (
                    "factor",
                    36,
                    qsuite_factor_service::FACTOR_MIGRATIONS[35].name
                ),
                (
                    "factor",
                    37,
                    qsuite_factor_service::FACTOR_MIGRATIONS[36].name
                ),
                ("jobs", 1, "init_jobs"),
                ("jobs", 2, "storage_alerts"),
                ("jobs", 3, "llm_providers_and_models"),
                ("jobs", 4, "seed_kimi_provider"),
                ("jobs", 5, "rename_gate_metric_columns"),
                ("jobs", 6, "clean_llm_display_names"),
                ("jobs", 7, "max_total_output_tokens"),
                ("jobs", 8, "job_reasoning_effort"),
                ("jobs", 9, "seed_codex_provider"),
                ("jobs", 10, "llm_defaults"),
                ("jobs", 11, "job_study_binding"),
                ("jobs", 12, "background_tasks"),
                ("jobs", 13, "job_fitness"),
                ("jobs", 14, "provider_permits"),
                ("jobs", 15, "inline_job_config_and_maintenance_state"),
                ("jobs", 16, "converge_task_lifecycle"),
                ("jobs", 17, "task_resource_waits"),
                ("jobs", 18, "semantic_mining_jobs_and_defaults"),
                ("jobs", 19, "global_mining_range_jobs"),
                ("jobs", 20, "rename_mining_range_to_arena"),
                ("jobs", 21, "seed_volcengine_provider"),
                ("jobs", 22, "targeted_llm_mining_proposals"),
                ("tasks", 1, "init_tasks"),
                ("tasks", 2, "task_submitted_by"),
                ("tasks", 3, "normalize_wait_reason_and_curation_stage"),
            ]
        );
        let reopened = Store::open(&config.layout, &config.storage, true).unwrap();
        let codex = reopened.get_provider("codex").unwrap();
        assert_eq!(codex.protocol, "codex_cli");
        assert_eq!(codex.endpoint, "codex");
        assert!(
            reopened
                .list_models()
                .unwrap()
                .iter()
                .all(|m| m.provider_id != "codex")
        );
        let kimi_provider = reopened
            .list_providers()
            .unwrap()
            .into_iter()
            .find(|p| p.id == "kimi")
            .expect("kimi official provider seeded");
        assert_eq!(kimi_provider.endpoint, "https://api.moonshot.cn/v1");
        let kimi_model = reopened
            .list_models()
            .unwrap()
            .into_iter()
            .find(|m| m.provider_id == "kimi" && m.api_model == "kimi-k3.1-pro")
            .expect("kimi-k3.1-pro seeded");
        assert!(!kimi_model.supports_temperature);
        assert!(kimi_model.supports_json_object);
        assert_eq!(kimi_model.reasoning_efforts, vec!["low", "high", "max"]);
        assert_eq!(kimi_model.default_reasoning_effort.as_deref(), Some("low"));
        assert_eq!(kimi_model.schedule.currency, "CNY");
        let volc = reopened.get_provider("volcengine").unwrap();
        assert_eq!(volc.name, "火山方舟");
        assert_eq!(volc.protocol, "openai_compat");
        assert_eq!(volc.endpoint, "https://ark.cn-beijing.volces.com/api/v3");
        assert_eq!(volc.max_concurrent_requests, Some(4));
        for (api_model, display_name) in [
            ("coze-2-2-turbo-261215", "Coze 2.2 Turbo"),
            ("doubao-seed-2-2-turbo-261215", "Doubao Seed 2.2 Turbo"),
        ] {
            let seeded = reopened
                .list_models()
                .unwrap()
                .into_iter()
                .find(|m| m.provider_id == "volcengine" && m.api_model == api_model)
                .expect("volcengine 2.2 model seeded");
            assert_eq!(seeded.display_name, display_name);
            assert!(!seeded.supports_temperature);
            assert!(seeded.supports_json_object);
            assert_eq!(seeded.reasoning_efforts, vec!["none", "low", "high", "max"]);
            assert_eq!(seeded.default_reasoning_effort.as_deref(), Some("low"));
            assert_eq!(seeded.schedule.currency, "CNY");
            assert_eq!(
                seeded.schedule.default_tier.input_cache_hit_per_1m,
                Decimal::new(15, 2)
            );
            assert_eq!(
                seeded.schedule.default_tier.input_cache_miss_per_1m,
                Decimal::new(3, 0)
            );
            assert_eq!(
                seeded.schedule.default_tier.output_per_1m,
                Decimal::new(15, 0)
            );
        }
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
            BacktestStore::open_cli(&db_path)
                .unwrap()
                .list_runs(None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(migration_records(&db_path), before);
    }
}

#[tokio::test]
async fn active_job_rolls_stdout_and_stderr_into_one_offset_stream() {
    let (_dir, mut config) = fixture(|w| {
        for line in [
            "stdout-unique-marker",
            "多字节输出",
            "stdout-line-that-is-longer-than-the-roll-limit",
            "stderr-unique-marker",
        ] {
            w.log(line)
        }
        w.start(101);
        w.wait(|| false);
        0
    });
    config.storage.job_log_max_bytes = 31;
    let manager = JobManager::new(config).unwrap();
    let job = submit(&manager, 3600, None);
    let (stop, worker) = scheduler(&manager);
    wait_for(&manager, job.id, |job| job.current_run_id == Some(101)).await;
    let live = timeout(JOB_TIMEOUT, async {
        loop {
            let chunk = manager.read_logs(job.id, 0, 4096).await.unwrap();
            if chunk
                .content
                .contains("stdout-line-that-is-longer-than-the-roll-limit")
                && chunk.content.contains("stderr-unique-marker")
            {
                break chunk;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(live.content.contains("stderr-unique-marker"));
    assert!(live.content.contains("stdout-unique-marker\n"));
    assert!(live.content.contains("多字节输出\n"));
    let first_segment = manager
        .layout()
        .task_log_path(job.id)
        .with_file_name("run.log.1.gz");
    let mut gzip = MultiGzDecoder::new(File::open(first_segment).unwrap());
    let mut bytes = Vec::new();
    gzip.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes.len(), 31);
    assert_eq!(&live.content.as_bytes()[..31], bytes);
    let mut offset = 0;
    let mut paginated = String::new();
    while offset < live.file_size {
        let chunk = manager.read_logs(job.id, offset, 7).await.unwrap();
        assert_eq!(chunk.offset, offset);
        assert!(chunk.next_offset > offset);
        paginated.push_str(&chunk.content);
        offset = chunk.next_offset;
    }
    assert_eq!(paginated, live.content);

    manager.cancel_job(job.id).unwrap();
    terminal(&manager, job.id).await;
    let tail = manager
        .read_logs(job.id, live.next_offset, 4096)
        .await
        .unwrap();
    assert!(tail.content.contains("graceful cancel"));
    assert!(tail.content.contains("stdout-final\n"));
    assert!(tail.eof);
    for entry in fs::read_dir(manager.layout().task_log_path(job.id).parent().unwrap()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|extension| extension == "gz") {
            let mut gzip = MultiGzDecoder::new(File::open(path).unwrap());
            assert_eq!(std::io::copy(&mut gzip, &mut std::io::sink()).unwrap(), 31);
        } else if path == manager.layout().task_log_path(job.id) {
            assert!(path.metadata().unwrap().len() < 31);
        }
    }
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn terminal_log_maintenance_retains_before_compression_and_serializes_callers() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config.clone()).unwrap();
    let old = submit(&manager, 3600, None);
    let broken = submit(&manager, 3600, None);
    let ready = submit(&manager, 3600, None);
    let recent = submit(&manager, 3600, None);
    let queued = submit(&manager, 3600, None);
    let running = submit(&manager, 3600, None);
    let db = Connection::open(config.layout.db_path()).unwrap();
    let now = "2026-12-20T00:00:00Z".parse().unwrap();
    for (job, finished_at) in [
        (&old, "2026-12-08T00:00:00Z"),
        (&broken, "2026-12-15T00:00:00Z"),
        (&ready, "2026-12-15T00:00:00Z"),
        (&recent, "2026-12-19T00:00:00Z"),
    ] {
        db.execute(
            "UPDATE tasks SET status = 'completed', finished_at = ?2 WHERE task_id = ?1",
            params![job.id, finished_at],
        )
        .unwrap();
        db.execute(
            "UPDATE jobs SET total_rounds = 7 WHERE task_id = ?1",
            params![job.id],
        )
        .unwrap();
    }
    db.execute(
        "UPDATE tasks SET status = 'running' WHERE task_id = ?1",
        [running.id],
    )
    .unwrap();
    for job in [&old, &ready, &recent, &queued, &running] {
        fs::create_dir_all(manager.layout().task_log_dir(job.id)).unwrap();
        fs::write(manager.layout().task_log_path(job.id), "喵!").unwrap();
    }
    fs::create_dir_all(manager.layout().task_log_dir(broken.id)).unwrap();
    symlink(
        manager.layout().db_path(),
        manager.layout().task_log_path(broken.id),
    )
    .unwrap();
    let unrelated = manager
        .layout()
        .task_log_path(old.id)
        .with_file_name("run.log.notes");
    fs::write(&unrelated, "keep").unwrap();
    let expired_roll = manager
        .layout()
        .task_log_path(ready.id)
        .with_file_name("run.log.1.gz");
    let roll = manager
        .layout()
        .task_log_path(ready.id)
        .with_file_name("run.log.2.gz");
    let write_archive = |path: &Path, text: &str, age| {
        let mut gzip = GzEncoder::new(File::create(path).unwrap(), Compression::fast());
        gzip.write_all(text.as_bytes()).unwrap();
        let file = gzip.finish().unwrap();
        let modified = SystemTime::from(now) - Duration::from_secs(age * 86400);
        file.set_times(FileTimes::new().set_modified(modified))
            .unwrap();
    };
    write_archive(&roll, "abc", 5_u64);
    let before = manager.read_logs(ready.id, 2, 2).await.unwrap();
    assert_eq!(before.content, "c喵");
    assert_eq!(
        (before.offset, before.next_offset, before.file_size),
        (2, 6, 7)
    );
    write_archive(&expired_roll, "obsolete", 10);
    let staged = manager
        .layout()
        .task_log_path(ready.id)
        .with_file_name("run.log.2");
    fs::write(&staged, "abc").unwrap();
    let modified = SystemTime::from(now) - Duration::from_secs(5 * 86400);
    File::open(&staged)
        .unwrap()
        .set_times(FileTimes::new().set_modified(modified))
        .unwrap();
    let settings = StorageSettings {
        job_log_retain_days: 10,
        job_log_compress_after_days: 3,
        ..config.storage.clone()
    };
    let dry = maintain_job_logs(manager.store(), manager.layout(), &settings, now, true).unwrap();
    assert_eq!((dry.compressed_logs, dry.deleted_logs), (2, 2));
    assert_eq!(dry.failures.len(), 1);
    assert_eq!(dry.failures[0].job_id, broken.id);
    assert_eq!(
        dry.failures[0].path,
        manager.layout().task_log_path(broken.id)
    );
    assert!(dry.failures[0].error.contains("regular file"));
    assert!(manager.layout().task_log_path(old.id).is_file());
    assert!(expired_roll.is_file());
    let snapshot = manager.store().get_job(ready.id).unwrap().config_toml;

    let second = Store::open(&config.layout, &settings, false).unwrap();
    let barrier = Barrier::new(2);
    let reports = std::thread::scope(|scope| {
        let manual = scope.spawn(|| {
            barrier.wait();
            maintain_job_logs(&second, manager.layout(), &settings, now, false).unwrap()
        });
        barrier.wait();
        let scheduled =
            maintain_job_logs(manager.store(), manager.layout(), &settings, now, false).unwrap();
        [scheduled, manual.join().unwrap()]
    });
    assert_eq!(
        reports
            .iter()
            .map(|report| report.compressed_logs)
            .sum::<u64>(),
        2
    );
    assert_eq!(
        reports
            .iter()
            .map(|report| report.deleted_logs)
            .sum::<u64>(),
        2
    );
    assert!(reports.iter().all(|report| report.failures.len() == 1));
    for path in [
        &manager.layout().task_log_path(old.id),
        &manager.layout().task_log_path(ready.id),
        &expired_roll,
        &staged,
    ] {
        assert!(!path.exists());
    }
    for path in [
        &roll,
        &manager.layout().task_log_path(recent.id),
        &manager.layout().task_log_path(queued.id),
        &manager.layout().task_log_path(running.id),
    ] {
        assert!(path.is_file());
    }
    assert!(
        manager
            .layout()
            .task_log_path(ready.id)
            .with_file_name("run.log.gz")
            .is_file()
    );
    assert_eq!(roll.metadata().unwrap().modified().unwrap(), modified);
    assert_eq!(
        manager.store().get_job(ready.id).unwrap().config_toml,
        snapshot
    );
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");
    assert_eq!(manager.store().get_job(ready.id).unwrap().total_rounds, 7);
    assert_eq!(
        fs::read_link(manager.layout().task_log_path(broken.id)).unwrap(),
        manager.layout().db_path()
    );
    let archived = manager.read_logs(ready.id, 2, 2).await.unwrap();
    assert_eq!(archived.content, before.content);
    assert_eq!(
        (archived.offset, archived.next_offset, archived.file_size),
        (2, 6, 7)
    );
    let eof = manager.read_logs(ready.id, 100, 20).await.unwrap();
    assert!(eof.eof && eof.content.is_empty());
    assert_eq!((eof.offset, eof.next_offset, eof.file_size), (7, 7, 7));
}

#[test]
fn storage_alert_migration_preserves_pricing_and_deduplicates_pending_alerts() {
    let (_dir, config) = fixture(|_| 1);
    config.layout.ensure_dirs().unwrap();
    let mut db = Connection::open(config.layout.db_path()).unwrap();
    sqlite::migrate(&mut db, "jobs", &JOBS_MIGRATIONS[..1]).unwrap();
    let old_time = "2026-01-01T00:00:00Z";
    db.execute(
        "INSERT INTO maintenance_events(event_type, status, title, summary, source_id, payload_json, created_at)
         VALUES ('pricing_change', 'pending', 'Pricing', 'Legacy', 1, '{\"before\":[],\"after\":[],\"diffs\":[]}', ?1)",
        [old_time],
    ).unwrap();
    let first = Store::open(&config.layout, &config.storage, false).unwrap();
    let second = Store::open(&config.layout, &config.storage, false).unwrap();
    let migrated = first.list_events(Some("pending"), 10, 0).unwrap();
    assert_eq!(migrated[0].updated_at, old_time);
    assert!(migrated[0].payload.storage.is_none());
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let other = scope.spawn(|| {
            barrier.wait();
            second
                .upsert_storage_alert("disk_low_space", "Disk", "Initial", "{}")
                .unwrap();
        });
        barrier.wait();
        first
            .upsert_storage_alert("disk_low_space", "Disk", "Initial", "{}")
            .unwrap();
        other.join().unwrap();
    });
    let initial = first.active_storage_alerts().unwrap().pop().unwrap();
    assert_eq!(first.pending_count().unwrap(), 2);
    db.execute(
        "UPDATE maintenance_events SET updated_at = ?2 WHERE id = ?1",
        params![initial.id, old_time],
    )
    .unwrap();
    let payload = serde_json::json!({"free_percent": 11});
    second
        .upsert_storage_alert(
            "disk_low_space",
            "Low disk space",
            "Refreshed",
            &payload.to_string(),
        )
        .unwrap();
    let alerts = first.active_storage_alerts().unwrap();
    assert_eq!(alerts.len(), 1);
    let refreshed = &alerts[0];
    assert_eq!(refreshed.id, initial.id);
    assert_eq!(refreshed.created_at, initial.created_at);
    assert!(refreshed.updated_at.as_str() > old_time);
    assert_eq!(refreshed.title, "Low disk space");
    assert_eq!(refreshed.summary, "Refreshed");
    assert_eq!(refreshed.payload.storage.as_ref(), Some(&payload));
    assert_eq!(serde_json::to_value(refreshed).unwrap()["payload"], payload);
    assert!(
        first
            .upsert_storage_alert("disk_low_space", "Disk", "bad JSON", "{")
            .is_err()
    );

    second
        .resolve_storage_alert("disk_low_space", "Space recovered")
        .unwrap();
    first
        .resolve_storage_alert("disk_low_space", "Duplicate recovery")
        .unwrap();
    assert!(first.active_storage_alerts().unwrap().is_empty());
    assert_eq!(first.pending_count().unwrap(), 1);
    let resolved = first.list_events(Some("resolved"), 10, 0).unwrap();
    assert_eq!(resolved[0].id, initial.id);
    assert_eq!(
        resolved[0].resolved_at.as_ref(),
        Some(&resolved[0].updated_at)
    );
    assert_eq!(
        resolved[0].resolution_note.as_deref(),
        Some("Space recovered")
    );
    second
        .upsert_storage_alert("disk_low_space", "Disk", "Recurrence", "null")
        .unwrap();
    let recurrent = first.active_storage_alerts().unwrap().pop().unwrap();
    assert!(recurrent.id > initial.id);
    assert_eq!(recurrent.payload.storage, Some(serde_json::Value::Null));
}

#[tokio::test]
async fn pricing_parser_setting_persists_without_credentials() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config.clone()).unwrap();
    manager
        .store()
        .set_pricing_parser_model_id(Some(1))
        .unwrap();
    drop(manager);
    let restarted = JobManager::new(config).unwrap();
    assert_eq!(
        restarted.store().get_pricing_parser_model_id().unwrap(),
        Some(1)
    );
    assert!(restarted.store().delete_model(1).is_err());
    fs::write(
        restarted.layout().config_path.as_ref().unwrap(),
        "[llm.api_keys]",
    )
    .unwrap();
    let error = restarted.sync_pricing_source(1).await.unwrap_err();
    assert!(error.to_string().contains("missing pricing parser API key"));
    restarted.store().set_pricing_parser_model_id(None).unwrap();
    let source = &restarted.store().list_sources().unwrap()[0];
    assert!(matches!(
        restarted.sync_pricing_source(source.id).await,
        Err(JobsError::Conflict(_))
    ));
}

#[tokio::test]
async fn mining_job_uses_inline_credentials_without_daemon_config() {
    let (_dir, mut config) = fixture(|w| {
        assert_eq!(w.ctx.api_key, "inline-test-secret");
        w.start(10);
        w.round(1, 1, 400000);
        0
    });
    config.layout.config_path = None;
    let manager = JobManager::new(config).unwrap();
    let job = submit(&manager, 3600, Some(1));
    let (stop, worker) = scheduler(&manager);
    assert_eq!(
        terminal(&manager, job.id).await.status,
        JobStatus::Completed
    );
    stop_scheduler(stop, worker).await;
}

#[test]
fn zero_output_token_limit_is_invalid_on_submit_and_update() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let mut request = mining_request(3600, None);
    request.cost_policy.max_total_output_tokens = Some(0);
    assert!(matches!(
        manager.submit_mining_job(request),
        Err(JobsError::Invalid(message)) if message == "max_total_output_tokens must be positive"
    ));
    let mut job = submit(&manager, 3600, None);
    job.cost_policy.max_total_output_tokens = Some(0);
    assert!(matches!(
        manager.update_job_cost_policy(job.id, job.cost_policy),
        Err(JobsError::Invalid(message)) if message == "max_total_output_tokens must be positive"
    ));
}

#[tokio::test]
async fn output_token_limit_stops_at_the_cumulative_threshold() {
    let (_dir, config) = fixture(|w| {
        w.start(41);
        w.round(1, 1, 200);
        w.round(2, 1, 300);
        0
    });
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let mut request = mining_request(3600, None);
    request.cost_policy.max_total_output_tokens = Some(500);
    let job = manager.submit_mining_job(request).unwrap();
    assert_eq!(job.total_output_tokens, 0);
    let (stop, worker) = scheduler(&manager);
    let job = terminal(&manager, job.id).await;
    assert_eq!(job.total_rounds, 2);
    assert_eq!(job.total_output_tokens, 500);
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(
        job.stop_reason.as_deref(),
        Some("total_output_tokens_exceeded")
    );
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn output_token_limit_can_be_cleared_and_restored_while_running() {
    let (dir, config) = fixture(|w| {
        w.start(41);
        w.round(1, 1, 100);
        for n in [2, 3] {
            w.wait(|| w.dir.join(n.to_string()).exists());
            w.round(n, 1, 100);
        }
        0
    });
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let mut request = mining_request(3600, None);
    request.cost_policy.max_total_output_tokens = Some(150);
    let id = manager.submit_mining_job(request).unwrap().id;
    let (stop, worker) = scheduler(&manager);
    for (round, limit) in [(1, None), (2, Some(250))] {
        let job = wait_for(&manager, id, |job| job.total_rounds == round).await;
        assert_eq!(job.status, JobStatus::Running);
        assert_eq!(job.stop_reason, None);
        let mut policy = job.cost_policy;
        policy.max_total_output_tokens = limit;
        manager.update_job_cost_policy(id, policy).unwrap();
        let saved = manager.store().get_job(id).unwrap();
        assert_eq!(saved.cost_policy.max_total_output_tokens, limit);
        fs::write(dir.path().join((round + 1).to_string()), "").unwrap();
    }
    let job = terminal(&manager, id).await;
    assert_eq!(job.total_output_tokens, 300);
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(
        job.stop_reason.as_deref(),
        Some("total_output_tokens_exceeded")
    );
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn unlimited_output_tokens_leave_the_cost_breaker_active() {
    let (_dir, config) = fixture(|w| {
        w.start(41);
        w.round(1, 1, 1000000000);
        w.round(2, 1, 1000000000);
        0
    });
    let manager = JobManager::new(config).unwrap();
    let job = submit(&manager, 3600, Some(6000));
    assert_eq!(job.cost_policy.max_total_output_tokens, None);
    let (stop, worker) = scheduler(&manager);
    let job = terminal(&manager, job.id).await;
    assert_eq!(job.total_output_tokens, 2_000_000_000);
    assert_eq!(job.stop_reason.as_deref(), Some("total_cost_exceeded"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn successful_wave_handoff_and_total_cost_stop_with_redacted_logs() {
    let (_dir, config) = fixture(|w| {
        assert_eq!(w.ctx.model, "deepseek-flash");
        assert!(w.ctx.job.current_run_id.is_none());
        assert!(w.dir.join("home/db/qsuite.db").is_file());
        w.log(&format!("key: {}", w.ctx.api_key));
        w.log("other-secret-4567");
        w.log(&w.ctx.job.config_toml.clone());
        if w.ctx.job.waves_completed == 0 {
            w.start(41);
            w.round(1, 1, 100000);
            w.round(2, 1, 100000)
        } else {
            w.start(42);
            w.round(1, 1, 100000)
        }
        0
    });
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
    let view = manager.task_view(job.id).unwrap();
    assert_eq!(view.llm_cost.as_deref(), Some("1.2"));
    assert_eq!(view.llm_currency.as_deref(), Some("CNY"));
    assert_eq!(view.llm_cost_usd.as_deref(), Some("0.17964072"));
    let persisted_usd: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT llm_cost_usd FROM task_stats WHERE task_id = ?1",
            [job.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(persisted_usd, "0.17964072");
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
    assert!(log.contains("graceful cancel"), "{log}");
    assert!(log.contains("api_key=***"));
    assert!(log.contains("key: ***"));
    assert!(log.contains("api_key = \"***\""));
    assert!(!log.contains("other-secret-4567"));
    assert!(!log.contains(CLI_KEY));
    assert!(!log.contains("inline-test-secret"));
    stop_scheduler(stop, worker).await;
}

fn zero_accepted(w: &mut Wave<'_>) -> i32 {
    w.start(52);
    w.round(1, 0, 10);
    std::thread::sleep(Duration::from_millis(1200));
    w.round(2, 0, 10);
    w.round(3, 0, 300000);
    0
}

async fn assert_continues_without_marginal_limit(manager: &JobManager, id: i64) {
    let saved = manager.store().get_job(id).unwrap();
    assert_eq!(saved.cost_policy.max_cost_per_factor, None);
    let (stop, worker) = scheduler(manager);
    let job = terminal(manager, id).await;
    assert!(job.active_secs >= saved.cost_policy.window_secs);
    assert_eq!(job.window.window_accepted, 0);
    assert_eq!(job.total_rounds, 3);
    assert_eq!(job.stop_reason.as_deref(), Some("total_cost_exceeded"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn submit_without_marginal_limit_continues_past_warmup() {
    let (_dir, config) = fixture(zero_accepted);
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let mut request = mining_request(1, Some(1));
    request.cost_policy.max_cost_per_factor = None;
    let job = manager.submit_mining_job(request).unwrap();
    assert_continues_without_marginal_limit(&manager, job.id).await;
}

#[tokio::test]
async fn clearing_queued_job_marginal_limit_disables_breaker() {
    let (_dir, config) = fixture(zero_accepted);
    let manager = JobManager::new(config).unwrap();
    let job = submit(&manager, 1, Some(1));
    assert_eq!(job.cost_policy.max_cost_per_factor, Some(Decimal::ONE));
    let mut policy = job.cost_policy;
    policy.max_cost_per_factor = None;
    manager.update_job_cost_policy(job.id, policy).unwrap();
    assert_continues_without_marginal_limit(&manager, job.id).await;
}

#[tokio::test]
async fn marginal_window_excludes_early_factors_and_stops_after_warmup() {
    let (_dir, config) = fixture(|w| {
        w.start(51);
        w.round(1, 1, 0);
        std::thread::sleep(Duration::from_millis(1200));
        w.round(2, 0, 10);
        0
    });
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
    let (_dir, config) = fixture(|_| 1);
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
    let (_dir, mut config) = fixture(|w| {
        w.start(61);
        w.round(1, 1, 100000);
        if w.ctx.job.current_run_id.is_none() {
            return 3;
        }
        assert_eq!(w.ctx.job.current_run_id, Some(61));
        w.round(2, 1, 200000);
        0
    });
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
    let view = manager.task_view(job.id).unwrap();
    assert_eq!(view.llm_cost.as_deref(), Some("1.2"));
    assert_eq!(view.llm_currency.as_deref(), Some("CNY"));
    assert_eq!(view.llm_cost_usd.as_deref(), Some("0.17964072"));
    let persisted_usd: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT llm_cost_usd FROM task_stats WHERE task_id = ?1",
            [job.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(persisted_usd, "0.17964072");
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
    assert!(log.contains("resume_run_id=61"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn cancellation_interrupts_a_long_backoff() {
    let (_dir, mut config) = fixture(|_| 3);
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
async fn manual_retry_interrupts_a_long_backoff_and_resets_failures() {
    let (_dir, mut config) = fixture(|w| {
        w.start(62);
        if w.ctx.job.current_run_id.is_none() {
            return 3;
        }
        assert_eq!(w.ctx.job.current_run_id, Some(62));
        w.round(1, 1, 300000);
        0
    });
    config.retry_backoff_secs = vec![600];
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let id = submit(&manager, 3600, Some(1)).id;
    assert!(matches!(
        manager.retry_job(id),
        Err(qsuite_jobs::JobsError::Conflict(_))
    ));
    wait_for(&manager, id, |job| {
        job.consecutive_failures == 1 && job.wait_reason.as_deref() == Some("backoff")
    })
    .await;
    let reset = manager.retry_job(id).unwrap();
    assert_eq!(reset.consecutive_failures, 0);
    assert!(reset.error_message.is_none());
    let job = terminal(&manager, id).await;
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.consecutive_failures, 0);
    let retried = manager.retry_job(id).unwrap();
    assert_ne!(retried.id, id);
    assert_eq!(manager.task(retried.id).unwrap().source_task_id, Some(id));
    let log = manager.read_logs(id, 0, 64_000).await.unwrap().content;
    assert!(log.contains("Manual retry requested; resuming immediately"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn concurrent_manual_retries_wake_both_backoff_jobs() {
    let (_dir, mut config) = fixture(|w| {
        w.start(w.ctx.job.id);
        if w.ctx.job.current_run_id.is_none() {
            return 3;
        }
        assert_eq!(w.ctx.job.current_run_id, Some(w.ctx.job.id));
        w.round(1, 1, 300000);
        0
    });
    config.retry_backoff_secs = vec![600];
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let id1 = submit(&manager, 3600, Some(1)).id;
    let id2 = submit(&manager, 3600, Some(1)).id;
    for id in [id1, id2] {
        wait_for(&manager, id, |job| {
            job.consecutive_failures == 1 && job.wait_reason.as_deref() == Some("backoff")
        })
        .await;
    }
    let reset1 = manager.retry_job(id1).unwrap();
    let reset2 = manager.retry_job(id2).unwrap();
    assert_eq!(reset1.consecutive_failures, 0);
    assert_eq!(reset2.consecutive_failures, 0);
    for id in [id1, id2] {
        let job = terminal(&manager, id).await;
        assert_eq!(job.status, JobStatus::Completed);
        assert_eq!(job.consecutive_failures, 0);
        let log = manager.read_logs(id, 0, 64_000).await.unwrap().content;
        assert!(log.contains("Manual retry requested; resuming immediately"));
    }
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn restart_requeues_and_resumes_running_job() {
    let (_dir, config) = fixture(|w| {
        w.start(99);
        if w.ctx.job.current_run_id.is_none() {
            w.wait(|| false)
        } else {
            assert_eq!(w.ctx.job.current_run_id, Some(99));
            w.round(1, 1, 400000)
        }
        0
    });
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
    let _ = queued.id;
    let (stop, worker) = scheduler(&restarted);
    let job = terminal(&restarted, id).await;
    assert_eq!(job.status, JobStatus::Completed);
    let log = restarted.read_logs(id, 0, 64_000).await.unwrap().content;
    assert!(log.contains("Daemon restart: requeued"));
    assert!(log.contains("resume_run_id=99"));
    stop_scheduler(stop, worker).await;
}

#[tokio::test]
async fn cancellation_with_zero_grace_stops_wave() {
    let (_dir, config) = fixture(|w| {
        w.start(80);
        w.wait(|| false);
        0
    });
    let manager = JobManager::new(config).unwrap();
    let (stop, worker) = scheduler(&manager);
    let id = submit(&manager, 3600, None).id;
    wait_for(&manager, id, |job| job.current_run_id == Some(80)).await;
    manager.cancel_job(id).unwrap();
    let job = terminal(&manager, id).await;
    assert_eq!(job.status, JobStatus::Cancelled);
    let _ = job.id;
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
            reasoning_content: None,
            usage: TokenUsage::default(),
        })
    }
}

#[test]
fn pricing_checks_verify_supersede_approve_and_reject() {
    let (_dir, config) = fixture(|_| 1);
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
    assert_eq!(store.get_model(1).unwrap().schedule, original[0]);
    let approved = store.approve_event(second.id).unwrap();
    assert_eq!(approved.status, "approved");
    assert_eq!(store.pending_count().unwrap(), 0);
    for (id, schedule) in (1..).zip(&changed) {
        assert_eq!(store.get_model(id).unwrap().schedule, *schedule);
    }

    let pending = sync(&original);
    assert_eq!(store.reject_event(pending.id).unwrap().status, "rejected");
    assert_eq!(store.get_model(1).unwrap().schedule, changed[0]);
}

#[test]
fn approval_rolls_back_when_a_later_model_conflicts_and_seeding_is_one_time() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config.clone()).unwrap();
    let store = manager.store();
    let source = store
        .create_source(&PricingSourceInput {
            provider_id: "deepseek".into(),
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
    assert!(
        !store
            .list_models()
            .unwrap()
            .iter()
            .any(|model| model.api_model == "new-model")
    );
    assert_eq!(store.pending_count().unwrap(), 1);
    manager.cancel_job(job.id).unwrap();
    for source in store.list_sources().unwrap() {
        store.delete_source(source.id).unwrap();
    }
    for model in store.list_models().unwrap() {
        if model.id == job.model_id {
            assert!(store.delete_model(model.id).is_err());
        } else {
            store.delete_model(model.id).unwrap();
        }
    }
    drop(manager);
    let reopened = Store::open(&config.layout, &config.storage, true).unwrap();
    assert!(reopened.list_sources().unwrap().is_empty());
    assert_eq!(reopened.list_models().unwrap().len(), 1);
}

#[tokio::test]
async fn each_round_uses_current_pricing_and_the_local_cn_calendar() {
    use qsuite_core::{CALENDAR_START_DATE, TradingCalendar};
    use qsuite_store::DataStore;

    let (dir, config) = fixture(|w| {
        w.start(100);
        w.at(1, 1, 1000000, "2026-12-07T06:00:00Z");
        w.wait(|| w.dir.join("proceed").exists());
        w.at(2, 1, 1000000, "2026-12-08T06:00:00Z");
        0
    });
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
    let mut input = manager.store().get_model(1).unwrap().input;
    input.schedule.override_rules[0].rates.output_per_1m = Decimal::TEN;
    manager.store().update_model(1, &input).unwrap();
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

#[tokio::test]
async fn provider_scoped_sync_and_wave_use_model_capabilities_and_rotated_key() {
    let (dir, config) = fixture(|w| {
        assert!(!w.ctx.supports_temperature && !w.ctx.supports_json_object);
        assert_eq!(w.ctx.endpoint, "https://other.test/v1");
        assert_eq!(w.ctx.api_key, "rotated-key");
        w.start(50);
        w.round(1, 1, 1000000);
        0
    });
    let manager = JobManager::new(config).unwrap();
    ensure_default_range(&manager);
    let store = manager.store();
    let mut provider = store.get_provider("deepseek").unwrap().input;
    provider.id = "_bad".into();
    assert!(matches!(
        store.create_provider(&provider),
        Err(JobsError::Invalid(_))
    ));
    provider.id = "other".into();
    provider.endpoint = "https://other.test/v1".into();
    store.create_provider(&provider).unwrap();
    let original = store.get_model(1).unwrap();
    let mut input = original.input.clone();
    input.provider_id = "other".into();
    assert!(matches!(
        store.create_model(&input),
        Err(JobsError::Invalid(_))
    ));
    let mut source = store.get_source(1).unwrap().input;
    source.provider_id = "other".into();
    let source = store.create_source(&source).unwrap();
    input.pricing_source_id = Some(source.id);
    input.display_name = "Other Flash".into();
    input.supports_temperature = false;
    input.supports_json_object = false;
    input.reasoning_efforts = vec!["high".into(), " high ".into()];
    let model = store.create_model(&input).unwrap();
    assert_eq!(model.reasoning_efforts, ["high"]);
    assert!(matches!(
        store.create_model(&input),
        Err(JobsError::Conflict(_))
    ));
    let mut schedules = default_deepseek_schedules();
    schedules[0].currency = "USD".into();
    let event = manager
        .sync_pricing_source_with_fetcher(
            source.id,
            |_, _| Ok("stub pricing page".into()),
            &MockProvider(&schedules),
        )
        .unwrap();
    store.approve_event(event.id).unwrap();
    assert_eq!(store.get_model(1).unwrap().schedule, original.schedule);
    assert_eq!(store.get_model(model.id).unwrap().schedule, schedules[0]);
    assert_eq!(store.list_models().unwrap().len(), 8);
    let mut request = mining_request(3600, Some(1));
    request.model_id = model.id;
    request.config_toml = Some("[llm]\nreasoning_effort='low'".into());
    assert!(matches!(
        manager.submit_mining_job(request),
        Err(JobsError::Invalid(_))
    ));
    let job = manager
        .submit_mining_job(SubmitMiningJobRequest {
            model_id: model.id,
            config_toml: Some("[llm]\nreasoning_effort='high'".into()),
            ..mining_request(3600, Some(1))
        })
        .unwrap();
    assert_eq!(job.pricing_model, "Other Flash");
    fs::write(
        dir.path().join("qsuited.toml"),
        "[llm.api_keys]\nother='rotated-key'",
    )
    .unwrap();
    let (stop, worker) = scheduler(&manager);
    let job = terminal(&manager, job.id).await;
    stop_scheduler(stop, worker).await;
    assert_eq!(job.status, JobStatus::Completed);
    assert_eq!(job.currency, "USD");
}

#[test]
fn v4_to_v5_preserves_round_metrics_and_indexes() {
    let mut db = Connection::open_in_memory().unwrap();
    sqlite::migrate(&mut db, "jobs", &JOBS_MIGRATIONS[..4]).unwrap();
    db.execute_batch(
        "INSERT INTO jobs (id,title,pricing_model,currency,max_cost_per_factor,window_secs,created_at,updated_at)
         VALUES (1,'test','model','CNY','10',60,'start','end');
         INSERT INTO mining_round_metrics (
            id,job_id,wave_no,run_id,round_no,recorded_at,generated,accepted,gate1_failed,gate2_dup,
            hash_dup,rejected_syntax,input_cache_hit_tokens,input_cache_miss_tokens,output_tokens,
            pricing_tier,round_cost,currency,active_ms,timing_json
         ) VALUES (8,1,1,22,1,'now',10,2,3,5,0,0,11,12,13,'peak','0.012','CNY',250,'{}');"
    ).unwrap();
    qsuite_jobs::store::initialize_shared_database(&mut db, None, false).unwrap();
    let tokens: (Option<u64>, u64) = db
        .query_row(
            "SELECT max_total_output_tokens, total_output_tokens FROM jobs WHERE task_id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(tokens, (None, 13));
    let metrics: (i64,i64,String) = db.query_row(
        "SELECT quality_failed,too_correlated,round_cost FROM mining_round_metrics WHERE id = 8",
        [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))
    ).unwrap();
    assert_eq!(metrics, (3, 5, "0.012".into()));
    let indexes: i64 = db
        .query_row(
            "SELECT count(*) FROM pragma_index_list('mining_round_metrics')
         WHERE name IN ('mining_active_window','mining_recorded_at') OR origin = 'u'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(indexes, 3);
}

#[test]
fn v20_to_v21_seeds_volcengine_idempotently_and_respects_seed_defaults() {
    let (_dir_no_seed, cfg_no_seed) = fixture(|_| 1);
    let no_seed_store = Store::open(&cfg_no_seed.layout, &cfg_no_seed.storage, false).unwrap();
    assert!(
        no_seed_store
            .list_providers()
            .unwrap()
            .iter()
            .all(|p| p.id != "volcengine")
    );
    assert!(no_seed_store.list_models().unwrap().is_empty());

    let (_dir_seed, cfg_seed) = fixture(|_| 1);
    let db_seed = cfg_seed.layout.db_path();
    fs::create_dir_all(db_seed.parent().unwrap()).unwrap();
    let mut db = Connection::open(&db_seed).unwrap();
    qsuite_jobs::store::initialize_shared_database(&mut db, None, true).unwrap();
    db.execute(
        "DELETE FROM llm_models WHERE provider_id = 'volcengine'",
        [],
    )
    .unwrap();
    db.execute(
        "UPDATE llm_providers SET name = '自定义方舟' WHERE id = 'volcengine'",
        [],
    )
    .unwrap();
    db.execute(
        "DELETE FROM schema_migrations WHERE namespace = 'jobs' AND version >= 21",
        [],
    )
    .unwrap();
    drop(db);

    let seeded_store = Store::open(&cfg_seed.layout, &cfg_seed.storage, true).unwrap();
    let volc = seeded_store.get_provider("volcengine").unwrap();
    assert_eq!(volc.name, "自定义方舟");
    let models = seeded_store
        .list_models()
        .unwrap()
        .into_iter()
        .filter(|m| m.provider_id == "volcengine")
        .collect::<Vec<_>>();
    assert_eq!(models.len(), 2);
    assert!(
        models
            .iter()
            .all(|m| m.default_reasoning_effort.as_deref() == Some("low"))
    );
}

#[tokio::test]
async fn codex_jobs_start_without_blocking_openai_jobs() {
    let (dir, mut config) = fixture(|w| {
        let codex = w.ctx.protocol == "codex_cli";
        if codex {
            assert_eq!(w.ctx.api_key, "");
            assert_eq!(w.ctx.endpoint, "codex")
        } else {
            assert_eq!(w.ctx.protocol, "openai_compat");
            assert_eq!(w.ctx.api_key, CLI_KEY)
        }
        w.start(w.ctx.job.id);
        if codex {
            w.wait(|| w.dir.join("release").exists());
            w.round(1, 1, 1000000)
        } else {
            w.wait(|| false)
        }
        0
    });
    config.worker.local_enabled = true;
    let manager = JobManager::new(config).unwrap();
    let mut model = manager.store().get_model(1).unwrap().input;
    model.provider_id = "codex".into();
    model.pricing_source_id = None;
    let model = manager.store().create_model(&model).unwrap();
    let enqueue = || {
        let mut req = SubmitMiningJobRequest {
            model_id: model.id,
            config_toml: Some("[llm]".into()),
            ..mining_request(3600, Some(1))
        };
        req.mining_arena_id = ensure_default_range(&manager);
        manager.submit_mining_job(req).unwrap()
    };
    let first = enqueue();
    let second = enqueue();
    let other = submit(&manager, 3600, None);
    let (stop, task) = scheduler(&manager);
    for id in [first.id, second.id, other.id] {
        let job = wait_for(&manager, id, |j| j.current_run_id == Some(id)).await;
        assert_eq!(job.status, JobStatus::Running);
    }
    assert_eq!(
        manager.store().get_job(second.id).unwrap().status,
        JobStatus::Running
    );
    File::create(dir.path().join("release")).unwrap();
    assert_eq!(
        terminal(&manager, first.id).await.status,
        JobStatus::Completed
    );
    assert_eq!(
        terminal(&manager, second.id).await.status,
        JobStatus::Completed
    );
    manager.cancel_job(other.id).unwrap();
    assert_eq!(
        terminal(&manager, other.id).await.status,
        JobStatus::Cancelled
    );
    stop_scheduler(stop, task).await;
}

#[path = "common/market.rs"]
mod market;
#[path = "common/worker.rs"]
mod worker;

const COMBINE_TIMEOUT: Duration = Duration::from_secs(30);

async fn wait_combine(
    store: &FactorService,
    id: i64,
    condition: impl Fn(&qsuite_factor_service::StudyCombineRunRecord) -> bool,
) {
    timeout(COMBINE_TIMEOUT, async {
        loop {
            if condition(&store.get_study_combine_run(id).unwrap().run) {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for combine run {id}: {:?}",
            store.get_study_combine_run(id).map(|d| d.run)
        )
    });
}

fn combine_study(store: &FactorService) -> qsuite_factor_service::StudyRecord {
    use qsuite_factor_service::*;
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "fifo",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: true,
            segments: &[StudySegmentInput {
                name: "training".into(),
                start_date: "2024-01-11".into(),
                end_date: None,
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
    for expr in ["open", "close"] {
        let checked = qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            &format!("[steps]\noutput = '{expr}'"),
        )
        .unwrap();
        let outcome = store
            .create_factor(qsuite_factor_service::CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: qsuite_factor_service::FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
            })
            .unwrap();
        let id = match outcome {
            qsuite_factor_service::CreateFactorOutcome::Created { factor }
            | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => {
                factor.id
            }
        };
        store
            .attach_factor_to_study(
                study.id,
                id,
                qsuite_factor_service::StudyFactorOrigin::Manual,
            )
            .unwrap();
    }
    Connection::open(store.path())
        .unwrap()
        .execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
    study
}

#[tokio::test]
async fn combine_spill_failure_before_first_fold_reaches_only_the_owning_study() {
    use qsuite_factor_service::StudyCombineRunStatus;
    let (_dir, cfg) = remote_fixture();
    let store = FactorService::open_pool_default(cfg.layout.db_path()).unwrap();
    combine_study(&store);
    let run = store
        .create_study_combine_run(Some("fifo"), &Default::default())
        .unwrap();
    seed_study(&store, "other");
    let manager = JobManager::new(cfg).unwrap();
    let (stop, task) = scheduler(&manager);
    let mut ws = seed_worker(&manager).await;
    let MasterToWorker::Request {
        req_id: prep_req_id,
        payload: ComputeRequest::PrepareCombine(prep),
        ..
    } = seed_message(&mut ws).await
    else {
        panic!("expected a combine prepare request");
    };
    let prep_reply = WorkerToMaster::Response {
        req_id: prep_req_id,
        result: Ok(qsuite_worker_proto::ComputeResponse::CombinePrepared(
            qsuite_worker_proto::PrepareCombineOutput {
                panel_scope: "test".into(),
                resolved_start: prep.segment_start,
                resolved_end: prep.segment_end.unwrap_or(prep.segment_start),
                obs_days: 1,
                total_folds: 1,
                securities_count: 1,
            },
        )),
        stats: Default::default(),
        telemetry: Default::default(),
    };
    ws.send(WsMessage::Binary(prep_reply.encode().unwrap()))
        .await
        .unwrap();
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::RunCombine(_),
        ..
    } = seed_message(&mut ws).await
    else {
        panic!("expected a combination request");
    };
    // The worker can fail before the first progress event is delivered.
    let message = "combination data error: feature grid temporary file: operation=write kind=ENOSPC os_error=28 planned_bytes=16 written_bytes=0 page_range=0..0 high_water_bytes=0 available_bytes=unknown";
    let reply = WorkerToMaster::Response {
        req_id,
        result: Err(ComputeErrorWire::from(ProtoError::Parse(message.into()))),
        stats: Default::default(),
        telemetry: Default::default(),
    };
    ws.send(WsMessage::Binary(reply.encode().unwrap()))
        .await
        .unwrap();
    wait_combine(&store, run.id, |r| {
        r.status == StudyCombineRunStatus::Failed
    })
    .await;
    let detail = manager
        .get_study_combine_run("fifo".into(), run.id)
        .await
        .unwrap();
    assert_eq!(detail.run.done_folds, 0);
    assert_eq!(detail.run.result_factor_id, None);
    assert!(detail.run.error_message.unwrap().contains(message));
    assert!(detail.log_text.contains(message));
    assert!(
        manager
            .task(run.id)
            .unwrap()
            .error_message
            .unwrap()
            .contains(message)
    );
    assert!(matches!(
        manager.get_study_combine_run("other".into(), run.id).await,
        Err(JobsError::NotFound("study combine run"))
    ));
    stop_scheduler(stop, task).await;
}

#[tokio::test]
async fn combine_scheduler_runs_recovery_cancellation_evaluation_and_backoff() {
    use qsuite_factor_service::*;
    let (_dir, mut cfg) = fixture(|_| panic!("unexpected wave"));
    cfg.qworker_bin = worker::binary();
    market::fixture(&cfg.layout.market_dir(), 40);
    let store = FactorService::open_pool_default(cfg.layout.db_path()).unwrap();
    let study = combine_study(&store);
    for id in 1..=3 {
        let mut input = CreateStudyCombineRunInput::default();
        input.combine_config.label_horizon = id;
        if id == 3 {
            input.combine_config.train_window = 4;
            input.combine_config.valid_window = 0;
            input.combine_config.lgbm.min_data_in_leaf = 1;
            input.combine_config.lgbm.num_boost_round = 1_000_000;
            input.combine_config.lgbm.learning_rate = 0.000001;
            input.combine_config.lgbm.num_threads = 1;
        }
        let run = store.create_study_combine_run(None, &input).unwrap();
        assert_eq!(run.id, id as i64);
    }
    store
        .record_study_combine_run_failure(3, "previous crash", false)
        .unwrap();
    let db = Connection::open(store.path()).unwrap();
    db.execute_batch(
        "
        CREATE TABLE attempts(run_id INTEGER NOT NULL);
        CREATE TRIGGER track_attempt AFTER UPDATE OF progress_done ON tasks
        WHEN NEW.kind='combine' AND OLD.status='running' AND NEW.status='running'
          AND NEW.progress_done=0 AND NEW.progress_total=0
        BEGIN INSERT INTO attempts VALUES(NEW.task_id); END;
        CREATE TRIGGER fail_once BEFORE UPDATE OF progress_done ON tasks
        WHEN NEW.task_id=1 AND NEW.kind='combine' AND OLD.status='running' AND NEW.status='running'
          AND NEW.progress_done=0 AND NEW.progress_total=0
          AND (SELECT consecutive_failures FROM study_combine_runs WHERE task_id=NEW.task_id)=0
        BEGIN SELECT RAISE(ABORT,'transient write failure'); END;",
    )
    .unwrap();
    seed_study(&store, "other");
    let manager = JobManager::new(cfg).unwrap();
    assert!(matches!(
        manager.get_study_combine_run("other".into(), 3).await,
        Err(JobsError::NotFound("study combine run"))
    ));
    let (stop, task) = scheduler(&manager);
    wait_combine(&store, 3, |r| r.started_at.is_some()).await;
    timeout(JOB_TIMEOUT, async {
        loop {
            let started: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM attempts WHERE run_id=3)",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            if started {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    wait_combine(&store, 1, |r| r.consecutive_failures == 1).await;
    let first = store.get_study_combine_run(1).unwrap().run;
    assert_eq!(first.status, StudyCombineRunStatus::Running);
    assert_eq!(first.consecutive_failures, 1);
    assert!(
        first
            .error_message
            .unwrap()
            .contains("transient write failure")
    );
    manager
        .db_pool()
        .write_tx(|tx| -> std::result::Result<(), rusqlite::Error> {
            use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
            let after: i64 = tx.query_row(
                "SELECT coalesce(max(task_id), 0) FROM study_combine_runs WHERE study_id=?1",
                [study.id],
                |r| r.get(0),
            )?;
            let tid = TaskStore::create_task_in(
                tx,
                TaskKind::SegmentEval,
                "样本段 #1 组合模型补评",
                Some(study.id),
                TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )?;
            tx.execute(
                "INSERT INTO study_segment_eval_tasks(task_id, study_id, segment_seq, after_combine_task_id, factor_ids_json, consecutive_failures)
                 VALUES(?1, ?2, 1, ?3, '[]', 0)",
                rusqlite::params![tid, study.id, after],
            )?;
            Ok(())
        })
        .unwrap();
    let cancelled = manager
        .cancel_study_combine_run("fifo".into(), 3)
        .await
        .unwrap();
    assert!(matches!(
        cancelled.status,
        StudyCombineRunStatus::Queued
            | StudyCombineRunStatus::Running
            | StudyCombineRunStatus::Cancelled
    ));
    wait_combine(&store, 3, |r| r.status == StudyCombineRunStatus::Cancelled).await;
    wait_combine(&store, 2, |r| r.status == StudyCombineRunStatus::Failed).await;
    wait_combine(&store, 1, |r| r.status == StudyCombineRunStatus::Failed).await;
    let mut input = CreateStudyCombineRunInput::default();
    input.combine_config.label_horizon = 4;
    let failed = timeout(
        COMBINE_TIMEOUT,
        manager.start_study_combine("fifo".into(), input, true),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(failed.status, StudyCombineRunStatus::Failed);
    assert_eq!(failed.consecutive_failures, 1);
    stop_scheduler(stop, task).await;
    let first = store.get_study_combine_run(1).unwrap();
    assert_eq!(first.run.status, StudyCombineRunStatus::Failed);
    assert_eq!(first.run.consecutive_failures, 2);
    assert!(first.log_text.contains("transient write failure"));
    assert!(
        first
            .run
            .error_message
            .unwrap()
            .contains("insufficient history")
    );
    let second = store.get_study_combine_run(2).unwrap();
    assert_eq!(second.run.consecutive_failures, 1);
    assert!(second.log_text.contains("insufficient history"));
    assert_eq!(
        db.query_row(
            "SELECT group_concat(run_id ORDER BY run_id) FROM attempts",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        format!("1,2,3,{}", failed.id)
    );
}

fn seed_study(store: &FactorService, name: &str) -> qsuite_factor_service::StudyRecord {
    use qsuite_factor_service::*;
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-05".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
        })
        .unwrap()
}

#[test]
fn study_jobs_snapshot_filter_and_cancel() {
    let (_dir, cfg) = fixture(|_| 1);
    let manager = JobManager::new(cfg).unwrap();
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let a = seed_range(&store, "range_a", "2024-01-05", "2024-06-30");
    let b = seed_range(&store, "range_b", "2024-01-05", "2024-12-31");
    let default_job = submit(&manager, 3600, None);
    assert_eq!(default_job.mining_arena_id, a.id);
    let request = || SubmitMiningJobRequest {
        mining_arena_id: b.id,
        config_toml: Some("[llm]\n[eval]\nstart_date='2000-01-01'\nend_date='2030-01-01'".into()),
        ..mining_request(3600, None)
    };
    let job = manager.submit_mining_job(request()).unwrap();
    let config: toml::Table = toml::from_str(&job.config_toml).unwrap();
    let eval = &config["eval"];
    assert_eq!(eval["start_date"].as_str(), Some("2024-01-05"));
    assert_eq!(eval["benchmark"].as_str(), Some("000300.SH"));
    assert_eq!(eval["end_date"].as_str(), Some("2024-12-31"));
    assert_eq!(
        manager.job_counts_in_arena(Some(b.id)).unwrap()[&JobStatus::Queued],
        1
    );
    let listed = manager
        .list_jobs_in_arena(
            Some(b.id),
            None,
            None,
            qsuite_jobs::JobSortField::Id,
            None,
            10,
            0,
        )
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, job.id);
    assert_eq!(
        manager.cancel_arena_jobs(b.id).unwrap()[0].status,
        JobStatus::Cancelled
    );
    assert_eq!(
        manager.store().get_job(default_job.id).unwrap().status,
        JobStatus::Queued
    );
    manager
        .update_mining_arena(
            "range_b",
            qsuite_factor_service::UpdateMiningArenaInput {
                status: Some(qsuite_factor_service::MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(
        manager.submit_mining_job(request()),
        Err(JobsError::Conflict(_))
    ));
    let study_a = seed_study(&store, "a");
    store.set_default_study(&study_a.id.to_string()).unwrap();
    assert_eq!(store.resolve_study(None).unwrap().id, study_a.id);
    store
        .update_study(
            "a",
            qsuite_factor_service::UpdateStudyInput {
                status: Some(qsuite_factor_service::StudyStatus::Voided),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(store.resolve_study(None).is_err());
}

use qsuite_factor_service::{StudySeedRunRecord, StudySeedRunStatus};
use qsuite_worker_proto::{
    ws::{WebSocket, WsMessage},
    *,
};
use tokio::net::TcpStream;

fn remote_fixture() -> (TempDir, JobsConfig) {
    let (dir, mut cfg) = fixture(|_| panic!("unexpected mining wave"));
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
        ..Default::default()
    });
    (dir, cfg)
}

fn seed_fixture() -> (TempDir, JobManager, FactorService, i64) {
    let (dir, cfg) = remote_fixture();
    let store = FactorService::open_pool_default(cfg.layout.db_path()).unwrap();
    seed_study(&store, "seed");
    let run = store
        .create_study_seed_run(Some("seed"), &Default::default())
        .unwrap();
    store.mark_study_seed_run_running(run.id, false).unwrap();
    (dir, JobManager::new(cfg).unwrap(), store, run.id)
}

async fn seed_worker(manager: &JobManager) -> WebSocket<TcpStream> {
    let addr = timeout(JOB_TIMEOUT, async {
        loop {
            if let Some(addr) = manager.cluster_status().worker_server_addr {
                break addr;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mut ws = WebSocket::client_with_headers(
        TcpStream::connect(addr).await.unwrap(),
        &addr.to_string(),
        "/internal/v1/ws",
        &[
            ("Authorization", "Bearer secret"),
            ("X-QSuite-Build-Id", QSUITE_BUILD_ID),
        ],
    )
    .await
    .unwrap();
    let hello = WorkerHello {
        worker_id: "seed-worker".into(),
        session_id: "test-session".into(),
        memory_limit_mb: 768,
        capabilities: qsuite_worker_proto::WorkerCapabilities::new(true),
        name: "seed-worker".into(),
        kind: WorkerKind::Remote,
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: 2,
        compute_threads: 2,
        total_memory_mb: 1024,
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

async fn seed_message(ws: &mut WebSocket<TcpStream>) -> MasterToWorker {
    timeout(JOB_TIMEOUT, async {
        loop {
            match ws.recv().await.unwrap() {
                WsMessage::Ping(bytes) => ws.send(WsMessage::Pong(bytes)).await.unwrap(),
                WsMessage::Binary(bytes) => break decode_frame(&bytes).unwrap().0,
                other => panic!("unexpected frame {other:?}"),
            }
        }
    })
    .await
    .unwrap()
}
async fn seed_request(ws: &mut WebSocket<TcpStream>) -> u64 {
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::PrepareSeedEval(_),
        ..
    } = seed_message(ws).await
    else {
        panic!("expected seed preparation")
    };
    req_id
}
async fn seed_reply(ws: &mut WebSocket<TcpStream>, req_id: u64, success: bool) {
    let result = if success {
        Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
            eval: qsuite_eval::EvalConfig::new("2024-01-05".parse().unwrap()),
            resolved_end: "2024-01-24".parse().unwrap(),
            eval_config_hash: "eval".into(),
            fp_config_hash: "fp".into(),
            panel_scope: "scope".into(),
            calendar_dates: vec![],
        }))
    } else {
        Err(ComputeErrorWire {
            kind: qsuite_worker_proto::ErrorKind::DeterministicInput,
            message: "evaluation failed".into(),
            retryable: false,
            cancelled: false,
        })
    };
    let reply = WorkerToMaster::Response {
        stats: Default::default(),
        req_id,
        result,
        telemetry: Default::default(),
    };
    ws.send(WsMessage::Binary(reply.encode().unwrap()))
        .await
        .unwrap();
}

async fn wait_seed(
    store: &FactorService,
    id: i64,
    condition: impl Fn(&StudySeedRunRecord) -> bool,
) -> StudySeedRunRecord {
    timeout(JOB_TIMEOUT, async {
        loop {
            let run = store.get_study_seed_run(id).unwrap();
            if condition(&run) {
                break run;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn scheduler_resumes_running_seed_on_startup_then_recovers_from_drain_and_crash() {
    let (_dir, manager, store, id) = seed_fixture();
    let first = store.get_study_seed_run(id).unwrap();
    let (stop, mut task) = scheduler(&manager);
    let mut ws = seed_worker(&manager).await;
    let request = seed_request(&mut ws).await;
    let running = store.get_study_seed_run(id).unwrap();
    assert_eq!(running.resume_count, 1);
    assert_eq!(running.started_at, first.started_at);
    assert!(manager.cluster_status().workers[0].active_jobs.is_empty());
    stop.send_replace(true);
    assert!(
        timeout(Duration::from_millis(100), &mut task)
            .await
            .is_err()
    );
    seed_reply(&mut ws, request, true).await;
    stop_scheduler(stop, task).await;
    let drained = store.get_study_seed_run(id).unwrap();
    assert_eq!(drained.status, StudySeedRunStatus::Running);
    assert_eq!(drained.consecutive_failures, 0);
    drop(ws);
    let (stop, task) = scheduler(&manager);
    let mut ws = seed_worker(&manager).await;
    let request = seed_request(&mut ws).await;
    assert_eq!(store.get_study_seed_run(id).unwrap().resume_count, 2);
    let failed_at = Instant::now();
    seed_reply(&mut ws, request, false).await;
    let retrying = wait_seed(&store, id, |r| r.consecutive_failures == 1).await;
    assert_eq!(retrying.status, StudySeedRunStatus::Running);
    let request = seed_request(&mut ws).await;
    assert!(failed_at.elapsed() >= Duration::from_secs(3));
    seed_reply(&mut ws, request, true).await;
    let completed = wait_seed(&store, id, |r| r.status == StudySeedRunStatus::Completed).await;
    assert_eq!(first.started_at, completed.started_at);
    assert_eq!(completed.resume_count, 3);
    assert_eq!(completed.consecutive_failures, 0);
    stop_scheduler(stop, task).await;
}

#[tokio::test]
async fn seed_worker_fifth_failure_manual_retry_and_active_cancellation() {
    let (_dir, manager, store, id) = seed_fixture();
    for _ in 0..4 {
        store
            .record_study_seed_run_failure(id, "crash", false)
            .unwrap();
    }
    let (stop, task) = scheduler(&manager);
    let mut ws = seed_worker(&manager).await;
    let request = seed_request(&mut ws).await;
    seed_reply(&mut ws, request, false).await;
    let failed = wait_seed(&store, id, |r| r.status == StudySeedRunStatus::Failed).await;
    assert_eq!(failed.consecutive_failures, 5);
    assert!(failed.error_message.unwrap().contains("evaluation failed"));
    assert!(failed.finished_at.is_some());
    let queued = manager
        .retry_study_seed_run("seed".into(), id)
        .await
        .unwrap();
    assert_eq!(queued.consecutive_failures, 0);
    assert!(queued.finished_at.is_none());
    assert_ne!(queued.id, id);
    assert_eq!(manager.task(queued.id).unwrap().source_task_id, Some(id));
    let id = queued.id;
    let request = seed_request(&mut ws).await;
    let cancelled = manager
        .cancel_study_seed_run("seed".into(), id)
        .await
        .unwrap();
    assert!(matches!(
        cancelled.status,
        StudySeedRunStatus::Running | StudySeedRunStatus::Cancelled
    ));
    assert!(
        matches!(seed_message(&mut ws).await,MasterToWorker::Cancel{req_id} if req_id==request)
    );
    wait_seed(&store, id, |r| r.status == StudySeedRunStatus::Cancelled).await;
    stop_scheduler(stop, task).await;
    let run = store.get_study_seed_run(id).unwrap();
    assert_eq!(run.status, StudySeedRunStatus::Cancelled);
    assert_eq!(run.consecutive_failures, 0);
}

#[tokio::test]
async fn global_cap_controls_and_priority_without_workers() {
    use qsuite_storage::tasks::{TaskPriority::*, TaskStatus};
    let (_dir, mut cfg) = fixture(|w| {
        w.start(w.ctx.job.id);
        w.wait(|| false);
        0
    });
    cfg.worker.local_enabled = false;
    let m = JobManager::new(cfg.clone()).unwrap();
    assert!(!m.site_settings().local_enabled);
    assert_eq!(m.site_settings().max_active_tasks, 32);
    let limit = |value| {
        m.update_site_settings(
            serde_json::from_value(serde_json::json!({"max_active_tasks":value})).unwrap(),
        )
        .unwrap()
    };
    limit(2);
    let low = submit(&m, 3600, None).id;
    let normal = submit(&m, 3600, None).id;
    let high = submit(&m, 3600, None).id;
    let queued = submit(&m, 3600, None).id;
    m.set_priority(low, Low, 1).unwrap();
    m.set_priority(high, High, 1).unwrap();
    assert!(
        matches!(m.cancel(high,1),Err(JobsError::Storage(qsuite_storage::StorageError::TaskConflict(id))) if id==high)
    );
    assert_eq!(m.cancel(queued, 1).unwrap().status, TaskStatus::Cancelled);
    let (stop, handle) = scheduler(&m);
    for id in [high, normal] {
        wait_for(&m, id, |j| j.current_run_id == Some(id)).await;
    }
    assert_eq!(m.task(low).unwrap().status, TaskStatus::Queued);
    let order = m
        .db_pool()
        .read()
        .prepare("SELECT task_id FROM task_events WHERE to_status='running' ORDER BY event_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<i64>>>()
        .unwrap();
    assert_eq!(order, [high, normal]);
    limit(1);
    for id in [high, normal] {
        assert_eq!(m.task(id).unwrap().status, TaskStatus::Running);
        assert_eq!(m.task(low).unwrap().status, TaskStatus::Queued);
        m.cancel(id, m.task(id).unwrap().state_version).unwrap();
        assert_eq!(terminal(&m, id).await.status, JobStatus::Cancelled);
    }
    wait_for(&m, low, |j| j.current_run_id == Some(low)).await;
    m.cancel_job(low).unwrap();
    terminal(&m, low).await;
    stop_scheduler(stop, handle).await;
    let retry = m.retry(low, "once").unwrap();
    assert_eq!(retry.source_task_id, Some(low));
    assert_ne!(retry.task_id, low);
    assert_eq!(m.retry(low, "once").unwrap().task_id, retry.task_id);
    assert_eq!(m.store().get_job(low).unwrap().status, JobStatus::Cancelled);
    drop(m);
    assert_eq!(
        JobManager::new(cfg)
            .unwrap()
            .site_settings()
            .max_active_tasks,
        1
    );
}

#[tokio::test]
async fn restart_matrix_and_invalid_checkpoint_release_capacity() {
    use qsuite_storage::tasks::TaskStatus::*;
    let (_dir, cfg) = fixture(|w| {
        w.start(1);
        w.wait(|| false);
        0
    });
    let m = JobManager::new(cfg.clone()).unwrap();
    let ids: Vec<_> = (0..5).map(|_| submit(&m, 3600, None).id).collect();
    m.db_pool().write_tx(|tx|{
        for (&id,status) in ids.iter().zip(["running","pausing","paused","cancelling","queued"]){
            tx.execute("UPDATE tasks SET status=?,run_epoch=9 WHERE task_id=?",params![status,id])?;
        }
        tx.execute("INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at) VALUES(?,99,1,'{}','now')",[ids[0]])
    }).unwrap();
    let queued = m.task(ids[4]).unwrap();
    drop(m);
    let m = JobManager::new(cfg).unwrap();
    for (&id, status) in ids.iter().zip([Queued, Paused, Paused, Cancelled, Queued]) {
        assert_eq!(m.task(id).unwrap().status, status);
    }
    assert_eq!(m.task(ids[4]).unwrap(), queued);
    assert_eq!(m.task(ids[0]).unwrap().run_epoch, 10);
    assert!(
        m.db_pool()
            .for_task(ids[0], 9)
            .write_tx(|tx| tx.execute("UPDATE jobs SET title='stale'", []))
            .is_err()
    );
    m.update_site_settings(serde_json::from_str(r#"{"max_active_tasks":1}"#).unwrap())
        .unwrap();
    let (stop, handle) = scheduler(&m);
    assert_eq!(terminal(&m, ids[0]).await.status, JobStatus::Failed);
    wait_for(&m, ids[4], |j| j.current_run_id.is_some()).await;
    m.cancel_job(ids[4]).unwrap();
    terminal(&m, ids[4]).await;
    stop_scheduler(stop, handle).await;
}

#[test]
fn site_resource_overrides_validate_merge_and_survive_restart() {
    let (_dir, mut cfg) = fixture(|_| 0);
    cfg.worker.local_enabled = false;
    let manager = JobManager::new(cfg.clone()).unwrap();
    let initial = manager.site_settings();
    assert!(!initial.local_enabled);
    let apply = |body| manager.update_site_settings(serde_json::from_value(body).unwrap());
    let updated = apply(serde_json::json!({
        "state_version":initial.state_version, "local_enabled":true,
        "max_active_tasks":7, "compute_threads":3, "memory_limit_mb":1024,
        "field_cache_mb":300, "dedup_panel_cache_mb":200, "idle_timeout_secs":9
    }))
    .unwrap();
    assert!(updated.local_enabled);
    assert!(!updated.defaults.local_enabled);
    for body in [
        serde_json::json!({"max_active_tasks":0}),
        serde_json::json!({"compute_threads":0}),
        serde_json::json!({"memory_limit_mb":511}),
        serde_json::json!({"field_cache_mb":825}),
        serde_json::json!({"state_version":initial.state_version, "idle_timeout_secs":100}),
    ] {
        assert!(apply(body).is_err());
    }
    assert_eq!(manager.site_settings().state_version, updated.state_version);
    apply(serde_json::json!({"field_cache_mb":0})).unwrap();
    drop(manager);
    let current = JobManager::new(cfg.clone()).unwrap().site_settings();
    assert!(current.local_enabled);
    assert_eq!(current.max_active_tasks, 7);
    assert_eq!(current.compute_threads, Some(3));
    assert_eq!(current.memory_limit_mb, Some(1024));
    assert_eq!(current.field_cache_mb, Some(0));
    assert_eq!(current.dedup_panel_cache_mb, Some(200));
    assert_eq!(current.idle_timeout_secs, 9);

    // `curation_anchors` validation and persistence round-trip.
    let mut bad_anchors = current.curation_anchors;
    bad_anchors.cn_a_stock.start_date = "2025-01-01".parse().unwrap();
    bad_anchors.cn_a_stock.end_date = "2024-01-01".parse().unwrap();
    let manager2 = JobManager::new(cfg.clone()).unwrap();
    assert!(
        manager2
            .update_site_settings(
                serde_json::from_value(serde_json::json!({
                    "curation_anchors": bad_anchors
                }))
                .unwrap()
            )
            .is_err()
    );
    let mut good_anchors = current.curation_anchors;
    good_anchors.cn_a_stock.start_date = "2023-01-01".parse().unwrap();
    good_anchors.cn_a_stock.end_date = "2024-06-30".parse().unwrap();
    good_anchors.cn_a_etf.start_date = "2023-02-01".parse().unwrap();
    good_anchors.cn_a_etf.end_date = "2024-05-31".parse().unwrap();
    let saved = manager2
        .update_site_settings(
            serde_json::from_value(serde_json::json!({
                "curation_anchors": good_anchors
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(saved.curation_anchors, good_anchors);
    drop(manager2);
    let reloaded = JobManager::new(cfg).unwrap().site_settings();
    assert_eq!(reloaded.curation_anchors, good_anchors);
}

#[tokio::test]
async fn provider_capacity_changes_and_request_scope() {
    let (_dir, cfg) = fixture(|_| 0);
    let m = JobManager::new(cfg).unwrap();
    assert_eq!(
        m.store()
            .get_provider("codex")
            .unwrap()
            .max_concurrent_requests,
        Some(1)
    );
    let mut input = m.store().get_provider("codex").unwrap().input;
    input.max_concurrent_requests = Some(0);
    assert!(m.update_provider("codex", &input).is_err());
    input.max_concurrent_requests = Some(2);
    m.update_provider("codex", &input).unwrap();
    assert_eq!(
        m.store()
            .get_provider("codex")
            .unwrap()
            .max_concurrent_requests,
        Some(2)
    );
    let pool = qsuite_jobs::ProviderPermitPool::default();
    pool.resize("codex", 1).unwrap();
    pool.resize("http", 4).unwrap();
    let blocked = || async {
        timeout(Duration::from_millis(30), pool.acquire("codex"))
            .await
            .is_err()
    };
    let request = pool.acquire("codex").await.unwrap();
    assert!(blocked().await);
    let _independent = pool.acquire("http").await.unwrap();
    pool.resize("codex", 2).unwrap();
    let second = pool.acquire("codex").await.unwrap();
    pool.resize("codex", 1).unwrap();
    drop(second);
    assert!(blocked().await);
    drop(request);
    let _during_compute = timeout(Duration::from_secs(1), pool.acquire("codex"))
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn seed_zero_capacity_shutdown_preserves_running_attempt() {
    let (_dir, manager, store, id) = seed_fixture();
    let (stop, task) = scheduler(&manager);
    wait_seed(&store, id, |r| {
        r.resume_count == 1 && r.phase == qsuite_factor_service::StudySeedRunPhase::Selecting
    })
    .await;
    stop_scheduler(stop, task).await;
    let run = store.get_study_seed_run(id).unwrap();
    assert_eq!(run.status, StudySeedRunStatus::Running);
    assert_eq!(run.consecutive_failures, 0);
}

#[tokio::test]
async fn retry_uses_inline_config_and_writes_the_first_log_in_a_new_directory() {
    let (_dir, config) = fixture(|w| {
        w.log("retry started");
        w.start(123);
        w.wait(|| false);
        0
    });
    let manager = JobManager::new(config).unwrap();
    let original = submit(&manager, 3600, None);
    manager.cancel_job(original.id).unwrap();
    let retry = manager.retry(original.id, "retry").unwrap().task_id;
    assert_ne!(retry, original.id);
    assert!(!manager.layout().task_log_dir(retry).exists());
    let (stop, worker) = scheduler(&manager);
    let running = wait_for(&manager, retry, |job| job.current_run_id == Some(123)).await;
    assert_eq!(running.config_toml, original.config_toml);
    let logs = manager.read_logs(retry, 0, 4096).await.unwrap();
    assert!(logs.content.contains("retry started"), "{}", logs.content);
    manager.cancel_job(retry).unwrap();
    terminal(&manager, retry).await;
    stop_scheduler(stop, worker).await;
}

#[test]
fn daily_logs_and_expired_task_directories_are_collected() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let layout = manager.layout();
    let job = manager.cancel_job(submit(&manager, 3600, None).id).unwrap();
    let now = job
        .finished_at
        .unwrap()
        .parse::<chrono::DateTime<chrono::Utc>>()
        .unwrap()
        + chrono::TimeDelta::days(14);
    fs::create_dir_all(layout.task_log_dir(job.id)).unwrap();
    fs::write(layout.task_log_path(job.id), "expired").unwrap();
    let daily = |days| {
        layout.log_dir.join(format!(
            "qsuited.log.{}",
            (now - chrono::TimeDelta::days(days)).date_naive()
        ))
    };
    for days in [0, 5, 14] {
        fs::write(daily(days), "log").unwrap();
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(daily(0), daily(15)).unwrap();
    let settings = StorageSettings {
        job_log_retain_days: 10,
        job_log_compress_after_days: 3,
        ..Default::default()
    };
    for dry in [true, false] {
        let report = maintain_job_logs(manager.store(), layout, &settings, now, dry).unwrap();
        assert_eq!((report.deleted_logs, report.compressed_logs), (2, 1));
        assert_eq!(layout.task_log_dir(job.id).exists(), dry);
        assert_eq!(daily(14).exists(), dry);
        assert_eq!(daily(5).exists(), dry);
        assert_eq!(
            Path::new(&format!("{}.gz", daily(5).display())).exists(),
            !dry
        );
        assert!(daily(0).is_file());
        #[cfg(unix)]
        assert!(daily(15).is_symlink());
    }
}

#[test]
fn study_detail_snapshot_and_conversations_cte_wave_counts() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let store = manager.store();
    let factors = qsuite_factor_service::FactorService::from_pool(manager.db_pool().clone());
    let range = seed_range(&factors, "cte_range", "2024-01-02", "2024-06-28");
    let study = factors
        .create_study(qsuite_factor_service::CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cte_snapshot_study",
            description: "snapshot test",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &[
                qsuite_factor_service::StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-06-28".into()),
                },
                qsuite_factor_service::StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2024-07-01".into(),
                    end_date: Some("2024-12-31".into()),
                },
            ],
            phases: &[
                qsuite_factor_service::StudyPhaseBinding {
                    phase_kind: qsuite_factor_service::PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                qsuite_factor_service::StudyPhaseBinding {
                    phase_kind: qsuite_factor_service::PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();

    // Unknown job -> NotFound
    assert!(matches!(
        store.list_job_conversations(999_999),
        Err(qsuite_jobs::JobsError::NotFound("job"))
    ));

    let mut req0 = mining_request(3600, None);
    req0.config_toml = Some("[llm]\n[eval]\nuniverse='all-stock'\n".into());
    req0.mining_arena_id = range.id;
    let job0 = manager.submit_mining_job(req0).unwrap();
    // Seed a study-scoped task so active_task_counts reflects study ownership (mining jobs are global).
    manager
        .db_pool()
        .write_tx(|tx| {
            qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Seed,
                "study_seed_snap",
                Some(study.id),
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )
        })
        .unwrap();
    let (detail, active_by_kind) = manager
        .study_detail_snapshot(&study.id.to_string())
        .unwrap();
    assert_eq!(detail.study.id, study.id);
    assert_eq!(
        active_by_kind
            .get(&qsuite_storage::tasks::TaskKind::Seed)
            .copied(),
        Some(1)
    );
    assert_eq!(
        active_by_kind
            .get(&qsuite_storage::tasks::TaskKind::Mining)
            .copied(),
        None
    );
    assert!(store.list_job_conversations(job0.id).unwrap().is_empty());

    // 1 wave with missing mining_runs row + appended current_run_id with empty messages
    let mut req1 = mining_request(3600, None);
    req1.config_toml = Some("[llm]\n[eval]\nuniverse='all-stock'\n".into());
    let job1 = manager.submit_mining_job(req1).unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO mining_round_metrics(job_id,wave_no,run_id,round_no,recorded_at,generated,accepted,quality_failed,too_correlated,hash_dup,rejected_syntax,input_cache_hit_tokens,input_cache_miss_tokens,output_tokens,pricing_tier,round_cost,currency,active_ms,timing_json)
                 VALUES(?1,1,9001,1,'2026-01-01T00:00:00Z',1,0,0,0,0,0,0,0,0,'default','0','CNY',10,'{}')",
                [job1.id],
            )?;
            tx.execute(
                "INSERT INTO mining_runs(id,mining_arena_id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
                 VALUES(9002,1,'m','http://x','h','','running','2026-01-01T00:01:00Z','2026-01-01T00:01:00Z')",
                [],
            )?;
            tx.execute(
                "UPDATE jobs SET current_run_id=9002, waves_completed=1 WHERE task_id=?1",
                [job1.id],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    let conv1 = store.list_job_conversations(job1.id).unwrap();
    assert_eq!(conv1.len(), 2);
    assert_eq!(
        (conv1[0].wave_no, conv1[0].run_id, conv1[0].appended),
        (1, 9001, 0)
    );
    assert!(conv1[0].model.is_none()); // missing run preserved
    assert_eq!(
        (conv1[1].wave_no, conv1[1].run_id, conv1[1].appended),
        (2, 9002, 1)
    );
    assert_eq!(conv1[1].model.as_deref(), Some("m"));
    assert!(conv1[1].messages.is_empty()); // empty messages preserved

    // 32 waves with multi-wave run reuse and messages ordered by (seq, id)
    let mut req32 = mining_request(3600, None);
    req32.config_toml = Some("[llm]\n[eval]\nuniverse='all-stock'\n".into());
    let job32 = manager.submit_mining_job(req32).unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO mining_runs(id,mining_arena_id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
                 VALUES(8001,1,'shared','http://x','h','','completed','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                [],
            )?;
            tx.execute(
                "INSERT INTO mining_messages(run_id,round_no,seq,role,content,created_at)
                 VALUES(8001,1,2,'assistant','second','2026-01-01T00:00:02Z'),
                       (8001,1,1,'user','first','2026-01-01T00:00:01Z')",
                [],
            )?;
            for wave in 1..=32i64 {
                let run_id = if wave <= 2 { 8001 } else { 8000 + wave };
                tx.execute(
                    "INSERT INTO mining_round_metrics(job_id,wave_no,run_id,round_no,recorded_at,generated,accepted,quality_failed,too_correlated,hash_dup,rejected_syntax,input_cache_hit_tokens,input_cache_miss_tokens,output_tokens,pricing_tier,round_cost,currency,active_ms,timing_json)
                     VALUES(?1,?2,?3,1,'2026-01-01T00:00:00Z',1,0,0,0,0,0,0,0,0,'default','0','CNY',10,'{}')",
                    rusqlite::params![job32.id, wave, run_id],
                )?;
            }
            tx.execute(
                "UPDATE jobs SET current_run_id=8001, waves_completed=32 WHERE task_id=?1",
                [job32.id],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    let conv32 = store.list_job_conversations(job32.id).unwrap();
    assert_eq!(conv32.len(), 32); // current_run_id 8001 already present -> not duplicated
    assert_eq!((conv32[0].wave_no, conv32[0].run_id), (1, 8001));
    assert_eq!((conv32[1].wave_no, conv32[1].run_id), (2, 8001));
    assert_eq!(
        conv32[0]
            .messages
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>(),
        vec!["first", "second"]
    );
    assert_eq!(
        conv32[1]
            .messages
            .iter()
            .map(|m| m.content.as_str())
            .collect::<Vec<_>>(),
        vec!["first", "second"]
    );
    assert_eq!(conv32[31].wave_no, 32);
    assert_eq!(conv32[31].run_id, 8032);
}

#[test]
fn legacy_site_settings_migration_preserves_backup_and_never_maps_slots_to_max_active() {
    for (raw, expected_enabled, expected_max_active) in [
        (
            r#"{"state_version":1,"max_concurrent_jobs":0}"#,
            false,
            32u32,
        ),
        (
            r#"{"state_version":2,"max_concurrent_jobs":5}"#,
            true,
            32u32,
        ),
        (
            r#"{"state_version":3,"local_enabled":false,"max_concurrent_jobs":5,"max_active_tasks":12}"#,
            false,
            12u32,
        ),
    ] {
        let (_dir, config) = fixture(|_| 1);
        let store = Store::open(&config.layout, &config.storage, true).unwrap();
        store
            .pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO settings(key,value_json,updated_at) VALUES('site_settings',?1,'2026-01-01T00:00:00Z')
                     ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at",
                    [raw],
                )?;
                Ok::<_, qsuite_jobs::JobsError>(())
            })
            .unwrap();
        drop(store);
        let manager = JobManager::new(config).unwrap();
        let status = manager.status().unwrap();
        assert_eq!(status.local_enabled, expected_enabled, "{raw}");
        assert_eq!(status.max_active_tasks, expected_max_active, "{raw}");
        let backup: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT value_json FROM settings WHERE key='site_settings_legacy_backup'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(backup, raw);
        let cleaned: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT value_json FROM settings WHERE key='site_settings'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!cleaned.contains("max_concurrent_jobs"), "{cleaned}");
    }
}

#[test]
fn task_migration_v3_normalizes_waits_and_recovers_curation_stage() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let pool = manager.db_pool().clone();
    let ids = pool
        .write_tx(|tx| {
            let t1 = qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Curation,
                "w1",
                None,
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )?;
            let t2 = qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Mining,
                "w2",
                None,
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )?;
            let t3 = qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Curation,
                "w3",
                None,
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )?;
            // Transition status first because the task_status_event trigger clears wait_reason on status change.
            tx.execute("UPDATE tasks SET status='running' WHERE task_id=?1", [t1])?;
            tx.execute("UPDATE tasks SET status='running' WHERE task_id=?1", [t2])?;
            tx.execute("UPDATE tasks SET status='completed' WHERE task_id=?1", [t3])?;
            tx.execute(
                "UPDATE tasks SET wait_reason='waiting_for_workers', stage='等待算力节点接入' WHERE task_id=?1",
                [t1],
            )?;
            tx.execute(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,stage,created_at) VALUES(?1,0,'stage','评估股票域因子','2026-01-01T00:00:01Z')",
                [t1],
            )?;
            tx.execute(
                "UPDATE tasks SET wait_reason='等待模型请求额度' WHERE task_id=?1",
                [t2],
            )?;
            tx.execute(
                "UPDATE tasks SET wait_reason='memory', wait_started_at='2026-01-01T00:00:00Z' WHERE task_id=?1",
                [t3],
            )?;
            tx.execute_batch(qsuite_storage::tasks::TASK_MIGRATIONS[2].sql)?;
            Ok::<_, rusqlite::Error>((t1, t2, t3))
        })
        .unwrap();
    let v1 = manager.task_view(ids.0).unwrap();
    assert_eq!(v1.wait_reason.as_deref(), Some("worker"));
    assert_eq!(v1.stage.as_deref(), Some("评估股票域因子"));
    let v2 = manager.task_view(ids.1).unwrap();
    assert_eq!(v2.wait_reason.as_deref(), Some("provider"));
    let v3 = manager.task_view(ids.2).unwrap();
    assert_eq!(v3.wait_reason, None);
    assert_eq!(v3.wait_started_at, None);

    // Unknown legacy wait strings normalize to "unknown" in read projection.
    pool.write_tx(|tx| {
        tx.execute(
            "UPDATE tasks SET wait_reason='原始未知中文原因' WHERE task_id=?1",
            [ids.1],
        )?;
        Ok::<_, qsuite_jobs::JobsError>(())
    })
    .unwrap();
    assert_eq!(
        manager.task_view(ids.1).unwrap().wait_reason.as_deref(),
        Some("unknown")
    );
}

#[test]
fn jobs_v18_upgrades_job_configs_and_saves_redacted_defaults_backup() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("jobs_v17.db");
    let mut conn = rusqlite::Connection::open(&db_path).unwrap();
    qsuite_jobs::store::initialize_shared_database(&mut conn, None, true).unwrap();
    conn.execute(
        "DELETE FROM schema_migrations WHERE namespace = 'jobs' AND version = 18",
        [],
    )
    .unwrap();
    // Re-run upgrade_jobs_v18_in via initialize_shared_database only when v18 is pending;
    // since v19 is already applied, delete v19 record or invoke directly in the test below.
    conn.execute(
        "DELETE FROM schema_migrations WHERE namespace = 'jobs' AND version >= 19",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO tasks(task_id, kind, title, status, priority, run_epoch, state_version, enqueued_at, created_at, updated_at)
         VALUES (1, 'mining', 'legacy-job', 'completed', 2, 1, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    let model_id: i64 = conn
        .query_row("SELECT id FROM llm_models ORDER BY id LIMIT 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(id, market, bar_interval, fee_bps, name, description, universe, benchmark, min_list_days, neutralize, exec_price, start_date, end_date, status, created_at, updated_at)
         VALUES (1, 'cn_a', '1d', 0.0, 'v18_range', '', 'all-stock', '000300.SH', 60, 'sector', 'open', '2024-01-01', '2024-12-31', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO jobs(task_id, model_id, mining_arena_id, pricing_model, currency, max_cost_per_factor, window_secs, config_toml)
         VALUES (1, ?1, 1, 'm', 'CNY', '0', 3600, ?2)",
        rusqlite::params![
            model_id,
            "[llm]\nmax_repairs = 1\n[eval]\nstart_date = '2024-01-01'\n[gate1_quality]\nmin_ir = 1.1\n[budget]\npatience_rounds = 3\n"
        ],
    )
    .unwrap();
    let legacy_defaults = serde_json::json!({
        "config_toml": "[llm]\napi_key = 'SECRET-ABC'\nlibrary_sample_limit = 4\n[gate2_dedup]\nsample_days = 20\n",
        "window_secs": 1800
    });
    conn.execute(
        "INSERT INTO settings(key, value_json, updated_at) VALUES ('mining_defaults', ?1, '2026-01-01T00:00:00Z')
         ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
        [legacy_defaults.to_string()],
    )
    .unwrap();
    drop(conn);

    let mut conn = rusqlite::Connection::open(&db_path).unwrap();
    qsuite_jobs::store::initialize_shared_database(&mut conn, None, false).unwrap();
    let job_toml: String = conn
        .query_row("SELECT config_toml FROM jobs WHERE task_id = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(job_toml.contains("[quality_gate]"));
    assert!(!job_toml.contains("max_repairs"));
    assert!(!job_toml.contains("patience_rounds"));
    let defaults_json: String = conn
        .query_row(
            "SELECT value_json FROM settings WHERE key = 'mining_defaults'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(defaults_json.contains("[dedup_gate]"));
    assert!(!defaults_json.contains("library_sample_limit"));
    let backup_json: String = conn
        .query_row(
            "SELECT value_json FROM settings WHERE key = 'mining_defaults_legacy_backup'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(backup_json.contains("gate2_dedup"));
    assert!(backup_json.contains("library_sample_limit"));
    assert!(!backup_json.contains("SECRET-ABC"));
}

#[test]
fn seed_auto_curate_single_slot_shares_curation_and_isolates_cancel() {
    let (_dir, cfg) = fixture(|_| 1);
    let manager = JobManager::new(cfg).unwrap();
    let factors = manager.factor_service();
    let study = factors
        .create_study(qsuite_factor_service::CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "s-auto",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[qsuite_factor_service::StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-03".into(),
                end_date: None,
            }],
            phases: &[qsuite_factor_service::StudyPhaseBinding {
                phase_kind: qsuite_factor_service::PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
        })
        .unwrap();
    // Add an uncurated expression factor so auto_curate=true creates a managed TaskKind::Curation.
    let pending_checked =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, "[steps]\noutput = 'close'")
            .unwrap();
    let pending_outcome = factors
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("f_pending"),
            description: None,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &pending_checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let pending_id = match pending_outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    factors
        .attach_factor_to_study(
            study.id,
            pending_id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap();
    let seed = factors
        .create_study_seed_run(
            Some(&study.name),
            &qsuite_factor_service::StudySeedOptions { auto_curate: true },
        )
        .unwrap();
    // On single slot, claim_next_task must claim prerequisite curation, NOT the waiting seed.
    let claimed = manager
        .db_pool()
        .write_tx(|tx| {
            let stamp = "2026-01-01T00:00:00Z";
            let cur_id = qsuite_storage::tasks::TaskStore::create_task_with_submitter_in(
                tx,
                qsuite_storage::tasks::TaskKind::Curation,
                "因子库增量治理",
                None,
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                None,
                stamp,
            )?;
            tx.execute(
                "UPDATE study_seed_runs SET curation_task_id = ?1, curation_target_max_factor_id = 1 WHERE task_id = ?2",
                rusqlite::params![cur_id, seed.id],
            )?;
            let next = qsuite_storage::tasks::TaskStore::claim_next_task_in(tx, 1, stamp)?;
            Ok::<_, qsuite_storage::StorageError>((cur_id, next))
        })
        .unwrap();
    let (cur_id, next) = claimed;
    assert_eq!(
        next.as_ref().map(|t| t.task_id),
        Some(cur_id),
        "single slot must claim prerequisite curation, not waiting seed"
    );
    // Cancelling the waiting seed must NOT cancel the shared curation task.
    let cancelled_seed = factors.cancel_study_seed_run(seed.id).unwrap();
    assert_eq!(cancelled_seed.status, StudySeedRunStatus::Cancelled);
    let cur_task = manager.task_view(cur_id).unwrap();
    assert_eq!(cur_task.status, qsuite_storage::tasks::TaskStatus::Running);
}

#[test]
fn v22_jobs_v18_full_upgrade_preserves_tasks_checkpoints_and_dual_track_gru() {
    let (_dir, config) = fixture(|_| 1);
    let path = config.layout.db_path();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    // Rewind a fresh database to factor v22 and jobs v18.
    let mut db = Connection::open(&path).unwrap();
    qsuite_jobs::store::initialize_shared_database(&mut db, None, true).unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys = OFF;
         DROP VIEW IF EXISTS accepted_attempt_fitness;
         DROP TRIGGER trg_factors_invalidate_top5_screens;
         DROP TABLE factor_top5_screens;
         DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
         DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
         DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_insert;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_update;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_delete;
         DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
         DROP INDEX IF EXISTS idx_factors_discovery_end;
         DROP INDEX IF EXISTS idx_factor_combine_seg_models_blob;
         DROP TABLE IF EXISTS factor_combine_segment_models;
         DROP INDEX IF EXISTS idx_factor_gru_seg_models_blob;
         DROP TABLE IF EXISTS factor_gru_segment_models;
         DROP INDEX IF EXISTS idx_study_factor_set_slices_seg;
         DROP TABLE IF EXISTS study_factor_set_slices;
         ALTER TABLE study_factor_set_items DROP COLUMN active_slices;
         ALTER TABLE study_factor_set_items DROP COLUMN total_slices;
         ALTER TABLE studies DROP COLUMN ignore_discovery_watermark;
         ALTER TABLE studies DROP COLUMN holdout_policy;
         ALTER TABLE study_factor_sets DROP COLUMN eval_config_hash;
         ALTER TABLE study_factor_sets DROP COLUMN quota_shortfalls_json;
         ALTER TABLE factor_combine_specs DROP COLUMN extra_factors_json;
         ALTER TABLE factor_combine_specs RENAME TO factor_lgbm_specs;
         ALTER TABLE factors DROP COLUMN discovery_end_date;
         ALTER TABLE factors DROP COLUMN field_groups_json;
         ALTER TABLE factors ADD COLUMN is_composite INTEGER NOT NULL DEFAULT 0;
         ALTER TABLE study_seed_runs DROP COLUMN firewall_blocked_count;
         DROP INDEX IF EXISTS idx_study_combine_runs_study_archived;
         DROP INDEX IF EXISTS idx_study_factor_sets_study_archived;
         ALTER TABLE study_combine_runs DROP COLUMN tags_json;
         ALTER TABLE study_combine_runs DROP COLUMN archived_at;
         ALTER TABLE study_factor_sets DROP COLUMN tags_json;
         ALTER TABLE study_factor_sets DROP COLUMN archived_at;
         DROP TABLE IF EXISTS mining_arena_factors;
         DROP TABLE IF EXISTS mining_range_factors;
         DROP TABLE IF EXISTS factor_eval_tasks;
         DROP TABLE IF EXISTS mining_arenas;
         DROP TABLE IF EXISTS mining_ranges;
         DROP TABLE IF EXISTS mining_runs;
         CREATE TABLE mining_runs (
             id                INTEGER PRIMARY KEY AUTOINCREMENT,
             study_id          INTEGER REFERENCES studies(id),
             model             TEXT NOT NULL,
             endpoint          TEXT NOT NULL,
             config_hash       TEXT NOT NULL,
             config_toml       TEXT NOT NULL,
             status            TEXT NOT NULL CHECK (status IN ('running', 'completed', 'stopped', 'failed')),
             rounds_completed  INTEGER NOT NULL DEFAULT 0,
             total_generated   INTEGER NOT NULL DEFAULT 0,
             total_accepted    INTEGER NOT NULL DEFAULT 0,
             prompt_tokens     INTEGER NOT NULL DEFAULT 0,
             completion_tokens INTEGER NOT NULL DEFAULT 0,
             started_at        TEXT NOT NULL,
             updated_at        TEXT NOT NULL
         );
         DROP TABLE IF EXISTS gru_mining_runs;
         CREATE TABLE gru_mining_runs (
             task_id        INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             study_id       INTEGER NOT NULL REFERENCES studies(id),
             segment_seq    INTEGER NOT NULL,
             config_hash    TEXT NOT NULL,
             config_toml    TEXT NOT NULL,
             trials_total   INTEGER NOT NULL DEFAULT 0,
             total_accepted INTEGER NOT NULL DEFAULT 0
         );
         DROP TABLE IF EXISTS study_phases;
         CREATE TABLE study_phases (
             study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
             phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                             'factor_mining', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                         )),
             segment_seq INTEGER NOT NULL,
             PRIMARY KEY (study_id, phase_kind),
             FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
         );
         DROP TABLE IF EXISTS jobs;
         CREATE TABLE jobs(
             task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             kind TEXT NOT NULL DEFAULT 'factor_mine',
             study_id INTEGER,
             model_id INTEGER REFERENCES llm_models(id),
             pricing_model TEXT NOT NULL,
             reasoning_effort TEXT,
             currency TEXT NOT NULL,
             max_cost_per_factor TEXT NOT NULL,
             window_secs INTEGER NOT NULL,
             max_total_cost TEXT,
             max_total_output_tokens INTEGER,
             config_toml TEXT NOT NULL DEFAULT '',
             total_cost TEXT NOT NULL DEFAULT '0',
             total_rounds INTEGER NOT NULL DEFAULT 0,
             total_generated INTEGER NOT NULL DEFAULT 0,
             total_accepted INTEGER NOT NULL DEFAULT 0,
             total_fitness REAL DEFAULT 0,
             total_output_tokens INTEGER NOT NULL DEFAULT 0,
             active_ms INTEGER NOT NULL DEFAULT 0,
             active_secs INTEGER GENERATED ALWAYS AS (active_ms / 1000) VIRTUAL,
             waves_completed INTEGER NOT NULL DEFAULT 0,
             consecutive_failures INTEGER NOT NULL DEFAULT 0,
             current_run_id INTEGER
         );
         CREATE TABLE study_factor_eval_tasks(
             task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
             study_id INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
             segment_seq INTEGER NOT NULL,
             factor_id INTEGER REFERENCES factors(id) ON DELETE SET NULL,
             target_kind TEXT NOT NULL CHECK (target_kind IN ('expr','lgbm','gru')),
             request_json TEXT NOT NULL,
             result_summary_json TEXT,
             created_at TEXT NOT NULL,
             updated_at TEXT NOT NULL
         );
         DROP TABLE IF EXISTS gp_mining_elites;
         DROP TABLE IF EXISTS gp_generation_stats;
         DROP TABLE IF EXISTS gp_mining_runs;
         DROP TABLE IF EXISTS expr_candidates;
         DROP TABLE IF EXISTS mining_arena_rejections;
         DROP INDEX IF EXISTS idx_factor_curations_seed;
         DROP INDEX IF EXISTS idx_factor_curations_oriented_h;
         DROP INDEX IF EXISTS idx_factor_curations_canon_h;
         DROP INDEX IF EXISTS idx_factor_curations_canonical;
         DROP TABLE IF EXISTS factor_curations;
         CREATE TABLE factor_curations (
             factor_id INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
             curation_version INTEGER NOT NULL,
             verdict TEXT NOT NULL CHECK (verdict IN (
                 'keep', 'dup_algebraic', 'dup_rank_wrapper', 'dup_near_identical', 'dup_dense_param',
                 'low_coverage', 'degenerate_ties', 'untradable_flicker', 'mixed_invalid', 'empirical_deadwood'
             )),
             manual_override TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),
             canonical_hash TEXT NOT NULL,
             rank_equiv_hash TEXT NOT NULL,
             skeleton_hash TEXT NOT NULL,
             canonical_factor_id INTEGER REFERENCES factors(id),
             canonical_corr REAL,
             asset_scope TEXT NOT NULL CHECK (asset_scope IN ('universal','stock_only','etf_only','mixed_invalid')),
             field_groups TEXT NOT NULL DEFAULT '',
             has_outer_ind_neut INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0,1)),
             has_standard_windows INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0,1)),
             ast_nodes INTEGER NOT NULL,
             ast_depth INTEGER NOT NULL,
             warmup_days INTEGER NOT NULL,
             fp_config_hash TEXT,
             evidence_start_date TEXT,
             evidence_end_date TEXT,
             coverage_ratio REAL,
             max_tie_ratio REAL,
             rank_autocorr_1d REAL,
             anchor_max_abs_ic REAL,
             curated_at TEXT NOT NULL,
             CHECK (
                 (verdict = 'keep' AND canonical_factor_id = factor_id)
                 OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
                 OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
             )
         );
         DROP TABLE IF EXISTS factor_curation_runs;
         CREATE TABLE factor_curation_runs (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             mode TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
             status TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
             curation_version INTEGER NOT NULL,
             stock_anchor_range TEXT NOT NULL,
             etf_anchor_range TEXT,
             stock_fp_hash TEXT NOT NULL,
             etf_fp_hash TEXT,
             scanned_from_id INTEGER NOT NULL,
             scanned_to_id INTEGER NOT NULL,
             scanned_count INTEGER NOT NULL,
             kept_count INTEGER NOT NULL,
             dup_count INTEGER NOT NULL,
             low_quality_count INTEGER NOT NULL,
             elapsed_ms INTEGER NOT NULL,
             detail_json TEXT NOT NULL,
             error_message TEXT,
             started_at TEXT NOT NULL,
             finished_at TEXT,
             seed_run_id INTEGER REFERENCES study_seed_runs(task_id),
             curation_task_id INTEGER REFERENCES curation_tasks(task_id)
         );
         DELETE FROM schema_migrations WHERE namespace='factor' AND version>=23;
         DELETE FROM schema_migrations WHERE namespace='jobs' AND version>=19;
         INSERT INTO studies(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,is_default,status,current_segment_seq,created_at,updated_at) VALUES
           (1,'cn_a','1d',0.0,'cna_s','','000300.SH','000300.SH',60,'industry','open',1,'active',1,'2025-01-01','2025-01-01'),
           (2,'crypto','1h',5.0,'btc_s','','BTCUSDT','BTCUSDT',0,'none','open',0,'active',2,'2025-01-01','2025-01-01');
         INSERT INTO study_segments(study_id,seq,name,start_date,end_date) VALUES
           (1,1,'S1','2020-01-01','2024-12-31'),
           (2,1,'M1','2023-01-01','2024-06-30'),
           (2,2,'C2','2024-07-01',NULL);
         INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES
           (1,'factor_mining',1),(1,'factor_combine',1),(2,'factor_mining',1),(2,'factor_combine',2);
         INSERT INTO factors(id,market,kind,name,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at) VALUES
           (10,'cn_a','expr','f_expr','[steps]\noutput=\"close\"','h10','h10','h10','llm','2025-01-01','2025-01-01');
         INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES
           (1,10,'accepted','mined','2025-01-01','2025-01-01');
         INSERT INTO factor_evals(id,factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at) VALUES
           (100,10,'eh10','cn_a','1d',0.0,'2024-12-31','2020-01-01','2024-12-31',200,'000300.SH','000300.SH',60,'industry','open',0.1,1,1.0,5,'{}',200,0.1,0.1,0.1,0.1,0.05,10,0.5,10.0,100.0,0,0.0,0,0,'{}','2025-01-01');
         INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(1,10,1,100);
         INSERT INTO mining_runs(id,study_id,model,endpoint,config_hash,config_toml,status,rounds_completed,total_generated,total_accepted,prompt_tokens,completion_tokens,started_at,updated_at) VALUES
           (1,1,'m','http://x','ch','', 'completed',1,1,1,10,10,'2025-01-01','2025-01-01');
         INSERT INTO mining_attempts(run_id,round_no,candidate_index,raw_expr_toml,outcome,factor_id,diagnostic_json,created_at) VALUES
           (1,1,0,'[steps]\noutput=\"close\"','accepted',10,'{}','2025-01-01');
         INSERT INTO tasks(task_id,kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES
           (1,'mining','legacy mine',1,2,'completed','2025-01-01','2025-01-01','2025-01-01'),
           (2,'gru','pure gru',1,2,'queued','2025-01-01','2025-01-01','2025-01-01'),
           (3,'gru','combine gru',2,2,'queued','2025-01-01','2025-01-01','2025-01-01'),
           (4,'factor_eval','legacy eval',1,2,'completed','2025-01-01','2025-01-01','2025-01-01');
         INSERT INTO jobs(task_id,pricing_model,currency,max_cost_per_factor,window_secs,study_id) VALUES
           (1,'m','USD','1',60,1);
         INSERT INTO gru_mining_runs(task_id,study_id,segment_seq,config_hash,config_toml,trials_total,total_accepted) VALUES
           (2,1,1,'gh2','name = \"pure\"\n',1,0),
           (3,2,2,'gh3','factor_set_id = 7\n',1,0);
         INSERT INTO study_factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at) VALUES
           (4,1,1,10,'expr','{}','2025-01-01','2025-01-01');
         INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at) VALUES
           (2,1,1,'{\"segment\":1,\"config_hash\":\"gh2\",\"trials_total\":1}','2025-01-01');
         PRAGMA foreign_keys = ON;",
    )
    .unwrap();
    drop(db);

    let manager = JobManager::new(config.clone()).unwrap();
    assert_eq!(manager.store().get_job(1).unwrap().mining_arena_id, 1);
    drop(manager);
    // Reopening an already-v23/v19 database must succeed without staged version errors.
    let manager = JobManager::new(config).unwrap();
    let conn = manager.db_pool().read();
    let fk_errors: i64 = conn
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(fk_errors, 0);
    let has_legacy_eval: bool = conn
        .prepare(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='study_factor_eval_tasks'",
        )
        .unwrap()
        .exists([])
        .unwrap();
    assert!(!has_legacy_eval);
    let migrated_eval_study: i64 = conn
        .query_row(
            "SELECT study_id FROM factor_eval_tasks WHERE task_id=4",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(migrated_eval_study, 1);
    let mine_study: Option<i64> = conn
        .query_row("SELECT study_id FROM tasks WHERE task_id=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    let pure_gru_study: Option<i64> = conn
        .query_row("SELECT study_id FROM tasks WHERE task_id=2", [], |r| {
            r.get(0)
        })
        .unwrap();
    let combine_gru_study: Option<i64> = conn
        .query_row("SELECT study_id FROM tasks WHERE task_id=3", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(mine_study, None);
    assert_eq!(pure_gru_study, None);
    assert_eq!(combine_gru_study, Some(2));
    let cp_range: Option<i64> = conn
        .query_row(
            "SELECT json_extract(cursor_json, '$.mining_range_id') FROM task_checkpoints WHERE task_id=2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cp_range, Some(1));
}

#[test]
fn detail_route_dispatches_factor_corr_and_score_export() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    manager
        .factor_service()
        .write_tx(|tx| {
            tx.execute_batch(
                "INSERT INTO studies(id,name,market,bar_interval,description,universe,benchmark,min_list_days,neutralize,exec_price,current_segment_seq,status,is_default,created_at,updated_at)
                 VALUES(1,'s','cn_a','1d','','000300.SH','000300.SH',60,'market','open',1,'active',1,'2026-01-01','2026-01-01');
                 INSERT INTO tasks(task_id,kind,title,status,priority,enqueued_at,created_at,updated_at,study_id)
                 VALUES(101,'factor_eval','corr','queued',20,'2026-01-01','2026-01-01','2026-01-01',1),
                       (102,'factor_eval','export','queued',20,'2026-01-01','2026-01-01','2026-01-01',1);
                 INSERT INTO factor_eval_tasks(task_id,study_id,segment_seq,target_kind,request_json,created_at,updated_at)
                 VALUES(101,1,1,'expr','{\"kind\":\"factor_corr\"}','2026-01-01','2026-01-01'),
                       (102,1,1,'expr','{\"kind\":\"score_export\"}','2026-01-01','2026-01-01');",
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    assert_eq!(
        manager.task_view(101).unwrap().detail_route,
        "/api/studies/1/factor-corrs/fc_101"
    );
    assert_eq!(
        manager.task_view(102).unwrap().detail_route,
        "/api/studies/1/factor-score-exports/fe_102"
    );
}

#[test]
fn v30_jobs_v19_to_v32_jobs_v20_arena_migration_lossless() {
    let (_dir, config) = fixture(|_| 1);
    let db_path = config.layout.db_path();
    std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    let mut conn = rusqlite::Connection::open(&db_path).unwrap();
    // Rewind a fresh database to factor v30 and jobs v19.
    qsuite_jobs::store::initialize_shared_database(&mut conn, Some(&config.layout), false).unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys = OFF;
         DROP VIEW IF EXISTS accepted_attempt_fitness;
         DROP TRIGGER trg_factors_invalidate_top5_screens;
         DROP TABLE factor_top5_screens;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_insert;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_update;
         DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_delete;
         DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
         DROP TABLE IF EXISTS mining_arena_rejections;
         DROP TABLE IF EXISTS expr_candidates;
         ALTER TABLE factors ADD COLUMN is_composite INTEGER NOT NULL DEFAULT 0;
         DROP INDEX IF EXISTS idx_mining_arenas_market;
         DROP INDEX IF EXISTS idx_mining_arenas_status;
         DROP INDEX IF EXISTS idx_mining_arenas_universe;
         DROP TABLE IF EXISTS mining_arena_factors;
         ALTER TABLE mining_arenas RENAME TO mining_ranges;
         CREATE TABLE mining_range_factors (
             range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
             factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
             eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
             status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
             status_note TEXT,
             origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'gru', 'manual')),
             added_at    TEXT NOT NULL,
             updated_at  TEXT NOT NULL,
             PRIMARY KEY (range_id, factor_id)
         );
         DROP INDEX IF EXISTS jobs_arena;
         ALTER TABLE jobs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX jobs_range ON jobs(mining_range_id, task_id);
         DROP INDEX IF EXISTS idx_mining_runs_arena;
         ALTER TABLE mining_runs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_mining_runs_range ON mining_runs(mining_range_id, id DESC);
         DROP INDEX IF EXISTS idx_gru_mining_runs_arena;
         ALTER TABLE gru_mining_runs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_gru_mining_runs_range ON gru_mining_runs(mining_range_id, task_id DESC);
         DROP INDEX IF EXISTS idx_gp_mining_runs_arena;
         ALTER TABLE gp_mining_runs RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_gp_mining_runs_range ON gp_mining_runs(mining_range_id, task_id DESC);
         DROP INDEX IF EXISTS idx_factor_eval_tasks_arena;
         ALTER TABLE factor_eval_tasks RENAME COLUMN mining_arena_id TO mining_range_id;
         CREATE INDEX idx_factor_eval_tasks_range ON factor_eval_tasks(mining_range_id, task_id DESC);
         CREATE VIEW accepted_attempt_fitness AS
         SELECT a.run_id, a.round_no, r.mining_range_id, e.fitness
         FROM mining_attempts a
         JOIN mining_runs r ON r.id = a.run_id
         JOIN mining_range_factors rf ON rf.range_id = r.mining_range_id AND rf.factor_id = a.factor_id
         JOIN factor_evals e ON e.id = rf.eval_id
         WHERE a.outcome = 'accepted';
         DROP INDEX IF EXISTS idx_factor_curations_seed;
         DROP INDEX IF EXISTS idx_factor_curations_oriented_h;
         DROP INDEX IF EXISTS idx_factor_curations_canon_h;
         DROP INDEX IF EXISTS idx_factor_curations_canonical;
         DROP TABLE IF EXISTS factor_curations;
         CREATE TABLE factor_curations (
             factor_id INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
             curation_version INTEGER NOT NULL,
             verdict TEXT NOT NULL CHECK (verdict IN (
                 'keep', 'dup_algebraic', 'dup_rank_wrapper', 'dup_near_identical', 'dup_dense_param',
                 'low_coverage', 'degenerate_ties', 'untradable_flicker', 'mixed_invalid', 'empirical_deadwood'
             )),
             manual_override TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),
             canonical_hash TEXT NOT NULL,
             rank_equiv_hash TEXT NOT NULL,
             skeleton_hash TEXT NOT NULL,
             canonical_factor_id INTEGER REFERENCES factors(id),
             canonical_corr REAL,
             asset_scope TEXT NOT NULL CHECK (asset_scope IN ('universal','stock_only','etf_only','mixed_invalid')),
             field_groups TEXT NOT NULL DEFAULT '',
             has_outer_ind_neut INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0,1)),
             has_standard_windows INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0,1)),
             ast_nodes INTEGER NOT NULL,
             ast_depth INTEGER NOT NULL,
             warmup_days INTEGER NOT NULL,
             fp_config_hash TEXT,
             evidence_start_date TEXT,
             evidence_end_date TEXT,
             coverage_ratio REAL,
             max_tie_ratio REAL,
             rank_autocorr_1d REAL,
             anchor_max_abs_ic REAL,
             curated_at TEXT NOT NULL,
             CHECK (
                 (verdict = 'keep' AND canonical_factor_id = factor_id)
                 OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
                 OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
             )
         );
         DROP TABLE IF EXISTS factor_curation_runs;
         CREATE TABLE factor_curation_runs (
             id INTEGER PRIMARY KEY AUTOINCREMENT,
             mode TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
             status TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
             curation_version INTEGER NOT NULL,
             stock_anchor_range TEXT NOT NULL,
             etf_anchor_range TEXT,
             stock_fp_hash TEXT NOT NULL,
             etf_fp_hash TEXT,
             scanned_from_id INTEGER NOT NULL,
             scanned_to_id INTEGER NOT NULL,
             scanned_count INTEGER NOT NULL,
             kept_count INTEGER NOT NULL,
             dup_count INTEGER NOT NULL,
             low_quality_count INTEGER NOT NULL,
             elapsed_ms INTEGER NOT NULL,
             detail_json TEXT NOT NULL,
             error_message TEXT,
             started_at TEXT NOT NULL,
             finished_at TEXT,
             seed_run_id INTEGER REFERENCES study_seed_runs(task_id),
             curation_task_id INTEGER REFERENCES curation_tasks(task_id)
         );
         DROP INDEX IF EXISTS idx_factor_gru_seg_models_blob;
         DROP TABLE IF EXISTS factor_gru_segment_models;
         ALTER TABLE mining_ranges DROP COLUMN max_two_sided_turnover;
         ALTER TABLE mining_ranges DROP COLUMN min_margin_bps;
         ALTER TABLE mining_ranges DROP COLUMN min_rank_autocorr_1d;
         ALTER TABLE study_factor_sets DROP COLUMN quota_shortfalls_json;
         ALTER TABLE study_factor_set_slices DROP COLUMN quota_shortfalls_json;
         DELETE FROM schema_migrations WHERE (namespace='factor' AND version>=31) OR (namespace='jobs' AND version>=20);
         PRAGMA foreign_keys = ON;",
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO mining_ranges(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
         VALUES(1,'cn_a','1d',0.0,'r_v30','','all-stock','000300.SH',60,'sector','open','2020-01-01','2024-12-31','active','2026-01-01','2026-01-01');
         INSERT INTO factors(id,market,name,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,is_composite,created_at,updated_at) VALUES
           (1,'cn_a','f_llm','expr','[steps]
output=''close''','h_llm','h_llm','oh_llm','llm',0,'2026-01-01','2026-01-01'),
           (2,'cn_a','f_man','expr','[steps]
output=''open''','h_man','h_man','oh_man','manual',0,'2026-01-01','2026-01-01'),
           (3,'cn_a','f_dup','expr','[steps]
output=''high''','h_dup','h_dup','oh_dup','manual',0,'2026-01-01','2026-01-01');
         INSERT INTO factor_curations(factor_id,curation_version,verdict,manual_override,canonical_hash,rank_equiv_hash,skeleton_hash,canonical_factor_id,canonical_corr,asset_scope,ast_nodes,ast_depth,warmup_days,evidence_start_date,evidence_end_date,anchor_max_abs_ic,curated_at) VALUES
           (1,1,'empirical_deadwood','force_keep','h_llm','r1','s1',NULL,NULL,'stock_only',1,1,0,'2024-01-01','2024-12-31',0.001,'2026-01-01'),
           (2,1,'dup_rank_wrapper',NULL,'h_man','r2','s2',1,1.0,'stock_only',1,1,0,NULL,NULL,NULL,'2026-01-01'),
           (3,1,'dup_algebraic',NULL,'h_dup','r3','s3',1,1.0,'stock_only',1,1,0,NULL,NULL,NULL,'2026-01-01');
         INSERT INTO factor_curation_runs(id,mode,status,curation_version,stock_anchor_range,stock_fp_hash,scanned_from_id,scanned_to_id,scanned_count,kept_count,dup_count,low_quality_count,elapsed_ms,detail_json,started_at,finished_at) VALUES
           (1,'incremental','completed',1,'2024-01-01..2024-12-31','fp_h1',1,3,3,1,1,1,50,'{}','2026-01-01','2026-01-01');
         INSERT INTO factor_evals(id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
         VALUES
           (10,1,'eh1','2024-12-31','2020-01-01','2024-12-31',10,'all-stock','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2026-01-01'),
           (11,2,'eh2','2024-12-31','2020-01-01','2024-12-31',10,'all-stock','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2026-01-01');
         INSERT INTO mining_range_factors(range_id,factor_id,eval_id,status,origin,added_at,updated_at) VALUES
           (1,1,10,'accepted','llm','2026-01-01','2026-01-01'),
           (1,2,11,'accepted','manual','2026-01-01','2026-01-01');
         INSERT INTO tasks(task_id,kind,title,priority,status,created_at,enqueued_at,updated_at) VALUES
           (1,'mining','m1',10,'completed','2026-01-01','2026-01-01','2026-01-01'),
           (2,'gru','g1',10,'paused','2026-01-01','2026-01-01','2026-01-01'),
           (3,'gp','gp1',10,'queued','2026-01-01','2026-01-01','2026-01-01');
         INSERT INTO jobs(task_id,kind,mining_range_id,pricing_model,currency,max_cost_per_factor,window_secs,config_toml)
         VALUES(1,'factor_mine',1,'m','CNY','1.0',3600,'');
         INSERT INTO mining_runs(id,mining_range_id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
         VALUES(1,1,'m','http://x','ch','','completed','2026-01-01','2026-01-01');
         INSERT INTO mining_attempts(id,run_id,round_no,candidate_index,factor_id,raw_expr_toml,outcome,diagnostic_json,created_at)
         VALUES(1,1,1,0,1,'[steps]
output=''close''','accepted','{}','2026-01-01');
         INSERT INTO gru_mining_runs(task_id,mining_range_id,config_hash,config_toml,trials_total,total_accepted)
         VALUES(2,1,'gh','',1,0);
         INSERT INTO gp_mining_runs(task_id,mining_range_id,name,config_hash,config_json,seed_mode,rng_seed,generations_total,generations_completed,population_size,created_at,updated_at)
         VALUES(3,1,'gp1','ch','{}','random',42,1,0,10,'2026-01-01','2026-01-01');
         INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
         VALUES(2,1,1,'{\"mining_range_id\":1,\"segment\":null,\"config_hash\":\"gh\",\"trials_total\":1}','2026-01-01');",
    )
    .unwrap();
    qsuite_jobs::store::initialize_shared_database(&mut conn, Some(&config.layout), false).unwrap();

    let fk_errs: i64 = conn
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(fk_errs, 0);
    let arena_factors: Vec<i64> = conn
        .prepare("SELECT factor_id FROM mining_arena_factors ORDER BY factor_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(arena_factors, vec![1]); // manual dropped, llm preserved
    let job_arena: i64 = conn
        .query_row(
            "SELECT mining_arena_id FROM jobs WHERE task_id=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(job_arena, 1);
    let view_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM accepted_attempt_fitness", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(view_cnt, 1);

    // Verify lossless v30 -> v31 curation & curation_runs migration.
    type CurationRow = (i64, i64, String, Option<String>, String, Option<i64>);
    let cur_rows: Vec<CurationRow> = conn
        .prepare("SELECT factor_id, curation_version, verdict, manual_override, oriented_canonical_hash, canonical_factor_id FROM factor_curations ORDER BY factor_id")
        .unwrap()
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let oriented = |raw: &str| {
        qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            &format!("[steps]\noutput='{raw}'"),
        )
        .unwrap()
        .oriented_canonical_hash
    };
    assert_eq!(
        cur_rows,
        vec![
            (
                1,
                0,
                "keep".into(),
                Some("force_keep".into()),
                oriented("close"),
                Some(1)
            ),
            (2, 0, "keep".into(), None, oriented("open"), Some(2)),
            (
                3,
                1,
                "dup_algebraic".into(),
                None,
                oriented("high"),
                Some(1)
            ),
        ]
    );
    let (run_market, run_anchors_raw): (String, String) = conn
        .query_row(
            "SELECT market, anchor_config_json FROM factor_curation_runs WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(run_market, "cn_a");
    let run_anchors: serde_json::Value = serde_json::from_str(&run_anchors_raw).unwrap();
    assert_eq!(run_anchors["stock"]["start_date"], "2024-01-01");
    assert_eq!(run_anchors["stock"]["end_date"], "2024-12-31");
    assert_eq!(run_anchors["stock"]["fp_config_hash"], "fp_h1");
    drop(conn);

    // Reopen via JobManager and verify legacy GRU checkpoint row is preserved verbatim.
    let manager = JobManager::new(config).unwrap();
    let cursor_json: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT cursor_json FROM task_checkpoints WHERE task_id = 2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(cursor_json.contains(r#""mining_range_id":1"#));
    let expected_json: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT json_object('mining_arena_id',mining_arena_id,'segment',segment_seq,'config_hash',config_hash,'trials_total',trials_total) FROM gru_mining_runs WHERE task_id=2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let mut parsed: serde_json::Value = serde_json::from_str(&cursor_json).unwrap();
    if let Some(obj) = parsed.as_object_mut()
        && let Some(legacy) = obj.remove("mining_range_id")
    {
        obj.insert("mining_arena_id".into(), legacy);
    }
    assert_eq!(
        parsed,
        serde_json::from_str::<serde_json::Value>(&expected_json).unwrap()
    );
}

#[test]
fn fresh_factor_v32_then_jobs_v20_init_succeeds() {
    let (_dir, config) = fixture(|_| 1);
    let db_path = config.layout.db_path();
    std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    let fs = qsuite_factor_service::FactorService::open_pool_default(&db_path).unwrap();
    drop(fs);
    let manager = JobManager::new(config).unwrap();
    let conn = manager.db_pool().read();
    let fk_errs: i64 = conn
        .query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(fk_errs, 0);
    let view_exists: bool = conn
        .prepare(
            "SELECT 1 FROM sqlite_schema WHERE type='view' AND name='accepted_attempt_fitness'",
        )
        .unwrap()
        .exists([])
        .unwrap();
    assert!(view_exists);
}

#[test]
fn list_mining_arena_model_stats_aggregates_llm_and_gp() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let arena = manager
        .factor_service()
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "stats_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let model = manager.store().list_models().unwrap().remove(0);
    let _job = manager
        .submit_mining_job(SubmitMiningJobRequest {
            mining_arena_id: arena.id,
            model_id: model.id,
            title: Some("llm-stats".into()),
            config_toml: Some("[llm]\nbatch_size=1\n".into()),
            config_path: None,
            extra_prompt: None,
            cost_policy: CostPolicy {
                max_cost_per_factor: None,
                window_secs: 3600,
                max_total_cost: None,
                max_total_output_tokens: None,
            },
        })
        .unwrap();
    manager
        .factor_service()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO tasks(task_id,kind,title,priority,status,created_at,enqueued_at,updated_at)
                 VALUES(999,'gp','gp-stats',10,'completed','2026-01-01','2026-01-01','2026-01-01')",
                [],
            )?;
            tx.execute(
                "INSERT INTO gp_mining_runs(task_id,mining_arena_id,name,config_hash,config_json,seed_mode,rng_seed,generations_total,generations_completed,population_size,total_evaluated,total_accepted,created_at,updated_at)
                 VALUES(999,?1,'gp-stats','ch','{}','random',1,1,1,10,50,2,'2026-01-01','2026-01-01')",
                [arena.id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    let stats = manager
        .list_mining_arena_model_stats("stats_arena")
        .unwrap();
    assert_eq!(stats.len(), 2);
    assert!(
        stats
            .iter()
            .any(|m| m.currency == "CORE_H" && m.total_accepted == 2)
    );
    assert!(stats.iter().any(|m| m.model_id == Some(model.id)));
}

#[tokio::test]
async fn gp_run_manager_lifecycle_and_model_stats_metrics() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    manager.disable_auto_dispatch();
    let arena = manager
        .factor_service()
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_mgr_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let crypto_arena = manager
        .factor_service()
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "gp_mgr_crypto",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let mut cfg = qsuite_factor_types::gp::GpMineConfig {
        name: "mgr_gp".into(),
        ..Default::default()
    };
    cfg.evolution.population_size = 12;
    cfg.evolution.generations = 2;

    // Crypto arena rejected.
    let bad = manager
        .start_range_gp_run_for_actor(
            &qsuite_jobs::TaskActor::Admin,
            crypto_arena.name.clone(),
            qsuite_jobs::StartGpRun {
                name: Some("bad".into()),
                config: cfg.clone(),
            },
        )
        .await;
    assert!(matches!(bad, Err(JobsError::Invalid(_))));

    // Active cn_a arena succeeds; list, get detail (match & mismatch), cancel work cleanly.
    let run = manager
        .start_range_gp_run_for_actor(
            &qsuite_jobs::TaskActor::Admin,
            arena.name.clone(),
            qsuite_jobs::StartGpRun {
                name: Some("mgr_gp".into()),
                config: cfg,
            },
        )
        .await
        .unwrap();
    assert_eq!(run.mining_arena_id, arena.id);
    assert_eq!(
        manager
            .list_gp_runs(Some(arena.name.clone()), None, None, 20, 0)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        manager
            .list_gp_runs(None, None, None, 20, 0)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        manager
            .get_gp_run_detail(Some(arena.name.clone()), run.task_id)
            .await
            .unwrap()
            .detail
            .run
            .task_id,
        run.task_id
    );
    assert!(matches!(
        manager
            .get_gp_run_detail(Some(crypto_arena.name.clone()), run.task_id)
            .await,
        Err(JobsError::NotFound(_))
    ));
    let cancelled = manager
        .cancel_range_gp_run_for_actor(
            &qsuite_jobs::TaskActor::Admin,
            arena.name.clone(),
            run.task_id,
        )
        .await
        .unwrap();
    assert_eq!(cancelled.task_id, run.task_id);

    // Rich LLM model stats aggregation: pass_rate, cost_per_factor, fitness_cost, missing fitness.
    let model = manager.store().list_models().unwrap().remove(0);
    let job = manager
        .submit_mining_job(SubmitMiningJobRequest {
            mining_arena_id: arena.id,
            model_id: model.id,
            title: Some("rich-llm".into()),
            config_toml: Some("[llm]\nbatch_size=1\n".into()),
            config_path: None,
            extra_prompt: None,
            cost_policy: CostPolicy {
                max_cost_per_factor: None,
                window_secs: 3600,
                max_total_cost: None,
                max_total_output_tokens: None,
            },
        })
        .unwrap();
    manager
        .factor_service()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE jobs SET total_rounds=2, total_generated=10, total_accepted=2, total_cost='4.000000', total_fitness=2.0 WHERE task_id=?1",
                [job.id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    let stats = manager.list_mining_arena_model_stats(&arena.name).unwrap();
    let llm_row = stats.iter().find(|s| s.model_id == Some(model.id)).unwrap();
    assert_eq!(llm_row.total_generated, 10);
    assert_eq!(llm_row.total_accepted, 2);
    assert!((llm_row.pass_rate.unwrap() - 0.2).abs() < 1e-12);
    assert_eq!(llm_row.cost_per_factor.as_deref(), Some("2.000000"));
    assert_eq!(llm_row.fitness_cost.as_deref(), Some("2.000000"));
    assert!(
        stats
            .iter()
            .any(|s| s.currency == "CORE_H" && s.job_count == 1)
    );

    // Second running GP run exercises pause/resume (including mismatched arena guards).
    let mut cfg2 = qsuite_factor_types::gp::GpMineConfig {
        name: "mgr_gp_pr".into(),
        ..Default::default()
    };
    cfg2.evolution.population_size = 12;
    cfg2.evolution.generations = 2;
    let run2 = manager
        .start_range_gp_run_for_actor(
            &qsuite_jobs::TaskActor::Admin,
            arena.name.clone(),
            qsuite_jobs::StartGpRun {
                name: Some("mgr_gp_pr".into()),
                config: cfg2,
            },
        )
        .await
        .unwrap();
    manager
        .factor_service()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='running', state_version=state_version+1, updated_at='2026-01-01T00:00:00Z' WHERE task_id=?1",
                [run2.task_id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    assert!(matches!(
        manager
            .pause_range_gp_run_for_actor(
                &qsuite_jobs::TaskActor::Admin,
                crypto_arena.name.clone(),
                run2.task_id
            )
            .await,
        Err(JobsError::NotFound(_))
    ));
    let pausing = manager
        .pause_range_gp_run_for_actor(
            &qsuite_jobs::TaskActor::Admin,
            arena.name.clone(),
            run2.task_id,
        )
        .await
        .unwrap();
    assert_eq!(pausing.task_id, run2.task_id);
    manager
        .factor_service()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='paused', state_version=state_version+1, updated_at='2026-01-01T00:00:01Z' WHERE task_id=?1",
                [run2.task_id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    assert!(matches!(
        manager
            .resume_range_gp_run_for_actor(
                &qsuite_jobs::TaskActor::Admin,
                crypto_arena.name.clone(),
                run2.task_id
            )
            .await,
        Err(JobsError::NotFound(_))
    ));
    let resumed = manager
        .resume_range_gp_run_for_actor(
            &qsuite_jobs::TaskActor::Admin,
            arena.name.clone(),
            run2.task_id,
        )
        .await
        .unwrap();
    assert_eq!(resumed.task_id, run2.task_id);
}

#[test]
fn apply_jobs_v19_supports_legacy_mining_ranges_schema() {
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE mining_ranges (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            market TEXT NOT NULL,
            bar_interval TEXT NOT NULL,
            fee_bps REAL NOT NULL,
            name TEXT NOT NULL,
            description TEXT NOT NULL,
            universe TEXT NOT NULL,
            benchmark TEXT NOT NULL,
            min_list_days INTEGER NOT NULL,
            neutralize TEXT NOT NULL,
            exec_price TEXT NOT NULL,
            start_date TEXT NOT NULL,
            end_date TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE mining_range_factors (range_id INTEGER, factor_id INTEGER, eval_id INTEGER);
        CREATE TABLE mining_runs (id INTEGER PRIMARY KEY, mining_range_id INTEGER);
        CREATE TABLE mining_attempts (run_id INTEGER, round_no INTEGER, factor_id INTEGER, outcome TEXT);
        CREATE TABLE factor_evals (id INTEGER PRIMARY KEY, fitness REAL);
        CREATE TABLE gru_mining_runs (task_id INTEGER PRIMARY KEY, mining_range_id INTEGER);
        CREATE TABLE tasks (task_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, study_id INTEGER);
        CREATE TABLE llm_models (id INTEGER PRIMARY KEY);
        CREATE TABLE jobs (
            task_id INTEGER PRIMARY KEY,
            kind TEXT NOT NULL DEFAULT 'mining',
            study_id INTEGER,
            model_id INTEGER,
            pricing_model TEXT NOT NULL DEFAULT 'm',
            reasoning_effort TEXT,
            currency TEXT NOT NULL DEFAULT 'CNY',
            max_cost_per_factor TEXT NOT NULL DEFAULT '1',
            window_secs INTEGER NOT NULL DEFAULT 60,
            max_total_cost TEXT,
            max_total_output_tokens INTEGER,
            config_toml TEXT NOT NULL DEFAULT '',
            total_cost TEXT NOT NULL DEFAULT '0',
            total_rounds INTEGER NOT NULL DEFAULT 0,
            total_generated INTEGER NOT NULL DEFAULT 0,
            total_accepted INTEGER NOT NULL DEFAULT 0,
            total_fitness REAL DEFAULT 0,
            total_output_tokens INTEGER NOT NULL DEFAULT 0,
            active_ms INTEGER NOT NULL DEFAULT 0,
            waves_completed INTEGER NOT NULL DEFAULT 0,
            consecutive_failures INTEGER NOT NULL DEFAULT 0,
            current_run_id INTEGER
        );
        INSERT INTO tasks(task_id, kind, study_id) VALUES (1, 'mining', 1);
        INSERT INTO jobs(task_id) VALUES (1);",
    )
    .unwrap();
    let tx = conn.transaction().unwrap();
    qsuite_jobs::store::apply_jobs_v19(&tx).unwrap();
    tx.commit().unwrap();
    let baseline: String = conn
        .query_row("SELECT name FROM mining_ranges WHERE id=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(baseline, "legacy_baseline_range");
    let view_exists: bool = conn
        .prepare(
            "SELECT 1 FROM sqlite_schema WHERE type='view' AND name='accepted_attempt_fitness'",
        )
        .unwrap()
        .exists([])
        .unwrap();
    assert!(view_exists);
}

#[test]
fn submit_linear_factor_eval_succeeds_in_study_and_arena() {
    let (_dir, config) = fixture(|_| 1);
    let manager = JobManager::new(config).unwrap();
    let store = manager.factor_service();
    let study = store
        .create_study(qsuite_factor_service::CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "linear_eval_study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &[qsuite_factor_service::StudySegmentInput {
                name: "Train".into(),
                start_date: "2020-01-01".into(),
                end_date: Some("2024-12-31".into()),
            }],
            phases: &[
                qsuite_factor_service::StudyPhaseBinding {
                    phase_kind: qsuite_factor_service::PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                qsuite_factor_service::StudyPhaseBinding {
                    phase_kind: qsuite_factor_service::PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    let arena = seed_range(&store, "linear_eval_arena", "2020-01-01", "2024-12-31");
    let factor_id: i64 = store
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(market,name,kind,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
                 VALUES('cn_a','f007_ridge_nn_td242','linear','combine',NULL,'eh_linear_eval',NULL,NULL,'2026-12-23T11:28:00Z','2026-12-23T11:28:00Z')",
                [],
            )?;
            let id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                 VALUES(?1,?2,'accepted','combined','2026-12-23T11:29:00Z','2026-12-23T11:29:00Z')",
                params![study.id, id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(id)
        })
        .unwrap();

    let study_job = manager
        .submit_factor_eval(
            &study.id.to_string(),
            qsuite_jobs::SubmitFactorEval {
                factor: "f007_ridge_nn_td242".into(),
                ..qsuite_jobs::SubmitFactorEval::default()
            },
        )
        .unwrap();
    assert_eq!(study_job.status, "queued");
    assert_eq!(study_job.study_id, Some(study.id));
    assert_eq!(study_job.factor_id, factor_id);

    let arena_job = manager
        .submit_range_factor_eval(
            &arena.id.to_string(),
            qsuite_jobs::SubmitFactorEval {
                factor: "f007_ridge_nn_td242".into(),
                ..qsuite_jobs::SubmitFactorEval::default()
            },
        )
        .unwrap();
    assert_eq!(arena_job.status, "queued");
    assert_eq!(arena_job.mining_arena_id, Some(arena.id));
    assert_eq!(arena_job.factor_id, factor_id);

    let conn = manager.db_pool().read();
    for task_id in [study_job.task_id, arena_job.task_id] {
        let target_kind: String = conn
            .query_row(
                "SELECT target_kind FROM factor_eval_tasks WHERE task_id=?1",
                [task_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(target_kind, "linear");
    }
}
