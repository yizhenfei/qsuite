use crate::{JobsError, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use qsuite_pricing::{
    ModelPriceSchedule, PricingDiffItem, default_deepseek_schedules, diff_schedules,
};
use qsuite_storage::{
    StorageError, StorageLayout, StorageSettings,
    fs::atomic_write_str,
    sqlite::{self, Migration, SqliteConfig},
};
use rusqlite::{
    Connection, OptionalExtension, Params, Row, Transaction, TransactionBehavior, params,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser::SerializeStruct};
use std::{
    fs,
    io::{self, ErrorKind},
    ops::Deref,
    path::{Path, PathBuf},
    sync::{Condvar, Mutex, mpsc},
    thread::{self, JoinHandle},
};

const NAMESPACE: &str = "jobs";
pub const JOBS_MIGRATIONS: &[Migration] = &[
    Migration {
        namespace: NAMESPACE,
        version: 1,
        name: "init_jobs",
        sql: include_str!("schema.sql"),
    },
    Migration {
        namespace: NAMESPACE,
        version: 2,
        name: "storage_alerts",
        sql: include_str!("storage_alerts.sql"),
    },
];
const READ_CONNECTIONS: usize = 4;
const WRITE_QUEUE_CAPACITY: usize = 64;

type WriteCommand = Box<dyn FnOnce(&mut Connection) + Send>;

pub struct Store {
    commands: Option<mpsc::SyncSender<WriteCommand>>,
    writer: Option<JoinHandle<()>>,
    readers: Mutex<Vec<Connection>>,
    reader_available: Condvar,
}

pub(crate) struct TerminalJobLog {
    pub id: i64,
    pub path: PathBuf,
    pub finished_at: Option<String>,
}

struct Reader<'a> {
    store: &'a Store,
    conn: Option<Connection>,
}

impl Deref for Reader<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("checked-out reader")
    }
}

impl Drop for Reader<'_> {
    fn drop(&mut self) {
        let conn = self.conn.take().expect("checked-out reader");
        self.store
            .readers
            .lock()
            .expect("reader pool mutex")
            .push(conn);
        self.store.reader_available.notify_one();
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        self.readers.get_mut().expect("reader pool mutex").clear();
        drop(self.commands.take());
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl JobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub const ALL: [Self; 5] = [
        Self::Queued,
        Self::Running,
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
    ];
}

fn default_window_secs() -> u64 {
    3600
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CostPolicy {
    pub pricing_model: String,
    #[serde(with = "rust_decimal::serde::str")]
    pub max_cost_per_factor: Decimal,
    #[serde(default = "default_window_secs")]
    pub window_secs: u64,
    #[serde(default, with = "rust_decimal::serde::str_option")]
    pub max_total_cost: Option<Decimal>,
}

#[derive(Deserialize)]
pub struct SubmitMiningJobRequest {
    pub title: Option<String>,
    pub config_toml: Option<String>,
    pub config_path: Option<PathBuf>,
    #[serde(default)]
    pub extra_prompt: Option<String>,
    #[serde(flatten)]
    pub cost_policy: CostPolicy,
}

#[derive(Debug, Clone, Serialize)]
pub struct Job {
    pub id: i64,
    pub kind: String,
    pub status: JobStatus,
    pub title: String,
    pub stop_reason: Option<String>,
    pub config_toml_path: PathBuf,
    #[serde(flatten)]
    pub cost_policy: CostPolicy,
    pub currency: String,
    pub total_rounds: u64,
    pub total_generated: u64,
    pub total_accepted: u64,
    pub total_rejected_syntax: u64,
    pub total_hash_dup: u64,
    pub total_gate1_failed: u64,
    pub total_gate2_dup: u64,
    #[serde(with = "rust_decimal::serde::str")]
    pub total_cost: Decimal,
    pub active_secs: u64,
    pub waves_completed: u64,
    pub consecutive_failures: u64,
    pub current_run_id: Option<i64>,
    pub current_pid: Option<u32>,
    pub log_path: PathBuf,
    pub error_message: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub updated_at: String,
    pub window: WindowSnapshot,
    #[serde(skip)]
    pub(crate) active_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct WindowSnapshot {
    #[serde(with = "rust_decimal::serde::str")]
    pub window_cost: Decimal,
    pub window_accepted: u64,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub cost_per_factor: Option<Decimal>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoundMetrics {
    pub id: i64,
    pub job_id: i64,
    pub wave_no: u64,
    pub run_id: i64,
    pub round_no: u64,
    pub recorded_at: String,
    pub generated: u64,
    pub accepted: u64,
    pub gate1_failed: u64,
    pub gate2_dup: u64,
    pub hash_dup: u64,
    pub rejected_syntax: u64,
    pub input_cache_hit_tokens: u64,
    pub input_cache_miss_tokens: u64,
    pub output_tokens: u64,
    pub pricing_tier: String,
    #[serde(with = "rust_decimal::serde::str")]
    pub round_cost: Decimal,
    pub currency: String,
    pub active_ms: u64,
    pub timing: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRunRef {
    pub wave_no: u64,
    pub run_id: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PricingSource {
    pub id: i64,
    #[serde(flatten)]
    pub input: PricingSourceInput,
    pub last_checked_at: Option<String>,
    pub last_verified_at: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

fn default_interval() -> u64 {
    86400
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingSourceInput {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub auto_sync_enabled: bool,
    #[serde(default = "default_interval")]
    pub sync_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelPricing {
    pub source_id: Option<i64>,
    pub updated_at: String,
    #[serde(flatten)]
    pub schedule: ModelPriceSchedule,
}

#[derive(Debug, Clone, Serialize)]
pub struct MaintenanceEvent {
    pub id: i64,
    pub event_type: String,
    pub status: String,
    pub title: String,
    pub summary: String,
    pub source_id: Option<i64>,
    pub payload: EventPayload,
    pub resolution_note: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub resolved_at: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct EventPayload {
    pub before: Vec<ModelPriceSchedule>,
    pub after: Vec<ModelPriceSchedule>,
    pub diffs: Vec<PricingDiffItem>,
    #[serde(skip)]
    pub storage: Option<serde_json::Value>,
}

impl Serialize for EventPayload {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if let Some(storage) = &self.storage {
            return storage.serialize(serializer);
        }
        let mut pricing = serializer.serialize_struct("EventPayload", 3)?;
        pricing.serialize_field("before", &self.before)?;
        pricing.serialize_field("after", &self.after)?;
        pricing.serialize_field("diffs", &self.diffs)?;
        pricing.end()
    }
}

pub(crate) fn timestamp(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Nanos, true)
}
fn now() -> String {
    timestamp(Utc::now())
}

fn decode_error(error: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
}

fn json_field<T: DeserializeOwned>(row: &Row<'_>, field: &str) -> rusqlite::Result<T> {
    serde_json::from_str(&row.get::<_, String>(field)?).map_err(decode_error)
}

fn decimal_field(row: &Row<'_>, field: &str) -> rusqlite::Result<Decimal> {
    Decimal::from_str_exact(&row.get::<_, String>(field)?).map_err(decode_error)
}

fn many<T>(
    db: &Connection,
    sql: &str,
    args: impl Params,
    map: fn(&Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut statement = db.prepare(sql)?;
    Ok(statement
        .query_map(args, map)?
        .collect::<rusqlite::Result<_>>()?)
}

fn job_row(row: &Row<'_>) -> rusqlite::Result<Job> {
    let status: String = row.get("status")?;
    let status = JobStatus::ALL
        .into_iter()
        .find(|value| value.as_str() == status)
        .ok_or(rusqlite::Error::InvalidQuery)?;
    let active_ms = row.get::<_, u64>("active_ms")?;
    Ok(Job {
        id: row.get("id")?,
        kind: row.get("kind")?,
        status,
        title: row.get("title")?,
        stop_reason: row.get("stop_reason")?,
        config_toml_path: PathBuf::from(row.get::<_, String>("config_toml_path")?),
        cost_policy: CostPolicy {
            pricing_model: row.get("pricing_model")?,
            max_cost_per_factor: decimal_field(row, "max_cost_per_factor")?,
            max_total_cost: row
                .get::<_, Option<String>>("max_total_cost")?
                .as_deref()
                .map(Decimal::from_str_exact)
                .transpose()
                .map_err(decode_error)?,
            window_secs: row.get("window_secs")?,
        },
        currency: row.get("currency")?,
        total_rounds: row.get("total_rounds")?,
        total_generated: row.get("total_generated")?,
        total_accepted: row.get("total_accepted")?,
        total_rejected_syntax: 0,
        total_hash_dup: 0,
        total_gate1_failed: 0,
        total_gate2_dup: 0,
        total_cost: decimal_field(row, "total_cost")?,
        active_secs: row.get("active_secs")?,
        active_ms,
        waves_completed: row.get("waves_completed")?,
        consecutive_failures: row.get("consecutive_failures")?,
        current_run_id: row.get("current_run_id")?,
        current_pid: row.get("current_pid")?,
        log_path: PathBuf::from(row.get::<_, String>("log_path")?),
        error_message: row.get("error_message")?,
        created_at: row.get("created_at")?,
        started_at: row.get("started_at")?,
        finished_at: row.get("finished_at")?,
        updated_at: row.get("updated_at")?,
        window: WindowSnapshot::default(),
    })
}

fn round_row(row: &Row<'_>) -> rusqlite::Result<RoundMetrics> {
    Ok(RoundMetrics {
        id: row.get("id")?,
        job_id: row.get("job_id")?,
        wave_no: row.get("wave_no")?,
        run_id: row.get("run_id")?,
        round_no: row.get("round_no")?,
        recorded_at: row.get("recorded_at")?,
        generated: row.get("generated")?,
        accepted: row.get("accepted")?,
        gate1_failed: row.get("gate1_failed")?,
        gate2_dup: row.get("gate2_dup")?,
        hash_dup: row.get("hash_dup")?,
        rejected_syntax: row.get("rejected_syntax")?,
        input_cache_hit_tokens: row.get("input_cache_hit_tokens")?,
        input_cache_miss_tokens: row.get("input_cache_miss_tokens")?,
        output_tokens: row.get("output_tokens")?,
        pricing_tier: row.get("pricing_tier")?,
        round_cost: decimal_field(row, "round_cost")?,
        currency: row.get("currency")?,
        active_ms: row.get("active_ms")?,
        timing: json_field(row, "timing_json")?,
    })
}

fn source_row(row: &Row<'_>) -> rusqlite::Result<PricingSource> {
    Ok(PricingSource {
        id: row.get("id")?,
        input: PricingSourceInput {
            name: row.get("name")?,
            url: row.get("url")?,
            auto_sync_enabled: row.get("auto_sync_enabled")?,
            sync_interval_secs: row.get("sync_interval_secs")?,
        },
        last_checked_at: row.get("last_checked_at")?,
        last_verified_at: row.get("last_verified_at")?,
        last_error: row.get("last_error")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn model_row(row: &Row<'_>) -> rusqlite::Result<ModelPricing> {
    Ok(ModelPricing {
        schedule: json_field(row, "tiers_json")?,
        source_id: row.get("source_id")?,
        updated_at: row.get("updated_at")?,
    })
}

fn event_row(row: &Row<'_>) -> rusqlite::Result<MaintenanceEvent> {
    let is_storage_alert: bool = row.get("is_storage_alert")?;
    let created_at: String = row.get("created_at")?;
    let resolved_at: Option<String> = row.get("resolved_at")?;
    let updated_at = row
        .get::<_, Option<String>>("updated_at")?
        .or_else(|| resolved_at.clone())
        .unwrap_or_else(|| created_at.clone());
    Ok(MaintenanceEvent {
        id: row.get("id")?,
        event_type: row.get("event_type")?,
        status: row.get("status")?,
        title: row.get("title")?,
        summary: row.get("summary")?,
        source_id: row.get("source_id")?,
        payload: if is_storage_alert {
            EventPayload {
                storage: Some(json_field(row, "payload_json")?),
                ..EventPayload::default()
            }
        } else {
            json_field(row, "payload_json")?
        },
        resolution_note: row.get("resolution_note")?,
        created_at,
        updated_at,
        resolved_at,
    })
}

fn find_job(db: &Connection, id: i64) -> Result<Job> {
    db.query_row("SELECT * FROM jobs WHERE id = ?1", [id], job_row)
        .optional()?
        .ok_or(JobsError::NotFound("job"))
}

fn find_source(db: &Connection, id: i64) -> Result<PricingSource> {
    db.query_row(
        "SELECT * FROM pricing_sources WHERE id = ?1",
        [id],
        source_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("pricing source"))
}

fn find_model(db: &Connection, model: &str) -> Result<ModelPricing> {
    db.query_row(
        "SELECT * FROM model_pricing WHERE model = ?1",
        [model],
        model_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("pricing model"))
}

fn find_event(db: &Connection, id: i64) -> Result<MaintenanceEvent> {
    db.query_row(
        "SELECT * FROM maintenance_events WHERE id = ?1",
        [id],
        event_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("maintenance event"))
}

fn checked_add(left: Decimal, right: Decimal) -> Result<Decimal> {
    left.checked_add(right)
        .ok_or_else(|| JobsError::Invalid("cost exceeds Decimal range".into()))
}

fn window_snapshot(db: &Connection, job: &Job) -> Result<WindowSnapshot> {
    let window_start = job
        .active_ms
        .saturating_sub(job.cost_policy.window_secs.saturating_mul(1000));
    let mut statement = db.prepare(
        "SELECT round_cost, accepted FROM mining_round_metrics WHERE job_id = ?1 AND active_ms >= ?2",
    )?;
    let mut rows = statement.query(params![job.id, window_start])?;
    let mut snapshot = WindowSnapshot::default();
    while let Some(row) = rows.next()? {
        snapshot.window_cost =
            checked_add(snapshot.window_cost, decimal_field(row, "round_cost")?)?;
        snapshot.window_accepted += row.get::<_, u64>("accepted")?;
    }
    if snapshot.window_accepted > 0 {
        snapshot.cost_per_factor =
            Some(snapshot.window_cost / Decimal::from(snapshot.window_accepted));
    }
    Ok(snapshot)
}

fn open_connections(
    path: &Path,
    config: &SqliteConfig,
    seed_defaults: bool,
) -> Result<(Connection, Vec<Connection>)> {
    let mut db = sqlite::open_read_write(path, config).map_err(connection_error)?;
    sqlite::migrate_with(&mut db, NAMESPACE, JOBS_MIGRATIONS, |tx, migration| {
        if migration.version == 1 && seed_defaults {
            seed_pricing(tx)?;
        }
        Ok::<_, JobsError>(())
    })?;
    let readers = (0..READ_CONNECTIONS)
        .map(|_| sqlite::open_read_only(path, config).map_err(connection_error))
        .collect::<Result<_>>()?;
    Ok((db, readers))
}

fn seed_pricing(tx: &Transaction<'_>) -> Result<()> {
    let id = insert_source(
        tx,
        &PricingSourceInput {
            name: "DeepSeek Official".into(),
            url: "https://api-docs.deepseek.com/zh-cn/quick_start/pricing".into(),
            auto_sync_enabled: true,
            sync_interval_secs: default_interval(),
        },
    )?;
    for schedule in default_deepseek_schedules() {
        write_model(tx, &schedule, Some(id))?;
    }
    Ok(())
}

fn connection_error(error: StorageError) -> JobsError {
    match error {
        StorageError::InvalidSqliteConfig(_) => JobsError::Invalid(error.to_string()),
        StorageError::Sqlite(error) => JobsError::Database(error),
        other => other.into(),
    }
}

fn writer_stopped() -> JobsError {
    io::Error::other("jobs database writer stopped").into()
}

impl Store {
    pub fn open(
        layout: &StorageLayout,
        storage: &StorageSettings,
        seed_defaults: bool,
    ) -> Result<Self> {
        Self::open_with_config(layout, &SqliteConfig::from(storage), seed_defaults)
    }

    pub fn open_with_config(
        layout: &StorageLayout,
        config: &SqliteConfig,
        seed_defaults: bool,
    ) -> Result<Self> {
        layout.ensure_dirs()?;
        let path = layout.db_path();
        let config = *config;
        let (commands, queue) = mpsc::sync_channel::<WriteCommand>(WRITE_QUEUE_CAPACITY);
        let (ready, startup) = mpsc::sync_channel(1);
        let writer = thread::Builder::new()
            .name("qsuite-jobs-writer".into())
            .spawn(move || {
                let opened = (|| {
                    let mut options = fs::OpenOptions::new();
                    options.create_new(true).write(true);
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::OpenOptionsExt as _;
                        options.mode(0o600);
                    }
                    match options.open(&path) {
                        Ok(_) => {}
                        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                        Err(error) => return Err(error.into()),
                    }
                    open_connections(&path, &config, seed_defaults)
                })();
                match opened {
                    Ok((mut db, readers)) => {
                        if ready.send(Ok(readers)).is_ok() {
                            for command in queue {
                                command(&mut db);
                            }
                        }
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                }
            })?;
        match startup.recv().unwrap_or_else(|_| Err(writer_stopped())) {
            Ok(readers) => Ok(Self {
                commands: Some(commands),
                writer: Some(writer),
                readers: Mutex::new(readers),
                reader_available: Condvar::new(),
            }),
            Err(error) => {
                drop(commands);
                let _ = writer.join();
                Err(error)
            }
        }
    }

    fn read(&self) -> Reader<'_> {
        let readers = self.readers.lock().expect("reader pool mutex");
        let mut readers = self
            .reader_available
            .wait_while(readers, |readers| readers.is_empty())
            .expect("reader pool mutex");
        Reader {
            store: self,
            conn: readers.pop(),
        }
    }

    fn write_command<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, result) = mpsc::sync_channel(1);
        self.commands
            .as_ref()
            .ok_or_else(writer_stopped)?
            .send(Box::new(move |db| {
                let _ = reply.send(work(db));
            }))
            .map_err(|_| writer_stopped())?;
        result.recv().map_err(|_| writer_stopped())?
    }

    fn write<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.write_command(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let result = work(&tx)?;
            tx.commit()?;
            Ok(result)
        })
    }

    pub(crate) fn submit(
        &self,
        layout: &StorageLayout,
        req: &SubmitMiningJobRequest,
        snapshot: &str,
    ) -> Result<Job> {
        let layout = layout.clone();
        let title = req.title.clone();
        let policy = req.cost_policy.clone();
        let snapshot = snapshot.to_owned();
        self.write_command(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let model = find_model(&tx, &policy.pricing_model)?;
            tx.execute(
                "INSERT INTO jobs(title, pricing_model, currency, max_cost_per_factor, window_secs,
                                  max_total_cost, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                params![
                    title.as_deref().unwrap_or(&policy.pricing_model),
                    policy.pricing_model,
                    model.schedule.currency,
                    policy.max_cost_per_factor.to_string(),
                    policy.window_secs,
                    policy.max_total_cost.map(|cost| cost.to_string()),
                    now(),
                ],
            )?;
            let id = tx.last_insert_rowid();
            let config_path = std::path::absolute(layout.job_config_path(id))?;
            let log_path = std::path::absolute(layout.job_log_path(id))?;
            tx.execute(
                "UPDATE jobs SET config_toml_path = ?1, log_path = ?2 WHERE id = ?3",
                params![path_text(&config_path)?, path_text(&log_path)?, id],
            )?;
            let job = find_job(&tx, id)?;
            let job_dir = layout.job_dir(id);
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt as _;
                builder.mode(0o700);
            }
            match builder.create(&job_dir) {
                Ok(()) => {}
                Err(error)
                    if error.kind() == ErrorKind::AlreadyExists
                        && fs::symlink_metadata(&job_dir)?.is_dir() => {}
                Err(error) => return Err(error.into()),
            }
            let result = atomic_write_str(&config_path, &snapshot)
                .map_err(JobsError::from)
                .and_then(|()| tx.execute_batch("COMMIT").map_err(JobsError::from));
            if let Err(error) = result {
                let can_cleanup = !tx.is_autocommit()
                    || (tx.execute_batch("BEGIN IMMEDIATE").is_ok()
                        && matches!(find_job(&tx, id), Err(JobsError::NotFound(_))));
                if can_cleanup {
                    let snapshot_cleanup = fs::remove_file(&config_path);
                    let directory_cleanup = fs::remove_dir(&job_dir);
                    for (path, result) in [
                        (&config_path, snapshot_cleanup),
                        (&job_dir, directory_cleanup),
                    ] {
                        if let Err(cleanup_error) = result
                            && !matches!(
                                cleanup_error.kind(),
                                ErrorKind::NotFound | ErrorKind::DirectoryNotEmpty
                            )
                        {
                            eprintln!(
                                "qsuited could not clean up {}: {cleanup_error}",
                                path.display()
                            );
                        }
                    }
                }
                return Err(error);
            }
            Ok(job)
        })
    }

    pub fn list_jobs(
        &self,
        status: Option<JobStatus>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Job>> {
        let reader = self.read();
        let db = reader.unchecked_transaction()?;
        let mut jobs = many(
            &db,
            "SELECT * FROM jobs WHERE (?1 IS NULL OR status = ?1) ORDER BY id DESC LIMIT ?2 OFFSET ?3",
            params![status.map(JobStatus::as_str), limit.min(1000), offset],
            job_row,
        )?;
        for job in &mut jobs {
            job.window = window_snapshot(&db, job)?;
            fill_gate_totals(&db, job)?;
        }
        Ok(jobs)
    }

    pub fn get_job(&self, id: i64) -> Result<Job> {
        let reader = self.read();
        let db = reader.unchecked_transaction()?;
        let mut job = find_job(&db, id)?;
        job.window = window_snapshot(&db, &job)?;
        fill_gate_totals(&db, &mut job)?;
        Ok(job)
    }

    pub fn job_counts(&self) -> Result<std::collections::BTreeMap<JobStatus, u64>> {
        let reader = self.read();
        let db = reader.unchecked_transaction()?;
        JobStatus::ALL
            .into_iter()
            .map(|status| {
                let count = db.query_row(
                    "SELECT count(*) FROM jobs WHERE status = ?1",
                    [status.as_str()],
                    |row| row.get(0),
                )?;
                Ok((status, count))
            })
            .collect()
    }

    pub(crate) fn recover_running_jobs(&self) -> Result<Vec<(i64, PathBuf)>> {
        self.write(move |tx| {
            let paths = many(
                tx,
                "SELECT id, log_path FROM jobs WHERE status = 'running'",
                [],
                |row| Ok((row.get(0)?, PathBuf::from(row.get::<_, String>(1)?))),
            )?;
            tx.execute("UPDATE jobs SET status = 'queued', current_pid = NULL, updated_at = ?1 WHERE status = 'running'", [now()])?;
            Ok(paths)
        })
    }

    pub(crate) fn claim_job(&self) -> Result<Option<Job>> {
        self.write(move |tx| {
            tx.query_row(
                "UPDATE jobs SET status = 'running', started_at = coalesce(started_at, ?1), updated_at = ?1
                 WHERE id = (SELECT id FROM jobs WHERE status = 'queued' ORDER BY id LIMIT 1)
                 RETURNING *", [now()], job_row,
            ).optional().map_err(Into::into)
        })
    }

    pub(crate) fn request_cancel(&self, id: i64) -> Result<Job> {
        self.write(move |tx| {
            let job = find_job(tx, id)?;
            match job.status {
                JobStatus::Queued => {
                    tx.execute(
                        "UPDATE jobs SET status = 'cancelled', stop_reason = 'user_stopped',
                        updated_at = ?2, finished_at = ?2 WHERE id = ?1",
                        params![id, now()],
                    )?;
                }
                JobStatus::Running if job.stop_reason.is_none() => {
                    tx.execute(
                        "UPDATE jobs SET stop_reason = 'user_stopped', updated_at = ?2 WHERE id = ?1",
                        params![id, now()],
                    )?;
                }
                JobStatus::Running if job.stop_reason.as_deref() == Some("user_stopped") => {}
                _ => {
                    return Err(JobsError::Conflict(
                        "job is already stopped or stopping".into(),
                    ));
                }
            }
            let job = find_job(tx, id)?;
            Ok(job)
        })
    }

    pub(crate) fn set_pid(&self, id: i64, pid: Option<u32>) -> Result<()> {
        self.write(move |tx| {
            tx.execute(
                "UPDATE jobs SET current_pid = ?2, updated_at = ?3 WHERE id = ?1",
                params![id, pid, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn set_run(&self, id: i64, run_id: i64) -> Result<()> {
        self.write(move |tx| {
            tx.execute(
                "UPDATE jobs SET current_run_id = ?2, updated_at = ?3 WHERE id = ?1",
                params![id, run_id, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn record_round(
        &self,
        mut round: RoundMetrics,
        price: impl FnOnce(&ModelPriceSchedule, &mut RoundMetrics) -> Result<()> + Send + 'static,
    ) -> Result<Option<String>> {
        self.write_command(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut job = find_job(&tx, round.job_id)?;
            let model = find_model(&tx, &job.cost_policy.pricing_model)?;
            price(&model.schedule, &mut round)?;
            let inserted = tx.execute(
                "INSERT INTO mining_round_metrics(job_id, wave_no, run_id, round_no, recorded_at,
                    generated, accepted, gate1_failed, gate2_dup, hash_dup, rejected_syntax, input_cache_hit_tokens,
                    input_cache_miss_tokens, output_tokens, pricing_tier, round_cost, currency, active_ms, timing_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)
                 ON CONFLICT(job_id, wave_no, run_id, round_no) DO NOTHING",
                params![round.job_id, round.wave_no, round.run_id, round.round_no, round.recorded_at, round.generated,
                    round.accepted, round.gate1_failed, round.gate2_dup, round.hash_dup, round.rejected_syntax,
                    round.input_cache_hit_tokens, round.input_cache_miss_tokens, round.output_tokens, round.pricing_tier,
                    round.round_cost.to_string(), round.currency, round.active_ms, round.timing.to_string()],
            )?;
            if inserted == 0 {
                return Ok(job.stop_reason);
            }
            job.total_cost = checked_add(job.total_cost, round.round_cost)?;
            job.active_ms = round.active_ms;
            job.window = window_snapshot(&tx, &job)?;
            let policy = &job.cost_policy;
            if job.stop_reason.is_none() {
                if policy
                    .max_total_cost
                    .is_some_and(|max| job.total_cost >= max)
                {
                    job.stop_reason = Some("total_cost_exceeded".into());
                } else if job.active_ms / 1000 >= policy.window_secs
                    && (job.window.window_accepted == 0
                        || policy
                            .max_cost_per_factor
                            .checked_mul(Decimal::from(job.window.window_accepted))
                            .is_some_and(|max_window_cost| job.window.window_cost > max_window_cost))
                {
                    job.stop_reason = Some("marginal_cost_exceeded".into());
                }
            }
            tx.execute(
                "UPDATE jobs SET current_run_id = ?2, total_rounds = total_rounds + 1,
                 total_generated = total_generated + ?3, total_accepted = total_accepted + ?4,
                 total_cost = ?5, active_ms = ?6, stop_reason = ?7,
                 error_message = NULL, updated_at = ?8 WHERE id = ?1",
                params![
                    job.id,
                    round.run_id,
                    round.generated,
                    round.accepted,
                    job.total_cost.to_string(),
                    job.active_ms,
                    job.stop_reason,
                    now()
                ],
            )?;
            tx.commit()?;
            Ok(job.stop_reason)
        })
    }

    pub(crate) fn finish_child(&self, id: i64, active_ms: u64) -> Result<()> {
        self.write(move |tx| {
            tx.execute(
                "UPDATE jobs SET current_pid = NULL, active_ms = max(active_ms, ?2),
                updated_at = ?3 WHERE id = ?1",
                params![id, active_ms, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn complete_wave(&self, id: i64) -> Result<()> {
        self.write(move |tx| {
            tx.execute(
                "UPDATE jobs SET waves_completed = waves_completed + 1, current_run_id = NULL,
                consecutive_failures = 0, error_message = NULL, updated_at = ?2 WHERE id = ?1",
                params![id, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn record_failure(&self, id: i64, message: &str) -> Result<u64> {
        let message = message.to_owned();
        self.write(move |tx| {
            Ok(tx.query_row(
                "UPDATE jobs SET consecutive_failures = consecutive_failures + 1,
                error_message = ?2, updated_at = ?3 WHERE id = ?1 RETURNING consecutive_failures",
                params![id, message, now()],
                |row| row.get(0),
            )?)
        })
    }

    pub(crate) fn stop_job(&self, id: i64, error: Option<&str>) -> Result<()> {
        let error = error.map(str::to_owned);
        self.write(move |tx| {
            tx.execute(
                "UPDATE jobs SET
                status = CASE WHEN stop_reason = 'user_stopped' THEN 'cancelled'
                    WHEN stop_reason IS NOT NULL AND ?2 IS NULL THEN 'completed' ELSE 'failed' END,
                current_pid = NULL, error_message = ?2, finished_at = ?3, updated_at = ?3
                WHERE id = ?1 AND status = 'running'",
                params![id, error, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn execution_state(&self, id: i64) -> Result<Job> {
        find_job(&self.read(), id)
    }

    pub(crate) fn terminal_job_logs(&self) -> Result<Vec<TerminalJobLog>> {
        many(
            &self.read(),
            "SELECT id, log_path, finished_at FROM jobs
             WHERE status IN ('completed', 'failed', 'cancelled') ORDER BY id",
            [],
            |row| {
                Ok(TerminalJobLog {
                    id: row.get(0)?,
                    path: PathBuf::from(row.get::<_, String>(1)?),
                    finished_at: row.get(2)?,
                })
            },
        )
    }

    pub fn metrics(
        &self,
        id: i64,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<RoundMetrics>> {
        let reader = self.read();
        let db = reader.unchecked_transaction()?;
        find_job(&db, id)?;
        many(
            &db,
            "SELECT * FROM mining_round_metrics WHERE job_id = ?1
            AND (?2 IS NULL OR recorded_at >= ?2) AND (?3 IS NULL OR recorded_at <= ?3)
            ORDER BY id DESC LIMIT ?4 OFFSET ?5",
            params![
                id,
                from.map(timestamp),
                to.map(timestamp),
                limit.min(1000),
                offset
            ],
            round_row,
        )
    }

    pub fn list_job_runs(&self, job_id: i64) -> Result<Vec<JobRunRef>> {
        let reader = self.read();
        let db = reader.unchecked_transaction()?;
        let job = find_job(&db, job_id)?;
        let mut runs = many(
            &db,
            "SELECT DISTINCT wave_no, run_id FROM mining_round_metrics
             WHERE job_id = ?1 ORDER BY wave_no ASC, run_id ASC",
            [job_id],
            |row| {
                Ok(JobRunRef {
                    wave_no: row.get(0)?,
                    run_id: row.get(1)?,
                })
            },
        )?;
        if let Some(run_id) = job.current_run_id
            && !runs.iter().any(|run| run.run_id == run_id)
        {
            runs.push(JobRunRef {
                wave_no: job.waves_completed + 1,
                run_id,
            });
        }
        Ok(runs)
    }

    pub fn get_source(&self, id: i64) -> Result<PricingSource> {
        find_source(&self.read(), id)
    }

    pub fn list_sources(&self) -> Result<Vec<PricingSource>> {
        many(
            &self.read(),
            "SELECT * FROM pricing_sources ORDER BY id",
            [],
            source_row,
        )
    }

    pub fn create_source(&self, input: &PricingSourceInput) -> Result<PricingSource> {
        validate_source(input)?;
        let input = input.clone();
        self.write(move |tx| find_source(tx, insert_source(tx, &input)?))
    }

    pub fn update_source(&self, id: i64, input: &PricingSourceInput) -> Result<PricingSource> {
        validate_source(input)?;
        let input = input.clone();
        self.write(move |tx| {
            let previous = find_source(tx, id)?;
            tx.execute(
                "UPDATE pricing_sources SET name = ?2, url = ?3, auto_sync_enabled = ?4,
                sync_interval_secs = ?5, updated_at = ?6,
                last_checked_at = CASE WHEN url = ?3 THEN last_checked_at END,
                last_verified_at = CASE WHEN url = ?3 THEN last_verified_at END,
                last_error = CASE WHEN url = ?3 THEN last_error END WHERE id = ?1",
                params![
                    id,
                    input.name,
                    input.url,
                    input.auto_sync_enabled,
                    input.sync_interval_secs,
                    now()
                ],
            )?;
            if previous.input.url != input.url {
                supersede_pending(tx, id, "pricing source URL changed")?;
            }
            let source = find_source(tx, id)?;
            Ok(source)
        })
    }

    pub fn delete_source(&self, id: i64) -> Result<()> {
        self.write(move |tx| {
            supersede_pending(tx, id, "pricing source deleted")?;
            require_row(
                tx.execute("DELETE FROM pricing_sources WHERE id = ?1", [id])?,
                "pricing source",
            )?;
            Ok(())
        })
    }

    pub fn get_model(&self, model: &str) -> Result<ModelPricing> {
        find_model(&self.read(), model)
    }

    pub fn list_models(&self) -> Result<Vec<ModelPricing>> {
        many(
            &self.read(),
            "SELECT * FROM model_pricing ORDER BY model",
            [],
            model_row,
        )
    }

    pub fn create_model(&self, schedule: &ModelPriceSchedule) -> Result<ModelPricing> {
        schedule.validate()?;
        let schedule = schedule.clone();
        self.write(move |tx| {
            if model_exists(tx, &schedule.model)? {
                return Err(JobsError::Conflict("pricing model already exists".into()));
            }
            write_model(tx, &schedule, None)?;
            find_model(tx, &schedule.model)
        })
    }

    pub fn update_model(&self, model: &str, schedule: &ModelPriceSchedule) -> Result<ModelPricing> {
        if model != schedule.model {
            return Err(JobsError::Invalid(
                "URL and body model names must match".into(),
            ));
        }
        schedule.validate()?;
        let model = model.to_owned();
        let schedule = schedule.clone();
        self.write(move |tx| {
            let previous = find_model(tx, &model)?;
            if previous.schedule.currency != schedule.currency {
                ensure_model_idle(tx, &model)?;
            }
            write_model(tx, &schedule, previous.source_id)?;
            let updated = find_model(tx, &model)?;
            Ok(updated)
        })
    }

    pub fn delete_model(&self, model: &str) -> Result<()> {
        let model = model.to_owned();
        self.write(move |tx| {
            ensure_model_idle(tx, &model)?;
            require_row(
                tx.execute("DELETE FROM model_pricing WHERE model = ?1", [model])?,
                "pricing model",
            )?;
            Ok(())
        })
    }

    pub(crate) fn sync_error(&self, source: &PricingSource, error: &str) -> Result<()> {
        let id = source.id;
        let url = source.input.url.clone();
        let error = error.to_owned();
        self.write(move |tx| {
            tx.execute(
                "UPDATE pricing_sources SET last_error = ?2, last_checked_at = ?3,
                updated_at = ?3 WHERE id = ?1 AND url = ?4",
                params![id, error, now(), url],
            )?;
            Ok(())
        })
    }

    pub(crate) fn record_check(
        &self,
        source: &PricingSource,
        after: Vec<ModelPriceSchedule>,
    ) -> Result<MaintenanceEvent> {
        let source = source.clone();
        self.write(move |tx| {
            let current = find_source(tx, source.id)?;
            if current.input.url != source.input.url {
                return Err(JobsError::Conflict(
                    "pricing source URL changed during sync".into(),
                ));
            }
            let before = source_schedules(tx, source.id)?;
            let diffs = diff_schedules(&before, &after);
            let verified = diffs.is_empty();
            supersede_pending(tx, source.id, "new pricing check completed")?;
            let checked_at = now();
            tx.execute(
                "UPDATE pricing_sources SET last_checked_at = ?2, updated_at = ?2, last_error = NULL,
                 last_verified_at = CASE WHEN ?3 THEN ?2 ELSE last_verified_at END WHERE id = ?1",
                params![source.id, checked_at, verified],
            )?;
            let (event_type, status, title, summary) = if verified {
                (
                    "pricing_check",
                    "verified",
                    "Pricing verified",
                    "Published pricing matches active schedules",
                )
            } else {
                (
                    "pricing_change",
                    "pending",
                    "Pricing change",
                    "Published pricing differs from active schedules",
                )
            };
            tx.execute("INSERT INTO maintenance_events(event_type, status, title, summary, source_id,
                payload_json, created_at, updated_at, resolved_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?7,CASE WHEN ?8 THEN ?7 END)",
                params![event_type, status, title, summary, source.id,
                    serde_json::to_string(&EventPayload { before, after, diffs, storage: None })?, checked_at, verified])?;
            let event = find_event(tx, tx.last_insert_rowid())?;
            Ok(event)
        })
    }

    pub fn upsert_storage_alert(
        &self,
        event_type: &str,
        title: &str,
        summary: &str,
        payload_json: &str,
    ) -> Result<()> {
        if event_type.trim().is_empty() {
            return Err(JobsError::Invalid("storage alert type is required".into()));
        }
        serde_json::from_str::<serde_json::Value>(payload_json)?;
        let [event_type, title, summary, payload_json] =
            [event_type, title, summary, payload_json].map(str::to_owned);
        self.write(move |tx| {
            tx.execute(
                "INSERT INTO maintenance_events(event_type, status, title, summary, payload_json,
                    created_at, updated_at, is_storage_alert)
                 VALUES (?1, 'pending', ?2, ?3, ?4, ?5, ?5, 1)
                 ON CONFLICT(event_type) WHERE is_storage_alert = 1 AND status = 'pending'
                 DO UPDATE SET title = excluded.title, summary = excluded.summary,
                    payload_json = excluded.payload_json, updated_at = excluded.updated_at",
                params![event_type, title, summary, payload_json, now()],
            )?;
            Ok(())
        })
    }

    pub fn resolve_storage_alert(&self, event_type: &str, resolution_note: &str) -> Result<()> {
        let event_type = event_type.to_owned();
        let resolution_note = resolution_note.to_owned();
        self.write(move |tx| {
            tx.execute(
                "UPDATE maintenance_events SET status = 'resolved', resolution_note = ?2,
                    resolved_at = ?3, updated_at = ?3
                 WHERE event_type = ?1 AND is_storage_alert = 1 AND status = 'pending'",
                params![event_type, resolution_note, now()],
            )?;
            Ok(())
        })
    }

    pub fn active_storage_alerts(&self) -> Result<Vec<MaintenanceEvent>> {
        many(
            &self.read(),
            "SELECT * FROM maintenance_events WHERE is_storage_alert = 1 AND status = 'pending'
             ORDER BY updated_at DESC, id DESC",
            [],
            event_row,
        )
    }

    pub fn list_events(
        &self,
        status: Option<&str>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<MaintenanceEvent>> {
        if status.is_some_and(|value| {
            ![
                "pending",
                "verified",
                "approved",
                "rejected",
                "superseded",
                "resolved",
            ]
            .contains(&value)
        }) {
            return Err(JobsError::Invalid(
                "invalid maintenance event status".into(),
            ));
        }
        many(
            &self.read(),
            "SELECT * FROM maintenance_events WHERE (?1 IS NULL OR status = ?1)
            ORDER BY id DESC LIMIT ?2 OFFSET ?3",
            params![status, limit.min(1000), offset],
            event_row,
        )
    }

    pub fn pending_count(&self) -> Result<u64> {
        Ok(self.read().query_row(
            "SELECT count(*) FROM maintenance_events WHERE status = 'pending'",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn approve_event(&self, id: i64) -> Result<MaintenanceEvent> {
        self.resolve_event(id, true)
    }

    pub fn reject_event(&self, id: i64) -> Result<MaintenanceEvent> {
        self.resolve_event(id, false)
    }

    fn resolve_event(&self, id: i64, approve: bool) -> Result<MaintenanceEvent> {
        self.write(move |tx| {
            let event = find_event(tx, id)?;
            if event.status != "pending" {
                return Err(JobsError::Conflict(
                    "maintenance event is already resolved".into(),
                ));
            }
            if event.payload.storage.is_some() {
                return Err(JobsError::Conflict(
                    "storage alerts resolve automatically".into(),
                ));
            }
            if approve {
                apply_event(tx, &event)?;
            }
            tx.execute(
                "UPDATE maintenance_events SET status = ?2, resolved_at = ?3, updated_at = ?3
                 WHERE id = ?1",
                params![id, if approve { "approved" } else { "rejected" }, now()],
            )?;
            let event = find_event(tx, id)?;
            Ok(event)
        })
    }
}

fn path_text(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| JobsError::Invalid("path must be UTF-8".into()))
}

fn require_row(changed: usize, resource: &'static str) -> Result<()> {
    if changed == 0 {
        Err(JobsError::NotFound(resource))
    } else {
        Ok(())
    }
}

fn validate_url(url: &str) -> Result<()> {
    let parsed = url.parse::<ureq::http::Uri>();
    if !parsed.is_ok_and(|uri| {
        matches!(uri.scheme_str(), Some("http" | "https"))
            && uri.host().is_some_and(|host| !host.is_empty())
            && uri
                .authority()
                .is_some_and(|authority| !authority.as_str().contains('@'))
    }) {
        return Err(JobsError::Invalid(
            "expected an HTTP or HTTPS URL without embedded credentials".into(),
        ));
    }
    Ok(())
}

fn validate_source(input: &PricingSourceInput) -> Result<()> {
    if input.name.trim().is_empty()
        || input.sync_interval_secs == 0
        || input.sync_interval_secs > i64::MAX as u64
    {
        return Err(JobsError::Invalid(
            "source name and a positive sync interval are required".into(),
        ));
    }
    validate_url(&input.url)
}

fn insert_source(db: &Connection, input: &PricingSourceInput) -> Result<i64> {
    db.execute("INSERT INTO pricing_sources(name, url, auto_sync_enabled, sync_interval_secs, created_at, updated_at)
        VALUES (?1,?2,?3,?4,?5,?5)",
        params![input.name, input.url, input.auto_sync_enabled, input.sync_interval_secs, now()])?;
    Ok(db.last_insert_rowid())
}

fn write_model(
    db: &Connection,
    schedule: &ModelPriceSchedule,
    source_id: Option<i64>,
) -> Result<()> {
    db.execute("INSERT INTO model_pricing(model, source_id, currency, timezone_offset_minutes, tiers_json, updated_at)
        VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(model) DO UPDATE SET
        source_id = excluded.source_id, currency = excluded.currency, timezone_offset_minutes = excluded.timezone_offset_minutes,
        tiers_json = excluded.tiers_json, updated_at = excluded.updated_at",
        params![schedule.model, source_id, schedule.currency, schedule.timezone_offset_minutes,
            serde_json::to_string(schedule)?, now()])?;
    Ok(())
}

fn model_exists(db: &Connection, model: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS (SELECT 1 FROM model_pricing WHERE model = ?1)",
        [model],
        |row| row.get(0),
    )?)
}

fn ensure_model_idle(db: &Connection, model: &str) -> Result<()> {
    if db.query_row("SELECT EXISTS(SELECT 1 FROM jobs WHERE pricing_model = ?1 AND status IN ('queued','running'))",
        [model], |row| row.get(0))? {
        return Err(JobsError::Conflict(format!("pricing model {model} is in use by a queued or running job")));
    }
    Ok(())
}

fn source_schedules(db: &Connection, id: i64) -> Result<Vec<ModelPriceSchedule>> {
    many(
        db,
        "SELECT tiers_json FROM model_pricing WHERE source_id = ?1 ORDER BY model",
        [id],
        |row| json_field(row, "tiers_json"),
    )
}

fn supersede_pending(tx: &Transaction<'_>, source_id: i64, note: &str) -> Result<()> {
    tx.execute("UPDATE maintenance_events SET status = 'superseded', resolved_at = ?2, updated_at = ?2, resolution_note = ?3
        WHERE source_id = ?1 AND status = 'pending'", params![source_id, now(), note])?;
    Ok(())
}

fn apply_event(tx: &Transaction<'_>, event: &MaintenanceEvent) -> Result<()> {
    let source_id = event
        .source_id
        .ok_or(JobsError::NotFound("pricing source"))?;
    let current = source_schedules(tx, source_id)?;
    if !diff_schedules(&event.payload.before, &current).is_empty() {
        return Err(JobsError::Conflict(
            "active pricing changed since this check; sync again".into(),
        ));
    }
    for before in &current {
        if !event
            .payload
            .after
            .iter()
            .any(|after| after.model == before.model)
        {
            ensure_model_idle(tx, &before.model)?;
            tx.execute(
                "DELETE FROM model_pricing WHERE model = ?1",
                [&before.model],
            )?;
        }
    }
    for after in &event.payload.after {
        if !event
            .payload
            .diffs
            .iter()
            .any(|diff| diff.model == after.model)
        {
            continue;
        }
        let currency: Option<String> = tx
            .query_row(
                "SELECT currency FROM model_pricing WHERE model = ?1",
                [&after.model],
                |row| row.get(0),
            )
            .optional()?;
        if currency.is_some_and(|currency| currency != after.currency) {
            ensure_model_idle(tx, &after.model)?;
        }
        write_model(tx, after, Some(source_id))?;
    }
    Ok(())
}

fn fill_gate_totals(db: &Connection, job: &mut Job) -> Result<()> {
    let (rejected_syntax, hash_dup, gate1_failed, gate2_dup): (u64, u64, u64, u64) = db.query_row(
        "SELECT COALESCE(SUM(rejected_syntax), 0),
                COALESCE(SUM(hash_dup), 0),
                COALESCE(SUM(gate1_failed), 0),
                COALESCE(SUM(gate2_dup), 0)
         FROM mining_round_metrics WHERE job_id = ?1",
        [job.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    job.total_rejected_syntax = rejected_syntax;
    job.total_hash_dup = hash_dup;
    job.total_gate1_failed = gate1_failed;
    job.total_gate2_dup = gate2_dup;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_storage::PathSource;
    use rusqlite::MAIN_DB;

    #[test]
    fn separates_read_only_connections_from_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let config = SqliteConfig {
            busy_timeout_ms: 2345,
            cache_size_kb: 678,
        };
        let store = Store::open_with_config(&layout, &config, false).unwrap();

        let readers: Vec<_> = (0..READ_CONNECTIONS).map(|_| store.read()).collect();
        for reader in &readers {
            assert!(reader.is_readonly(MAIN_DB).unwrap());
            assert_eq!(
                reader
                    .pragma_query_value(None, "query_only", |row| row.get::<_, i64>(0))
                    .unwrap(),
                1
            );
            assert_eq!(
                reader
                    .pragma_query_value(None, "cache_size", |row| row.get::<_, i64>(0))
                    .unwrap(),
                -678
            );
        }
        let caller = thread::current().id();
        store
            .write(move |tx| {
                assert_ne!(thread::current().id(), caller);
                assert!(!tx.is_readonly(MAIN_DB)?);
                assert!(!tx.is_autocommit());
                assert_eq!(
                    tx.pragma_query_value(None, "busy_timeout", |row| row.get::<_, u64>(0))?,
                    2345
                );
                Ok(())
            })
            .unwrap();
        drop(readers);
        assert_eq!(store.readers.lock().unwrap().len(), READ_CONNECTIONS);
    }
}
