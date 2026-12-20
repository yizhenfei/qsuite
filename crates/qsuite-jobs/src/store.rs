mod background;
use crate::{JobsError, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use qsuite_pricing::{
    ModelPriceSchedule, PricingDiffItem, default_deepseek_schedules, default_kimi_schedules,
    diff_schedules,
};
use qsuite_storage::{
    StorageError, StorageLayout, StorageSettings,
    sqlite::{self, Migration, SqliteConfig, SqlitePool},
};
use rusqlite::{
    Connection, OptionalExtension, Params, Row, Transaction, TransactionBehavior, params,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, Serializer, de::DeserializeOwned, ser::SerializeStruct};
use std::{
    fs,
    io::ErrorKind,
    ops::Deref,
    path::{Path, PathBuf},
};

const NAMESPACE: &str = "jobs";
pub const JOBS_MIGRATIONS: &[Migration] = &[
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 1,
        name: "init_jobs",
        sql: include_str!("schema.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 2,
        name: "storage_alerts",
        sql: include_str!("storage_alerts.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 3,
        name: "llm_providers_and_models",
        sql: include_str!("llm_providers_and_models.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 4,
        name: "seed_kimi_provider",
        sql: include_str!("seed_kimi_provider.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 5,
        name: "rename_gate_metric_columns",
        sql: include_str!("rename_gate_metric_columns.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 6,
        name: "clean_llm_display_names",
        sql: include_str!("clean_llm_display_names.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 7,
        name: "max_total_output_tokens",
        sql: include_str!("max_total_output_tokens.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 8,
        name: "job_reasoning_effort",
        sql: include_str!("job_reasoning_effort.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 9,
        name: "seed_codex_provider",
        sql: include_str!("seed_codex_provider.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 10,
        name: "llm_defaults",
        sql: include_str!("llm_defaults.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 11,
        name: "job_study_binding",
        sql: include_str!("job_study_binding.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 12,
        name: "background_tasks",
        sql: include_str!("background_tasks.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 13,
        name: "job_fitness",
        sql: include_str!("job_fitness.sql"),
    },
 Migration {disable_foreign_keys:false,namespace:NAMESPACE,version:14,name:"provider_permits",sql:"ALTER TABLE llm_providers ADD COLUMN max_concurrent_requests INTEGER NOT NULL DEFAULT 4 CHECK(max_concurrent_requests BETWEEN 1 AND 4294967295);
UPDATE llm_providers SET max_concurrent_requests=1 WHERE protocol='codex_cli';"},
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 15,
        name: "inline_job_config_and_maintenance_state",
        sql: "ALTER TABLE jobs ADD COLUMN config_toml TEXT NOT NULL DEFAULT '';",
    },
];
const READ_CONNECTIONS: usize = 4;

#[derive(Clone)]
pub struct Store {
    pub(crate) permits: crate::ProviderPermitPool,
    pool: SqlitePool,
}

pub(crate) struct TerminalTaskLog {
    pub id: i64,
    pub finished_at: Option<String>,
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

pub(crate) fn default_window_secs() -> u64 {
    3600
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CostPolicy {
    #[serde(default, with = "rust_decimal::serde::str_option")]
    pub max_cost_per_factor: Option<Decimal>,
    #[serde(default = "default_window_secs")]
    pub window_secs: u64,
    #[serde(default, with = "rust_decimal::serde::str_option")]
    pub max_total_cost: Option<Decimal>,
    #[serde(default)]
    pub max_total_output_tokens: Option<u64>,
}

#[derive(Deserialize)]
pub struct SubmitMiningJobRequest {
    #[serde(default)]
    pub study_id: Option<i64>,
    pub model_id: i64,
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
    pub study_id: Option<i64>,
    pub model_id: i64,
    pub pricing_model: String,
    pub reasoning_effort: Option<String>,
    pub id: i64,
    pub kind: String,
    pub status: JobStatus,
    pub title: String,
    pub stop_reason: Option<String>,
    #[serde(skip_serializing)]
    pub config_toml: String,
    #[serde(flatten)]
    pub cost_policy: CostPolicy,
    pub currency: String,
    pub total_rounds: u64,
    pub total_generated: u64,
    pub total_accepted: u64,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub fitness_cost: Option<Decimal>,
    pub total_rejected_syntax: u64,
    pub total_hash_dup: u64,
    pub total_quality_failed: u64,
    pub total_too_correlated: u64,
    #[serde(with = "rust_decimal::serde::str")]
    pub total_cost: Decimal,
    pub total_output_tokens: u64,
    pub active_secs: u64,
    pub waves_completed: u64,
    pub consecutive_failures: u64,
    pub current_run_id: Option<i64>,
    pub current_pid: Option<u32>,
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
    pub quality_failed: u64,
    pub too_correlated: u64,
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
    pub provider_id: String,
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub auto_sync_enabled: bool,
    #[serde(default = "default_interval")]
    pub sync_interval_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct LlmProviderRecord {
    #[serde(flatten)]
    pub input: LlmProviderInput,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmProviderInput {
    #[serde(default)]
    pub max_concurrent_requests: Option<u32>,
    #[serde(default)]
    pub sort_order: i32,
    pub id: String,
    pub name: String,
    pub protocol: String,
    pub endpoint: String,
}

impl Deref for LlmProviderRecord {
    type Target = LlmProviderInput;
    fn deref(&self) -> &Self::Target {
        &self.input
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LlmModelRecord {
    pub id: i64,
    #[serde(flatten)]
    pub input: LlmModelInput,
    pub updated_at: String,
}

impl Deref for LlmModelRecord {
    type Target = LlmModelInput;
    fn deref(&self) -> &Self::Target {
        &self.input
    }
}

fn enabled() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LlmModelInput {
    #[serde(default)]
    pub sort_order: i32,
    pub default_reasoning_effort: Option<String>,
    pub default_temperature: Option<f64>,
    pub default_max_tokens: Option<u32>,
    pub default_batch_size: Option<u32>,
    pub timeout_secs: Option<u32>,
    pub max_retries: Option<u32>,
    pub provider_id: String,
    pub api_model: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default = "enabled")]
    pub supports_temperature: bool,
    #[serde(default = "enabled")]
    pub supports_json_object: bool,
    #[serde(default)]
    pub reasoning_efforts: Vec<String>,
    pub pricing_source_id: Option<i64>,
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
    let total_cost = decimal_field(row, "total_cost")?;
    let fitness_cost = row
        .get::<_, Option<f64>>("total_fitness")?
        .and_then(|sum| Decimal::try_from(sum).ok())
        .filter(|sum| *sum > Decimal::ZERO)
        .and_then(|sum| total_cost.checked_div(sum));
    Ok(Job {
        study_id: row.get("study_id")?,
        id: row.get("task_id")?,
        kind: row.get("kind")?,
        status,
        title: row.get("title")?,
        stop_reason: row.get("stop_reason")?,
        config_toml: row.get("config_toml")?,
        model_id: row.get::<_, Option<i64>>("model_id")?.unwrap_or_default(),
        pricing_model: row.get("pricing_model")?,
        reasoning_effort: row.get("reasoning_effort")?,
        cost_policy: CostPolicy {
            max_cost_per_factor: row
                .get::<_, Option<String>>("max_cost_per_factor")?
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(Decimal::from_str_exact)
                .transpose()
                .map_err(decode_error)?,
            max_total_output_tokens: row.get("max_total_output_tokens")?,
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
        total_quality_failed: 0,
        total_too_correlated: 0,
        total_cost,
        fitness_cost,
        total_output_tokens: row.get("total_output_tokens")?,
        active_secs: row.get("active_secs")?,
        active_ms,
        waves_completed: row.get("waves_completed")?,
        consecutive_failures: row.get("consecutive_failures")?,
        current_run_id: row.get("current_run_id")?,
        current_pid: row.get("current_pid")?,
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
        quality_failed: row.get("quality_failed")?,
        too_correlated: row.get("too_correlated")?,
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
            provider_id: row.get("provider_id")?,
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

fn provider_row(row: &Row<'_>) -> rusqlite::Result<LlmProviderRecord> {
    Ok(LlmProviderRecord {
        input: LlmProviderInput {
            max_concurrent_requests: Some(row.get("max_concurrent_requests")?),
            sort_order: row.get("sort_order")?,
            id: row.get("id")?,
            name: row.get("name")?,
            protocol: row.get("protocol")?,
            endpoint: row.get("endpoint")?,
        },
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn model_row(row: &Row<'_>) -> rusqlite::Result<LlmModelRecord> {
    Ok(LlmModelRecord {
        id: row.get("id")?,
        input: LlmModelInput {
            sort_order: row.get("sort_order")?,
            default_reasoning_effort: row.get("default_reasoning_effort")?,
            default_temperature: row.get("default_temperature")?,
            default_max_tokens: row.get("default_max_tokens")?,
            default_batch_size: row.get("default_batch_size")?,
            timeout_secs: row.get("timeout_secs")?,
            max_retries: row.get("max_retries")?,
            provider_id: row.get("provider_id")?,
            api_model: row.get("api_model")?,
            display_name: row.get("display_name")?,
            supports_temperature: row.get("supports_temperature")?,
            supports_json_object: row.get("supports_json_object")?,
            reasoning_efforts: json_field(row, "reasoning_efforts_json")?,
            pricing_source_id: row.get("pricing_source_id")?,
            schedule: json_field(row, "tiers_json")?,
        },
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
    db.query_row("SELECT * FROM jobs WHERE task_id = ?1", [id], job_row)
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

fn find_provider(db: &Connection, id: &str) -> Result<LlmProviderRecord> {
    db.query_row(
        "SELECT * FROM llm_providers WHERE id=?1",
        [id],
        provider_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("LLM provider"))
}

fn find_model(db: &Connection, id: i64) -> Result<LlmModelRecord> {
    db.query_row("SELECT * FROM llm_models WHERE id=?1", [id], model_row)
        .optional()?
        .ok_or(JobsError::NotFound("LLM model"))
}

fn parser_id(db: &Connection) -> Result<Option<i64>> {
    Ok(db
        .query_row(
            "SELECT value_json FROM settings WHERE key='pricing_parser_model_id'",
            [],
            |row| json_field(row, "value_json"),
        )
        .optional()?)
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

fn copy_task_logs(layout: &StorageLayout, id: i64, source: &Path) -> Result<()> {
    let source = match source.canonicalize() {
        Ok(path) if path.starts_with(layout.home_dir.canonicalize()?) => path,
        Ok(_) => return Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let dest = layout.task_log_dir(id);
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        if !entry.file_type()?.is_file() || !name.to_string_lossy().starts_with("run.log") {
            continue;
        }
        let target = dest.join(name);
        if target.try_exists()? {
            continue;
        }
        qsuite_storage::fs::ensure_dir(&dest, 0o750)?;
        if fs::hard_link(entry.path(), &target).is_err() {
            qsuite_storage::fs::atomic_write_file(&target, |out| {
                let mut input = fs::File::open(entry.path())?;
                std::io::copy(&mut input, out)?;
                out.set_modified(input.metadata()?.modified()?)
            })?;
        }
    }
    Ok(())
}

fn migrate_job_files(tx: &Transaction<'_>, layout: Option<&StorageLayout>) -> Result<()> {
    let pk = if tx
        .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name='task_id'")?
        .exists([])?
    {
        "task_id"
    } else {
        "id"
    };
    let jobs = tx
        .prepare(&format!(
            "SELECT {pk}, config_toml_path, log_path, current_run_id FROM jobs ORDER BY {pk}"
        ))?
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, config, log, run) in jobs {
        let legacy = layout.map(|l| l.home_dir.join("jobs").join(id.to_string()));
        let mut snapshot = legacy
            .iter()
            .map(|dir| dir.join("config.toml"))
            .chain(std::iter::once(PathBuf::from(&config)).filter(|p| !p.as_os_str().is_empty()))
            .filter(|p| p.is_file())
            .find_map(|p| fs::read_to_string(p).ok());
        if snapshot.is_none()
            && let Some(run) = run
        {
            snapshot = tx
                .query_row(
                    "SELECT config_toml FROM mining_runs WHERE id=?1",
                    [run],
                    |r| r.get(0),
                )
                .optional()?;
        }
        if snapshot.is_none() && !config.is_empty() {
            return Err(JobsError::Invalid(format!(
                "cannot read configuration for job {id}: {config}"
            )));
        }
        tx.execute(
            &format!("UPDATE jobs SET config_toml=?1 WHERE {pk}=?2"),
            params![snapshot.unwrap_or_default(), id],
        )?;
        if let (Some(l), Some(dir)) = (layout, legacy) {
            copy_task_logs(l, id, &dir)?;
            if let Some(parent) = Path::new(&log).parent()
                && parent != dir
            {
                copy_task_logs(l, id, parent)?;
            }
        }
    }
    if let Some(l) = layout {
        let tasks = l.home_dir.join("artifacts/backtests/tasks");
        if tasks.try_exists()? {
            for entry in fs::read_dir(tasks)? {
                let entry = entry?;
                if entry.file_type()?.is_dir()
                    && let Ok(id) = entry.file_name().to_string_lossy().parse()
                {
                    copy_task_logs(l, id, &entry.path())?;
                }
            }
        }
        for (file, key) in [
            (".storage-maintenance.json", "storage_maintenance_state"),
            (".last-backup-at.json", "storage_last_backup_at"),
        ] {
            let path = l.db_dir().join(file);
            if path.try_exists()? {
                let bytes = fs::read(path)?;
                if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                    tx.execute("INSERT INTO settings(key,value_json,updated_at) VALUES (?1,?2,?3) ON CONFLICT(key) DO NOTHING",params![key,value.to_string(),now()])?;
                }
            }
        }
    }
    tx.execute_batch(
        "ALTER TABLE jobs DROP COLUMN config_toml_path; ALTER TABLE jobs DROP COLUMN log_path;",
    )?;
    Ok(())
}

fn initialize(
    db: &mut Connection,
    layout: Option<&StorageLayout>,
    seed_defaults: bool,
) -> Result<()> {
    qsuite_factor_store::migrate_factor_namespace_with_paths(
        db,
        layout
            .map(|l| l.home_dir.join("artifacts/models"))
            .as_deref(),
        layout.map(StorageLayout::blobs_dir).as_deref(),
    )
    .map_err(|error| JobsError::Invalid(error.to_string()))?;
    sqlite::migrate(db, "backtest", qsuite_backtest_store::BACKTEST_MIGRATIONS)?;
    sqlite::migrate_with(db, NAMESPACE, JOBS_MIGRATIONS, |tx, migration| {
        if migration.version == 1 && seed_defaults {
            seed_pricing(tx)?;
        }
        if migration.version == 4 && seed_defaults {
            seed_kimi_defaults(tx)?;
        }
        if migration.version == 9 && seed_defaults {
            seed_codex_defaults(tx)?;
        }
        if migration.version == 15 {
            migrate_job_files(tx, layout)?;
        }
        Ok::<_, JobsError>(())
    })?;
    qsuite_storage::tasks::migrate_task_schema(db)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(include_str!("task_runtime.sql"))?;
    if !tx
        .prepare(
            "SELECT 1 FROM pragma_table_info('mining_requests') WHERE name='reconcile_status'",
        )?
        .exists([])?
    {
        tx.execute_batch(
            "ALTER TABLE mining_requests ADD COLUMN reconcile_status TEXT NOT NULL DEFAULT 'pending' CHECK (reconcile_status IN ('pending','confirmed','discarded'));
             ALTER TABLE mining_requests ADD COLUMN updated_at TEXT NOT NULL DEFAULT '';
             UPDATE mining_requests SET reconcile_status='confirmed' WHERE response_json IS NOT NULL AND reconcile_status='pending';",
        )?;
    }
    let rate = effective_usd_to_cny(&tx);
    let cny_jobs = tx
        .prepare(
            "SELECT j.task_id, j.total_cost, j.currency
             FROM jobs j
             JOIN task_stats s ON s.task_id = j.task_id
             WHERE upper(j.currency) <> 'USD' AND j.total_cost <> '0' AND s.llm_cost_usd = '0'",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (task_id, total_cost, currency) in cny_jobs {
        if let Ok(amount) = Decimal::from_str_exact(total_cost.trim()) {
            let usd = cost_to_usd(amount, &currency, rate);
            tx.execute(
                "UPDATE task_stats SET llm_cost_usd = ?2 WHERE task_id = ?1",
                params![task_id, usd.to_string()],
            )?;
        }
    }
    tx.execute(
        "UPDATE task_checkpoints SET cursor_json=json_set(cursor_json,'$.source_sha256',
            (SELECT s.source_sha256 FROM backtest_tasks b JOIN strategy_builds s ON s.id=b.strategy_build_id WHERE b.task_id=task_checkpoints.task_id))
         WHERE snapshot_ref IS NOT NULL
           AND task_id IN (SELECT task_id FROM tasks WHERE kind='backtest')
           AND (snapshot_ref LIKE 'artifacts/strategies/%'
                OR ((snapshot_ref LIKE '%/%' OR snapshot_ref LIKE '%\\%')
                    AND (lower(snapshot_ref) LIKE '%.so'
                         OR lower(snapshot_ref) LIKE '%.dylib'
                         OR lower(snapshot_ref) LIKE '%.dll')))
           AND json_valid(cursor_json)
           AND json_type(cursor_json,'$.source_sha256') IS NULL",
        [],
    )?;
    tx.execute(
        "UPDATE task_checkpoints SET snapshot_ref = NULL
         WHERE snapshot_ref IS NOT NULL
           AND task_id IN (SELECT task_id FROM tasks WHERE kind = 'backtest')
           AND (snapshot_ref LIKE 'artifacts/strategies/%'
                OR ((snapshot_ref LIKE '%/%' OR snapshot_ref LIKE '%\\%')
                    AND (lower(snapshot_ref) LIKE '%.so'
                         OR lower(snapshot_ref) LIKE '%.dylib'
                         OR lower(snapshot_ref) LIKE '%.dll')))",
        [],
    )?;
    tx.commit()?;
    db.execute(
        "INSERT INTO settings(key,value_json,updated_at) VALUES ('mining_defaults',?1,?2)
         ON CONFLICT(key) DO NOTHING",
        params![
            serde_json::to_string(&crate::MiningDefaults::factory()?)?,
            now()
        ],
    )?;
    Ok(())
}

fn seed_pricing(tx: &Transaction<'_>) -> Result<()> {
    tx.execute("INSERT INTO pricing_sources(name,url,auto_sync_enabled,sync_interval_secs,created_at,updated_at)
        VALUES ('DeepSeek Official','https://api-docs.deepseek.com/zh-cn/quick_start/pricing',1,?1,?2,?2)",
            params![default_interval(), now()],
    )?;
    let id = tx.last_insert_rowid();
    for schedule in default_deepseek_schedules() {
        tx.execute("INSERT INTO model_pricing(model,source_id,currency,timezone_offset_minutes,tiers_json,updated_at)
            VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                schedule.model, id, schedule.currency, schedule.timezone_offset_minutes,
                serde_json::to_string(&schedule)?, now(),
            ],
        )?;
    }
    Ok(())
}

fn seed_codex_defaults(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO llm_providers(id, name, protocol, endpoint, created_at, updated_at)
         VALUES ('codex', 'OpenAI Codex', 'codex_cli', 'codex', ?1, ?1)",
        [now()],
    )?;
    Ok(())
}

fn seed_kimi_defaults(tx: &Transaction<'_>) -> Result<()> {
    let timestamp = now();
    tx.execute(
        "INSERT OR IGNORE INTO llm_providers(id, name, protocol, endpoint, created_at, updated_at)
         VALUES ('kimi', 'Kimi 官方', 'openai_compat', 'https://api.moonshot.cn/v1', ?1, ?1)",
        params![timestamp],
    )?;
    for schedule in default_kimi_schedules() {
        let display_name = match schedule.model.as_str() {
            "kimi-k3.1-pro" => "Kimi K3.1 Pro",
            "kimi-k3.1-pro-highspeed" => "Kimi K3.1 Pro Highspeed",
            other => other,
        };
        tx.execute(
            "INSERT OR IGNORE INTO llm_models(
                provider_id, api_model, display_name,
                supports_temperature, supports_json_object, reasoning_efforts_json,
                currency, timezone_offset_minutes, tiers_json, pricing_source_id, updated_at
             ) VALUES ('kimi', ?1, ?2, 0, 1, '[\"low\",\"high\",\"max\"]', ?3, ?4, ?5, NULL, ?6)",
            params![
                schedule.model,
                display_name,
                schedule.currency,
                schedule.timezone_offset_minutes,
                serde_json::to_string(&schedule)?,
                timestamp,
            ],
        )?;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatusFilter {
    Queued,
    Running,
    Completed,
    Failed,
    Cancelled,
    Ended,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobSortField {
    #[default]
    Id,
    UnitCost,
    FitnessCost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobSortOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoscalerSettingsOverride {
    #[serde(default, alias = "expected_state_version")]
    pub state_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scale_up_debounce_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_backlog_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check_interval_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub boot_timeout_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub boot_estimate_secs: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_instances: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_shutdown_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_pay_as_you_go_fallback: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SiteSettingsOverride {
    #[serde(default)]
    pub state_version: i64,
    pub local_enabled: Option<bool>,
    pub compute_threads: Option<usize>,
    pub memory_limit_mb: Option<u64>,
    pub field_cache_mb: Option<u64>,
    pub dedup_panel_cache_mb: Option<u64>,
    pub idle_timeout_secs: Option<u64>,
    #[serde(default)]
    pub max_active_tasks: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_jobs: Option<usize>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub usd_to_cny: Option<Decimal>,
}

pub(crate) fn cost_to_usd(amount: Decimal, currency: &str, usd_to_cny: Decimal) -> Decimal {
    if currency.eq_ignore_ascii_case("USD") || amount.is_zero() {
        return amount;
    }
    if currency.eq_ignore_ascii_case("CNY") && usd_to_cny > Decimal::ZERO {
        let rounded = (amount / usd_to_cny)
            .round_dp_with_strategy(8, rust_decimal::RoundingStrategy::MidpointNearestEven)
            .normalize();
        return if rounded.is_zero() && amount > Decimal::ZERO {
            Decimal::new(1, 8)
        } else {
            rounded
        };
    }
    amount
}

fn effective_usd_to_cny(tx: &Transaction<'_>) -> Decimal {
    tx.query_row(
        "SELECT value_json FROM settings WHERE key = 'site_settings'",
        [],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .ok()
    .flatten()
    .and_then(|raw| serde_json::from_str::<SiteSettingsOverride>(&raw).ok())
    .and_then(|s| s.usd_to_cny)
    .filter(|&r| r > Decimal::ZERO)
    .unwrap_or(crate::config::DEFAULT_USD_TO_CNY)
}

fn job_cost_cny(job: &Job, sort: JobSortField, usd_to_cny: Decimal) -> Option<Decimal> {
    let multiplier = if job.currency.eq_ignore_ascii_case("USD") {
        usd_to_cny
    } else {
        Decimal::ONE
    };
    match sort {
        JobSortField::UnitCost => job
            .total_cost
            .checked_mul(multiplier)?
            .checked_div(Decimal::from(job.total_accepted)),
        JobSortField::FitnessCost => job.fitness_cost?.checked_mul(multiplier),
        JobSortField::Id => None,
    }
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
        let pool = SqlitePool::open_with_init(&path, config, READ_CONNECTIONS, |db| {
            initialize(db, Some(layout), seed_defaults)
        })
        .map_err(|error| match error {
            JobsError::Storage(error) => connection_error(error),
            other => other,
        })?;
        let _ = fs::remove_dir_all(layout.home_dir.join("jobs"));
        let _ = fs::remove_dir_all(layout.home_dir.join("artifacts"));
        let _ = fs::remove_file(layout.db_dir().join(".storage-maintenance.json"));
        let _ = fs::remove_file(layout.db_dir().join(".last-backup-at.json"));
        let _ = fs::remove_file(layout.home_dir.join(".local-qworker.toml"));
        let store = Self {
            pool,
            permits: Default::default(),
        };
        for provider in store.list_providers()? {
            store
                .permits
                .resize(&provider.id, provider.max_concurrent_requests.unwrap())?;
        }
        Ok(store)
    }

    pub(crate) fn scoped(&self, id: i64, epoch: i64) -> Self {
        Self {
            pool: self.pool.for_task(id, epoch),
            permits: self.permits.clone(),
        }
    }
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub(crate) fn jobs_missing_effort(&self) -> Result<Vec<(i64, String)>> {
        many(
            &self.pool.read(),
            "SELECT task_id, config_toml FROM jobs WHERE reasoning_effort IS NULL AND config_toml != ''",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
    }

    pub(crate) fn backfill_efforts(&self, efforts: Vec<(i64, String)>) -> Result<()> {
        if efforts.is_empty() {
            return Ok(());
        }
        self.pool.write_tx(move |tx| {
            let mut update = tx.prepare(
                "UPDATE jobs SET reasoning_effort = ?1 WHERE task_id = ?2 AND reasoning_effort IS NULL",
            )?;
            for (id, effort) in efforts {
                update.execute(params![effort, id])?;
            }
            Ok(())
        })
    }

    pub(crate) fn submit(
        &self,
        req: &SubmitMiningJobRequest,
        snapshot: &str,
        reasoning_effort: Option<&str>,
    ) -> Result<Job> {
        let title = req.title.clone();
        let policy = req.cost_policy.clone();
        let study_id = req.study_id;
        let model_id = req.model_id;
        let snapshot = snapshot.to_owned();
        let reasoning_effort = reasoning_effort
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        self.pool.with_writer(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let model = find_model(&tx, model_id)?;
            use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
            let task_id = TaskStore::create_task_in(
                &tx, TaskKind::Mining,title.as_deref().unwrap_or(&model.display_name),study_id, TaskPriority::Normal, None, &now(),
            )?;
            tx.execute(
                "INSERT INTO jobs(task_id,title, pricing_model, currency, max_cost_per_factor, window_secs,
                                  max_total_cost, max_total_output_tokens, created_at, updated_at, model_id, reasoning_effort, study_id, config_toml)
                 VALUES (?12,?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?9, ?10, ?11, ?13)",
                params![
                    title.as_deref().unwrap_or(&model.display_name),
                    model.display_name,
                    model.schedule.currency,
                    policy.max_cost_per_factor.map_or_else(String::new, |v| v.to_string()),
                    policy.window_secs,
                    policy.max_total_cost.map(|cost| cost.to_string()),
                    policy.max_total_output_tokens,
                    now(),
                    model_id,
                    reasoning_effort, study_id, task_id, snapshot,
                ],
            )?;
            let job = find_job(&tx, task_id)?;
            tx.commit()?;
            Ok(job)
        })
    }

    pub fn list_jobs(
        &self,
        status: Option<JobStatus>,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Job>> {
        let filter = status.map(|status| match status {
            JobStatus::Queued => JobStatusFilter::Queued,
            JobStatus::Running => JobStatusFilter::Running,
            JobStatus::Completed => JobStatusFilter::Completed,
            JobStatus::Failed => JobStatusFilter::Failed,
            JobStatus::Cancelled => JobStatusFilter::Cancelled,
        });
        self.list_jobs_filtered(
            filter,
            JobSortField::Id,
            None,
            crate::config::DEFAULT_USD_TO_CNY,
            limit,
            offset,
        )
    }

    pub fn list_jobs_filtered(
        &self,
        status: Option<JobStatusFilter>,
        sort: JobSortField,
        order: Option<JobSortOrder>,
        usd_to_cny: Decimal,
        limit: u32,
        offset: u64,
    ) -> Result<Vec<Job>> {
        self.list_jobs_in_study(None, status, sort, order, usd_to_cny, (limit, offset))
    }

    pub fn list_jobs_in_study(
        &self,
        study_id: Option<i64>,
        status: Option<JobStatusFilter>,
        sort: JobSortField,
        order: Option<JobSortOrder>,
        usd_to_cny: Decimal,
        (limit, offset): (u32, u64),
    ) -> Result<Vec<Job>> {
        let reader = self.pool.read();
        let db = reader.unchecked_transaction()?;
        let limit = limit.min(1000);
        let where_clause = match status {
            None => "1 = 1",
            Some(JobStatusFilter::Ended) => "status IN ('completed', 'failed', 'cancelled')",
            Some(_) => "status = ?1",
        };
        let single_status = match status {
            Some(JobStatusFilter::Queued) => Some(JobStatus::Queued.as_str()),
            Some(JobStatusFilter::Running) => Some(JobStatus::Running.as_str()),
            Some(JobStatusFilter::Completed) => Some(JobStatus::Completed.as_str()),
            Some(JobStatusFilter::Failed) => Some(JobStatus::Failed.as_str()),
            Some(JobStatusFilter::Cancelled) => Some(JobStatus::Cancelled.as_str()),
            None | Some(JobStatusFilter::Ended) => None,
        };
        let mut jobs = match sort {
            JobSortField::Id => {
                let dir = match order.unwrap_or(JobSortOrder::Desc) {
                    JobSortOrder::Asc => "ASC",
                    JobSortOrder::Desc => "DESC",
                };
                many(
                    &db,
                    &format!(
                        "SELECT * FROM jobs WHERE {where_clause} AND (?2 IS NULL OR study_id=?2) ORDER BY task_id {dir} LIMIT ?3 OFFSET ?4"
                    ),
                    params![single_status, study_id, limit, offset],
                    job_row,
                )?
            }
            JobSortField::UnitCost | JobSortField::FitnessCost => {
                let mut all = many(
                    &db,
                    &format!(
                        "SELECT * FROM jobs WHERE {where_clause} AND (?2 IS NULL OR study_id=?2) ORDER BY task_id DESC"
                    ),
                    params![single_status, study_id],
                    job_row,
                )?;
                let dir = order.unwrap_or(JobSortOrder::Asc);
                all.sort_by(|a, b| {
                    let ca = job_cost_cny(a, sort, usd_to_cny);
                    let cb = job_cost_cny(b, sort, usd_to_cny);
                    match (ca, cb) {
                        (Some(x), Some(y)) => match dir {
                            JobSortOrder::Asc => x.cmp(&y),
                            JobSortOrder::Desc => y.cmp(&x),
                        },
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (None, None) => std::cmp::Ordering::Equal,
                    }
                    .then_with(|| b.id.cmp(&a.id))
                });
                let start = usize::try_from(offset).unwrap_or(usize::MAX).min(all.len());
                let end = start.saturating_add(limit as usize).min(all.len());
                all.drain(start..end).collect()
            }
        };
        for job in &mut jobs {
            job.window = window_snapshot(&db, job)?;
            fill_gate_totals(&db, job)?;
        }
        Ok(jobs)
    }

    pub fn get_job(&self, id: i64) -> Result<Job> {
        let reader = self.pool.read();
        let db = reader.unchecked_transaction()?;
        let mut job = find_job(&db, id)?;
        job.window = window_snapshot(&db, &job)?;
        fill_gate_totals(&db, &mut job)?;
        Ok(job)
    }

    pub fn job_counts(&self) -> Result<std::collections::BTreeMap<JobStatus, u64>> {
        self.job_counts_in_study(None)
    }

    pub fn job_counts_in_study(
        &self,
        study_id: Option<i64>,
    ) -> Result<std::collections::BTreeMap<JobStatus, u64>> {
        let reader = self.pool.read();
        let db = reader.unchecked_transaction()?;
        JobStatus::ALL
            .into_iter()
            .map(|status| {
                let count = db.query_row(
                    "SELECT count(*) FROM jobs WHERE status = ?1 AND (?2 IS NULL OR study_id=?2)",
                    params![status.as_str(), study_id],
                    |row| row.get(0),
                )?;
                Ok((status, count))
            })
            .collect()
    }

    pub(crate) fn cancel_study_jobs(&self, study_id: i64) -> Result<Vec<Job>> {
        self.pool
            .write_tx(|tx| Self::cancel_study_jobs_in(tx, study_id))
    }

    pub(crate) fn cancel_study_jobs_in(tx: &Transaction<'_>, study_id: i64) -> Result<Vec<Job>> {
        let jobs = many(
            tx,
            "UPDATE jobs SET stop_reason='user_stopped', updated_at=?2,
                finished_at=CASE WHEN status='queued' THEN ?2 ELSE finished_at END,
                status=CASE WHEN status='queued' THEN 'cancelled' ELSE status END
                WHERE study_id=?1 AND status IN ('queued','running') RETURNING *",
            params![study_id, now()],
            job_row,
        )?;
        tx.execute("UPDATE tasks SET status='cancelling',state_version=state_version+1,updated_at=?,wait_reason=NULL,wait_started_at=NULL WHERE study_id=? AND kind='mining' AND status='running'",params![now(),study_id])?;
        Ok(jobs)
    }

    pub(crate) fn request_retry(&self, id: i64) -> Result<Job> {
        self.pool.write_tx(move |tx| {
            let job = find_job(tx, id)?;
            if job.status != JobStatus::Running
                || job.stop_reason.is_some()
                || job.consecutive_failures == 0
                || job.current_pid.is_some()
            {
                return Err(JobsError::Conflict("job is not waiting to retry".into()));
            }
            tx.execute(
                "UPDATE jobs SET consecutive_failures = 0, error_message = NULL,
                updated_at = ?2 WHERE task_id = ?1",
                params![id, now()],
            )?;
            find_job(tx, id)
        })
    }

    pub(crate) fn update_cost_policy(&self, id: i64, policy: CostPolicy) -> Result<Job> {
        self.pool.write_tx(move |tx| {
            let job = find_job(tx, id)?;
            if !matches!(job.status, JobStatus::Queued | JobStatus::Running)
                || job.stop_reason.is_some()
            {
                return Err(JobsError::Conflict(
                    "only active jobs can update cost policy".into(),
                ));
            }
            tx.execute(
                "UPDATE jobs SET max_cost_per_factor = ?2, window_secs = ?3,
                max_total_cost = ?4, max_total_output_tokens = ?5, updated_at = ?6 WHERE task_id = ?1",
                params![
                    id,
                    policy
                        .max_cost_per_factor
                        .map_or_else(String::new, |v| v.to_string()),
                    i64::try_from(policy.window_secs).expect("validated window_secs"),
                    policy.max_total_cost.map(|value| value.to_string()),
                    policy.max_total_output_tokens,
                    now()
                ],
            )?;
            let mut updated = find_job(tx, id)?;
            updated.window = window_snapshot(tx, &updated)?;
            fill_gate_totals(tx, &mut updated)?;
            Ok(updated)
        })
    }

    pub(crate) fn set_pid(&self, id: i64, pid: Option<u32>) -> Result<()> {
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE jobs SET current_pid = ?2, updated_at = ?3 WHERE task_id = ?1",
                params![id, pid, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn set_run(&self, id: i64, run_id: i64) -> Result<()> {
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE jobs SET current_run_id = ?2, updated_at = ?3 WHERE task_id = ?1",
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
        self.pool.write_tx(move |tx| {
            let mut job=find_job(tx,round.job_id)?;
            let model = find_model(tx, job.model_id)?;
            price(&model.schedule, &mut round)?;
            let inserted = tx.execute(
                "INSERT INTO mining_round_metrics(job_id, wave_no, run_id, round_no, recorded_at,
                    generated, accepted, quality_failed, too_correlated, hash_dup, rejected_syntax, input_cache_hit_tokens,
                    input_cache_miss_tokens, output_tokens, pricing_tier, round_cost, currency, active_ms, timing_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)
                 ON CONFLICT(job_id, wave_no, run_id, round_no) DO NOTHING",
                params![round.job_id, round.wave_no, round.run_id, round.round_no, round.recorded_at, round.generated,
                    round.accepted, round.quality_failed, round.too_correlated, round.hash_dup, round.rejected_syntax,
                    round.input_cache_hit_tokens, round.input_cache_miss_tokens, round.output_tokens, round.pricing_tier,
                    round.round_cost.to_string(), round.currency, round.active_ms, round.timing.to_string()],
            )?;
            if inserted == 0 {
                return Ok(job.stop_reason);
            }
            job.total_cost = checked_add(job.total_cost, round.round_cost)?;
            job.total_output_tokens = job.total_output_tokens.saturating_add(round.output_tokens);
            job.active_ms = round.active_ms;
            job.window = window_snapshot(tx, &job)?;
            let policy = &job.cost_policy;
            if job.stop_reason.is_none() {
                if policy
                    .max_total_cost
                    .is_some_and(|max| job.total_cost >= max)
                {
                    job.stop_reason = Some("total_cost_exceeded".into());
                } else if policy
                    .max_total_output_tokens
                    .is_some_and(|max| job.total_output_tokens >= max)
                {
                    job.stop_reason = Some("total_output_tokens_exceeded".into());
                } else if let Some(max_cost_per_factor) = policy.max_cost_per_factor
                    && job.active_ms / 1000 >= policy.window_secs
                    && (job.window.window_accepted == 0
                        || max_cost_per_factor
                            .checked_mul(Decimal::from(job.window.window_accepted))
                            .is_some_and(|max_window_cost| job.window.window_cost > max_window_cost))
                {
                    job.stop_reason = Some("marginal_cost_exceeded".into());
                }
            }
            tx.execute(
                "UPDATE jobs SET current_run_id = ?2, total_rounds = total_rounds + 1,
                 total_generated = total_generated + ?3, total_accepted = total_accepted + ?4,
                 total_cost = ?5, total_output_tokens = ?6, active_ms = ?7, stop_reason = ?8,
                 total_fitness = total_fitness + CASE WHEN ?4 = 0 THEN 0 ELSE (
                     SELECT CASE WHEN COUNT(fitness) = ?4 THEN SUM(fitness) END
                     FROM accepted_attempt_fitness
                     WHERE run_id = ?2 AND round_no = ?10 AND study_id = jobs.study_id
                 ) END,
                 error_message = NULL, updated_at = ?9 WHERE task_id = ?1",
                params![
                    job.id,
                    round.run_id,
                    round.generated,
                    round.accepted,
                    job.total_cost.to_string(),
                    job.total_output_tokens,
                    job.active_ms,
                    job.stop_reason,
                    now(),
                    round.round_no
                ],
            )?;
            let cost_usd = cost_to_usd(job.total_cost, &job.currency, effective_usd_to_cny(tx));
            tx.execute(
                "UPDATE task_stats SET llm_cost_usd = ?2, updated_at = ?3 WHERE task_id = ?1",
                params![job.id, cost_usd.to_string(), &round.recorded_at],
            )?;

            Ok(job.stop_reason)
        })
    }

    pub(crate) fn finish_child(&self, id: i64, active_ms: u64) -> Result<()> {
        self.pool.write_tx_finalizing(move |tx| {
            tx.execute(
                "UPDATE jobs SET current_pid = NULL, active_ms = max(active_ms, ?2),
                updated_at = ?3 WHERE task_id = ?1",
                params![id, active_ms, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn complete_wave(&self, id: i64) -> Result<()> {
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE jobs SET waves_completed = waves_completed + 1, current_run_id = NULL,
                consecutive_failures = 0, error_message = NULL, updated_at = ?2 WHERE task_id = ?1",
                params![id, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn record_failure(&self, id: i64, message: &str) -> Result<u64> {
        let message = message.to_owned();
        self.pool.write_tx(move |tx| {
            Ok(tx.query_row(
                "UPDATE jobs SET consecutive_failures = consecutive_failures + 1,
                error_message = ?2, updated_at = ?3 WHERE task_id = ?1 RETURNING consecutive_failures",
                params![id, message, now()],
                |row| row.get(0),
            )?)
        })
    }

    pub(crate) fn stop_job(&self, id: i64, error: Option<&str>) -> Result<()> {
        let error = error.map(str::to_owned);
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE jobs SET
                status = CASE WHEN stop_reason = 'user_stopped' THEN 'cancelled'
                    WHEN stop_reason IS NOT NULL AND ?2 IS NULL THEN 'completed' ELSE 'failed' END,
                current_pid = NULL, error_message = ?2, finished_at = ?3, updated_at = ?3
                WHERE task_id = ?1 AND status = 'running'",
                params![id, error, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn execution_state(&self, id: i64) -> Result<Job> {
        find_job(&self.pool.read(), id)
    }

    pub(crate) fn terminal_task_logs_in(db: &Connection) -> Result<Vec<TerminalTaskLog>> {
        many(
            db,
            "SELECT task_id, finished_at FROM tasks
             WHERE status IN ('completed', 'failed', 'cancelled') ORDER BY task_id",
            [],
            |row| {
                Ok(TerminalTaskLog {
                    id: row.get(0)?,
                    finished_at: row.get(1)?,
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
        let reader = self.pool.read();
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
        let reader = self.pool.read();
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
        find_source(&self.pool.read(), id)
    }

    pub fn list_sources(&self) -> Result<Vec<PricingSource>> {
        many(
            &self.pool.read(),
            "SELECT * FROM pricing_sources ORDER BY id",
            [],
            source_row,
        )
    }

    pub fn create_source(&self, input: &PricingSourceInput) -> Result<PricingSource> {
        validate_source(input)?;
        let input = input.clone();
        self.pool
            .write_tx(move |tx| find_source(tx, insert_source(tx, &input)?))
    }

    pub fn update_source(&self, id: i64, input: &PricingSourceInput) -> Result<PricingSource> {
        validate_source(input)?;
        let input = input.clone();
        self.pool.write_tx(move |tx| {
            let previous = find_source(tx, id)?;
            find_provider(tx, &input.provider_id)?;
            if previous.input.provider_id != input.provider_id && tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM llm_models WHERE pricing_source_id=?1)",
                    [id], |row| row.get::<_,bool>(0),
                )? {
                return Err(JobsError::Invalid("detach models before changing the source provider".into()));
            }
            tx.execute(
                "UPDATE pricing_sources SET name = ?2, url = ?3, auto_sync_enabled = ?4,
                sync_interval_secs = ?5, updated_at = ?6,provider_id=?7,
                last_checked_at = CASE WHEN url = ?3 AND provider_id=?7 THEN last_checked_at END,
                last_verified_at = CASE WHEN url = ?3 AND provider_id=?7 THEN last_verified_at END,
                last_error = CASE WHEN url = ?3 AND provider_id=?7 THEN last_error END WHERE id = ?1",
                params![
                    id,
                    input.name,
                    input.url,
                    input.auto_sync_enabled,
                    input.sync_interval_secs,
                    now(),
                    input.provider_id
                ],
            )?;
            if previous.input.url != input.url || previous.input.provider_id != input.provider_id {
                supersede_pending(tx, id, "pricing source URL or provider changed")?;
            }
            let source = find_source(tx, id)?;
            Ok(source)
        })
    }

    pub fn delete_source(&self, id: i64) -> Result<()> {
        self.pool.write_tx(move |tx| {
            supersede_pending(tx, id, "pricing source deleted")?;
            require_row(
                tx.execute("DELETE FROM pricing_sources WHERE id = ?1", [id])?,
                "pricing source",
            )?;
            Ok(())
        })
    }

    pub fn get_provider(&self, id: &str) -> Result<LlmProviderRecord> {
        find_provider(&self.pool.read(), id)
    }

    pub fn list_providers(&self) -> Result<Vec<LlmProviderRecord>> {
        many(
            &self.pool.read(),
            "SELECT * FROM llm_providers ORDER BY sort_order,name COLLATE NOCASE,id",
            [],
            provider_row,
        )
    }

    pub fn create_provider(&self, input: &LlmProviderInput) -> Result<LlmProviderRecord> {
        validate_provider(input)?;
        let input = input.clone();
        let provider=self.pool.write_tx::<_,JobsError>(move |tx| {
            if tx.execute(
                "INSERT INTO llm_providers(id,name,protocol,endpoint,created_at,updated_at,sort_order,max_concurrent_requests) VALUES (?1,?2,?3,?4,?5,?5,?6,coalesce(?7,CASE WHEN ?3='codex_cli' THEN 1 ELSE 4 END)) ON CONFLICT(id) DO NOTHING",
                params![input.id, input.name, input.protocol, input.endpoint, now(), input.sort_order,input.max_concurrent_requests],
            )? == 0
            {
                return Err(JobsError::Conflict("LLM provider already exists".into()));
            }
            find_provider(tx, &input.id)
        })?;
        self.permits
            .resize(&provider.id, provider.max_concurrent_requests.unwrap())?;
        Ok(provider)
    }

    pub fn update_provider(&self, id: &str, input: &LlmProviderInput) -> Result<LlmProviderRecord> {
        validate_provider(input)?;
        if id != input.id {
            return Err(JobsError::Invalid("provider id must match URL".into()));
        }
        let input = input.clone();
        let provider=self.pool.write_tx::<_,JobsError>(move |tx| {
            tx.execute(
                "UPDATE llm_providers SET name=?2, protocol=?3, endpoint=?4, updated_at=?5, sort_order=?6,max_concurrent_requests=coalesce(?7,max_concurrent_requests)
                 WHERE id=?1",
                params![input.id, input.name, input.protocol, input.endpoint, now(), input.sort_order,input.max_concurrent_requests],
            )?;
            find_provider(tx, &input.id)
        })?;
        self.permits
            .resize(&provider.id, provider.max_concurrent_requests.unwrap())?;
        Ok(provider)
    }

    pub fn delete_provider(&self, id: &str) -> Result<()> {
        let id = id.to_owned();
        self.pool.write_tx(move |tx| {
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_models WHERE provider_id=?1
                    UNION ALL SELECT 1 FROM pricing_sources WHERE provider_id=?1)",
                [&id],
                |row| row.get::<_, bool>(0),
            )? {
                return Err(JobsError::Invalid(
                    "remove associated models and pricing sources before deleting the provider"
                        .into(),
                ));
            }
            require_row(
                tx.execute("DELETE FROM llm_providers WHERE id=?1", [id])?,
                "LLM provider",
            )
        })
    }

    pub fn get_model(&self, id: i64) -> Result<LlmModelRecord> {
        find_model(&self.pool.read(), id)
    }

    pub fn list_models(&self) -> Result<Vec<LlmModelRecord>> {
        many(
            &self.pool.read(),
            "SELECT m.* FROM llm_models m JOIN llm_providers p ON p.id=m.provider_id
             ORDER BY p.sort_order,p.name COLLATE NOCASE,p.id,m.sort_order,m.display_name COLLATE NOCASE,m.id",
            [],
            model_row,
        )
    }

    pub(crate) fn model_hints(&self, provider_id: &str) -> Result<Vec<String>> {
        many(
            &self.pool.read(),
            "SELECT api_model, display_name FROM llm_models WHERE provider_id=?1 ORDER BY api_model",
            [provider_id],
            |row| {
                Ok(format!(
                    "{} ({})",
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?
                ))
            },
        )
    }

    pub fn create_model(&self, input: &LlmModelInput) -> Result<LlmModelRecord> {
        let input = input.clone();
        self.pool.write_tx(move |tx| write_model(tx, None, input))
    }

    pub fn update_model(&self, id: i64, input: &LlmModelInput) -> Result<LlmModelRecord> {
        let input = input.clone();
        self.pool
            .write_tx(move |tx| write_model(tx, Some(id), input))
    }

    pub fn delete_model(&self, id: i64) -> Result<()> {
        self.pool.write_tx(move |tx| remove_model(tx, id))
    }

    pub fn get_pricing_parser_model_id(&self) -> Result<Option<i64>> {
        parser_id(&self.pool.read())
    }

    pub fn set_pricing_parser_model_id(&self, id: Option<i64>) -> Result<()> {
        self.pool.write_tx(move |tx| {
            if let Some(id) = id {
                find_model(tx, id)?;
                tx.execute(
                    "INSERT INTO settings(key,value_json,updated_at)
                    VALUES ('pricing_parser_model_id',?1,?2)
                    ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                    params![id.to_string(), now()],
                )?;
            } else {
                tx.execute("DELETE FROM settings WHERE key='pricing_parser_model_id'",[])?;
            }
            Ok(())
        })
    }

    pub fn mining_defaults(&self) -> Result<crate::MiningDefaults> {
        Ok(self.pool.read().query_row(
            "SELECT value_json FROM settings WHERE key='mining_defaults'",
            [],
            |row| json_field(row, "value_json"),
        )?)
    }

    pub fn set_mining_defaults(
        &self,
        input: crate::MiningDefaults,
    ) -> Result<crate::MiningDefaults> {
        let value = input.normalized()?;
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE settings SET value_json=?1, updated_at=?2 WHERE key='mining_defaults'",
                params![serde_json::to_string(&value)?, now()],
            )?;
            Ok(value)
        })
    }

    pub fn maintenance_timestamps(&self) -> Result<crate::maintenance::MaintenanceTimestamps> {
        Ok(crate::maintenance::MaintenanceTimestamps {
            last_backup_at: self.get_settings("storage_last_backup_at")?,
            last_quick_check_at: self.get_maintenance_state()?.last_quick_check_at,
        })
    }

    pub(crate) fn get_maintenance_state(&self) -> Result<crate::maintenance::MaintenanceState> {
        self.get_settings("storage_maintenance_state")
    }

    pub(crate) fn set_maintenance_state(
        &self,
        state: &crate::maintenance::MaintenanceState,
    ) -> Result<()> {
        self.set_settings("storage_maintenance_state", state)
    }

    pub fn set_last_backup_at(&self, at: DateTime<Utc>) -> Result<()> {
        self.pool.write_tx(move |tx| {
            let last: Option<DateTime<Utc>> = tx
                .query_row(
                    "SELECT value_json FROM settings WHERE key='storage_last_backup_at'",
                    [],
                    |row| json_field(row, "value_json"),
                )
                .optional()?;
            if last.is_none_or(|last| at > last) {
                Self::set_settings_in(tx, "storage_last_backup_at", &serde_json::to_string(&at)?)?;
            }
            Ok(())
        })
    }

    pub fn get_site_settings(&self) -> Result<SiteSettingsOverride> {
        self.get_settings("site_settings")
    }

    pub fn set_site_settings(&self, value: &SiteSettingsOverride) -> Result<()> {
        self.set_settings("site_settings", value)
    }

    pub fn get_autoscaler_settings(&self) -> Result<AutoscalerSettingsOverride> {
        self.get_settings("autoscaler_settings")
    }

    pub(crate) fn autoscaler_release_pending(&self) -> Result<bool> {
        self.get_settings("autoscaler_release_pending")
    }

    pub(crate) fn release_receipt(&self, op_id: &str) -> Result<Option<crate::ReleaseSummary>> {
        self.get_settings(&format!("autoscaler_release/{op_id}"))
    }

    pub(crate) fn save_release_in(
        tx: &rusqlite::Transaction<'_>,
        summary: &crate::ReleaseSummary,
    ) -> Result<()> {
        let inserted = tx.execute(
            "INSERT INTO settings(key,value_json,updated_at)
             SELECT ?1,?2,?3 WHERE NOT EXISTS(SELECT 1 FROM cloud_instance_ops WHERE op_id=?4)
             ON CONFLICT(key) DO NOTHING",
            params![
                format!("autoscaler_release/{}", summary.op_id),
                serde_json::to_string(summary)?,
                now(),
                summary.op_id,
            ],
        )?;
        if inserted == 0 {
            return Err(JobsError::Conflict("op_id already used".into()));
        }
        Ok(())
    }

    pub(crate) fn save_autoscaler_change(
        &self,
        value: &AutoscalerSettingsOverride,
        release: Option<&crate::ReleaseSummary>,
        configured: bool,
    ) -> Result<()> {
        let raw = serde_json::to_string(value)?;
        self.pool.write_tx(|tx| {
            Self::set_settings_in(tx, "autoscaler_settings", &raw)?;
            if let Some(summary) = release {
                Self::save_release_in(tx, summary)?;
            }
            if release.is_some() && configured {
                Self::set_settings_in(tx, "autoscaler_release_pending", "true")?;
            }
            Ok(())
        })
    }
    pub fn set_autoscaler_settings(&self, value: &AutoscalerSettingsOverride) -> Result<()> {
        self.set_settings("autoscaler_settings", value)
    }

    fn get_settings<T: DeserializeOwned + Default>(&self, key: &str) -> Result<T> {
        Ok(self
            .pool
            .read()
            .query_row(
                "SELECT value_json FROM settings WHERE key=?1",
                [key],
                |row| json_field(row, "value_json"),
            )
            .optional()?
            .unwrap_or_default())
    }

    fn set_settings(&self, key: &'static str, value: &impl Serialize) -> Result<()> {
        let raw = serde_json::to_string(value)?;
        self.pool
            .write_tx(move |tx| Self::set_settings_in(tx, key, &raw))
    }
    fn set_settings_in(tx: &rusqlite::Transaction<'_>, key: &str, raw: &str) -> Result<()> {
        tx.execute(
                "INSERT INTO settings(key,value_json,updated_at)
                VALUES (?1,?2,?3)
                ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",
                params![key, raw, now()],
            )?;
        Ok(())
    }

    pub(crate) fn sync_error(&self, source: &PricingSource, error: &str) -> Result<()> {
        let id = source.id;
        let url = source.input.url.clone();
        let provider_id = source.input.provider_id.clone();
        let error = error.to_owned();
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE pricing_sources SET last_error = ?2, last_checked_at = ?3,
                updated_at = ?3 WHERE id = ?1 AND url = ?4 AND provider_id=?5",
                params![id, error, now(), url, provider_id],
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
        self.pool.write_tx(move |tx| {
            let current = find_source(tx, source.id)?;
            if current.input.url != source.input.url || current.input.provider_id != source.input.provider_id {
                return Err(JobsError::Conflict(
                    "pricing source URL or provider changed during sync".into(),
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
        self.pool.write_tx(move |tx| {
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
        self.pool.write_tx(move |tx| {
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
            &self.pool.read(),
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
            &self.pool.read(),
            "SELECT * FROM maintenance_events WHERE (?1 IS NULL OR status = ?1)
            ORDER BY id DESC LIMIT ?2 OFFSET ?3",
            params![status, limit.min(1000), offset],
            event_row,
        )
    }

    pub fn pending_count(&self) -> Result<u64> {
        Ok(self.pool.read().query_row(
            "SELECT count(*) FROM maintenance_events WHERE status = 'pending'",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn pending_pricing_change_count(&self) -> Result<u64> {
        Ok(self.pool.read().query_row(
            "SELECT count(*) FROM maintenance_events WHERE status = 'pending' AND event_type = 'pricing_change'",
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
        self.pool.write_tx(move |tx| {
            let event = find_event(tx, id)?;
            if event.status != "pending" {
                return Err(JobsError::Conflict(
                    "maintenance event is already resolved".into(),
                ));
            }
            let (status, note) = if event.payload.storage.is_some() {
                if !approve {
                    return Err(JobsError::Conflict(
                        "storage alerts cannot be rejected".into(),
                    ));
                }
                ("resolved", Some("Manually acknowledged"))
            } else if approve {
                apply_event(tx, &event)?;
                ("approved", None)
            } else {
                ("rejected", None)
            };
            tx.execute(
                "UPDATE maintenance_events SET status = ?2, resolved_at = ?3, updated_at = ?3,
                    resolution_note = coalesce(?4, resolution_note)
                 WHERE id = ?1",
                params![id, status, now(), note],
            )?;
            find_event(tx, id)
        })
    }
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
    find_provider(db, &input.provider_id)?;
    db.execute(
        "INSERT INTO pricing_sources(name, url, auto_sync_enabled, sync_interval_secs,
            created_at, updated_at, provider_id)
        VALUES (?1,?2,?3,?4,?5,?5,?6)",
        params![
            input.name,
            input.url,
            input.auto_sync_enabled,
            input.sync_interval_secs,
            now(),
            input.provider_id
        ],
    )?;
    Ok(db.last_insert_rowid())
}

fn validate_provider(input: &LlmProviderInput) -> Result<()> {
    if input.max_concurrent_requests == Some(0) {
        return Err(JobsError::Invalid(
            "max_concurrent_requests must be positive".into(),
        ));
    }
    if input.id.is_empty()
        || !input.id.bytes().enumerate().all(|(i, b)| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || (i > 0 && matches!(b, b'-' | b'_'))
        })
    {
        return Err(JobsError::Invalid("invalid provider id".into()));
    }
    if input.name.trim().is_empty() {
        return Err(JobsError::Invalid("provider name required".into()));
    }
    match input.protocol.as_str() {
        "openai_compat" => validate_url(&input.endpoint),
        "codex_cli"
            if input.endpoint.trim().is_empty() || input.endpoint.contains(['\0', '\n', '\r']) =>
        {
            Err(JobsError::Invalid("invalid Codex CLI endpoint".into()))
        }
        "codex_cli" => Ok(()),
        _ => Err(JobsError::Invalid(
            "supported provider protocol required (openai_compat or codex_cli)".into(),
        )),
    }
}

fn write_model(
    db: &Connection,
    id: Option<i64>,
    mut input: LlmModelInput,
) -> Result<LlmModelRecord> {
    find_provider(db, &input.provider_id)?;
    if let Some(source) = input.pricing_source_id
        && find_source(db, source)?.input.provider_id != input.provider_id
    {
        return Err(JobsError::Invalid(
            "pricing source belongs to another provider".into(),
        ));
    }
    input.api_model = input.api_model.trim().to_owned();
    if input.api_model.is_empty() {
        return Err(JobsError::Invalid("api_model is required".into()));
    }
    if input.display_name.trim().is_empty() {
        input.display_name.clone_from(&input.api_model);
    }
    let mut efforts = Vec::new();
    for effort in input.reasoning_efforts {
        let effort = effort.trim().to_owned();
        if effort.is_empty() {
            return Err(JobsError::Invalid("empty reasoning effort".into()));
        }
        if !efforts.contains(&effort) {
            efforts.push(effort);
        }
    }
    if input
        .default_reasoning_effort
        .as_ref()
        .is_some_and(|effort| !efforts.contains(effort))
    {
        return Err(JobsError::Invalid(
            "unsupported default_reasoning_effort".into(),
        ));
    }
    if input
        .default_temperature
        .is_some_and(|value| !input.supports_temperature || !(0.0..=2.0).contains(&value))
    {
        return Err(JobsError::Invalid("unsupported default_temperature".into()));
    }
    if input.default_max_tokens == Some(0)
        || input
            .default_batch_size
            .is_some_and(|size| !(1..=128).contains(&size))
        || input.timeout_secs == Some(0)
    {
        return Err(JobsError::Invalid(
            "default_max_tokens and timeout_secs must be positive, default_batch_size must be 1..=128".into(),
        ));
    }
    let schedule = &mut input.schedule;
    schedule.model.clone_from(&input.api_model);
    schedule.validate()?;
    if let Some(id) = id {
        let old = find_model(db, id)?;
        if old.schedule.currency != schedule.currency
            || old.provider_id != input.provider_id
            || old.api_model != input.api_model
        {
            ensure_model_idle(db, id)?;
        }
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM llm_models
                       WHERE provider_id=?1 AND api_model=?2 AND id IS NOT ?3)",
        params![input.provider_id, input.api_model, id],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(JobsError::Conflict(
            "model already exists for this provider".into(),
        ));
    }
    let id = db.query_row(
        "INSERT INTO llm_models(id,provider_id,api_model,display_name,supports_temperature,supports_json_object,
        reasoning_efforts_json,currency,timezone_offset_minutes,tiers_json,pricing_source_id,updated_at,
        sort_order,default_reasoning_effort,default_temperature,default_max_tokens,default_batch_size,timeout_secs,max_retries)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)
        ON CONFLICT(id) DO UPDATE SET
        sort_order=excluded.sort_order,
        default_reasoning_effort=excluded.default_reasoning_effort,
        default_temperature=excluded.default_temperature,
        default_max_tokens=excluded.default_max_tokens,
        default_batch_size=excluded.default_batch_size,
        timeout_secs=excluded.timeout_secs,
        max_retries=excluded.max_retries,
        provider_id=excluded.provider_id, api_model=excluded.api_model, display_name=excluded.display_name,
        supports_temperature=excluded.supports_temperature,supports_json_object=excluded.supports_json_object,
        reasoning_efforts_json=excluded.reasoning_efforts_json, currency=excluded.currency,
        timezone_offset_minutes=excluded.timezone_offset_minutes,
        tiers_json=excluded.tiers_json,pricing_source_id=excluded.pricing_source_id,updated_at=excluded.updated_at
        RETURNING id",
        params![
            id, input.provider_id, input.api_model, input.display_name, input.supports_temperature,
            input.supports_json_object, serde_json::to_string(&efforts)?, schedule.currency,
            schedule.timezone_offset_minutes, serde_json::to_string(schedule)?, input.pricing_source_id, now(),
            input.sort_order, input.default_reasoning_effort, input.default_temperature, input.default_max_tokens, input.default_batch_size, input.timeout_secs, input.max_retries,
        ],
        |row| row.get(0),
    )?;
    find_model(db, id)
}

fn remove_model(db: &Connection, id: i64) -> Result<()> {
    if parser_id(db)? == Some(id)
        || db.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE model_id=?1)",
            [id],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Err(JobsError::Conflict(
            "model is referenced by jobs or the pricing parser".into(),
        ));
    }
    require_row(
        db.execute("DELETE FROM llm_models WHERE id=?1", [id])?,
        "LLM model",
    )
}

fn ensure_model_idle(db: &Connection, model: i64) -> Result<()> {
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE model_id = ?1 AND status IN ('queued','running'))",
        [model],
        |row| row.get(0),
    )? {
        return Err(JobsError::Conflict(format!(
            "pricing model {model} is in use by a queued or running job"
        )));
    }
    Ok(())
}

fn source_schedules(db: &Connection, id: i64) -> Result<Vec<ModelPriceSchedule>> {
    many(
        db,
        "SELECT tiers_json FROM llm_models WHERE pricing_source_id = ?1 ORDER BY api_model",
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
    let provider_id = find_source(tx, source_id)?.input.provider_id;
    let lookup = |model: &str| {
        tx.query_row(
            "SELECT * FROM llm_models WHERE provider_id=?1 AND api_model=?2",
            params![provider_id, model],
            model_row,
        )
        .optional()
    };
    for before in &current {
        if !event
            .payload
            .after
            .iter()
            .any(|after| after.model == before.model)
            && let Some(record) = lookup(&before.model)?
        {
            remove_model(tx, record.id)?;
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
        let existing = lookup(&after.model)?;
        let id = existing.as_ref().map(|record| record.id);
        let mut input = existing
            .map(|record| record.input)
            .unwrap_or_else(|| LlmModelInput {
                sort_order: 0,
                default_reasoning_effort: None,
                default_temperature: None,
                default_max_tokens: None,
                default_batch_size: None,
                timeout_secs: None,
                max_retries: None,
                provider_id: provider_id.clone(),
                api_model: after.model.clone(),
                display_name: after.model.clone(),
                supports_temperature: true,
                supports_json_object: true,
                reasoning_efforts: vec![],
                pricing_source_id: None,
                schedule: after.clone(),
            });
        input.schedule = after.clone();
        input.pricing_source_id = Some(source_id);
        write_model(tx, id, input)?;
    }
    Ok(())
}

fn fill_gate_totals(db: &Connection, job: &mut Job) -> Result<()> {
    let (rejected_syntax, hash_dup, quality_failed, too_correlated): (u64, u64, u64, u64) = db
        .query_row(
            "SELECT COALESCE(SUM(rejected_syntax), 0),
                COALESCE(SUM(hash_dup), 0),
                COALESCE(SUM(quality_failed), 0),
                COALESCE(SUM(too_correlated), 0)
         FROM mining_round_metrics WHERE job_id = ?1",
            [job.id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    job.total_rejected_syntax = rejected_syntax;
    job.total_hash_dup = hash_dup;
    job.total_quality_failed = quality_failed;
    job.total_too_correlated = too_correlated;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_storage::PathSource;
    use rusqlite::MAIN_DB;

    #[test]
    fn pool_open_preserves_configuration_and_database_errors() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        for config in [
            SqliteConfig {
                busy_timeout_ms: u64::MAX,
                ..SqliteConfig::default()
            },
            SqliteConfig {
                cache_size_kb: i64::MAX,
                ..SqliteConfig::default()
            },
        ] {
            assert!(matches!(
                Store::open_with_config(&layout, &config, false),
                Err(JobsError::Invalid(_))
            ));
        }
        fs::write(layout.db_path(), b"invalid SQLite header").unwrap();
        assert!(matches!(
            Store::open_with_config(&layout, &SqliteConfig::default(), false),
            Err(JobsError::Database(_))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn new_database_is_private() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let _store = Store::open(&layout, &StorageSettings::default(), false).unwrap();
        let permissions = fs::metadata(layout.db_path()).unwrap().permissions();
        assert_eq!(permissions.mode() & 0o777, 0o600);
    }

    #[test]
    fn separates_read_only_connections_from_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let config = SqliteConfig {
            busy_timeout_ms: 2345,
            cache_size_kb: 678,
        };
        let store = Store::open_with_config(&layout, &config, false).unwrap();

        let readers: Vec<_> = (0..READ_CONNECTIONS).map(|_| store.pool().read()).collect();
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
        store
            .pool()
            .write_tx(|tx| -> Result<()> {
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
        assert!(store.pool().read().is_readonly(MAIN_DB).unwrap());
    }
}
