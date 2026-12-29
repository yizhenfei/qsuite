mod background;
#[cfg(test)]
mod mining_stats_tests;
use crate::{JobsError, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use qsuite_pricing::{
    ModelPriceSchedule, PricingDiffItem, default_deepseek_schedules, default_kimi_schedules,
    default_volcengine_schedules, diff_schedules,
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

#[derive(Debug, Clone, Serialize)]
pub struct RunConversationRecord {
    #[serde(skip_serializing)]
    pub appended: i64,
    pub wave_no: u64,
    pub run_id: i64,
    pub model: Option<String>,
    pub status: Option<String>,
    pub started_at: Option<String>,
    pub messages: Vec<qsuite_factor_service::MiningMessageRecord>,
}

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
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 16,
        name: "converge_task_lifecycle",
        sql: "CREATE TABLE IF NOT EXISTS mining_requests(
             task_id INTEGER NOT NULL REFERENCES tasks(task_id),
             run_id INTEGER NOT NULL,
             round_no INTEGER NOT NULL,
             digest TEXT NOT NULL,
             response_json TEXT,
             reconcile_status TEXT NOT NULL DEFAULT 'pending' CHECK (reconcile_status IN ('pending','confirmed','discarded')),
             updated_at TEXT NOT NULL DEFAULT '',
             PRIMARY KEY(task_id,run_id,round_no)
         );
         DROP TRIGGER IF EXISTS mining_stats;
         CREATE TRIGGER mining_stats AFTER INSERT ON mining_round_metrics BEGIN
             UPDATE task_stats SET llm_input_tokens=llm_input_tokens+NEW.input_cache_hit_tokens+NEW.input_cache_miss_tokens,
                 llm_output_tokens=llm_output_tokens+NEW.output_tokens,updated_at=NEW.recorded_at WHERE task_id=NEW.job_id;
         END;",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 17,
        name: "task_resource_waits",
        sql: "CREATE TABLE IF NOT EXISTS task_resource_waits (
             task_id         INTEGER NOT NULL REFERENCES tasks(task_id) ON DELETE CASCADE,
             run_epoch       INTEGER NOT NULL,
             chunk_key       TEXT    NOT NULL,
             elapsed_wait_ms INTEGER NOT NULL DEFAULT 0,
             last_reason     TEXT,
             updated_at      TEXT    NOT NULL,
             PRIMARY KEY (task_id, run_epoch, chunk_key)
         );",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 18,
        name: "semantic_mining_jobs_and_defaults",
        sql: "",
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 19,
        name: "global_mining_range_jobs",
        sql: include_str!("global_mining_range_jobs.sql"),
    },
    Migration {
        disable_foreign_keys: true,
        namespace: NAMESPACE,
        version: 20,
        name: "rename_mining_range_to_arena",
        sql: "",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 21,
        name: "seed_volcengine_provider",
        sql: include_str!("seed_volcengine_provider.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 22,
        name: "targeted_llm_mining_proposals",
        sql: include_str!("targeted_llm_mining_proposals.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 23,
        name: "llm_provider_requires_approval",
        sql: "",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 24,
        name: "llm_proposal_model_params",
        sql: "",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 25,
        name: "llm_proposal_guards",
        sql: "",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 26,
        name: "llm_mining_proposals_job_id_index",
        sql: "CREATE INDEX IF NOT EXISTS idx_llm_mining_proposals_job_id ON llm_mining_proposals(job_id) WHERE job_id IS NOT NULL;",
    },
    // v16 installed this trigger before rebuilding mining_round_metrics for jobs(id).
    // Databases already using jobs(task_id) kept it. Only newly inserted rounds count.
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 27,
        name: "restore_mining_stats",
        sql: "CREATE TRIGGER IF NOT EXISTS mining_stats AFTER INSERT ON mining_round_metrics BEGIN
             UPDATE task_stats SET llm_input_tokens=llm_input_tokens+NEW.input_cache_hit_tokens+NEW.input_cache_miss_tokens,
                 llm_output_tokens=llm_output_tokens+NEW.output_tokens,updated_at=NEW.recorded_at WHERE task_id=NEW.job_id;
         END;",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 28,
        name: "llm_proposal_style_limits",
        sql: "",
    },
];

const JOB_SELECT: &str = "SELECT
    j.task_id, j.kind, j.mining_arena_id, j.model_id, j.pricing_model, j.reasoning_effort,
    j.currency, j.max_cost_per_factor, j.window_secs, j.max_total_cost,
    j.max_total_output_tokens, j.max_waves, j.config_toml, j.total_cost, j.total_rounds,
    j.total_generated, j.total_accepted, j.total_fitness, j.total_output_tokens,
    j.active_ms, j.active_secs, j.waves_completed, j.consecutive_failures, j.current_run_id,
    t.title,
    CASE t.status
        WHEN 'pausing' THEN 'running'
        WHEN 'paused' THEN 'running'
        WHEN 'cancelling' THEN 'running'
        ELSE t.status
    END AS status,
    t.stop_reason, t.wait_reason, t.error_message, t.created_at, t.started_at, t.finished_at, t.updated_at
    FROM jobs j
    INNER JOIN tasks t ON t.task_id = j.task_id";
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
    pub mining_arena_id: i64,
    pub model_id: i64,
    pub title: Option<String>,
    pub config_toml: Option<String>,
    pub config_path: Option<PathBuf>,
    #[serde(default)]
    pub extra_prompt: Option<String>,
    #[serde(flatten)]
    pub cost_policy: CostPolicy,
}

impl Store {
    #[expect(
        clippy::float_arithmetic,
        reason = "aggregating non-monetary display metrics (fitness, pass_rate, core_hours); monetary costs use Decimal"
    )]
    pub fn list_mining_arena_model_stats(
        &self,
        arena_id: i64,
    ) -> Result<Vec<MiningArenaModelStatsItem>> {
        let tx = self.pool.read();
        let has_table = |name: &str| -> Result<bool> {
            Ok(tx
                .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
                .exists([name])?)
        };
        struct Acc {
            model_id: Option<i64>,
            pricing_model: String,
            display_name: Option<String>,
            provider_name: Option<String>,
            currency: String,
            job_count: usize,
            total_rounds: u64,
            total_generated: u64,
            total_accepted: u64,
            total_cost: Decimal,
            total_fitness: f64,
            has_all_fitness: bool,
        }
        let mut groups = std::collections::BTreeMap::<(Option<i64>, String, String), Acc>::new();
        if has_table("jobs")? {
            let has_models = has_table("llm_models")? && has_table("llm_providers")?;
            let sql = if has_models {
                "SELECT j.model_id, j.pricing_model, m.display_name, p.name, j.currency,
                        j.total_rounds, j.total_generated, j.total_accepted, j.total_cost, j.total_fitness
                 FROM jobs j
                 LEFT JOIN llm_models m ON m.id = j.model_id
                 LEFT JOIN llm_providers p ON p.id = m.provider_id
                 WHERE j.mining_arena_id = ?1
                 ORDER BY j.task_id ASC"
            } else {
                "SELECT j.model_id, j.pricing_model, NULL, NULL, j.currency,
                        j.total_rounds, j.total_generated, j.total_accepted, j.total_cost, j.total_fitness
                 FROM jobs j
                 WHERE j.mining_arena_id = ?1
                 ORDER BY j.task_id ASC"
            };
            let mut stmt = tx.prepare(sql)?;
            let mut rows = stmt.query([arena_id])?;
            while let Some(r) = rows.next()? {
                let model_id: Option<i64> = r.get(0)?;
                let pricing_model: String = r.get(1)?;
                let display_name: Option<String> = r.get(2)?;
                let provider_name: Option<String> = r.get(3)?;
                let currency: String = r.get(4)?;
                let rounds: u64 = r.get::<_, i64>(5)?.max(0) as u64;
                let generated: u64 = r.get::<_, i64>(6)?.max(0) as u64;
                let accepted: u64 = r.get::<_, i64>(7)?.max(0) as u64;
                let cost_raw: String = r.get(8)?;
                let cost = Decimal::from_str_exact(cost_raw.trim()).unwrap_or(Decimal::ZERO);
                let fitness: Option<f64> = r.get(9)?;
                let entry = groups
                    .entry((model_id, pricing_model.clone(), currency.clone()))
                    .or_insert_with(|| Acc {
                        model_id,
                        pricing_model,
                        display_name,
                        provider_name,
                        currency,
                        job_count: 0,
                        total_rounds: 0,
                        total_generated: 0,
                        total_accepted: 0,
                        total_cost: Decimal::ZERO,
                        total_fitness: 0.0,
                        has_all_fitness: true,
                    });
                entry.job_count += 1;
                entry.total_rounds += rounds;
                entry.total_generated += generated;
                entry.total_accepted += accepted;
                entry.total_cost += cost;
                match fitness {
                    Some(v) if v.is_finite() => entry.total_fitness += v,
                    _ if accepted > 0 => entry.has_all_fitness = false,
                    _ => {}
                }
            }
        }
        let mut out: Vec<MiningArenaModelStatsItem> = groups
            .into_values()
            .map(|a| {
                let pass_rate = (a.total_generated > 0)
                    .then_some(a.total_accepted as f64 / a.total_generated as f64);
                let cost_per_factor = (a.total_accepted > 0).then(|| {
                    (a.total_cost / Decimal::from(a.total_accepted))
                        .round_dp(6)
                        .to_string()
                });
                let total_fitness =
                    (a.has_all_fitness && a.total_accepted > 0).then_some(a.total_fitness);
                let fitness_cost = total_fitness
                    .filter(|&f| f > 0.0)
                    .and_then(|f| Decimal::try_from(f).ok())
                    .filter(|d| !d.is_zero())
                    .map(|d| (a.total_cost / d).round_dp(6).to_string());
                MiningArenaModelStatsItem {
                    model_id: a.model_id,
                    pricing_model: a.pricing_model,
                    model_display_name: a.display_name,
                    provider_name: a.provider_name,
                    currency: a.currency,
                    job_count: a.job_count,
                    total_rounds: a.total_rounds,
                    total_generated: a.total_generated,
                    total_accepted: a.total_accepted,
                    pass_rate,
                    total_cost: a.total_cost.round_dp(6).to_string(),
                    cost_per_factor,
                    total_fitness,
                    fitness_cost,
                }
            })
            .collect();
        out.sort_by(|a, b| {
            b.total_accepted
                .cmp(&a.total_accepted)
                .then_with(|| a.pricing_model.cmp(&b.pricing_model))
        });
        if has_table("gp_mining_runs")? {
            let (gp_runs, gp_evaluated, gp_accepted): (usize, i64, i64) = tx.query_row(
                "SELECT COUNT(*), COALESCE(SUM(total_evaluated), 0), COALESCE(SUM(total_accepted), 0)
                 FROM gp_mining_runs WHERE mining_arena_id = ?1",
                [arena_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            if gp_runs > 0 {
                let core_secs: f64 = if has_table("task_stats")? {
                    tx.query_row(
                        "SELECT COALESCE(SUM(ts.total_core_secs), 0.0)
                         FROM gp_mining_runs r
                         LEFT JOIN task_stats ts ON ts.task_id = r.task_id
                         WHERE r.mining_arena_id = ?1",
                        [arena_id],
                        |r| r.get(0),
                    )?
                } else {
                    0.0
                };
                let core_hours = core_secs / 3600.0;
                let total_generated = gp_evaluated.max(0) as u64;
                let total_accepted = gp_accepted.max(0) as u64;
                let pass_rate =
                    (total_generated > 0).then_some(total_accepted as f64 / total_generated as f64);
                let cost_per_factor = (total_accepted > 0)
                    .then(|| format!("{:.4}", core_hours / total_accepted as f64));
                out.push(MiningArenaModelStatsItem {
                    model_id: None,
                    pricing_model: "gp".into(),
                    model_display_name: Some("STGP 遗传编程 (CPU)".into()),
                    provider_name: Some("gp".into()),
                    currency: "CORE_H".into(),
                    job_count: gp_runs,
                    total_rounds: 0,
                    total_generated,
                    total_accepted,
                    pass_rate,
                    total_cost: format!("{core_hours:.4}"),
                    cost_per_factor,
                    total_fitness: None,
                    fitness_cost: None,
                });
            }
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MiningArenaModelStatsItem {
    pub model_id: Option<i64>,
    pub pricing_model: String,
    pub model_display_name: Option<String>,
    pub provider_name: Option<String>,
    pub currency: String,
    pub job_count: usize,
    pub total_rounds: u64,
    pub total_generated: u64,
    pub total_accepted: u64,
    pub pass_rate: Option<f64>,
    pub total_cost: String,
    pub cost_per_factor: Option<String>,
    pub total_fitness: Option<f64>,
    pub fitness_cost: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Job {
    pub mining_arena_id: i64,
    pub model_id: i64,
    pub pricing_model: String,
    pub reasoning_effort: Option<String>,
    pub id: i64,
    pub kind: String,
    pub status: JobStatus,
    pub title: String,
    pub stop_reason: Option<String>,
    pub wait_reason: Option<String>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_waves: Option<u64>,
    pub consecutive_failures: u64,
    pub current_run_id: Option<i64>,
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
    pub requires_approval: Option<bool>,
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
        mining_arena_id: row.get("mining_arena_id")?,
        id: row.get("task_id")?,
        kind: row.get("kind")?,
        status,
        title: row.get("title")?,
        stop_reason: row.get("stop_reason")?,
        wait_reason: row.get("wait_reason")?,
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
        max_waves: row.get("max_waves")?,
        consecutive_failures: row.get("consecutive_failures")?,
        current_run_id: row.get("current_run_id")?,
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
            requires_approval: Some(row.get("requires_approval")?),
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
    db.query_row(&format!("{JOB_SELECT} WHERE j.task_id = ?1"), [id], job_row)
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

pub struct SharedInitOptions<'a> {
    pub layout: Option<&'a StorageLayout>,
    pub legacy_models_dir: Option<&'a Path>,
    pub blobs_dir: Option<&'a Path>,
    pub job_v15_configs: Option<&'a std::collections::BTreeMap<i64, String>>,
    pub seed_defaults: bool,
}

pub fn initialize_shared_database_with_options(
    db: &mut Connection,
    opts: SharedInitOptions<'_>,
) -> Result<()> {
    initialize_with_options(db, opts)
}

fn create_accepted_attempt_fitness_view_in(
    tx: &Transaction<'_>,
    uses_arenas: bool,
) -> std::result::Result<(), rusqlite::Error> {
    if uses_arenas {
        tx.execute_batch(
            "DROP VIEW IF EXISTS accepted_attempt_fitness;
             CREATE VIEW accepted_attempt_fitness AS
             SELECT a.run_id, a.round_no, r.mining_arena_id, e.fitness
             FROM mining_attempts a
             JOIN mining_runs r ON r.id = a.run_id
             JOIN mining_arena_factors af ON af.arena_id = r.mining_arena_id AND af.factor_id = a.factor_id
             JOIN factor_evals e ON e.id = af.eval_id
             WHERE a.outcome = 'accepted';",
        )
    } else {
        tx.execute_batch(
            "DROP VIEW IF EXISTS accepted_attempt_fitness;
             CREATE VIEW accepted_attempt_fitness AS
             SELECT a.run_id, a.round_no, r.mining_range_id, e.fitness
             FROM mining_attempts a
             JOIN mining_runs r ON r.id = a.run_id
             JOIN mining_range_factors rf ON rf.range_id = r.mining_range_id AND rf.factor_id = a.factor_id
             JOIN factor_evals e ON e.id = rf.eval_id
             WHERE a.outcome = 'accepted';",
        )
    }
}

pub fn apply_jobs_v19(tx: &Transaction<'_>) -> std::result::Result<(), rusqlite::Error> {
    let uses_arenas = tx
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='mining_arenas'")?
        .exists([])?;
    let has_arena_col = tx
        .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name='mining_arena_id'")?
        .exists([])?;
    let has_range_col = tx
        .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name='mining_range_id'")?
        .exists([])?;
    if has_arena_col || has_range_col {
        create_accepted_attempt_fitness_view_in(tx, uses_arenas)?;
        return Ok(());
    }
    let has_jobs_rows: bool =
        tx.query_row("SELECT EXISTS(SELECT 1 FROM jobs)", [], |r| r.get(0))?;
    let (target_table, target_col, target_index, gru_col) = if uses_arenas {
        (
            "mining_arenas",
            "mining_arena_id",
            "jobs_arena",
            "mining_arena_id",
        )
    } else {
        (
            "mining_ranges",
            "mining_range_id",
            "jobs_range",
            "mining_range_id",
        )
    };
    let has_any_target: bool = tx.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM {target_table})"),
        [],
        |r| r.get(0),
    )?;
    if has_jobs_rows && !has_any_target {
        let stamp = now();
        tx.execute(
            &format!(
                "INSERT INTO {target_table}(
                    id, market, bar_interval, fee_bps, name, description,
                    universe, benchmark, min_list_days, neutralize, exec_price,
                    start_date, end_date, status, created_at, updated_at
                ) VALUES(
                    1, 'cn_a', '1d', 0.0, 'legacy_baseline_range',
                    '系统升级自动派生的存量挖掘基线靶场',
                    'all-stock', '000300.SH', 60, 'sector', 'open',
                    '1990-01-01', '1990-01-01', 'archived', ?1, ?1
                )"
            ),
            params![stamp],
        )?;
        if tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sqlite_sequence'")?
            .exists([])?
        {
            let updated = tx.execute(
                "UPDATE sqlite_sequence SET seq = MAX(seq, 1) WHERE name = ?1",
                [target_table],
            )?;
            if updated == 0 {
                tx.execute(
                    "INSERT INTO sqlite_sequence(name, seq) VALUES(?1, 1)",
                    [target_table],
                )?;
            }
        }
    }
    // Drop the legacy mining_range_factors view created by immutable global_mining_range_jobs.sql
    // before ALTER TABLE jobs_new RENAME TO jobs triggers SQLite schema view validation.
    tx.execute_batch(&format!(
        "DROP VIEW IF EXISTS accepted_attempt_fitness;
        CREATE TABLE jobs_new (
            task_id                 INTEGER PRIMARY KEY REFERENCES tasks(task_id),
            kind                    TEXT NOT NULL DEFAULT 'factor_mine',
            {target_col}            INTEGER NOT NULL REFERENCES {target_table}(id),
            model_id                INTEGER REFERENCES llm_models(id),
            pricing_model           TEXT NOT NULL,
            reasoning_effort        TEXT,
            currency                TEXT NOT NULL,
            max_cost_per_factor     TEXT NOT NULL,
            window_secs             INTEGER NOT NULL,
            max_total_cost          TEXT,
            max_total_output_tokens INTEGER,
            config_toml             TEXT NOT NULL DEFAULT '',
            total_cost              TEXT NOT NULL DEFAULT '0',
            total_rounds            INTEGER NOT NULL DEFAULT 0,
            total_generated         INTEGER NOT NULL DEFAULT 0,
            total_accepted          INTEGER NOT NULL DEFAULT 0,
            total_fitness           REAL DEFAULT 0,
            total_output_tokens     INTEGER NOT NULL DEFAULT 0,
            active_ms               INTEGER NOT NULL DEFAULT 0,
            active_secs             INTEGER GENERATED ALWAYS AS (active_ms / 1000) VIRTUAL,
            waves_completed         INTEGER NOT NULL DEFAULT 0,
            consecutive_failures    INTEGER NOT NULL DEFAULT 0,
            current_run_id          INTEGER
        );
        INSERT INTO jobs_new(
            task_id, kind, {target_col}, model_id, pricing_model, reasoning_effort,
            currency, max_cost_per_factor, window_secs, max_total_cost,
            max_total_output_tokens, config_toml, total_cost, total_rounds,
            total_generated, total_accepted, total_fitness, total_output_tokens,
            active_ms, waves_completed, consecutive_failures, current_run_id
        )
        SELECT task_id, kind,
               COALESCE((SELECT t.id FROM {target_table} t WHERE t.id = study_id),
                        (SELECT MIN(id) FROM {target_table})),
               model_id, pricing_model, reasoning_effort,
               currency, max_cost_per_factor, window_secs, max_total_cost,
               max_total_output_tokens, config_toml, total_cost, total_rounds,
               total_generated, total_accepted, total_fitness, total_output_tokens,
               active_ms, waves_completed, consecutive_failures, current_run_id
        FROM jobs;
        DROP INDEX IF EXISTS jobs_study;
        DROP INDEX IF EXISTS jobs_model;
        DROP INDEX IF EXISTS jobs_range;
        DROP INDEX IF EXISTS jobs_arena;
        DROP TABLE jobs;
        ALTER TABLE jobs_new RENAME TO jobs;
        CREATE INDEX jobs_model ON jobs(model_id);
        CREATE INDEX {target_index} ON jobs({target_col}, task_id);
        UPDATE tasks SET study_id = NULL WHERE kind = 'mining';
        UPDATE tasks SET study_id = NULL
         WHERE kind = 'gru'
           AND task_id IN (SELECT task_id FROM gru_mining_runs WHERE {gru_col} IS NOT NULL);"
    ))?;
    create_accepted_attempt_fitness_view_in(tx, uses_arenas)?;
    Ok(())
}

pub fn apply_jobs_v20(tx: &Transaction<'_>) -> Result<()> {
    let has_range_col = tx
        .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name='mining_range_id'")?
        .exists([])?;
    if has_range_col {
        tx.execute_batch(
            "DROP VIEW IF EXISTS accepted_attempt_fitness;
             DROP INDEX IF EXISTS jobs_range;
             ALTER TABLE jobs RENAME COLUMN mining_range_id TO mining_arena_id;
             CREATE INDEX IF NOT EXISTS jobs_arena ON jobs(mining_arena_id, task_id);",
        )?;
    }
    create_accepted_attempt_fitness_view_in(tx, true)?;
    qsuite_storage::tasks::verify_foreign_keys_in(tx)
        .map_err(|e| JobsError::Invalid(e.to_string()))?;
    Ok(())
}

pub fn initialize_shared_database(
    db: &mut Connection,
    layout: Option<&StorageLayout>,
    seed_defaults: bool,
) -> Result<()> {
    initialize_with_options(
        db,
        SharedInitOptions {
            layout,
            legacy_models_dir: None,
            blobs_dir: None,
            job_v15_configs: None,
            seed_defaults,
        },
    )
}

fn converge_shared_db_in(tx: &Transaction<'_>) -> Result<()> {
    use qsuite_storage::tasks::{
        drop_legacy_task_triggers_in, ensure_global_task_ids_in, has_column_in, table_exists_in,
        verify_bidirectional_except_in, verify_foreign_keys_in,
    };
    drop_legacy_task_triggers_in(tx)?;
    if !has_column_in(tx, "mining_requests", "reconcile_status")? {
        tx.execute_batch(
            "ALTER TABLE mining_requests ADD COLUMN reconcile_status TEXT NOT NULL DEFAULT 'pending' CHECK (reconcile_status IN ('pending','confirmed','discarded'));
             ALTER TABLE mining_requests ADD COLUMN updated_at TEXT NOT NULL DEFAULT '';
             UPDATE mining_requests SET reconcile_status='confirmed' WHERE response_json IS NOT NULL AND reconcile_status='pending';",
        )?;
    }

    // 1. Converge `jobs` FIRST so legacy `id`-only databases preserve `jobs.id` when `tasks` is empty.
    if table_exists_in(tx, "jobs")?
        && (has_column_in(tx, "jobs", "id")?
            || has_column_in(tx, "jobs", "status")?
            || has_column_in(tx, "jobs", "current_pid")?)
    {
        let allocated = ensure_global_task_ids_in(
            tx,
            "jobs",
            "mining",
            "b.title",
            "b.study_id",
            "b.status",
            "NULL",
            "b.total_rounds",
            "NULL",
            "'轮'",
            "b.stop_reason",
            "b.error_message",
            "b.created_at",
            "b.started_at",
            "b.finished_at",
            "b.updated_at",
        )?;
        if allocated {
            let remap = |table: &str, col: &str| -> Result<()> {
                if !table_exists_in(tx, table)? || !has_column_in(tx, table, col)? {
                    return Ok(());
                }
                if tx
                    .prepare("SELECT 1 FROM _conv_id_map WHERE old_id <> task_id")?
                    .exists([])?
                {
                    tx.execute_batch(&format!(
                        "UPDATE {table} SET {col} = -{col} WHERE {col} IS NOT NULL;
                         UPDATE {table} SET {col} = (SELECT task_id FROM _conv_id_map WHERE old_id = -{table}.{col})
                         WHERE {col} IS NOT NULL;"
                    ))?;
                }
                Ok(())
            };
            remap("mining_round_metrics", "job_id")?;
            remap("mining_requests", "task_id")?;
        }
        let key_col = if allocated { "id" } else { "task_id" };
        let has_col = |name: &str| has_column_in(tx, "jobs", name);
        let opt_expr = |name: &str, fallback: &str| -> Result<String> {
            Ok(if has_col(name)? {
                format!("b.{name}")
            } else {
                fallback.into()
            })
        };
        let study_expr = opt_expr("study_id", "NULL")?;
        let model_expr = opt_expr("model_id", "NULL")?;
        let effort_expr = opt_expr("reasoning_effort", "NULL")?;
        let max_tok_expr = opt_expr("max_total_output_tokens", "NULL")?;
        let cfg_expr = opt_expr("config_toml", "''")?;
        let fitness_expr = opt_expr("total_fitness", "0")?;
        let out_tok_expr = opt_expr("total_output_tokens", "0")?;
        let proj = format!(
            "m.task_id, b.kind, {study_expr}, {model_expr}, b.pricing_model, {effort_expr},
             b.currency, b.max_cost_per_factor, b.window_secs, b.max_total_cost,
             {max_tok_expr}, {cfg_expr}, b.total_cost, b.total_rounds,
             b.total_generated, b.total_accepted, {fitness_expr}, {out_tok_expr},
             b.active_ms, b.waves_completed, b.consecutive_failures, b.current_run_id"
        );
        tx.execute_batch(&format!(
            "DROP TABLE IF EXISTS jobs_new;
             CREATE TABLE jobs_new (
                 task_id                 INTEGER PRIMARY KEY REFERENCES tasks(task_id),
                 kind                    TEXT NOT NULL DEFAULT 'factor_mine',
                 study_id                INTEGER,
                 model_id                INTEGER REFERENCES llm_models(id),
                 pricing_model           TEXT NOT NULL,
                 reasoning_effort        TEXT,
                 currency                TEXT NOT NULL,
                 max_cost_per_factor     TEXT NOT NULL,
                 window_secs             INTEGER NOT NULL,
                 max_total_cost          TEXT,
                 max_total_output_tokens INTEGER,
                 config_toml             TEXT NOT NULL DEFAULT '',
                 total_cost              TEXT NOT NULL DEFAULT '0',
                 total_rounds            INTEGER NOT NULL DEFAULT 0,
                 total_generated         INTEGER NOT NULL DEFAULT 0,
                 total_accepted          INTEGER NOT NULL DEFAULT 0,
                 total_fitness           REAL DEFAULT 0,
                 total_output_tokens     INTEGER NOT NULL DEFAULT 0,
                 active_ms               INTEGER NOT NULL DEFAULT 0,
                 active_secs             INTEGER GENERATED ALWAYS AS (active_ms / 1000) VIRTUAL,
                 waves_completed         INTEGER NOT NULL DEFAULT 0,
                 consecutive_failures    INTEGER NOT NULL DEFAULT 0,
                 current_run_id          INTEGER
             );
             INSERT INTO jobs_new(
                 task_id, kind, study_id, model_id, pricing_model, reasoning_effort,
                 currency, max_cost_per_factor, window_secs, max_total_cost,
                 max_total_output_tokens, config_toml, total_cost, total_rounds,
                 total_generated, total_accepted, total_fitness, total_output_tokens,
                 active_ms, waves_completed, consecutive_failures, current_run_id
             )
             SELECT {proj} FROM jobs b JOIN _conv_id_map m ON m.old_id = b.{key_col};"
        ))?;
        verify_bidirectional_except_in(
            tx,
            "jobs",
            &format!("SELECT {proj} FROM jobs b JOIN _conv_id_map m ON m.old_id = b.{key_col}"),
            "SELECT task_id, kind, study_id, model_id, pricing_model, reasoning_effort,
                    currency, max_cost_per_factor, window_secs, max_total_cost,
                    max_total_output_tokens, config_toml, total_cost, total_rounds,
                    total_generated, total_accepted, total_fitness, total_output_tokens,
                    active_ms, waves_completed, consecutive_failures, current_run_id
             FROM jobs_new",
        )?;
        tx.execute_batch(
            "DROP INDEX IF EXISTS jobs_queue;
             DROP INDEX IF EXISTS jobs_pricing;
             DROP INDEX IF EXISTS jobs_model;
             DROP INDEX IF EXISTS jobs_study;
             DROP TABLE jobs;
             ALTER TABLE jobs_new RENAME TO jobs;
             CREATE INDEX jobs_study ON jobs(study_id, task_id DESC);
             CREATE INDEX jobs_model ON jobs(model_id);
             DROP TABLE IF EXISTS temp._conv_id_map;",
        )?;
        if table_exists_in(tx, "mining_round_metrics")?
            && tx
                .prepare("SELECT 1 FROM pragma_foreign_key_list('mining_round_metrics') WHERE \"from\"='job_id' AND \"to\"='id'")?
                .exists([])?
        {
            let has_seq: bool = tx
                .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sqlite_sequence'")?
                .exists([])?;
            if has_seq {
                tx.execute_batch(
                    "DROP TABLE IF EXISTS temp._mrm_seq;
                     CREATE TEMP TABLE _mrm_seq AS SELECT seq FROM sqlite_sequence WHERE name='mining_round_metrics';",
                )?;
            }
            tx.execute_batch(
                "DROP TABLE IF EXISTS mining_round_metrics_new;
                 CREATE TABLE mining_round_metrics_new (
                     id                      INTEGER PRIMARY KEY,
                     job_id                  INTEGER NOT NULL REFERENCES jobs(task_id),
                     wave_no                 INTEGER NOT NULL,
                     run_id                  INTEGER NOT NULL,
                     round_no                INTEGER NOT NULL,
                     recorded_at             TEXT NOT NULL,
                     generated               INTEGER NOT NULL,
                     accepted                INTEGER NOT NULL,
                     quality_failed          INTEGER NOT NULL,
                     too_correlated          INTEGER NOT NULL,
                     hash_dup                INTEGER NOT NULL,
                     rejected_syntax         INTEGER NOT NULL,
                     input_cache_hit_tokens  INTEGER NOT NULL,
                     input_cache_miss_tokens INTEGER NOT NULL,
                     output_tokens           INTEGER NOT NULL,
                     pricing_tier            TEXT NOT NULL,
                     round_cost              TEXT NOT NULL,
                     currency                TEXT NOT NULL,
                     active_ms               INTEGER NOT NULL,
                     timing_json             TEXT NOT NULL,
                     UNIQUE(job_id, wave_no, run_id, round_no)
                 );
                 INSERT INTO mining_round_metrics_new(
                     id, job_id, wave_no, run_id, round_no, recorded_at, generated, accepted,
                     quality_failed, too_correlated, hash_dup, rejected_syntax,
                     input_cache_hit_tokens, input_cache_miss_tokens, output_tokens,
                     pricing_tier, round_cost, currency, active_ms, timing_json
                 )
                 SELECT id, job_id, wave_no, run_id, round_no, recorded_at, generated, accepted,
                        quality_failed, too_correlated, hash_dup, rejected_syntax,
                        input_cache_hit_tokens, input_cache_miss_tokens, output_tokens,
                        pricing_tier, round_cost, currency, active_ms, timing_json
                 FROM mining_round_metrics;
                 DROP INDEX IF EXISTS mining_active_window;
                 DROP INDEX IF EXISTS mining_recorded_at;
                 DROP TABLE mining_round_metrics;
                 ALTER TABLE mining_round_metrics_new RENAME TO mining_round_metrics;
                 CREATE INDEX mining_active_window ON mining_round_metrics(job_id, active_ms);
                 CREATE INDEX mining_recorded_at ON mining_round_metrics(job_id, recorded_at);",
            )?;
            if has_seq {
                tx.execute_batch(
                    "UPDATE sqlite_sequence
                     SET seq = max(seq, coalesce((SELECT seq FROM temp._mrm_seq), 0))
                     WHERE name = 'mining_round_metrics';
                     DROP TABLE IF EXISTS temp._mrm_seq;",
                )?;
            }
        }
    }

    // 2. Converge factor & backtest domains inside the SAME IMMEDIATE transaction.
    qsuite_factor_service::converge_factor_tasks_in(tx, true)
        .map_err(|e| JobsError::Invalid(e.to_string()))?;
    qsuite_backtest_store::converge_backtest_tasks_in(tx)?;

    // 3. One-time CNY cost backfill & legacy backtest snapshot_ref cleanup.
    let rate = effective_usd_to_cny(tx);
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

    // 4. Record converged domain migration versions atomically (if not already recorded).
    let factor_v18 = &qsuite_factor_service::FACTOR_MIGRATIONS[17];
    if !tx
        .prepare("SELECT 1 FROM schema_migrations WHERE namespace=?1 AND version=?2")?
        .exists(params![factor_v18.namespace, factor_v18.version])?
    {
        sqlite::record_migration_in(tx, factor_v18)?;
    }
    let backtest_v7 = &qsuite_backtest_store::BACKTEST_MIGRATIONS[6];
    if !tx
        .prepare("SELECT 1 FROM schema_migrations WHERE namespace=?1 AND version=?2")?
        .exists(params![backtest_v7.namespace, backtest_v7.version])?
    {
        sqlite::record_migration_in(tx, backtest_v7)?;
    }

    // 5. Verify all foreign keys after cross-domain rebuild.
    verify_foreign_keys_in(tx)?;
    Ok(())
}

fn initialize(
    db: &mut Connection,
    layout: Option<&StorageLayout>,
    seed_defaults: bool,
) -> Result<()> {
    initialize_with_options(
        db,
        SharedInitOptions {
            layout,
            legacy_models_dir: None,
            blobs_dir: None,
            job_v15_configs: None,
            seed_defaults,
        },
    )
}

fn apply_jobs_post_convergence_hook(
    tx: &Transaction<'_>,
    migration: &Migration,
    seed_defaults: bool,
) -> Result<()> {
    if migration.version == 19 {
        apply_jobs_v19(tx)?;
    }
    if migration.version == 20 {
        apply_jobs_v20(tx)?;
    }
    if migration.version == 21 && seed_defaults {
        seed_volcengine_defaults(tx)?;
    }
    if migration.version == 22
        && !tx
            .prepare("SELECT 1 FROM pragma_table_info('jobs') WHERE name = 'max_waves'")?
            .exists([])?
    {
        tx.execute_batch(
            "ALTER TABLE jobs ADD COLUMN max_waves INTEGER CHECK (max_waves IS NULL OR max_waves >= 1);",
        )?;
    }
    if migration.name == "llm_provider_requires_approval"
        && !tx
            .prepare(
                "SELECT 1 FROM pragma_table_info('llm_providers') WHERE name = 'requires_approval'",
            )?
            .exists([])?
    {
        tx.execute_batch(
            "ALTER TABLE llm_providers ADD COLUMN requires_approval INTEGER NOT NULL DEFAULT 1 CHECK(requires_approval IN (0, 1));\nUPDATE llm_providers SET requires_approval = 0 WHERE protocol = 'codex_cli';",
        )?;
    }
    let proposal_columns: &[(&str, &str)] = match migration.name {
        "llm_proposal_model_params" => &[
            (
                "reasoning_effort",
                "ALTER TABLE llm_mining_proposals ADD COLUMN reasoning_effort TEXT;",
            ),
            (
                "temperature",
                "ALTER TABLE llm_mining_proposals ADD COLUMN temperature REAL CHECK (temperature IS NULL OR (temperature >= 0.0 AND temperature <= 2.0));",
            ),
            (
                "batch_size",
                "ALTER TABLE llm_mining_proposals ADD COLUMN batch_size INTEGER CHECK (batch_size IS NULL OR (batch_size >= 1 AND batch_size <= 128));",
            ),
            (
                "model_explicit",
                "ALTER TABLE llm_mining_proposals ADD COLUMN model_explicit INTEGER NOT NULL DEFAULT 0 CHECK (model_explicit IN (0, 1));",
            ),
        ],
        "llm_proposal_guards" => &[
            (
                "excluded_field_groups_json",
                "ALTER TABLE llm_mining_proposals ADD COLUMN excluded_field_groups_json TEXT;",
            ),
            (
                "auto_flip_sign",
                "ALTER TABLE llm_mining_proposals ADD COLUMN auto_flip_sign INTEGER CHECK (auto_flip_sign IS NULL OR auto_flip_sign IN (0, 1));",
            ),
            (
                "min_corr_vol",
                "ALTER TABLE llm_mining_proposals ADD COLUMN min_corr_vol REAL CHECK (min_corr_vol IS NULL OR (min_corr_vol >= -1.0 AND min_corr_vol <= 1.0));",
            ),
            (
                "min_corr_size",
                "ALTER TABLE llm_mining_proposals ADD COLUMN min_corr_size REAL CHECK (min_corr_size IS NULL OR (min_corr_size >= -1.0 AND min_corr_size <= 1.0));",
            ),
        ],
        "llm_proposal_style_limits" => &[
            (
                "max_corr_vol",
                "ALTER TABLE llm_mining_proposals ADD COLUMN max_corr_vol REAL
                    CHECK (max_corr_vol BETWEEN -1.0 AND 1.0 AND min_corr_vol <= max_corr_vol);",
            ),
            (
                "max_abs_corr_vol",
                "ALTER TABLE llm_mining_proposals ADD COLUMN max_abs_corr_vol REAL
                    CHECK (max_abs_corr_vol BETWEEN 0.0 AND 1.0 AND min_corr_vol <= max_abs_corr_vol AND max_corr_vol >= -max_abs_corr_vol);",
            ),
            (
                "max_corr_size",
                "ALTER TABLE llm_mining_proposals ADD COLUMN max_corr_size REAL
                    CHECK (max_corr_size BETWEEN -1.0 AND 1.0 AND min_corr_size <= max_corr_size);",
            ),
            (
                "max_abs_corr_size",
                "ALTER TABLE llm_mining_proposals ADD COLUMN max_abs_corr_size REAL
                    CHECK (max_abs_corr_size BETWEEN 0.0 AND 1.0 AND min_corr_size <= max_abs_corr_size AND max_corr_size >= -max_abs_corr_size);",
            ),
        ],
        _ => &[],
    };
    for &(column, ddl) in proposal_columns {
        if !tx
            .prepare("SELECT 1 FROM pragma_table_info('llm_mining_proposals') WHERE name = ?1")?
            .exists([column])?
        {
            tx.execute_batch(ddl)?;
        }
    }
    Ok(())
}

fn validate_jobs_target_version(version: i64) -> Result<()> {
    let supported = JOBS_MIGRATIONS.len() as i64;
    if version <= 0 {
        return Err(StorageError::InvalidBaselineVersion {
            namespace: NAMESPACE.into(),
            version,
        }
        .into());
    }
    if version > supported {
        return Err(StorageError::UnsupportedSchemaVersion {
            namespace: NAMESPACE.into(),
            found: version,
            supported,
        }
        .into());
    }
    Ok(())
}

fn initialize_with_options(db: &mut Connection, opts: SharedInitOptions<'_>) -> Result<()> {
    initialize_with_options_up_to(db, opts, JOBS_MIGRATIONS.len() as i64)
}

fn initialize_with_options_up_to(
    db: &mut Connection,
    opts: SharedInitOptions<'_>,
    target_jobs_version: i64,
) -> Result<()> {
    validate_jobs_target_version(target_jobs_version)?;
    let default_models_dir = opts.layout.map(|l| l.home_dir.join("artifacts/models"));
    let default_blobs_dir = opts.layout.map(StorageLayout::blobs_dir);
    let legacy_models = opts.legacy_models_dir.or(default_models_dir.as_deref());
    let blobs = opts.blobs_dir.or(default_blobs_dir.as_deref());
    let jobs_ver = sqlite::validate_migrations(db, NAMESPACE, JOBS_MIGRATIONS)?;
    if jobs_ver > target_jobs_version {
        return Err(StorageError::UnsupportedSchemaVersion {
            namespace: NAMESPACE.into(),
            found: jobs_ver,
            supported: target_jobs_version,
        }
        .into());
    }
    if jobs_ver == target_jobs_version && target_jobs_version < JOBS_MIGRATIONS.len() as i64 {
        return Ok(());
    }
    qsuite_factor_service::migrate_factor_pre_convergence_with_paths(db, legacy_models, blobs)
        .map_err(|error| JobsError::Invalid(error.to_string()))?;
    qsuite_backtest_store::migrate_backtest_pre_convergence(db)?;
    let factor_ver =
        sqlite::validate_migrations(db, "factor", qsuite_factor_service::FACTOR_MIGRATIONS)
            .map_err(|error| JobsError::Invalid(error.to_string()))?;
    if jobs_ver < 13 && factor_ver >= 23 && target_jobs_version >= 13 {
        sqlite::migrate_with(db, NAMESPACE, &JOBS_MIGRATIONS[..12], |tx, migration| {
            if migration.version == 1 && opts.seed_defaults {
                seed_pricing(tx)?;
            }
            if migration.version == 4 && opts.seed_defaults {
                seed_kimi_defaults(tx)?;
            }
            if migration.version == 9 && opts.seed_defaults {
                seed_codex_defaults(tx)?;
            }
            Ok::<_, JobsError>(())
        })?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch("ALTER TABLE jobs ADD COLUMN total_fitness REAL DEFAULT 0;")?;
        tx.commit()?;
        sqlite::record_baseline(db, NAMESPACE, JOBS_MIGRATIONS, 13)?;
    }
    let pre_target = target_jobs_version.min(15) as usize;
    if jobs_ver < pre_target as i64 {
        sqlite::migrate_with(
            db,
            NAMESPACE,
            &JOBS_MIGRATIONS[..pre_target],
            |tx, migration| {
                if migration.version == 1 && opts.seed_defaults {
                    seed_pricing(tx)?;
                }
                if migration.version == 4 && opts.seed_defaults {
                    seed_kimi_defaults(tx)?;
                }
                if migration.version == 9 && opts.seed_defaults {
                    seed_codex_defaults(tx)?;
                }
                if migration.version == 15 {
                    if let Some(configs) = opts.job_v15_configs {
                        for (id, config) in configs {
                            if tx.execute(
                                "UPDATE jobs SET config_toml=?1 WHERE id=?2",
                                params![config, id],
                            )? != 1
                            {
                                return Err(JobsError::Invalid(format!(
                                    "could not migrate configuration for job {id}"
                                )));
                            }
                        }
                        tx.execute_batch(
                            "ALTER TABLE jobs DROP COLUMN config_toml_path; ALTER TABLE jobs DROP COLUMN log_path;",
                        )?;
                    } else if opts.layout.is_some() {
                        migrate_job_files(tx, opts.layout)?;
                    } else {
                        tx.execute_batch(
                            "ALTER TABLE jobs DROP COLUMN config_toml_path; ALTER TABLE jobs DROP COLUMN log_path;",
                        )?;
                    }
                }
                Ok::<_, JobsError>(())
            },
        )?;
    }
    if target_jobs_version <= 15 {
        return Ok(());
    }
    qsuite_storage::tasks::migrate_task_schema(db)?;
    let conv_target = target_jobs_version.min(18) as usize;
    if jobs_ver < conv_target as i64 {
        sqlite::migrate_with(
            db,
            NAMESPACE,
            &JOBS_MIGRATIONS[..conv_target],
            |tx, migration| {
                if migration.version == 16 {
                    converge_shared_db_in(tx)?;
                }
                if migration.version == 18 {
                    upgrade_jobs_v18_in(tx)?;
                }
                Ok::<_, JobsError>(())
            },
        )?;
    }
    if target_jobs_version <= 18 {
        return Ok(());
    }
    if target_jobs_version == 19 {
        // Historical jobs v19 pairs with factor v23..=v30 (mining_ranges / mining_range_id)
        // before factor v31 & jobs v20 renamed them to mining_arenas / mining_arena_id.
        qsuite_factor_service::migrate_factor_to_version_with_paths(db, legacy_models, blobs, 30)
            .map_err(|error| JobsError::Invalid(error.to_string()))?;
        sqlite::migrate_with(db, NAMESPACE, &JOBS_MIGRATIONS[..19], |tx, migration| {
            apply_jobs_post_convergence_hook(tx, migration, opts.seed_defaults)
        })?;
        return Ok(());
    }
    // Apply any post-convergence domain migrations (factor v19..latest) before jobs v20+.
    qsuite_factor_service::migrate_factor_namespace_with_paths(db, legacy_models, blobs)
        .map_err(|error| JobsError::Invalid(error.to_string()))?;
    sqlite::migrate_with(
        db,
        NAMESPACE,
        &JOBS_MIGRATIONS[..target_jobs_version as usize],
        |tx, migration| apply_jobs_post_convergence_hook(tx, migration, opts.seed_defaults),
    )?;
    qsuite_backtest_store::migrate_backtest_schema(db)
        .map_err(|error| JobsError::Invalid(error.to_string()))?;
    if target_jobs_version == JOBS_MIGRATIONS.len() as i64
        && (opts.layout.is_some() || opts.seed_defaults)
    {
        db.execute(
            "INSERT INTO settings(key,value_json,updated_at) VALUES ('mining_defaults',?1,?2)
             ON CONFLICT(key) DO NOTHING",
            params![
                serde_json::to_string(&crate::MiningDefaults::factory()?)?,
                now()
            ],
        )?;
    }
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

fn upgrade_jobs_v18_in(tx: &Transaction<'_>) -> Result<()> {
    use qsuite_mining::{redact_mining_toml, upgrade_mining_toml};
    let mut job_updates = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT task_id, config_toml FROM jobs WHERE config_toml IS NOT NULL ORDER BY task_id ASC",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let task_id: i64 = r.get(0)?;
            let raw: String = r.get(1)?;
            let upgraded = upgrade_mining_toml(&raw).map_err(|e| {
                JobsError::Invalid(format!(
                    "jobs.task_id={task_id}: failed to upgrade config_toml: {e}"
                ))
            })?;
            if upgraded.changed {
                job_updates.push((task_id, upgraded.toml));
            }
        }
    }
    for (task_id, new_toml) in job_updates {
        tx.execute(
            "UPDATE jobs SET config_toml = ?1 WHERE task_id = ?2",
            params![new_toml, task_id],
        )?;
    }

    let defaults_raw: Option<String> = tx
        .query_row(
            "SELECT value_json FROM settings WHERE key = 'mining_defaults'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(raw) = defaults_raw {
        let mut val: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
            JobsError::Invalid(format!("settings.mining_defaults: invalid JSON: {e}"))
        })?;
        let Some(cfg_raw) = val.get("config_toml").and_then(|v| v.as_str()) else {
            return Ok(());
        };
        let upgraded = upgrade_mining_toml(cfg_raw).map_err(|e| {
            JobsError::Invalid(format!("settings.mining_defaults.config_toml: {e}"))
        })?;
        if upgraded.changed {
            let stamp = now();
            let redacted_backup = serde_json::json!({
                "config_toml": redact_mining_toml(cfg_raw),
                "window_secs": val.get("window_secs").cloned().unwrap_or(serde_json::Value::Null),
                "renamed_sections": upgraded.renamed_sections,
                "removed_keys": upgraded.removed_keys,
            });
            tx.execute(
                "INSERT OR IGNORE INTO settings(key, value_json, updated_at)
                 VALUES ('mining_defaults_legacy_backup', ?1, ?2)",
                params![serde_json::to_string(&redacted_backup)?, &stamp],
            )?;
            val["config_toml"] = serde_json::Value::String(upgraded.toml);
            tx.execute(
                "UPDATE settings SET value_json = ?1, updated_at = ?2 WHERE key = 'mining_defaults'",
                params![serde_json::to_string(&val)?, &stamp],
            )?;
        }
    }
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

fn seed_volcengine_defaults(tx: &Transaction<'_>) -> Result<()> {
    let timestamp = now();
    tx.execute(
        "INSERT OR IGNORE INTO llm_providers(id, name, protocol, endpoint, created_at, updated_at, sort_order, max_concurrent_requests)
         VALUES ('volcengine', '火山方舟', 'openai_compat', 'https://ark.cn-beijing.volces.com/api/v3', ?1, ?1, 0, 4)",
        params![timestamp],
    )?;
    for schedule in default_volcengine_schedules() {
        let display_name = match schedule.model.as_str() {
            "coze-2-2-turbo-261215" => "Coze 2.2 Turbo",
            "doubao-seed-2-2-turbo-261215" => "Doubao Seed 2.2 Turbo",
            other => other,
        };
        tx.execute(
            "INSERT OR IGNORE INTO llm_models(
                provider_id, api_model, display_name,
                supports_temperature, supports_json_object, reasoning_efforts_json,
                default_reasoning_effort, currency, timezone_offset_minutes,
                tiers_json, pricing_source_id, updated_at, sort_order
             ) VALUES ('volcengine', ?1, ?2, 0, 1, '[\"none\",\"low\",\"high\",\"max\"]', 'low', ?3, ?4, ?5, NULL, ?6, 0)",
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
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "rust_decimal::serde::str_option"
    )]
    pub usd_to_cny: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curation_anchors: Option<qsuite_factor_types::CurationAnchorConfig>,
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
    Store::effective_usd_to_cny_in(tx, crate::config::DEFAULT_USD_TO_CNY)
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
    /// Opens a shared SQLite database at `path` migrated through the formal sequential path
    /// up to `jobs_version` (`1..=JOBS_MIGRATIONS.len()`). Idempotent when reopened at the same
    /// version; rejects `<= 0`, `> JOBS_MIGRATIONS.len()`, and downgrades.
    pub fn open_at_version(path: impl AsRef<Path>, jobs_version: i64) -> Result<Connection> {
        validate_jobs_target_version(jobs_version)?;
        let mut conn = sqlite::open_foreign_keys_connection(path)?;
        initialize_with_options_up_to(
            &mut conn,
            SharedInitOptions {
                layout: None,
                legacy_models_dir: None,
                blobs_dir: None,
                job_v15_configs: None,
                seed_defaults: true,
            },
            jobs_version,
        )?;
        Ok(conn)
    }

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

    pub(crate) fn find_model_in(tx: &Connection, id: i64) -> Result<LlmModelRecord> {
        find_model(tx, id)
    }

    pub(crate) fn find_provider_in(tx: &Connection, id: &str) -> Result<LlmProviderRecord> {
        find_provider(tx, id)
    }

    pub(crate) fn list_providers_in(tx: &Connection) -> Result<Vec<LlmProviderRecord>> {
        many(
            tx,
            "SELECT * FROM llm_providers ORDER BY sort_order,name COLLATE NOCASE,id",
            [],
            provider_row,
        )
    }

    pub(crate) fn find_default_model_in(tx: &Connection) -> Result<LlmModelRecord> {
        let model_id: Option<i64> = tx
            .query_row(
                "SELECT m.id
                 FROM llm_models m
                 JOIN llm_providers p ON p.id = m.provider_id
                 ORDER BY m.sort_order ASC, m.id ASC
                 LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let id = model_id.ok_or_else(|| {
            JobsError::Invalid("no LLM model configured; specify model_id".into())
        })?;
        find_model(tx, id)
    }

    pub(crate) fn find_default_available_model_in(
        tx: &Connection,
        configured_providers: &std::collections::HashSet<String>,
    ) -> Result<LlmModelRecord> {
        let mut stmt = tx.prepare(
            "SELECT m.id, m.provider_id
             FROM llm_models m
             JOIN llm_providers p ON p.id = m.provider_id
             ORDER BY m.sort_order ASC, m.id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (id, provider_id) = row?;
            if configured_providers.contains(&provider_id) {
                return find_model(tx, id);
            }
        }
        Err(JobsError::Invalid(
            "no available LLM model with configured provider credentials".into(),
        ))
    }

    pub(crate) fn find_provider_name_in(tx: &Connection, id: &str) -> Result<Option<String>> {
        Ok(tx
            .query_row("SELECT name FROM llm_providers WHERE id=?1", [id], |row| {
                row.get(0)
            })
            .optional()?)
    }

    pub(crate) fn submit_in(
        tx: &Transaction<'_>,
        req: &SubmitMiningJobRequest,
        snapshot: &str,
        reasoning_effort: Option<&str>,
        submitted_by: Option<&str>,
        max_waves: Option<u64>,
    ) -> Result<Job> {
        let model = find_model(tx, req.model_id)?;
        use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
        let stamp = now();
        let task_id = TaskStore::create_task_with_submitter_in(
            tx,
            TaskKind::Mining,
            req.title.as_deref().unwrap_or(&model.display_name),
            None,
            TaskPriority::Normal,
            None,
            submitted_by,
            &stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET progress_unit='轮', updated_at=?1 WHERE task_id=?2",
            params![stamp, task_id],
        )?;
        tx.execute(
            "INSERT INTO jobs(task_id, pricing_model, currency, max_cost_per_factor, window_secs,
                              max_total_cost, max_total_output_tokens, max_waves, model_id,
                              reasoning_effort, mining_arena_id, config_toml)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
            params![
                task_id,
                model.display_name,
                model.schedule.currency,
                req.cost_policy
                    .max_cost_per_factor
                    .map_or_else(String::new, |v| v.to_string()),
                req.cost_policy.window_secs,
                req.cost_policy.max_total_cost.map(|cost| cost.to_string()),
                req.cost_policy.max_total_output_tokens,
                max_waves,
                req.model_id,
                reasoning_effort.map(str::trim).filter(|s| !s.is_empty()),
                req.mining_arena_id,
                snapshot,
            ],
        )?;
        find_job(tx, task_id)
    }

    pub(crate) fn submit(
        &self,
        req: &SubmitMiningJobRequest,
        snapshot: &str,
        reasoning_effort: Option<&str>,
        defaults: &crate::MiningDefaults,
        arena: &qsuite_factor_service::MiningArenaRecord,
    ) -> Result<Job> {
        self.pool.write_tx(|tx| {
            // Snapshot assembly and market data checks run before taking the write lock.
            // Prevent a concurrent edit from bypassing a newly tightened limit.
            let current = qsuite_factor_service::FactorService::resolve_mining_arena_in(
                tx, &req.mining_arena_id.to_string(),
            )?;
            if current != *arena || Self::mining_defaults_in(tx)? != *defaults {
                return Err(JobsError::Conflict(
                    "mining arena or site defaults changed during submission, retry with the latest limits".into(),
                ));
            }
            Self::submit_in(tx, req, snapshot, reasoning_effort, None, None)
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
        self.list_jobs_in_arena(None, None, status, sort, order, usd_to_cny, (limit, offset))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_jobs_in_arena(
        &self,
        mining_arena_id: Option<i64>,
        market: Option<&str>,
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
            Some(JobStatusFilter::Ended) => "t.status IN ('completed', 'failed', 'cancelled')",
            Some(_) => {
                "CASE t.status WHEN 'pausing' THEN 'running' WHEN 'paused' THEN 'running' WHEN 'cancelling' THEN 'running' ELSE t.status END = ?1"
            }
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
                        "{JOB_SELECT} JOIN mining_arenas mr ON mr.id = j.mining_arena_id WHERE {where_clause} AND (?2 IS NULL OR j.mining_arena_id=?2) AND (?3 IS NULL OR mr.market=?3) ORDER BY j.task_id {dir} LIMIT ?4 OFFSET ?5"
                    ),
                    params![single_status, mining_arena_id, market, limit, offset],
                    job_row,
                )?
            }
            JobSortField::UnitCost | JobSortField::FitnessCost => {
                let mut all = many(
                    &db,
                    &format!(
                        "{JOB_SELECT} JOIN mining_arenas mr ON mr.id = j.mining_arena_id WHERE {where_clause} AND (?2 IS NULL OR j.mining_arena_id=?2) AND (?3 IS NULL OR mr.market=?3) ORDER BY j.task_id DESC"
                    ),
                    params![single_status, mining_arena_id, market],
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
        self.job_counts_in_arena(None)
    }

    pub fn job_counts_in_arena(
        &self,
        mining_arena_id: Option<i64>,
    ) -> Result<std::collections::BTreeMap<JobStatus, u64>> {
        let reader = self.pool.read();
        let db = reader.unchecked_transaction()?;
        Self::job_counts_in_arena_in(&db, mining_arena_id)
    }

    pub fn job_counts_in_arena_in(
        db: &Connection,
        mining_arena_id: Option<i64>,
    ) -> Result<std::collections::BTreeMap<JobStatus, u64>> {
        JobStatus::ALL
            .into_iter()
            .map(|status| {
                let count = db.query_row(
                    "SELECT count(*) FROM jobs j INNER JOIN tasks t ON t.task_id = j.task_id
                     WHERE CASE t.status WHEN 'pausing' THEN 'running' WHEN 'paused' THEN 'running' WHEN 'cancelling' THEN 'running' ELSE t.status END = ?1
                       AND (?2 IS NULL OR j.mining_arena_id=?2)",
                    params![status.as_str(), mining_arena_id],
                    |row| row.get(0),
                )?;
                Ok((status, count))
            })
            .collect()
    }

    pub(crate) fn cancel_arena_jobs(
        &self,
        mining_arena_id: i64,
    ) -> Result<Vec<qsuite_storage::tasks::TaskRecord>> {
        self.pool
            .write_tx(|tx| Self::cancel_arena_jobs_in(tx, mining_arena_id))
    }

    pub(crate) fn cancel_arena_jobs_in(
        tx: &Transaction<'_>,
        mining_arena_id: i64,
    ) -> Result<Vec<qsuite_storage::tasks::TaskRecord>> {
        use qsuite_storage::tasks::TaskStore;
        let ids: Vec<i64> = tx
            .prepare(
                "SELECT j.task_id FROM jobs j
                 INNER JOIN tasks t ON t.task_id = j.task_id
                 WHERE j.mining_arena_id=?1 AND t.status IN ('queued','running','pausing','paused')",
            )?
            .query_map([mining_arena_id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let stamp = now();
        let mut tasks = Vec::with_capacity(ids.len());
        for tid in ids {
            let task =
                TaskStore::cancel_task_in(tx, tid, None, None, Some("arena_archived"), &stamp)?;
            qsuite_factor_service::FactorService::stop_cancelled_mining_run_in(
                tx,
                tid,
                task.run_epoch,
            )?;
            tasks.push(task);
        }
        Ok(tasks)
    }

    pub(crate) fn request_retry(&self, id: i64) -> Result<Job> {
        self.pool.write_tx(move |tx| {
            let job = find_job(tx, id)?;
            let wait_reason: Option<String> = tx.query_row(
                "SELECT wait_reason FROM tasks WHERE task_id = ?1",
                [id],
                |r| r.get(0),
            )?;
            if job.status != JobStatus::Running
                || job.stop_reason.is_some()
                || job.consecutive_failures == 0
                || wait_reason.as_deref() != Some("backoff")
            {
                return Err(JobsError::Conflict("job is not waiting to retry".into()));
            }
            let stamp = now();
            tx.execute(
                "UPDATE jobs SET consecutive_failures = 0 WHERE task_id = ?1",
                params![id],
            )?;
            tx.execute(
                "UPDATE tasks SET error_message = NULL, wait_reason = NULL, wait_started_at = NULL, updated_at = ?2
                 WHERE task_id = ?1",
                params![id, stamp],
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
                max_total_cost = ?4, max_total_output_tokens = ?5 WHERE task_id = ?1",
                params![
                    id,
                    policy
                        .max_cost_per_factor
                        .map_or_else(String::new, |v| v.to_string()),
                    i64::try_from(policy.window_secs).expect("validated window_secs"),
                    policy.max_total_cost.map(|value| value.to_string()),
                    policy.max_total_output_tokens,
                ],
            )?;
            tx.execute(
                "UPDATE tasks SET updated_at = ?2 WHERE task_id = ?1",
                params![id, now()],
            )?;
            let mut updated = find_job(tx, id)?;
            updated.window = window_snapshot(tx, &updated)?;
            fill_gate_totals(tx, &mut updated)?;
            Ok(updated)
        })
    }

    /// Register the run and advance any existing checkpoint before the
    /// executor can emit run_started, request a model reply or be cancelled.
    pub fn create_mining_run_for_job(
        &self,
        task: &qsuite_storage::tasks::TaskRecord,
        job: &Job,
        input: qsuite_factor_service::CreateMiningRunInput<'_>,
    ) -> Result<qsuite_factor_service::MiningRunRecord> {
        self.pool.write_tx(|tx| {
            let run = qsuite_factor_service::FactorService::create_mining_run_in_arena_in(
                tx,
                job.mining_arena_id,
                input,
            )?;
            Self::set_run_in(tx, task, job, run.id, false)?;
            Ok(run)
        })
    }

    pub(crate) fn set_run(
        &self,
        task: &qsuite_storage::tasks::TaskRecord,
        job: &Job,
        run_id: i64,
        from_hook: bool,
    ) -> Result<()> {
        self.pool
            .write_tx(|tx| Self::set_run_in(tx, task, job, run_id, from_hook))
    }

    /// Bind a newly created run and advance the existing checkpoint in the caller's
    /// transaction. A repeated run_started for the same run only validates ownership.
    pub(crate) fn set_run_in(
        tx: &Transaction<'_>,
        task: &qsuite_storage::tasks::TaskRecord,
        job: &Job,
        run_id: i64,
        from_hook: bool,
    ) -> Result<()> {
        use qsuite_storage::tasks::TaskStore;
        let id = job.id;
        let conflict = || JobsError::from(StorageError::TaskConflict(id));
        if task.task_id != id || run_id <= 0 || job.current_run_id.is_some_and(|r| r != run_id) {
            return Err(conflict());
        }
        // A WaveHook can supply a run without a mining_runs row. The orchestrator
        // always creates its own row before reporting run_started.
        let (current, rounds) = tx
            .query_row(
                "SELECT j.current_run_id, j.total_rounds
                 FROM jobs j JOIN tasks t USING(task_id)
                 LEFT JOIN mining_runs r ON r.id=?5
                 WHERE j.task_id=?1 AND t.kind='mining' AND t.status='running'
                   AND t.run_epoch=?2 AND t.stop_reason IS NULL
                   AND j.mining_arena_id=?3 AND j.waves_completed=?4
                   AND ((?6 AND r.id IS NULL) OR (r.mining_arena_id=?3 AND
                        (j.current_run_id=r.id OR (r.status='running' AND r.rounds_completed=0))))
                   AND NOT EXISTS (SELECT 1 FROM jobs WHERE mining_arena_id=?3
                                   AND current_run_id=?5 AND task_id!=?1)",
                params![
                    id,
                    task.run_epoch,
                    job.mining_arena_id,
                    job.waves_completed,
                    run_id,
                    from_hook
                ],
                |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, u64>(1)?)),
            )
            .optional()?
            .ok_or_else(conflict)?;
        let checkpoint = TaskStore::get_checkpoint_in(tx, id)?;
        let cursor = |run| {
            serde_json::json!({
                "run": run, "rounds": rounds, "waves": job.waves_completed
            })
        };
        if let Some(cp) = &checkpoint
            && (cp.schema_version != 1
                || cp.commit_seq <= 0
                || serde_json::from_str::<serde_json::Value>(&cp.cursor_json)? != cursor(current))
        {
            return Err(conflict());
        }
        // Recovery may already have settled rounds since this wave was read.
        if current == Some(run_id) {
            return Ok(());
        }
        if current.is_some() || job.current_run_id.is_some() || rounds != job.total_rounds {
            return Err(conflict());
        }
        let stamp = now();
        let changed = tx.execute(
            "UPDATE jobs SET current_run_id = ?2 WHERE task_id = ?1",
            params![id, run_id],
        )?;
        if changed != 1 {
            return Err(conflict());
        }
        // First-wave snapshot binding can still create the initial checkpoint.
        if let Some(mut cp) = checkpoint {
            cp.commit_seq = cp.commit_seq.checked_add(1).ok_or_else(conflict)?;
            cp.cursor_json = cursor(Some(run_id)).to_string();
            cp.updated_at.clone_from(&stamp);
            TaskStore::upsert_checkpoint_in(tx, task.run_epoch, &cp)?;
        }
        tx.execute(
            "UPDATE tasks SET updated_at = ?2 WHERE task_id = ?1",
            params![id, stamp],
        )?;
        Ok(())
    }

    pub(crate) fn record_round(
        &self,
        mut round: RoundMetrics,
        price: impl FnOnce(&ModelPriceSchedule, &mut RoundMetrics) -> Result<()> + Send + 'static,
    ) -> Result<Option<String>> {
        self.pool.write_tx(move |tx| {
            let mut job=find_job(tx,round.job_id)?;
            if job.current_run_id != Some(round.run_id) || job.waves_completed + 1 != round.wave_no {
                return Err(StorageError::TaskConflict(job.id).into());
            }
            let already_recorded: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM mining_round_metrics WHERE job_id = ?1 AND run_id = ?2 AND round_no = ?3)",
                params![round.job_id, round.run_id, round.round_no],
                |r| r.get(0),
            )?;
            if already_recorded {
                return Ok(job.stop_reason);
            }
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
            let stamp = now();
            let next_rounds = job.total_rounds + 1;
            tx.execute(
                "UPDATE jobs SET total_rounds = ?3,
                 total_generated = total_generated + ?4, total_accepted = total_accepted + ?5,
                 total_cost = ?6, total_output_tokens = ?7, active_ms = ?8,
                 total_fitness = total_fitness + CASE WHEN ?5 = 0 THEN 0 ELSE (
                     SELECT CASE WHEN COUNT(fitness) = ?5 THEN SUM(fitness) END
                     FROM accepted_attempt_fitness
                     WHERE run_id = ?2 AND round_no = ?9 AND mining_arena_id = jobs.mining_arena_id
                 ) END
                 WHERE task_id = ?1",
                params![
                    job.id,
                    round.run_id,
                    next_rounds,
                    round.generated,
                    round.accepted,
                    job.total_cost.to_string(),
                    job.total_output_tokens,
                    job.active_ms,
                    round.round_no
                ],
            )?;
            tx.execute(
                "UPDATE tasks SET progress_done = ?2, progress_unit = '轮',
                 stop_reason = coalesce(stop_reason, ?3), error_message = NULL, updated_at = ?4
                 WHERE task_id = ?1",
                params![job.id, next_rounds as i64, job.stop_reason, &stamp],
            )?;
            let cursor_json = serde_json::json!({
                "run": round.run_id,
                "rounds": next_rounds,
                "waves": job.waves_completed,
            })
            .to_string();
            tx.execute(
                "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, cursor_json, updated_at)
                 VALUES(?1, 1, 1, ?2, ?3)
                 ON CONFLICT(task_id) DO UPDATE SET
                     commit_seq = commit_seq + 1,
                     cursor_json = excluded.cursor_json,
                     updated_at = excluded.updated_at",
                params![job.id, cursor_json, &stamp],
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
                "UPDATE jobs SET active_ms = max(active_ms, ?2) WHERE task_id = ?1",
                params![id, active_ms],
            )?;
            tx.execute(
                "UPDATE tasks SET updated_at = ?2 WHERE task_id = ?1",
                params![id, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn complete_wave(&self, job: &Job, stop_reason: Option<&str>) -> Result<bool> {
        let id = job.id;
        let stop_reason = stop_reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        self.pool.write_tx(move |tx| {
            let stamp = now();
            let changed = tx.execute(
                "UPDATE jobs SET waves_completed = waves_completed + 1, current_run_id = NULL,
                 consecutive_failures = 0 WHERE task_id = ?1 AND current_run_id IS ?2
                 AND waves_completed = ?3 AND total_rounds = ?4",
                params![id, job.current_run_id, job.waves_completed, job.total_rounds],
            )?;
            if changed != 1 {
                return Err(StorageError::TaskConflict(id).into());
            }
            let (waves_completed, max_waves, cursor_json): (u64, Option<u64>, String) =
                tx.query_row(
                    "SELECT waves_completed, max_waves,
                            json_object('run', current_run_id, 'rounds', total_rounds, 'waves', waves_completed)
                     FROM jobs WHERE task_id = ?1",
                    [id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )?;
            let reached_max_waves = max_waves.is_some_and(|limit| waves_completed >= limit);
            if reached_max_waves {
                let reason = stop_reason.as_deref().unwrap_or("max_waves_reached");
                tx.execute(
                    "UPDATE tasks SET stop_reason = coalesce(stop_reason, ?2),
                     error_message = NULL, updated_at = ?3 WHERE task_id = ?1",
                    params![id, reason, &stamp],
                )?;
            } else {
                tx.execute(
                    "UPDATE tasks SET error_message = NULL, updated_at = ?2 WHERE task_id = ?1",
                    params![id, &stamp],
                )?;
            }
            tx.execute(
                "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, cursor_json, updated_at)
                 VALUES(?1, 1, 1, ?2, ?3)
                 ON CONFLICT(task_id) DO UPDATE SET
                     commit_seq = commit_seq + 1,
                     cursor_json = excluded.cursor_json,
                     updated_at = excluded.updated_at",
                params![id, cursor_json, &stamp],
            )?;
            Ok(reached_max_waves)
        })
    }

    pub(crate) fn mark_max_waves_reached(&self, id: i64) -> Result<()> {
        self.pool.write_tx(move |tx| {
            tx.execute(
                "UPDATE tasks SET stop_reason = coalesce(stop_reason, 'max_waves_reached'),
                 error_message = NULL, updated_at = ?2 WHERE task_id = ?1",
                params![id, now()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn record_failure(&self, id: i64, run_epoch: i64, message: &str) -> Result<u64> {
        let message = message.to_owned();
        let backoff = qsuite_storage::tasks::WaitReason::Backoff.as_str();
        self.pool.write_tx(move |tx| {
            let stamp = now();
            let count: u64 = tx.query_row(
                "UPDATE jobs SET consecutive_failures = consecutive_failures + 1
                 WHERE task_id = ?1 RETURNING consecutive_failures",
                params![id],
                |row| row.get(0),
            )?;
            tx.execute(
                "UPDATE tasks
                 SET error_message = ?2,
                     wait_reason = CASE
                         WHEN run_epoch = ?4 AND status = 'running' THEN ?5
                         ELSE wait_reason
                     END,
                     wait_started_at = CASE
                         WHEN run_epoch = ?4 AND status = 'running' THEN
                             CASE WHEN wait_reason IS ?5 THEN wait_started_at ELSE ?3 END
                         ELSE wait_started_at
                     END,
                     updated_at = ?3
                 WHERE task_id = ?1",
                params![id, message, stamp, run_epoch, backoff],
            )?;
            Ok(count)
        })
    }

    pub(crate) fn stop_job(&self, id: i64, error: Option<&str>) -> Result<()> {
        use qsuite_storage::tasks::{TaskStatus, TaskStore};
        let error = error.map(str::to_owned);
        self.pool.write_tx(move |tx| {
            let Some(task) = TaskStore::get_task_in(tx, id)? else {
                return Ok(());
            };
            let stamp = now();
            match task.status {
                TaskStatus::Cancelling => {
                    qsuite_factor_service::FactorService::stop_cancelled_mining_run_in(tx, id, task.run_epoch)?;
                    TaskStore::transition_task_state_in(
                        tx,
                        id,
                        task.state_version,
                        TaskStatus::Cancelled,
                        &stamp,
                    )?;
                }
                TaskStatus::Running => {
                    let next = if task.stop_reason.as_deref() == Some("user_stopped") {
                        TaskStatus::Cancelling
                    } else if task.stop_reason.is_some() && error.is_none() {
                        TaskStatus::Completed
                    } else {
                        TaskStatus::Failed
                    };
                    let updated = TaskStore::transition_task_state_in(
                        tx,
                        id,
                        task.state_version,
                        next,
                        &stamp,
                    )?;
                    if error.is_some() {
                        tx.execute(
                            "UPDATE tasks SET error_message = ?2, updated_at = ?3 WHERE task_id = ?1",
                            params![id, error, stamp],
                        )?;
                    }
                    if updated.status == TaskStatus::Cancelling {
                        qsuite_factor_service::FactorService::stop_cancelled_mining_run_in(tx, id, task.run_epoch)?;
                        TaskStore::transition_task_state_in(
                            tx,
                            id,
                            updated.state_version,
                            TaskStatus::Cancelled,
                            &stamp,
                        )?;
                    }
                }
                _ => {}
            }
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

    /// Loads all wave conversations for a mining job in a single read transaction
    /// using exactly 2 SQL queries (job lookup + single CTE left join), independent of wave count.
    pub fn list_job_conversations(&self, job_id: i64) -> Result<Vec<RunConversationRecord>> {
        let reader = self.pool.read();
        let db = reader.unchecked_transaction()?;
        let (current_run_id, waves_completed): (Option<i64>, u64) = db
            .query_row(
                "SELECT current_run_id, waves_completed FROM jobs WHERE task_id = ?1",
                [job_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or(JobsError::NotFound("job"))?;
        let appended_wave = waves_completed.saturating_add(1);
        let mut stmt = db.prepare(
            "WITH wave_runs AS (
                 SELECT DISTINCT wave_no, run_id, 0 AS appended
                 FROM mining_round_metrics
                 WHERE job_id = ?1
                 UNION ALL
                 SELECT ?3, ?2, 1
                 WHERE ?2 IS NOT NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM mining_round_metrics
                       WHERE job_id = ?1 AND run_id = ?2
                   )
             )
             SELECT wr.wave_no, wr.run_id, wr.appended,
                    mr.model, mr.status, mr.started_at,
                    mm.id, mm.run_id, mm.round_no, mm.seq, mm.role,
                    mm.content, mm.reasoning_content, mm.parse_error,
                    mm.prompt_tokens, mm.cached_tokens, mm.completion_tokens,
                    mm.llm_ms, mm.created_at
             FROM wave_runs wr
             LEFT JOIN mining_runs mr ON mr.id = wr.run_id
             LEFT JOIN mining_messages mm ON mm.run_id = wr.run_id
             ORDER BY wr.appended ASC, wr.wave_no ASC, wr.run_id ASC, mm.seq ASC, mm.id ASC",
        )?;
        let mut rows = stmt.query(params![job_id, current_run_id, appended_wave as i64])?;
        let mut out: Vec<RunConversationRecord> = Vec::new();
        while let Some(row) = rows.next()? {
            let wave_no: u64 = row.get(0)?;
            let run_id: i64 = row.get(1)?;
            let appended: i64 = row.get(2)?;
            let key = (appended, wave_no, run_id);
            let need_push = out
                .last()
                .is_none_or(|g| (g.appended, g.wave_no, g.run_id) != key);
            if need_push {
                out.push(RunConversationRecord {
                    appended,
                    wave_no,
                    run_id,
                    model: row.get(3)?,
                    status: row.get(4)?,
                    started_at: row.get(5)?,
                    messages: Vec::new(),
                });
            }
            if let Some(msg_id) = row.get::<_, Option<i64>>(6)? {
                let role: String = row.get(10)?;
                let role: qsuite_factor_service::MiningMessageRole =
                    role.parse()
                        .map_err(|e: qsuite_factor_service::FactorServiceError| {
                            JobsError::External(e.to_string())
                        })?;
                out.last_mut()
                    .unwrap()
                    .messages
                    .push(qsuite_factor_service::MiningMessageRecord {
                        id: msg_id,
                        run_id: row.get(7)?,
                        round_no: row.get(8)?,
                        seq: row.get(9)?,
                        role,
                        content: row.get(11)?,
                        reasoning_content: row.get(12)?,
                        parse_error: row.get(13)?,
                        prompt_tokens: row.get(14)?,
                        cached_tokens: row.get(15)?,
                        completion_tokens: row.get(16)?,
                        llm_ms: row.get(17)?,
                        created_at: row.get(18)?,
                    });
            }
        }
        Ok(out)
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
        let provider = self.pool.write_tx::<_, JobsError>(move |tx| {
            if tx.execute(
                "INSERT INTO llm_providers(id,name,protocol,endpoint,created_at,updated_at,sort_order,max_concurrent_requests,requires_approval) VALUES (?1,?2,?3,?4,?5,?5,?6,coalesce(?7,CASE WHEN ?3='codex_cli' THEN 1 ELSE 4 END),coalesce(?8,1)) ON CONFLICT(id) DO NOTHING",
                params![input.id, input.name, input.protocol, input.endpoint, now(), input.sort_order, input.max_concurrent_requests, input.requires_approval],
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
        let provider = self.pool.write_tx::<_, JobsError>(move |tx| {
            tx.execute(
                "UPDATE llm_providers SET name=?2, protocol=?3, endpoint=?4, updated_at=?5, sort_order=?6, max_concurrent_requests=coalesce(?7,max_concurrent_requests), requires_approval=coalesce(?8,requires_approval)
                 WHERE id=?1",
                params![input.id, input.name, input.protocol, input.endpoint, now(), input.sort_order, input.max_concurrent_requests, input.requires_approval],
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

    pub(crate) fn effective_usd_to_cny_in(conn: &Connection, fallback: Decimal) -> Decimal {
        conn.query_row(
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
        .unwrap_or(fallback)
    }

    pub(crate) fn mining_defaults_in(conn: &Connection) -> Result<crate::MiningDefaults> {
        Ok(conn.query_row(
            "SELECT value_json FROM settings WHERE key='mining_defaults'",
            [],
            |row| json_field(row, "value_json"),
        )?)
    }

    pub fn mining_defaults(&self) -> Result<crate::MiningDefaults> {
        Self::mining_defaults_in(&self.pool.read())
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

    /// One-time migration converting legacy `site_settings.max_concurrent_jobs` into
    /// `local_enabled` without ever mapping a positive slot count into `max_active_tasks`.
    /// Preserves the original raw JSON under `site_settings_legacy_backup`.
    pub fn migrate_legacy_site_settings(&self, startup_local_enabled: bool) -> Result<()> {
        self.pool.write_tx(|tx| -> Result<()> {
            let raw: Option<String> = tx
                .query_row(
                    "SELECT value_json FROM settings WHERE key = 'site_settings'",
                    [],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw) = raw else {
                return Ok(());
            };
            let mut obj: serde_json::Value = serde_json::from_str(&raw)?;
            let Some(map) = obj.as_object_mut() else {
                return Ok(());
            };
            if !map.contains_key("max_concurrent_jobs") {
                return Ok(());
            }
            let legacy_max = map.remove("max_concurrent_jobs").and_then(|v| v.as_u64());
            let now = timestamp(Utc::now());
            tx.execute(
                "INSERT OR IGNORE INTO settings(key, value_json, updated_at) VALUES ('site_settings_legacy_backup', ?1, ?2)",
                params![&raw, &now],
            )?;
            let mut saved: SiteSettingsOverride = serde_json::from_value(obj)?;
            saved.local_enabled = saved
                .local_enabled
                .or_else(|| legacy_max.map(|n| n > 0))
                .or(Some(startup_local_enabled));
            saved.state_version = saved.state_version.max(1) + 1;
            let cleaned = serde_json::to_string(&saved)?;
            tx.execute(
                "INSERT INTO settings(key, value_json, updated_at) VALUES ('site_settings', ?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
                params![&cleaned, &now],
            )?;
            Ok(())
        })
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
        "SELECT EXISTS(
             SELECT 1 FROM jobs j
             INNER JOIN tasks t ON t.task_id = j.task_id
             WHERE j.model_id = ?1 AND t.status IN ('queued','running','pausing','paused','cancelling')
         )",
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
mod mining_cursor_tests;
#[cfg(test)]
mod style_submission_tests;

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
