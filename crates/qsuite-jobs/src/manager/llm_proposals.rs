use super::*;
use qsuite_factor_service::{MiningArenaRecord, MiningArenaStatus};
use qsuite_mining::{
    StyleGateConfig, TargetedResearchBrief, format_targeted_research_brief_full,
    normalize_excluded_field_groups, normalize_preferred_field_groups,
};
use qsuite_storage::tasks::{TaskStatus, TaskStore};
use rusqlite::{Connection, OptionalExtension, Row, params};
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;

const DEFAULT_MAX_CANDIDATES: usize = 48;
const MAX_CANDIDATES_LIMIT: usize = 1000;

fn default_max_candidates() -> usize {
    DEFAULT_MAX_CANDIDATES
}

#[derive(Debug, Clone, Serialize)]
pub struct PublicLlmReferenceRates {
    #[serde(with = "rust_decimal::serde::str")]
    pub input_cache_hit_per_1m: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub input_cache_miss_per_1m: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub output_per_1m: Decimal,
}

#[derive(Debug, Clone, Serialize)]
pub struct PublicLlmModelOption {
    pub id: i64,
    pub provider_id: String,
    pub provider_name: String,
    pub api_model: String,
    pub display_name: String,
    pub is_default: bool,
    pub requires_approval: bool,
    pub supports_temperature: bool,
    pub default_temperature: Option<f64>,
    pub reasoning_efforts: Vec<String>,
    pub default_reasoning_effort: Option<String>,
    pub default_batch_size: Option<u32>,
    pub currency: String,
    pub reference_rates: PublicLlmReferenceRates,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmMiningProposalStatus {
    Pending,
    Approved,
    Rejected,
    Cancelled,
}

impl LlmMiningProposalStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
        }
    }
}

impl fmt::Display for LlmMiningProposalStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LlmMiningProposalStatus {
    type Err = String;

    fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
        match raw.trim() {
            "pending" => Ok(Self::Pending),
            "approved" => Ok(Self::Approved),
            "rejected" => Ok(Self::Rejected),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(format!("invalid llm proposal status: {other}")),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateLlmMiningProposalInput {
    #[serde(default)]
    pub title: Option<String>,
    pub topic: String,
    #[serde(default)]
    pub preferred_field_groups: Vec<String>,
    #[serde(default)]
    pub excluded_field_groups: Vec<String>,
    #[serde(default)]
    pub guidance_notes: Option<String>,
    #[serde(default)]
    pub max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    pub max_ast_nodes: Option<usize>,
    #[serde(default)]
    pub max_ast_depth: Option<usize>,
    #[serde(default)]
    pub auto_flip_sign: Option<bool>,
    #[serde(default)]
    pub min_corr_vol: Option<f64>,
    #[serde(default)]
    pub min_corr_size: Option<f64>,
    #[serde(default)]
    pub max_corr_vol: Option<f64>,
    #[serde(default)]
    pub max_abs_corr_vol: Option<f64>,
    #[serde(default)]
    pub max_corr_size: Option<f64>,
    #[serde(default)]
    pub max_abs_corr_size: Option<f64>,
    #[serde(default = "default_max_candidates")]
    pub max_candidates: usize,
    #[serde(default)]
    pub max_rounds: Option<usize>,
    #[serde(default, deserialize_with = "deserialize_opt_exact_decimal")]
    pub max_total_cost: Option<Decimal>,
    #[serde(default)]
    pub max_total_output_tokens: Option<u64>,
    #[serde(default)]
    pub requested_model_id: Option<i64>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub temperature: Option<f64>,
    #[serde(default)]
    pub batch_size: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApproveLlmMiningProposalInput {
    pub review_note: Option<String>,
    pub expected_config_hash: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RejectLlmMiningProposalInput {
    pub review_note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ListLlmMiningProposalsQuery {
    pub status: Option<LlmMiningProposalStatus>,
    pub arena: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

impl Default for ListLlmMiningProposalsQuery {
    fn default() -> Self {
        Self {
            status: None,
            arena: None,
            limit: 50,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct LlmProposalJobProgress {
    pub job_status: JobStatus,
    pub rounds_completed: u64,
    pub generated_candidates: u64,
    pub accepted_count: u64,
    pub stop_reason: Option<String>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LlmMiningProposalRecord {
    pub id: i64,
    pub mining_arena_id: i64,
    pub mining_arena_name: String,
    pub status: LlmMiningProposalStatus,
    pub submitted_by_subject: String,
    pub title: Option<String>,
    pub topic: String,
    pub preferred_field_groups: Vec<String>,
    pub excluded_field_groups: Vec<String>,
    pub guidance_notes: Option<String>,
    pub max_two_sided_turnover: Option<f64>,
    pub max_ast_nodes: Option<usize>,
    pub max_ast_depth: Option<usize>,
    pub auto_flip_sign: Option<bool>,
    pub min_corr_vol: Option<f64>,
    pub min_corr_size: Option<f64>,
    pub max_corr_vol: Option<f64>,
    pub max_abs_corr_vol: Option<f64>,
    pub max_corr_size: Option<f64>,
    pub max_abs_corr_size: Option<f64>,
    pub max_candidates: usize,
    pub max_rounds: Option<usize>,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub max_total_cost: Option<Decimal>,
    pub max_total_output_tokens: Option<u64>,
    pub requested_model_id: Option<i64>,
    pub requested_model_display_name: Option<String>,
    pub requested_provider_name: Option<String>,
    pub requested_model_api_name: Option<String>,
    pub approved_model_id: Option<i64>,
    pub approved_model_display_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub temperature: Option<f64>,
    pub batch_size: Option<usize>,
    pub effective_reasoning_effort: Option<String>,
    pub effective_temperature: Option<f64>,
    pub effective_batch_size: usize,
    pub effective_max_rounds: usize,
    pub effective_max_two_sided_turnover: Option<f64>,
    pub effective_max_ast_nodes: Option<usize>,
    pub effective_max_ast_depth: Option<usize>,
    pub effective_auto_flip_sign: bool,
    pub effective_min_corr_vol: Option<f64>,
    pub effective_min_corr_size: Option<f64>,
    pub effective_max_corr_vol: Option<f64>,
    pub effective_max_abs_corr_vol: Option<f64>,
    pub effective_max_corr_size: Option<f64>,
    pub effective_max_abs_corr_size: Option<f64>,
    pub model_available: bool,
    pub model_unavailable_reason: Option<String>,
    pub effective_config_hash: String,
    pub job_id: Option<i64>,
    pub task_id: Option<String>,
    pub reviewer_subject: Option<String>,
    pub review_note: Option<String>,
    pub reviewed_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_progress: Option<LlmProposalJobProgress>,
}

struct RawProposalRow {
    id: i64,
    mining_arena_id: i64,
    mining_arena_name: String,
    status: LlmMiningProposalStatus,
    submitted_by: Option<String>,
    submitted_by_subject: String,
    title: Option<String>,
    topic: String,
    preferred_field_groups: Vec<String>,
    excluded_field_groups: Vec<String>,
    guidance_notes: Option<String>,
    max_two_sided_turnover: Option<f64>,
    max_ast_nodes: Option<usize>,
    max_ast_depth: Option<usize>,
    auto_flip_sign: Option<bool>,
    style_gate: StyleGateConfig,
    max_candidates: usize,
    max_rounds: Option<usize>,
    max_total_cost: Option<Decimal>,
    max_total_output_tokens: Option<u64>,
    requested_model_id: Option<i64>,
    approved_model_id: Option<i64>,
    reasoning_effort: Option<String>,
    temperature: Option<f64>,
    batch_size: Option<usize>,
    model_explicit: bool,
    job_id: Option<i64>,
    task_id: Option<String>,
    job_config_toml: Option<String>,
    job_reasoning_effort: Option<String>,
    job_pricing_model: Option<String>,
    reviewer_subject: Option<String>,
    review_note: Option<String>,
    reviewed_at: Option<String>,
    created_at: String,
    updated_at: String,
    job_progress: Option<LlmProposalJobProgress>,
}

struct StoredProposalRow {
    submitted_by: Option<String>,
    record: LlmMiningProposalRecord,
}

struct ProposalSynthesisInput<'a> {
    topic: &'a str,
    preferred_field_groups: &'a [String],
    excluded_field_groups: &'a [String],
    guidance_notes: Option<&'a str>,
    max_two_sided_turnover: Option<f64>,
    max_ast_nodes: Option<usize>,
    max_ast_depth: Option<usize>,
    auto_flip_sign: Option<bool>,
    style_gate: StyleGateConfig,
    max_candidates: usize,
    max_rounds: Option<usize>,
    reasoning_effort: Option<&'a str>,
    temperature: Option<f64>,
    batch_size: Option<usize>,
}

impl RawProposalRow {
    fn as_synthesis_input(&self) -> ProposalSynthesisInput<'_> {
        ProposalSynthesisInput {
            topic: &self.topic,
            preferred_field_groups: &self.preferred_field_groups,
            excluded_field_groups: &self.excluded_field_groups,
            guidance_notes: self.guidance_notes.as_deref(),
            max_two_sided_turnover: self.max_two_sided_turnover,
            max_ast_nodes: self.max_ast_nodes,
            max_ast_depth: self.max_ast_depth,
            auto_flip_sign: self.auto_flip_sign,
            style_gate: self.style_gate,
            max_candidates: self.max_candidates,
            max_rounds: self.max_rounds,
            reasoning_effort: self.reasoning_effort.as_deref(),
            temperature: self.temperature,
            batch_size: self.batch_size,
        }
    }
}

struct SynthesizedProposalConfig {
    snapshot_toml: String,
    parsed: qsuite_mining::MineConfig,
    reasoning_effort: Option<String>,
    effective_batch_size: usize,
    effective_max_rounds: usize,
}

struct SiteLlmDefaults {
    temperature: Option<f64>,
    batch_size: usize,
}

impl SiteLlmDefaults {
    fn from_defaults(defaults: &crate::MiningDefaults) -> Self {
        let fallback = qsuite_mining::LlmConfig::default();
        let table = toml::from_str::<toml::Table>(&defaults.config_toml).ok();
        let llm = table
            .as_ref()
            .and_then(|t| t.get("llm"))
            .and_then(toml::Value::as_table);
        let temperature = llm
            .and_then(|l| l.get("temperature"))
            .and_then(toml::Value::as_float)
            .or(fallback.temperature);
        let batch_size = llm
            .and_then(|l| l.get("batch_size"))
            .and_then(toml::Value::as_integer)
            .and_then(|v| usize::try_from(v).ok())
            .filter(|&v| v > 0)
            .unwrap_or(fallback.batch_size);
        Self {
            temperature,
            batch_size,
        }
    }
}

const PROPOSAL_SELECT: &str = "SELECT
    p.id, p.mining_arena_id, COALESCE(a.name, '') AS mining_arena_name,
    p.status, p.submitted_by, p.submitted_by_subject, p.title, p.topic,
    p.preferred_field_groups_json, p.excluded_field_groups_json, p.guidance_notes,
    p.max_two_sided_turnover, p.max_ast_nodes, p.max_ast_depth,
    p.auto_flip_sign, p.min_corr_vol, p.min_corr_size,
    p.max_corr_vol, p.max_abs_corr_vol, p.max_corr_size, p.max_abs_corr_size,
    p.max_candidates, p.max_rounds, p.max_total_cost, p.max_total_output_tokens,
    p.requested_model_id, p.approved_model_id,
    p.reasoning_effort, p.temperature, p.batch_size, p.model_explicit,
    p.job_id, p.task_id,
    j.config_toml AS job_config_toml,
    j.reasoning_effort AS job_reasoning_effort,
    j.pricing_model AS job_pricing_model,
    p.reviewer_subject, p.review_note, p.reviewed_at, p.created_at, p.updated_at,
    CASE t.status
        WHEN 'pausing' THEN 'running'
        WHEN 'paused' THEN 'running'
        WHEN 'cancelling' THEN 'running'
        ELSE t.status
    END AS job_status,
    j.total_rounds AS job_rounds_completed,
    j.total_generated AS job_generated_candidates,
    j.total_accepted AS job_accepted_count,
    t.stop_reason AS job_stop_reason,
    t.started_at AS job_started_at,
    t.finished_at AS job_finished_at
    FROM llm_mining_proposals p
    LEFT JOIN mining_arenas a ON a.id = p.mining_arena_id
    LEFT JOIN jobs j ON j.task_id = p.job_id
    LEFT JOIN tasks t ON t.task_id = p.job_id";

fn clean_opt_text(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn validate_turnover(v: Option<f64>) -> Result<Option<f64>> {
    if let Some(val) = v
        && (!val.is_finite() || val <= 0.0 || val > 2.0)
    {
        return Err(JobsError::Invalid(
            "max_two_sided_turnover must be finite in (0.0, 2.0]".into(),
        ));
    }
    Ok(v)
}

fn validate_temperature(v: Option<f64>) -> Result<Option<f64>> {
    if let Some(val) = v
        && (!val.is_finite() || !(0.0..=2.0).contains(&val))
    {
        return Err(JobsError::Invalid(
            "temperature must be finite in [0.0, 2.0]".into(),
        ));
    }
    Ok(v)
}

fn validate_batch_size(v: Option<usize>) -> Result<Option<usize>> {
    if let Some(val) = v
        && !(1..=128).contains(&val)
    {
        return Err(JobsError::Invalid("batch_size must be in 1..=128".into()));
    }
    Ok(v)
}

fn validate_model_params(
    model: &crate::LlmModelRecord,
    reasoning_effort: Option<&str>,
    temperature: Option<f64>,
) -> Result<()> {
    if let Some(effort) = reasoning_effort
        && !model.reasoning_efforts.iter().any(|known| known == effort)
    {
        return Err(JobsError::Invalid(format!(
            "unsupported reasoning_effort {effort:?} for model {}",
            model.display_name
        )));
    }
    if temperature.is_some() && !model.supports_temperature {
        return Err(JobsError::Invalid(format!(
            "model {} does not support custom temperature",
            model.display_name
        )));
    }
    Ok(())
}

fn validate_max_candidates(n: usize) -> Result<usize> {
    if !(1..=MAX_CANDIDATES_LIMIT).contains(&n) {
        return Err(JobsError::Invalid(format!(
            "max_candidates must be in 1..={MAX_CANDIDATES_LIMIT}"
        )));
    }
    Ok(n)
}

fn canonical_decimal_str(raw: &str) -> String {
    let (int_part, frac_part) = match raw.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (raw, None),
    };
    let int_trimmed = int_part.trim_start_matches('0');
    let int_norm = if int_trimmed.is_empty() {
        "0"
    } else {
        int_trimmed
    };
    match frac_part.map(|f| f.trim_end_matches('0')) {
        Some(f) if !f.is_empty() => format!("{int_norm}.{f}"),
        _ => int_norm.to_owned(),
    }
}

pub fn parse_exact_positive_decimal(raw: &str, field: &str) -> Result<Decimal> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(JobsError::Invalid(format!("{field} must not be empty")));
    }
    let mut parts = trimmed.split('.');
    let int_part = parts.next().unwrap_or_default();
    let frac_part = parts.next();
    if parts.next().is_some()
        || int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || frac_part.is_some_and(|f| f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(JobsError::Invalid(format!(
            "{field} must be a plain positive decimal string"
        )));
    }
    let parsed = Decimal::from_str_exact(trimmed).map_err(|_| {
        JobsError::Invalid(format!("{field} exceeds exact Decimal precision or range"))
    })?;
    if parsed.normalize().to_string() != canonical_decimal_str(trimmed) {
        return Err(JobsError::Invalid(format!(
            "{field} cannot be represented losslessly without rounding"
        )));
    }
    if parsed <= Decimal::ZERO {
        return Err(JobsError::Invalid(format!("{field} must be positive")));
    }
    Ok(parsed)
}

fn deserialize_opt_exact_decimal<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Decimal>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    match opt {
        None => Ok(None),
        Some(raw) => parse_exact_positive_decimal(&raw, "max_total_cost")
            .map(Some)
            .map_err(serde::de::Error::custom),
    }
}

fn validate_positive_decimal(v: Option<Decimal>, field: &str) -> Result<Option<Decimal>> {
    if let Some(val) = v
        && val <= Decimal::ZERO
    {
        return Err(JobsError::Invalid(format!("{field} must be positive")));
    }
    Ok(v)
}

fn decode_raw_proposal_row(row: &Row<'_>) -> rusqlite::Result<RawProposalRow> {
    let status_raw: String = row.get("status")?;
    let status = status_raw.parse::<LlmMiningProposalStatus>().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, e)),
        )
    })?;
    let groups_raw: Option<String> = row.get("preferred_field_groups_json")?;
    let preferred_field_groups: Vec<String> = match groups_raw {
        Some(raw) if !raw.trim().is_empty() => serde_json::from_str(&raw).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })?,
        _ => Vec::new(),
    };
    let excluded_raw: Option<String> = row.get("excluded_field_groups_json")?;
    let excluded_field_groups: Vec<String> = match excluded_raw {
        Some(raw) if !raw.trim().is_empty() => serde_json::from_str(&raw).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })?,
        _ => Vec::new(),
    };
    let auto_flip_sign = row.get::<_, Option<i64>>("auto_flip_sign")?.map(|v| v != 0);
    let max_total_cost = row
        .get::<_, Option<String>>("max_total_cost")?
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Decimal::from_str_exact)
        .transpose()
        .map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(e))
        })?;
    let job_id: Option<i64> = row.get("job_id")?;
    let job_progress = if job_id.is_some()
        && let Some(job_status_raw) = row.get::<_, Option<String>>("job_status")?
    {
        let job_status = match job_status_raw.as_str() {
            "queued" => JobStatus::Queued,
            "running" => JobStatus::Running,
            "completed" => JobStatus::Completed,
            "failed" => JobStatus::Failed,
            "cancelled" => JobStatus::Cancelled,
            other => {
                return Err(rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("invalid job status {other}"),
                    )),
                ));
            }
        };
        Some(LlmProposalJobProgress {
            job_status,
            rounds_completed: row
                .get::<_, Option<u64>>("job_rounds_completed")?
                .unwrap_or(0),
            generated_candidates: row
                .get::<_, Option<u64>>("job_generated_candidates")?
                .unwrap_or(0),
            accepted_count: row
                .get::<_, Option<u64>>("job_accepted_count")?
                .unwrap_or(0),
            stop_reason: row.get("job_stop_reason")?,
            started_at: row.get("job_started_at")?,
            finished_at: row.get("job_finished_at")?,
        })
    } else {
        None
    };

    Ok(RawProposalRow {
        id: row.get("id")?,
        mining_arena_id: row.get("mining_arena_id")?,
        mining_arena_name: row.get("mining_arena_name")?,
        status,
        submitted_by: row.get("submitted_by")?,
        submitted_by_subject: row.get("submitted_by_subject")?,
        title: row.get("title")?,
        topic: row.get("topic")?,
        preferred_field_groups,
        excluded_field_groups,
        guidance_notes: row.get("guidance_notes")?,
        max_two_sided_turnover: row.get("max_two_sided_turnover")?,
        max_ast_nodes: row
            .get::<_, Option<i64>>("max_ast_nodes")?
            .map(|v| v as usize),
        max_ast_depth: row
            .get::<_, Option<i64>>("max_ast_depth")?
            .map(|v| v as usize),
        auto_flip_sign,
        style_gate: StyleGateConfig {
            min_corr_vol: row.get("min_corr_vol")?,
            min_corr_size: row.get("min_corr_size")?,
            max_corr_vol: row.get("max_corr_vol")?,
            max_abs_corr_vol: row.get("max_abs_corr_vol")?,
            max_corr_size: row.get("max_corr_size")?,
            max_abs_corr_size: row.get("max_abs_corr_size")?,
        },
        max_candidates: row.get::<_, i64>("max_candidates")? as usize,
        max_rounds: row.get::<_, Option<i64>>("max_rounds")?.map(|v| v as usize),
        max_total_cost,
        max_total_output_tokens: row.get("max_total_output_tokens")?,
        requested_model_id: row.get("requested_model_id")?,
        approved_model_id: row.get("approved_model_id")?,
        reasoning_effort: row.get("reasoning_effort")?,
        temperature: row.get("temperature")?,
        batch_size: row
            .get::<_, Option<i64>>("batch_size")?
            .and_then(|v| usize::try_from(v).ok()),
        model_explicit: row.get::<_, i64>("model_explicit")? != 0,
        job_id,
        task_id: row.get("task_id")?,
        job_config_toml: row.get("job_config_toml")?,
        job_reasoning_effort: row.get("job_reasoning_effort")?,
        job_pricing_model: row.get("job_pricing_model")?,
        reviewer_subject: row.get("reviewer_subject")?,
        review_note: row.get("review_note")?,
        reviewed_at: row.get("reviewed_at")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        job_progress,
    })
}

fn sha256_json(value: &serde_json::Value) -> String {
    let digest = Sha256::digest(value.to_string().as_bytes());
    format!("{digest:x}")
}

struct HashSynthesizedInput<'a> {
    arena: &'a MiningArenaRecord,
    model: &'a crate::LlmModelRecord,
    synth: &'a SynthesizedProposalConfig,
    defaults_window_secs: u64,
    max_total_cost: Option<Decimal>,
    job_max_total_cost: Option<Decimal>,
    max_total_output_tokens: Option<u64>,
    model_available: bool,
}

fn hash_synthesized_config(input: HashSynthesizedInput<'_>) -> String {
    sha256_json(&serde_json::json!({
        "arena_id": input.arena.id,
        "arena_status": input.arena.status,
        "model_id": input.model.id,
        "provider_id": &input.model.provider_id,
        "api_model": &input.model.api_model,
        "currency": &input.model.schedule.currency,
        "supports_temperature": input.model.supports_temperature,
        "supports_json_object": input.model.supports_json_object,
        "model_available": input.model_available,
        "window_secs": input.defaults_window_secs,
        "max_total_cost": input.max_total_cost.map(|d| d.normalize().to_string()),
        "job_max_total_cost": input.job_max_total_cost.map(|d| d.normalize().to_string()),
        "max_total_output_tokens": input.max_total_output_tokens,
        "reasoning_effort": input.synth.reasoning_effort.as_deref(),
        "config_toml": &input.synth.snapshot_toml,
    }))
}

struct ProposalHydrationCtx<'a> {
    conn: &'a Connection,
    defaults: crate::MiningDefaults,
    site_defaults: SiteLlmDefaults,
    usd_to_cny: Decimal,
    configured_providers: Option<&'a HashSet<String>>,
    fallback_model: Option<crate::LlmModelRecord>,
    arenas: HashMap<i64, Option<MiningArenaRecord>>,
    models: HashMap<i64, Option<crate::LlmModelRecord>>,
    provider_names: HashMap<String, String>,
}

impl<'a> ProposalHydrationCtx<'a> {
    fn new(
        conn: &'a Connection,
        fallback_usd_to_cny: Decimal,
        configured_providers: Option<&'a HashSet<String>>,
    ) -> Result<Self> {
        let defaults = Store::mining_defaults_in(conn)?;
        let site_defaults = SiteLlmDefaults::from_defaults(&defaults);
        let usd_to_cny = Store::effective_usd_to_cny_in(conn, fallback_usd_to_cny);
        let fallback_model = configured_providers
            .and_then(|set| Store::find_default_available_model_in(conn, set).ok())
            .or_else(|| Store::find_default_model_in(conn).ok());
        Ok(Self {
            conn,
            defaults,
            site_defaults,
            usd_to_cny,
            configured_providers,
            fallback_model,
            arenas: HashMap::new(),
            models: HashMap::new(),
            provider_names: HashMap::new(),
        })
    }

    fn arena(&mut self, arena_id: i64) -> Option<MiningArenaRecord> {
        self.arenas
            .entry(arena_id)
            .or_insert_with(|| {
                FactorService::resolve_mining_arena_in(self.conn, &arena_id.to_string()).ok()
            })
            .clone()
    }

    fn model(&mut self, model_id: i64) -> Option<crate::LlmModelRecord> {
        self.models
            .entry(model_id)
            .or_insert_with(|| Store::find_model_in(self.conn, model_id).ok())
            .clone()
    }

    fn provider_name(&mut self, provider_id: &str) -> String {
        if let Some(name) = self.provider_names.get(provider_id) {
            return name.clone();
        }
        let name = Store::find_provider_name_in(self.conn, provider_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| provider_id.to_owned());
        self.provider_names
            .insert(provider_id.to_owned(), name.clone());
        name
    }

    fn hydrate(&mut self, raw: RawProposalRow) -> StoredProposalRow {
        let req_model = raw.requested_model_id.and_then(|id| self.model(id));
        let app_model = raw.approved_model_id.and_then(|id| self.model(id));
        let legacy_fallback = if raw.requested_model_id.is_none()
            && !raw.model_explicit
            && raw.status == LlmMiningProposalStatus::Pending
        {
            self.fallback_model.clone()
        } else {
            None
        };
        let display_req_model = req_model.as_ref().or(legacy_fallback.as_ref());
        let requested_provider_name = display_req_model.map(|m| self.provider_name(&m.provider_id));
        let requested_model_display_name = display_req_model.map(|m| m.display_name.clone());
        let requested_model_api_name = display_req_model.map(|m| m.api_model.clone());
        let approved_model_display_name = app_model
            .as_ref()
            .map(|m| m.display_name.clone())
            .or_else(|| {
                if raw.job_id.is_some() {
                    clean_opt_text(raw.job_pricing_model.as_deref())
                } else {
                    None
                }
            });

        // Approved (or approved-then-cancelled) proposals echo strictly from persisted jobs.config_toml.
        let approved_job_cfg = raw
            .job_id
            .and(raw.job_config_toml.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|toml_str| {
                qsuite_mining::MineConfig::deserialize_toml(toml_str)
                    .ok()
                    .map(|cfg| (toml_str.to_owned(), cfg))
            });

        if let Some((job_toml, job_cfg)) = approved_job_cfg {
            let supports_temp = app_model
                .as_ref()
                .or(req_model.as_ref())
                .is_none_or(|m| m.supports_temperature);
            let eff_effort = clean_opt_text(raw.job_reasoning_effort.as_deref())
                .or_else(|| clean_opt_text(job_cfg.llm.reasoning_effort.as_deref()));
            let eff_temp = if supports_temp {
                job_cfg.llm.temperature
            } else {
                None
            };
            let eff_batch = job_cfg.llm.batch_size;
            let eff_rounds = job_cfg.budget.max_rounds;
            let eff_nodes = Some(job_cfg.complexity_gate.max_ast_nodes);
            let eff_depth = Some(job_cfg.complexity_gate.max_ast_depth);
            let eff_turnover = job_cfg.quality_gate.max_two_sided_turnover;
            let model_available = if raw.status == LlmMiningProposalStatus::Approved {
                true
            } else {
                req_model.as_ref().is_some_and(|m| {
                    self.configured_providers
                        .is_none_or(|set| set.contains(&m.provider_id))
                })
            };
            let effective_config_hash = sha256_json(&serde_json::json!({
                "status": raw.status.as_str(),
                "approved_model_id": raw.approved_model_id,
                "max_total_cost": raw.max_total_cost.map(|d| d.normalize().to_string()),
                "max_total_output_tokens": raw.max_total_output_tokens,
                "reasoning_effort": eff_effort.as_deref(),
                "config_toml": job_toml,
            }));
            return StoredProposalRow {
                submitted_by: raw.submitted_by,
                record: LlmMiningProposalRecord {
                    id: raw.id,
                    mining_arena_id: raw.mining_arena_id,
                    mining_arena_name: raw.mining_arena_name,
                    status: raw.status,
                    submitted_by_subject: raw.submitted_by_subject,
                    title: raw.title,
                    topic: raw.topic,
                    preferred_field_groups: raw.preferred_field_groups,
                    excluded_field_groups: raw.excluded_field_groups,
                    guidance_notes: raw.guidance_notes,
                    max_two_sided_turnover: raw.max_two_sided_turnover,
                    max_ast_nodes: raw.max_ast_nodes,
                    max_ast_depth: raw.max_ast_depth,
                    auto_flip_sign: raw.auto_flip_sign,
                    min_corr_vol: raw.style_gate.min_corr_vol,
                    min_corr_size: raw.style_gate.min_corr_size,
                    max_corr_vol: raw.style_gate.max_corr_vol,
                    max_abs_corr_vol: raw.style_gate.max_abs_corr_vol,
                    max_corr_size: raw.style_gate.max_corr_size,
                    max_abs_corr_size: raw.style_gate.max_abs_corr_size,
                    max_candidates: raw.max_candidates,
                    max_rounds: Some(eff_rounds),
                    max_total_cost: raw.max_total_cost,
                    max_total_output_tokens: raw.max_total_output_tokens,
                    requested_model_id: raw.requested_model_id,
                    requested_model_display_name,
                    requested_provider_name,
                    requested_model_api_name,
                    approved_model_id: raw.approved_model_id,
                    approved_model_display_name,
                    reasoning_effort: raw.reasoning_effort,
                    temperature: raw.temperature,
                    batch_size: raw.batch_size,
                    effective_reasoning_effort: eff_effort,
                    effective_temperature: eff_temp,
                    effective_batch_size: eff_batch,
                    effective_max_rounds: eff_rounds,
                    effective_max_two_sided_turnover: eff_turnover,
                    effective_max_ast_nodes: eff_nodes,
                    effective_max_ast_depth: eff_depth,
                    effective_auto_flip_sign: job_cfg.quality_gate.auto_flip_sign,
                    effective_min_corr_vol: job_cfg.style_gate.min_corr_vol,
                    effective_min_corr_size: job_cfg.style_gate.min_corr_size,
                    effective_max_corr_vol: job_cfg.style_gate.max_corr_vol,
                    effective_max_abs_corr_vol: job_cfg.style_gate.max_abs_corr_vol,
                    effective_max_corr_size: job_cfg.style_gate.max_corr_size,
                    effective_max_abs_corr_size: job_cfg.style_gate.max_abs_corr_size,
                    model_available,
                    model_unavailable_reason: None,
                    effective_config_hash,
                    job_id: raw.job_id,
                    task_id: raw.task_id,
                    reviewer_subject: raw.reviewer_subject,
                    review_note: raw.review_note,
                    reviewed_at: raw.reviewed_at,
                    created_at: raw.created_at,
                    updated_at: raw.updated_at,
                    job_progress: raw.job_progress,
                },
            };
        }

        // Pending / rejected / cancelled without linked job: evaluate availability and synthesize
        // the exact execution MineConfig so display fields & effective_config_hash are 100% unified.
        let (mut model_available, mut model_unavailable_reason) = match raw.status {
            LlmMiningProposalStatus::Pending => {
                if raw.requested_model_id.is_some() {
                    match req_model.as_ref() {
                        None => (
                            false,
                            Some(
                                "所选执行模型已不存在，请驳回后由研究侧重新选择可用模型提交".into(),
                            ),
                        ),
                        Some(m)
                            if self
                                .configured_providers
                                .is_some_and(|set| !set.contains(&m.provider_id)) =>
                        {
                            (
                                false,
                                Some(
                                    "所选模型所属供应商凭据未配置或已清空，请先恢复凭据或驳回该申请"
                                        .into(),
                                ),
                            )
                        }
                        Some(_) => (true, None),
                    }
                } else if raw.model_explicit {
                    (
                        false,
                        Some("所选执行模型已被删除，请驳回后由研究侧重新选择可用模型提交".into()),
                    )
                } else {
                    match legacy_fallback.as_ref() {
                        Some(m)
                            if self
                                .configured_providers
                                .is_none_or(|set| set.contains(&m.provider_id)) =>
                        {
                            (true, None)
                        }
                        _ => (
                            false,
                            Some(
                                "当前无已配置有效凭据的可用默认模型，请先配置供应商凭据或驳回该申请"
                                    .into(),
                            ),
                        ),
                    }
                }
            }
            LlmMiningProposalStatus::Approved => (true, None),
            LlmMiningProposalStatus::Rejected | LlmMiningProposalStatus::Cancelled => {
                let avail = req_model.as_ref().is_some_and(|m| {
                    self.configured_providers
                        .is_none_or(|set| set.contains(&m.provider_id))
                });
                (avail, None)
            }
        };

        let arena_opt = self.arena(raw.mining_arena_id);
        let synth_result = match (arena_opt.as_ref(), display_req_model) {
            (Some(arena), Some(model)) => Some((
                arena,
                model,
                synthesize_targeted_mine_config(
                    &self.defaults,
                    arena,
                    model,
                    &raw.as_synthesis_input(),
                ),
            )),
            _ => None,
        };

        let (
            effective_reasoning_effort,
            effective_temperature,
            effective_batch_size,
            effective_max_rounds,
            effective_max_two_sided_turnover,
            effective_max_ast_nodes,
            effective_max_ast_depth,
            effective_auto_flip_sign,
            effective_style,
            effective_config_hash,
        ) = match synth_result {
            Some((arena, model, Ok(synth))) => {
                let job_max_total_cost = raw.max_total_cost.and_then(|usd| {
                    cost_usd_to_currency(usd, &model.schedule.currency, self.usd_to_cny).ok()
                });
                let eff_temp = if model.supports_temperature {
                    synth.parsed.llm.temperature
                } else {
                    None
                };
                let hash = hash_synthesized_config(HashSynthesizedInput {
                    arena,
                    model,
                    synth: &synth,
                    defaults_window_secs: self.defaults.window_secs,
                    max_total_cost: raw.max_total_cost,
                    job_max_total_cost,
                    max_total_output_tokens: raw.max_total_output_tokens,
                    model_available,
                });
                (
                    synth.reasoning_effort,
                    eff_temp,
                    synth.effective_batch_size,
                    synth.effective_max_rounds,
                    synth.parsed.quality_gate.max_two_sided_turnover,
                    Some(synth.parsed.complexity_gate.max_ast_nodes),
                    Some(synth.parsed.complexity_gate.max_ast_depth),
                    synth.parsed.quality_gate.auto_flip_sign,
                    synth.parsed.style_gate,
                    hash,
                )
            }
            Some((_arena, model, Err(err))) => {
                if raw.status == LlmMiningProposalStatus::Pending && model_available {
                    model_available = false;
                    model_unavailable_reason = Some(sanitize_public_text(&err.to_string()));
                }
                let eff_effort = raw
                    .reasoning_effort
                    .clone()
                    .or_else(|| clean_opt_text(model.default_reasoning_effort.as_deref()));
                let eff_temp = if model.supports_temperature {
                    raw.temperature
                        .or(model.default_temperature)
                        .or(self.site_defaults.temperature)
                } else {
                    None
                };
                let eff_batch = raw
                    .batch_size
                    .or(model.default_batch_size.map(|v| v as usize))
                    .unwrap_or(self.site_defaults.batch_size);
                let eff_rounds = raw.max_rounds.unwrap_or_else(|| {
                    raw.max_candidates
                        .div_ceil(eff_batch.max(1))
                        .saturating_add(2)
                });
                let hash = sha256_json(&serde_json::json!({
                    "mining_arena_id": raw.mining_arena_id,
                    "model_id": model.id,
                    "model_available": model_available,
                    "synth_error": sanitize_public_text(&err.to_string()),
                }));
                (
                    eff_effort,
                    eff_temp,
                    eff_batch,
                    eff_rounds,
                    raw.max_two_sided_turnover,
                    raw.max_ast_nodes,
                    raw.max_ast_depth,
                    raw.auto_flip_sign.unwrap_or(true),
                    raw.style_gate,
                    hash,
                )
            }
            None => {
                let eff_effort = raw.reasoning_effort.clone();
                let eff_temp = raw.temperature.or(self.site_defaults.temperature);
                let eff_batch = raw.batch_size.unwrap_or(self.site_defaults.batch_size);
                let eff_rounds = raw.max_rounds.unwrap_or_else(|| {
                    raw.max_candidates
                        .div_ceil(eff_batch.max(1))
                        .saturating_add(2)
                });
                let hash = sha256_json(&serde_json::json!({
                    "mining_arena_id": raw.mining_arena_id,
                    "requested_model_id": raw.requested_model_id,
                    "model_available": model_available,
                    "effective_batch_size": eff_batch,
                    "effective_max_rounds": eff_rounds,
                    "max_candidates": raw.max_candidates,
                }));
                (
                    eff_effort,
                    eff_temp,
                    eff_batch,
                    eff_rounds,
                    raw.max_two_sided_turnover,
                    raw.max_ast_nodes,
                    raw.max_ast_depth,
                    raw.auto_flip_sign.unwrap_or(true),
                    raw.style_gate,
                    hash,
                )
            }
        };

        StoredProposalRow {
            submitted_by: raw.submitted_by,
            record: LlmMiningProposalRecord {
                id: raw.id,
                mining_arena_id: raw.mining_arena_id,
                mining_arena_name: raw.mining_arena_name,
                status: raw.status,
                submitted_by_subject: raw.submitted_by_subject,
                title: raw.title,
                topic: raw.topic,
                preferred_field_groups: raw.preferred_field_groups,
                excluded_field_groups: raw.excluded_field_groups,
                guidance_notes: raw.guidance_notes,
                max_two_sided_turnover: raw.max_two_sided_turnover,
                max_ast_nodes: raw.max_ast_nodes,
                max_ast_depth: raw.max_ast_depth,
                auto_flip_sign: raw.auto_flip_sign,
                min_corr_vol: raw.style_gate.min_corr_vol,
                min_corr_size: raw.style_gate.min_corr_size,
                max_corr_vol: raw.style_gate.max_corr_vol,
                max_abs_corr_vol: raw.style_gate.max_abs_corr_vol,
                max_corr_size: raw.style_gate.max_corr_size,
                max_abs_corr_size: raw.style_gate.max_abs_corr_size,
                max_candidates: raw.max_candidates,
                max_rounds: raw.max_rounds,
                max_total_cost: raw.max_total_cost,
                max_total_output_tokens: raw.max_total_output_tokens,
                requested_model_id: raw.requested_model_id,
                requested_model_display_name,
                requested_provider_name,
                requested_model_api_name,
                approved_model_id: raw.approved_model_id,
                approved_model_display_name,
                reasoning_effort: raw.reasoning_effort,
                temperature: raw.temperature,
                batch_size: raw.batch_size,
                effective_reasoning_effort,
                effective_temperature,
                effective_batch_size,
                effective_max_rounds,
                effective_max_two_sided_turnover,
                effective_max_ast_nodes,
                effective_max_ast_depth,
                effective_auto_flip_sign,
                effective_min_corr_vol: effective_style.min_corr_vol,
                effective_min_corr_size: effective_style.min_corr_size,
                effective_max_corr_vol: effective_style.max_corr_vol,
                effective_max_abs_corr_vol: effective_style.max_abs_corr_vol,
                effective_max_corr_size: effective_style.max_corr_size,
                effective_max_abs_corr_size: effective_style.max_abs_corr_size,
                model_available,
                model_unavailable_reason,
                effective_config_hash,
                job_id: raw.job_id,
                task_id: raw.task_id,
                reviewer_subject: raw.reviewer_subject,
                review_note: raw.review_note,
                reviewed_at: raw.reviewed_at,
                created_at: raw.created_at,
                updated_at: raw.updated_at,
                job_progress: raw.job_progress,
            },
        }
    }
}

fn load_raw_proposal_in(conn: &Connection, id: i64) -> Result<RawProposalRow> {
    conn.query_row(
        &format!("{PROPOSAL_SELECT} WHERE p.id = ?1"),
        [id],
        decode_raw_proposal_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("llm_mining_proposal"))
}

fn load_proposal_in(
    conn: &Connection,
    id: i64,
    fallback_usd_to_cny: Decimal,
    configured_providers: Option<&HashSet<String>>,
) -> Result<StoredProposalRow> {
    let raw = load_raw_proposal_in(conn, id)?;
    let mut ctx = ProposalHydrationCtx::new(conn, fallback_usd_to_cny, configured_providers)?;
    Ok(ctx.hydrate(raw))
}

fn check_proposal_visibility(actor: &TaskActor, row: &StoredProposalRow) -> Result<()> {
    if let TaskActor::Research { principal_id } = actor
        && row.submitted_by.as_deref() != Some(principal_id.as_str())
    {
        return Err(JobsError::NotFound("llm_mining_proposal"));
    }
    Ok(())
}

fn cost_usd_to_currency(
    amount_usd: Decimal,
    currency: &str,
    usd_to_cny: Decimal,
) -> Result<Decimal> {
    if currency.eq_ignore_ascii_case("CNY") && usd_to_cny > Decimal::ZERO {
        let raw = amount_usd.checked_mul(usd_to_cny).ok_or_else(|| {
            JobsError::Invalid("max_total_cost overflows during currency conversion".into())
        })?;
        let rounded =
            raw.round_dp_with_strategy(2, rust_decimal::RoundingStrategy::MidpointNearestEven);
        let converted = if rounded.is_zero() {
            raw.round_dp_with_strategy(6, rust_decimal::RoundingStrategy::MidpointNearestEven)
                .normalize()
        } else {
            rounded
        };
        if converted <= Decimal::ZERO {
            return Err(JobsError::Invalid(
                "max_total_cost is too small after currency conversion".into(),
            ));
        }
        Ok(converted)
    } else {
        Ok(amount_usd)
    }
}

fn synthesize_targeted_mine_config(
    defaults: &crate::MiningDefaults,
    arena: &MiningArenaRecord,
    model: &crate::LlmModelRecord,
    proposal: &ProposalSynthesisInput<'_>,
) -> Result<SynthesizedProposalConfig> {
    validate_model_params(model, proposal.reasoning_effort, proposal.temperature)?;

    let mut table = toml::Table::new();
    {
        let llm = table
            .entry("llm")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .expect("inserted llm table");
        // Precedence: proposal explicit/snapshotted -> model default_* -> MiningDefaults::fill_for_arena
        if let Some(effort) = proposal
            .reasoning_effort
            .or(model.default_reasoning_effort.as_deref())
        {
            llm.insert(
                "reasoning_effort".into(),
                toml::Value::String(effort.to_owned()),
            );
        }
        if let Some(temp) = proposal.temperature.or(model.default_temperature) {
            llm.insert("temperature".into(), toml::Value::Float(temp));
        }
        if let Some(batch_size) = proposal
            .batch_size
            .or(model.default_batch_size.map(|v| v as usize))
        {
            llm.insert("batch_size".into(), toml::Value::Integer(batch_size as i64));
        }
        for (key, value) in [
            ("max_tokens", model.default_max_tokens),
            ("timeout_secs", model.timeout_secs),
            ("max_retries", model.max_retries),
        ] {
            if let Some(value) = value {
                llm.entry(key).or_insert(toml::Value::Integer(value.into()));
            }
        }
        if let Some(toml::Value::String(value)) = llm.get_mut("reasoning_effort") {
            if value.trim().is_empty() {
                llm.remove("reasoning_effort");
            } else {
                *value = value.trim().to_owned();
            }
        }
        validate_effort(llm, model)?;
    }

    defaults.fill_for_arena(&mut table, arena, proposal.style_gate)?;

    // Sanitize [llm] after filling site defaults
    let llm = table
        .entry("llm")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .ok_or_else(|| JobsError::Invalid("mining defaults [llm] must be a table".into()))?;
    llm.remove("endpoint");
    llm.remove("model");
    llm.remove("api_key");
    llm.remove("api_key_env");
    if let Some(toml::Value::String(value)) = llm.get_mut("reasoning_effort") {
        if value.trim().is_empty() {
            llm.remove("reasoning_effort");
        } else {
            *value = value.trim().to_owned();
        }
    }
    validate_effort(llm, model)?;
    let effective_batch_size = llm
        .get("batch_size")
        .and_then(toml::Value::as_integer)
        .and_then(|v| usize::try_from(v).ok())
        .filter(|&v| v > 0)
        .unwrap_or(qsuite_mining::LlmConfig::default().batch_size);

    // Monotonically tighten complexity_gate and quality_gate (including arena admission gates)
    let mut base_config = qsuite_mining::MineConfig::deserialize_toml(
        &toml::to_string(&table)
            .map_err(|_| JobsError::Invalid("could not encode base mining defaults".into()))?,
    )
    .map_err(|e| JobsError::Invalid(e.to_string()))?;
    arena.tighten_quality_gate(&mut base_config.quality_gate);

    let effective_nodes = proposal
        .max_ast_nodes
        .map(|req| base_config.complexity_gate.max_ast_nodes.min(req))
        .unwrap_or(base_config.complexity_gate.max_ast_nodes);
    let effective_depth = proposal
        .max_ast_depth
        .map(|req| base_config.complexity_gate.max_ast_depth.min(req))
        .unwrap_or(base_config.complexity_gate.max_ast_depth);
    let effective_turnover = match (
        base_config.quality_gate.max_two_sided_turnover,
        proposal.max_two_sided_turnover,
    ) {
        (Some(def), Some(req)) => Some(def.min(req)),
        (None, Some(req)) => Some(req),
        (def, None) => def,
    };
    let effective_auto_flip =
        base_config.quality_gate.auto_flip_sign && proposal.auto_flip_sign.unwrap_or(true);
    let mut effective_excluded_groups = base_config.llm.exclude_field_groups.clone();
    for g in proposal.excluded_field_groups {
        if !effective_excluded_groups
            .iter()
            .any(|existing| existing == g)
        {
            effective_excluded_groups.push(g.clone());
        }
    }

    {
        let complexity = table
            .entry("complexity_gate")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| JobsError::Invalid("complexity_gate must be a table".into()))?;
        complexity.insert(
            "max_ast_nodes".into(),
            toml::Value::Integer(effective_nodes as i64),
        );
        complexity.insert(
            "max_ast_depth".into(),
            toml::Value::Integer(effective_depth as i64),
        );
    }
    {
        let quality = table
            .entry("quality_gate")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| JobsError::Invalid("quality_gate must be a table".into()))?;
        if !effective_auto_flip {
            quality.insert("auto_flip_sign".into(), toml::Value::Boolean(false));
        }
        quality.insert(
            "min_ic_periods".into(),
            toml::Value::Integer(base_config.quality_gate.min_ic_periods as i64),
        );
        quality.insert(
            "min_rank_ic_mean".into(),
            toml::Value::Float(base_config.quality_gate.min_rank_ic_mean),
        );
        quality.insert(
            "min_rank_ic_ann_ir".into(),
            toml::Value::Float(base_config.quality_gate.min_rank_ic_ann_ir),
        );
        if let Some(turnover) = effective_turnover {
            quality.insert(
                "max_two_sided_turnover".into(),
                toml::Value::Float(turnover),
            );
        }
        quality.insert(
            "min_margin_bps".into(),
            toml::Value::Float(base_config.quality_gate.min_margin_bps),
        );
        if let Some(floor) = base_config.quality_gate.min_rank_autocorr_1d {
            quality.insert("min_rank_autocorr_1d".into(), toml::Value::Float(floor));
        }
    }

    let market = arena
        .market
        .parse::<qsuite_core::MarketDomain>()
        .map_err(|e| JobsError::Invalid(e.to_string()))?;

    // Research brief injected into [llm].extra_prompt + hard exclude_field_groups
    let brief = format_targeted_research_brief_full(&TargetedResearchBrief {
        market,
        topic: proposal.topic,
        preferred_field_groups: proposal.preferred_field_groups,
        excluded_field_groups: &effective_excluded_groups,
        guidance_notes: proposal.guidance_notes,
        max_two_sided_turnover: proposal
            .max_two_sided_turnover
            .map(|_| effective_turnover.unwrap_or(1.20)),
        max_ast_nodes: proposal.max_ast_nodes.map(|_| effective_nodes),
        max_ast_depth: proposal.max_ast_depth.map(|_| effective_depth),
        auto_flip_sign: (!effective_auto_flip).then_some(false),
        style_gate: base_config.style_gate,
    });
    let llm_tbl = table["llm"].as_table_mut().expect("llm table");
    llm_tbl.insert("extra_prompt".into(), toml::Value::String(brief));
    if !effective_excluded_groups.is_empty() {
        llm_tbl.insert(
            "exclude_field_groups".into(),
            toml::Value::Array(
                effective_excluded_groups
                    .iter()
                    .cloned()
                    .map(toml::Value::String)
                    .collect(),
            ),
        );
    }

    // Hard lock [eval] to arena contract
    {
        let eval = table
            .entry("eval")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| JobsError::Invalid("eval must be a table".into()))?;
        eval.insert("start_date".into(), arena.start_date.clone().into());
        eval.insert("end_date".into(), arena.end_date.clone().into());
        eval.insert("universe".into(), arena.universe.clone().into());
        eval.insert("benchmark".into(), arena.benchmark.clone().into());
        eval.insert("min_list_days".into(), arena.min_list_days.into());
        eval.insert("neutralize".into(), arena.neutralize.clone().into());
        eval.insert("exec_price".into(), arena.exec_price.clone().into());
        eval.insert("ic_horizon".into(), i64::from(arena.ic_horizon).into());
    }

    // Hard cap [budget]: max_candidates + max_rounds (locked to proposal)
    let effective_max_candidates = proposal.max_candidates;
    let effective_max_rounds = proposal.max_rounds.unwrap_or_else(|| {
        effective_max_candidates
            .div_ceil(effective_batch_size)
            .saturating_add(2)
    });
    {
        let budget = table
            .entry("budget")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .ok_or_else(|| JobsError::Invalid("budget must be a table".into()))?;
        budget.insert(
            "max_candidates".into(),
            toml::Value::Integer(effective_max_candidates as i64),
        );
        budget.insert(
            "max_rounds".into(),
            toml::Value::Integer(effective_max_rounds as i64),
        );
    }

    let effort = table["llm"]
        .as_table()
        .and_then(reasoning_effort)
        .map(str::to_owned);
    let snapshot_toml = toml::to_string(&table)
        .map_err(|_| JobsError::Invalid("could not encode targeted mining TOML".into()))?;
    let parsed = qsuite_mining::MineConfig::deserialize_toml(&snapshot_toml)
        .map_err(|e| JobsError::Invalid(e.to_string()))?;
    parsed
        .validate_parameters_for_market(market)
        .map_err(|e| JobsError::Invalid(e.to_string()))?;
    Ok(SynthesizedProposalConfig {
        snapshot_toml,
        parsed,
        reasoning_effort: effort,
        effective_batch_size,
        effective_max_rounds,
    })
}

struct LaunchProposalCtx<'a> {
    defaults: &'a crate::MiningDefaults,
    usd_to_cny: Decimal,
    fallback_usd_to_cny: Decimal,
    configured_providers: &'a HashSet<String>,
    arena: &'a qsuite_factor_service::MiningArenaRecord,
    model: &'a crate::LlmModelRecord,
    raw: &'a RawProposalRow,
    expected_config_hash: Option<&'a str>,
    reviewer_subject: &'a str,
    review_note: Option<&'a str>,
}

fn launch_proposal_in(
    tx: &rusqlite::Transaction<'_>,
    ctx: LaunchProposalCtx<'_>,
) -> Result<LlmMiningProposalRecord> {
    let synth = synthesize_targeted_mine_config(
        ctx.defaults,
        ctx.arena,
        ctx.model,
        &ctx.raw.as_synthesis_input(),
    )?;
    let job_max_total_cost = ctx
        .raw
        .max_total_cost
        .map(|usd| cost_usd_to_currency(usd, &ctx.model.schedule.currency, ctx.usd_to_cny))
        .transpose()?;

    // Only after model + credentials + execution config are verified valid, check the
    // optimistic lock hash computed from the exact final execution config.
    if let Some(expected) = ctx.expected_config_hash {
        let current_hash = hash_synthesized_config(HashSynthesizedInput {
            arena: ctx.arena,
            model: ctx.model,
            synth: &synth,
            defaults_window_secs: ctx.defaults.window_secs,
            max_total_cost: ctx.raw.max_total_cost,
            job_max_total_cost,
            max_total_output_tokens: ctx.raw.max_total_output_tokens,
            model_available: true,
        });
        if expected != current_hash {
            return Err(JobsError::Conflict(
                "proposal effective configuration has changed since review; refresh and re-confirm"
                    .into(),
            ));
        }
    }

    let title = ctx
        .raw
        .title
        .clone()
        .unwrap_or_else(|| format!("定向挖掘: {}", ctx.raw.topic));
    let submit_req = SubmitMiningJobRequest {
        mining_arena_id: ctx.arena.id,
        model_id: ctx.model.id,
        title: Some(title),
        config_toml: None,
        config_path: None,
        extra_prompt: None,
        cost_policy: CostPolicy {
            max_cost_per_factor: None,
            window_secs: ctx.defaults.window_secs,
            max_total_cost: job_max_total_cost,
            max_total_output_tokens: ctx.raw.max_total_output_tokens,
        },
    };
    let job = Store::submit_in(
        tx,
        &submit_req,
        &synth.snapshot_toml,
        synth.reasoning_effort.as_deref(),
        ctx.raw.submitted_by.as_deref(),
        Some(1),
    )?;
    let stamp = timestamp(Utc::now());
    tx.execute(
        "UPDATE llm_mining_proposals
         SET status = 'approved',
             approved_model_id = ?2,
             job_id = ?3,
             task_id = ?4,
             reviewer_subject = ?5,
             review_note = ?6,
             reviewed_at = ?7,
             updated_at = ?7
         WHERE id = ?1",
        params![
            ctx.raw.id,
            ctx.model.id,
            job.id,
            job.id.to_string(),
            ctx.reviewer_subject,
            ctx.review_note,
            &stamp,
        ],
    )?;
    Ok(load_proposal_in(
        tx,
        ctx.raw.id,
        ctx.fallback_usd_to_cny,
        Some(ctx.configured_providers),
    )?
    .record)
}

impl JobManager {
    pub fn list_available_llm_models(&self) -> Result<Vec<PublicLlmModelOption>> {
        let providers: HashMap<String, (String, bool)> = self
            .list_providers_with_key_status()?
            .into_iter()
            .filter(|p| p.api_key_configured)
            .map(|p| {
                let requires_approval = p.provider.input.requires_approval.unwrap_or(true);
                (
                    p.provider.input.id,
                    (p.provider.input.name, requires_approval),
                )
            })
            .collect();
        let configured_ids: HashSet<String> = providers.keys().cloned().collect();
        let default_id =
            Store::find_default_available_model_in(&self.db_pool().read(), &configured_ids)
                .ok()
                .map(|m| m.id);
        let models = self.store().list_models()?;
        Ok(models
            .into_iter()
            .filter_map(|model| {
                let (provider_name, requires_approval) = providers.get(&model.provider_id)?.clone();
                let rates = &model.schedule.default_tier;
                Some(PublicLlmModelOption {
                    id: model.id,
                    provider_id: model.provider_id.clone(),
                    provider_name,
                    api_model: model.api_model.clone(),
                    display_name: model.display_name.clone(),
                    is_default: default_id == Some(model.id),
                    requires_approval,
                    supports_temperature: model.supports_temperature,
                    default_temperature: model.default_temperature,
                    reasoning_efforts: model.reasoning_efforts.clone(),
                    default_reasoning_effort: model.default_reasoning_effort.clone(),
                    default_batch_size: model.default_batch_size,
                    currency: model.schedule.currency.clone(),
                    reference_rates: PublicLlmReferenceRates {
                        input_cache_hit_per_1m: rates.input_cache_hit_per_1m,
                        input_cache_miss_per_1m: rates.input_cache_miss_per_1m,
                        output_per_1m: rates.output_per_1m,
                    },
                })
            })
            .collect())
    }

    pub fn create_llm_mining_proposal(
        &self,
        actor: &TaskActor,
        subject: &str,
        arena_target: &str,
        input: CreateLlmMiningProposalInput,
    ) -> Result<LlmMiningProposalRecord> {
        if matches!(actor, TaskActor::ReadOnly) {
            return Err(JobsError::Forbidden(
                "readonly token cannot create llm mining proposals".into(),
            ));
        }
        let topic = input.topic.trim().to_owned();
        if topic.is_empty() {
            return Err(JobsError::Invalid("topic must not be blank".into()));
        }
        let Some(model_id) = input.requested_model_id else {
            return Err(JobsError::Invalid(
                "requested_model_id is required; query GET /api/capabilities for available models"
                    .into(),
            ));
        };
        if model_id <= 0 {
            return Err(JobsError::Invalid(
                "requested_model_id must be positive".into(),
            ));
        }
        let title = clean_opt_text(input.title.as_deref());
        let guidance_notes = clean_opt_text(input.guidance_notes.as_deref());
        let preferred_groups = normalize_preferred_field_groups(&input.preferred_field_groups)
            .map_err(JobsError::Invalid)?;
        let excluded_groups = normalize_excluded_field_groups(&input.excluded_field_groups)
            .map_err(JobsError::Invalid)?;
        let overlap: Vec<&str> = preferred_groups
            .iter()
            .filter(|g| excluded_groups.iter().any(|ex| ex == *g))
            .map(String::as_str)
            .collect();
        if !overlap.is_empty() {
            return Err(JobsError::Invalid(format!(
                "preferred_field_groups and excluded_field_groups cannot overlap: {}",
                overlap.join(", ")
            )));
        }
        let max_two_sided_turnover = validate_turnover(input.max_two_sided_turnover)?;
        let style_gate = StyleGateConfig {
            min_corr_vol: input.min_corr_vol,
            min_corr_size: input.min_corr_size,
            max_corr_vol: input.max_corr_vol,
            max_abs_corr_vol: input.max_abs_corr_vol,
            max_corr_size: input.max_corr_size,
            max_abs_corr_size: input.max_abs_corr_size,
        };
        if input.max_ast_nodes.is_some_and(|n| n < 4) {
            return Err(JobsError::Invalid("max_ast_nodes must be >= 4".into()));
        }
        if input.max_ast_depth.is_some_and(|d| d < 2) {
            return Err(JobsError::Invalid("max_ast_depth must be >= 2".into()));
        }
        let max_candidates = validate_max_candidates(input.max_candidates)?;
        if input.max_rounds == Some(0) {
            return Err(JobsError::Invalid("max_rounds must be >= 1".into()));
        }
        let max_total_cost = validate_positive_decimal(input.max_total_cost, "max_total_cost")?;
        if input.max_total_output_tokens == Some(0) {
            return Err(JobsError::Invalid(
                "max_total_output_tokens must be >= 1".into(),
            ));
        }
        let reasoning_effort = clean_opt_text(input.reasoning_effort.as_deref());
        let temperature = validate_temperature(input.temperature)?;
        let batch_size = validate_batch_size(input.batch_size)?;
        let groups_json = if preferred_groups.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&preferred_groups)?)
        };
        let excluded_groups_json = if excluded_groups.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&excluded_groups)?)
        };
        let auto_flip_sign = input.auto_flip_sign;
        let this = self.clone();
        let fallback_usd_to_cny = self.inner.cfg.usd_to_cny;
        let submitted_by = actor.submitted_by().map(str::to_owned);
        let subject = subject.trim().to_owned();
        let arena_target = arena_target.to_owned();
        let (record, auto_launched) = self.db_pool().write_tx(move |tx| {
            let arena = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
            let market = arena
                .market
                .parse::<qsuite_core::MarketDomain>()
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            style_gate
                .validate_for_market(market, &arena.universe)
                .map_err(JobsError::Invalid)?;
            if arena.status != MiningArenaStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "mining arena {:?} is archived and read-only",
                    arena.name
                )));
            }
            // Re-verify model + provider credentials AFTER acquiring SQLite write lock (zero TOCTOU).
            let (model, provider) = match Store::find_model_in(tx, model_id) {
                Ok(m) => {
                    let provider = Store::find_provider_in(tx, &m.provider_id)?;
                    if !this.provider_credentials_ready(&provider)? {
                        return Err(JobsError::Invalid(format!(
                            "requested model_id {model_id} is unavailable; query GET /api/capabilities for available models"
                        )));
                    }
                    (m, provider)
                }
                Err(JobsError::NotFound(_)) => {
                    return Err(JobsError::Invalid(format!(
                        "requested model_id {model_id} is unavailable; query GET /api/capabilities for available models"
                    )));
                }
                Err(e) => return Err(e),
            };
            validate_model_params(&model, reasoning_effort.as_deref(), temperature)?;

            // Freeze effective execution parameters at proposal creation time so later model/site
            // default edits cannot silently alter pending proposals.
            let defaults = Store::mining_defaults_in(tx)?;
            let usd_to_cny = Store::effective_usd_to_cny_in(tx, fallback_usd_to_cny);
            let site_defaults = SiteLlmDefaults::from_defaults(&defaults);
            let frozen_effort = reasoning_effort
                .or_else(|| clean_opt_text(model.default_reasoning_effort.as_deref()));
            let frozen_temp = if model.supports_temperature {
                temperature
                    .or(model.default_temperature)
                    .or(site_defaults.temperature)
            } else {
                None
            };
            let frozen_batch_size = batch_size
                .or(model.default_batch_size.map(|v| v as usize))
                .unwrap_or(site_defaults.batch_size);
            let frozen_max_rounds = input.max_rounds.unwrap_or_else(|| {
                max_candidates
                    .div_ceil(frozen_batch_size.max(1))
                    .saturating_add(2)
            });

            // Validate the full synthesized execution config BEFORE inserting any row so manual-
            // approval proposals fail closed with 400 + zero writes identically to auto-approved
            // ones (e.g. when site MiningDefaults carry style_gate thresholds incompatible with
            // crypto or all-etf arenas).
            synthesize_targeted_mine_config(
                &defaults,
                &arena,
                &model,
                &ProposalSynthesisInput {
                    topic: &topic,
                    preferred_field_groups: &preferred_groups,
                    excluded_field_groups: &excluded_groups,
                    guidance_notes: guidance_notes.as_deref(),
                    max_two_sided_turnover,
                    max_ast_nodes: input.max_ast_nodes,
                    max_ast_depth: input.max_ast_depth,
                    auto_flip_sign,
                    style_gate,
                    max_candidates,
                    max_rounds: Some(frozen_max_rounds),
                    reasoning_effort: frozen_effort.as_deref(),
                    temperature: frozen_temp,
                    batch_size: Some(frozen_batch_size),
                },
            )?;

            let stamp = timestamp(Utc::now());
            tx.execute(
                "INSERT INTO llm_mining_proposals(
                    mining_arena_id, status, submitted_by, submitted_by_subject,
                    title, topic, preferred_field_groups_json, excluded_field_groups_json, guidance_notes,
                    max_two_sided_turnover, max_ast_nodes, max_ast_depth,
                    auto_flip_sign, min_corr_vol, min_corr_size,
                    max_corr_vol, max_abs_corr_vol, max_corr_size, max_abs_corr_size,
                    max_candidates, max_rounds, max_total_cost, max_total_output_tokens,
                    requested_model_id, reasoning_effort, temperature, batch_size, model_explicit,
                    created_at, updated_at
                 ) VALUES (?1, 'pending', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, 1, ?27, ?27)",
                params![
                    arena.id,
                    submitted_by,
                    subject,
                    title,
                    topic,
                    groups_json,
                    excluded_groups_json,
                    guidance_notes,
                    max_two_sided_turnover,
                    input.max_ast_nodes.map(|v| v as i64),
                    input.max_ast_depth.map(|v| v as i64),
                    auto_flip_sign.map(i64::from),
                    style_gate.min_corr_vol,
                    style_gate.min_corr_size,
                    style_gate.max_corr_vol,
                    style_gate.max_abs_corr_vol,
                    style_gate.max_corr_size,
                    style_gate.max_abs_corr_size,
                    max_candidates as i64,
                    frozen_max_rounds as i64,
                    max_total_cost.map(|d| d.to_string()),
                    input.max_total_output_tokens,
                    model_id,
                    frozen_effort,
                    frozen_temp,
                    frozen_batch_size as i64,
                    &stamp,
                ],
            )?;
            let id = tx.last_insert_rowid();
            let configured_providers = this.configured_provider_ids_in(tx)?;
            if provider.requires_approval == Some(false) {
                let raw = load_raw_proposal_in(tx, id)?;
                let approved = launch_proposal_in(
                    tx,
                    LaunchProposalCtx {
                        defaults: &defaults,
                        usd_to_cny,
                        fallback_usd_to_cny,
                        configured_providers: &configured_providers,
                        arena: &arena,
                        model: &model,
                        raw: &raw,
                        expected_config_hash: None,
                        reviewer_subject: "auto",
                        review_note: Some("auto-approved"),
                    },
                )?;
                Ok((approved, true))
            } else {
                Ok((
                    load_proposal_in(tx, id, fallback_usd_to_cny, Some(&configured_providers))?
                        .record,
                    false,
                ))
            }
        })?;
        if auto_launched {
            self.inner.wake.notify_one();
            self.inner.autoscaler.wake.notify_one();
        }
        Ok(record)
    }

    pub fn list_llm_mining_proposals(
        &self,
        actor: &TaskActor,
        query: ListLlmMiningProposalsQuery,
    ) -> Result<Vec<LlmMiningProposalRecord>> {
        if !(1..=200).contains(&query.limit) {
            return Err(JobsError::Invalid("limit must be in 1..=200".into()));
        }
        let conn = self.db_pool().read();
        let tx = conn.unchecked_transaction()?;
        let configured_providers = self.configured_provider_ids_in(&tx)?;
        let arena_id = match query
            .arena
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(target) => Some(FactorService::resolve_mining_arena_in(&tx, target)?.id),
            None => None,
        };
        let owner_filter = match actor {
            TaskActor::Research { principal_id } => Some(principal_id.as_str()),
            TaskActor::Admin | TaskActor::ReadOnly => None,
        };
        let status_filter = query.status.map(|s| s.as_str());
        let raw_rows: Vec<RawProposalRow> = {
            let mut stmt = tx.prepare(&format!(
                "{PROPOSAL_SELECT}
                 WHERE (?1 IS NULL OR p.status = ?1)
                   AND (?2 IS NULL OR p.mining_arena_id = ?2)
                   AND (?3 IS NULL OR p.submitted_by = ?3)
                 ORDER BY p.created_at DESC, p.id DESC
                 LIMIT ?4 OFFSET ?5"
            ))?;
            let mapped = stmt.query_map(
                params![
                    status_filter,
                    arena_id,
                    owner_filter,
                    query.limit as i64,
                    query.offset as i64,
                ],
                decode_raw_proposal_row,
            )?;
            let mut rows = Vec::new();
            for r in mapped {
                rows.push(r?);
            }
            rows
        };
        let mut ctx =
            ProposalHydrationCtx::new(&tx, self.inner.cfg.usd_to_cny, Some(&configured_providers))?;
        Ok(raw_rows
            .into_iter()
            .map(|r| ctx.hydrate(r).record)
            .collect())
    }

    pub fn get_llm_mining_proposal(
        &self,
        actor: &TaskActor,
        proposal_id: i64,
    ) -> Result<LlmMiningProposalRecord> {
        let conn = self.db_pool().read();
        let configured_providers = self.configured_provider_ids_in(&conn)?;
        let row = load_proposal_in(
            &conn,
            proposal_id,
            self.inner.cfg.usd_to_cny,
            Some(&configured_providers),
        )?;
        check_proposal_visibility(actor, &row)?;
        Ok(row.record)
    }

    pub fn cancel_llm_mining_proposal(
        &self,
        actor: &TaskActor,
        proposal_id: i64,
    ) -> Result<LlmMiningProposalRecord> {
        if matches!(actor, TaskActor::ReadOnly) {
            return Err(JobsError::Forbidden(
                "readonly token cannot cancel llm mining proposals".into(),
            ));
        }
        let actor_tx = actor.clone();
        let fallback_usd_to_cny = self.inner.cfg.usd_to_cny;
        let (record, signal_task) = self.db_pool().write_tx(move |tx| {
            let row = load_proposal_in(tx, proposal_id, fallback_usd_to_cny, None)?;
            check_proposal_visibility(&actor_tx, &row)?;
            let stamp = timestamp(Utc::now());
            let mut to_signal = None;
            match row.record.status {
                LlmMiningProposalStatus::Pending => {
                    tx.execute(
                        "UPDATE llm_mining_proposals SET status = 'cancelled', updated_at = ?2 WHERE id = ?1",
                        params![proposal_id, &stamp],
                    )?;
                }
                LlmMiningProposalStatus::Approved => {
                    let Some(job_id) = row.record.job_id else {
                        return Err(JobsError::Conflict(
                            "approved proposal has no linked job".into(),
                        ));
                    };
                    let task = TaskStore::get_task_in(tx, job_id)?
                        .ok_or(JobsError::NotFound("job"))?;
                    let next = match task.status {
                        TaskStatus::Running | TaskStatus::Pausing => Some(TaskStatus::Cancelling),
                        TaskStatus::Queued | TaskStatus::Paused => Some(TaskStatus::Cancelled),
                        TaskStatus::Cancelling => None,
                        TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled => {
                            return Err(JobsError::Conflict(
                                "linked mining job is already finished".into(),
                            ));
                        }
                    };
                    let updated_task = if let Some(next_status) = next {
                        tx.execute(
                            "UPDATE tasks SET stop_reason = 'user_stopped', updated_at = ?1 WHERE task_id = ?2",
                            params![&stamp, job_id],
                        )?;
                        TaskStore::transition_task_state_in(
                            tx,
                            job_id,
                            task.state_version,
                            next_status,
                            &stamp,
                        )?
                    } else {
                        task
                    };
                    FactorService::stop_cancelled_mining_run_in(tx, job_id, updated_task.run_epoch)?;
                    tx.execute(
                        "UPDATE llm_mining_proposals SET status = 'cancelled', updated_at = ?2 WHERE id = ?1",
                        params![proposal_id, &stamp],
                    )?;
                    to_signal = Some(updated_task);
                }
                LlmMiningProposalStatus::Rejected | LlmMiningProposalStatus::Cancelled => {
                    return Err(JobsError::Conflict(format!(
                        "proposal #{proposal_id} is already {}",
                        row.record.status.as_str()
                    )));
                }
            }
            Ok((
                load_proposal_in(tx, proposal_id, fallback_usd_to_cny, None)?.record,
                to_signal,
            ))
        })?;
        if let Some(task) = signal_task {
            let finalized = self.signal_cancel_and_finalize_inactive(&task)?;
            self.inner.wake.notify_one();
            if finalized {
                return self.get_llm_mining_proposal(actor, proposal_id);
            }
        }
        Ok(record)
    }

    pub fn reject_llm_mining_proposal(
        &self,
        actor: &TaskActor,
        reviewer_subject: &str,
        proposal_id: i64,
        input: RejectLlmMiningProposalInput,
    ) -> Result<LlmMiningProposalRecord> {
        if !actor.is_admin() {
            return Err(JobsError::Forbidden(
                "rejecting llm mining proposals requires admin role".into(),
            ));
        }
        let reviewer = reviewer_subject.trim().to_owned();
        let review_note = clean_opt_text(input.review_note.as_deref());
        let fallback_usd_to_cny = self.inner.cfg.usd_to_cny;
        self.db_pool().write_tx(move |tx| {
            let row = load_proposal_in(tx, proposal_id, fallback_usd_to_cny, None)?;
            if row.record.status != LlmMiningProposalStatus::Pending {
                return Err(JobsError::Conflict(format!(
                    "proposal #{proposal_id} is already {}",
                    row.record.status.as_str()
                )));
            }
            let stamp = timestamp(Utc::now());
            tx.execute(
                "UPDATE llm_mining_proposals
                 SET status = 'rejected', reviewer_subject = ?2, review_note = ?3,
                     reviewed_at = ?4, updated_at = ?4
                 WHERE id = ?1",
                params![proposal_id, reviewer, review_note, &stamp],
            )?;
            Ok(load_proposal_in(tx, proposal_id, fallback_usd_to_cny, None)?.record)
        })
    }

    pub fn approve_llm_mining_proposal(
        &self,
        actor: &TaskActor,
        reviewer_subject: &str,
        proposal_id: i64,
        input: ApproveLlmMiningProposalInput,
    ) -> Result<LlmMiningProposalRecord> {
        if !actor.is_admin() {
            return Err(JobsError::Forbidden(
                "approving llm mining proposals requires admin role".into(),
            ));
        }
        let fallback_usd_to_cny = self.inner.cfg.usd_to_cny;
        let reviewer = reviewer_subject.trim().to_owned();
        let review_note = clean_opt_text(input.review_note.as_deref());
        let expected_config_hash = clean_opt_text(input.expected_config_hash.as_deref());
        let this = self.clone();
        let record = self.db_pool().write_tx(move |tx| {
            // Re-read provider credentials, defaults, FX rate, and raw proposal inside the SQLite
            // write transaction so concurrent key clearance or config drift cannot race approval.
            let configured_providers = this.configured_provider_ids_in(tx)?;
            let defaults = Store::mining_defaults_in(tx)?;
            let usd_to_cny = Store::effective_usd_to_cny_in(tx, fallback_usd_to_cny);
            let raw = load_raw_proposal_in(tx, proposal_id)?;
            if raw.status != LlmMiningProposalStatus::Pending {
                return Err(JobsError::Conflict(format!(
                    "proposal #{proposal_id} is already {}",
                    raw.status.as_str()
                )));
            }
            let arena = FactorService::resolve_mining_arena_in(
                tx,
                &raw.mining_arena_id.to_string(),
            )?;
            if arena.status != MiningArenaStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "mining arena {:?} is archived and read-only",
                    arena.name
                )));
            }

            // Priority rule: 400 (missing/deleted model, unconfigured/cleared credentials, or
            // incompatible model parameters) strictly takes precedence over 409 (config drift).
            let model = match raw.requested_model_id {
                Some(model_id) => {
                    let m = match Store::find_model_in(tx, model_id) {
                        Ok(m) => m,
                        Err(JobsError::NotFound(_)) => {
                            return Err(JobsError::Invalid(format!(
                                "requested model_id {model_id} no longer exists; reject this proposal and resubmit"
                            )));
                        }
                        Err(e) => return Err(e),
                    };
                    let provider = Store::find_provider_in(tx, &m.provider_id)?;
                    if !this.provider_credentials_ready(&provider)? {
                        return Err(JobsError::Invalid(format!(
                            "requested model {} is unavailable (provider credentials not configured); reject this proposal or configure provider first",
                            m.display_name
                        )));
                    }
                    m
                }
                None if raw.model_explicit => {
                    return Err(JobsError::Invalid(
                        "requested model no longer exists; reject this proposal and resubmit"
                            .into(),
                    ));
                }
                // Legacy pre-v24 pending proposal without explicit model_id: smooth default fallback.
                None => Store::find_default_available_model_in(tx, &configured_providers)?,
            };

            launch_proposal_in(
                tx,
                LaunchProposalCtx {
                    defaults: &defaults,
                    usd_to_cny,
                    fallback_usd_to_cny,
                    configured_providers: &configured_providers,
                    arena: &arena,
                    model: &model,
                    raw: &raw,
                    expected_config_hash: expected_config_hash.as_deref(),
                    reviewer_subject: &reviewer,
                    review_note: review_note.as_deref(),
                },
            )
        })?;
        self.inner.wake.notify_one();
        self.inner.autoscaler.wake.notify_one();
        Ok(record)
    }
}
