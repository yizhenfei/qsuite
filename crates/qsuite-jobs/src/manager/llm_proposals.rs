use super::*;
use qsuite_factor_service::MiningArenaStatus;
use qsuite_mining::{format_targeted_research_brief_for_market, normalize_preferred_field_groups};
use qsuite_storage::tasks::{TaskStatus, TaskStore};
use rusqlite::{Connection, OptionalExtension, Row, params};
use rust_decimal::Decimal;
use std::fmt;
use std::str::FromStr;

const DEFAULT_MAX_CANDIDATES: usize = 48;
const MAX_CANDIDATES_LIMIT: usize = 1000;

fn default_max_candidates() -> usize {
    DEFAULT_MAX_CANDIDATES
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
    pub guidance_notes: Option<String>,
    #[serde(default)]
    pub max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    pub max_ast_nodes: Option<usize>,
    #[serde(default)]
    pub max_ast_depth: Option<usize>,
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
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApproveLlmMiningProposalInput {
    pub model_id: Option<i64>,
    pub batch_size: Option<usize>,
    pub max_candidates: Option<usize>,
    pub max_rounds: Option<usize>,
    #[serde(default, deserialize_with = "deserialize_opt_exact_decimal")]
    pub max_total_cost: Option<Decimal>,
    pub max_total_output_tokens: Option<u64>,
    pub review_note: Option<String>,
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
    pub guidance_notes: Option<String>,
    pub max_two_sided_turnover: Option<f64>,
    pub max_ast_nodes: Option<usize>,
    pub max_ast_depth: Option<usize>,
    pub max_candidates: usize,
    pub max_rounds: Option<usize>,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub max_total_cost: Option<Decimal>,
    pub max_total_output_tokens: Option<u64>,
    pub requested_model_id: Option<i64>,
    pub approved_model_id: Option<i64>,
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

struct StoredProposalRow {
    submitted_by: Option<String>,
    record: LlmMiningProposalRecord,
}

const PROPOSAL_SELECT: &str = "SELECT
    p.id, p.mining_arena_id, COALESCE(a.name, '') AS mining_arena_name,
    p.status, p.submitted_by, p.submitted_by_subject, p.title, p.topic,
    p.preferred_field_groups_json, p.guidance_notes,
    p.max_two_sided_turnover, p.max_ast_nodes, p.max_ast_depth,
    p.max_candidates, p.max_rounds, p.max_total_cost, p.max_total_output_tokens,
    p.requested_model_id, p.approved_model_id, p.job_id, p.task_id,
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

fn decode_proposal_row(row: &Row<'_>) -> rusqlite::Result<StoredProposalRow> {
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
    let record = LlmMiningProposalRecord {
        id: row.get("id")?,
        mining_arena_id: row.get("mining_arena_id")?,
        mining_arena_name: row.get("mining_arena_name")?,
        status,
        submitted_by_subject: row.get("submitted_by_subject")?,
        title: row.get("title")?,
        topic: row.get("topic")?,
        preferred_field_groups,
        guidance_notes: row.get("guidance_notes")?,
        max_two_sided_turnover: row.get("max_two_sided_turnover")?,
        max_ast_nodes: row
            .get::<_, Option<i64>>("max_ast_nodes")?
            .map(|v| v as usize),
        max_ast_depth: row
            .get::<_, Option<i64>>("max_ast_depth")?
            .map(|v| v as usize),
        max_candidates: row.get::<_, i64>("max_candidates")? as usize,
        max_rounds: row.get::<_, Option<i64>>("max_rounds")?.map(|v| v as usize),
        max_total_cost,
        max_total_output_tokens: row.get("max_total_output_tokens")?,
        requested_model_id: row.get("requested_model_id")?,
        approved_model_id: row.get("approved_model_id")?,
        job_id,
        task_id: row.get("task_id")?,
        reviewer_subject: row.get("reviewer_subject")?,
        review_note: row.get("review_note")?,
        reviewed_at: row.get("reviewed_at")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        job_progress,
    };
    Ok(StoredProposalRow {
        submitted_by: row.get("submitted_by")?,
        record,
    })
}

fn load_proposal_in(conn: &Connection, id: i64) -> Result<StoredProposalRow> {
    conn.query_row(
        &format!("{PROPOSAL_SELECT} WHERE p.id = ?1"),
        [id],
        decode_proposal_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("llm_mining_proposal"))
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
    arena: &qsuite_factor_service::MiningArenaRecord,
    model: &crate::LlmModelRecord,
    proposal: &LlmMiningProposalRecord,
    approve: &ApproveLlmMiningProposalInput,
) -> Result<(String, Option<String>, usize)> {
    let mut table = toml::Table::new();
    {
        let llm = table
            .entry("llm")
            .or_insert_with(|| toml::Value::Table(toml::Table::new()))
            .as_table_mut()
            .expect("inserted llm table");
        if let Some(effort) = &model.default_reasoning_effort {
            llm.entry("reasoning_effort")
                .or_insert_with(|| toml::Value::String(effort.clone()));
        }
        if let Some(value) = model.default_temperature {
            llm.entry("temperature")
                .or_insert(toml::Value::Float(value));
        }
        for (key, value) in [
            ("max_tokens", model.default_max_tokens),
            ("batch_size", model.default_batch_size),
            ("timeout_secs", model.timeout_secs),
            ("max_retries", model.max_retries),
        ] {
            if let Some(value) = value {
                llm.entry(key).or_insert(toml::Value::Integer(value.into()));
            }
        }
        if let Some(batch_size) = approve.batch_size {
            llm.insert("batch_size".into(), toml::Value::Integer(batch_size as i64));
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

    defaults.fill_missing(&mut table)?;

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

    // Soft-guidance prompt brief injected into [llm].extra_prompt
    let brief = format_targeted_research_brief_for_market(
        market,
        &proposal.topic,
        &proposal.preferred_field_groups,
        proposal.guidance_notes.as_deref(),
        proposal
            .max_two_sided_turnover
            .map(|_| effective_turnover.unwrap_or(1.20)),
        proposal.max_ast_nodes.map(|_| effective_nodes),
        proposal.max_ast_depth.map(|_| effective_depth),
    );
    table["llm"]
        .as_table_mut()
        .expect("llm table")
        .insert("extra_prompt".into(), toml::Value::String(brief));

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
    }

    // Hard cap [budget]: max_candidates + max_rounds
    let effective_max_candidates = approve.max_candidates.unwrap_or(proposal.max_candidates);
    let effective_max_rounds = approve
        .max_rounds
        .or(proposal.max_rounds)
        .unwrap_or_else(|| {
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
    let snapshot = toml::to_string(&table)
        .map_err(|_| JobsError::Invalid("could not encode targeted mining TOML".into()))?;
    let parsed = qsuite_mining::MineConfig::deserialize_toml(&snapshot)
        .map_err(|e| JobsError::Invalid(e.to_string()))?;
    parsed
        .validate_parameters_for_market(market)
        .map_err(|e| JobsError::Invalid(e.to_string()))?;
    Ok((snapshot, effort, effective_max_candidates))
}

struct LaunchProposalCtx<'a> {
    manager: &'a JobManager,
    fallback_usd_to_cny: Decimal,
    arena: &'a qsuite_factor_service::MiningArenaRecord,
    model: &'a crate::LlmModelRecord,
    provider: &'a crate::LlmProviderRecord,
    row: &'a StoredProposalRow,
    approve: &'a ApproveLlmMiningProposalInput,
    reviewer_subject: &'a str,
    review_note: Option<&'a str>,
}

fn launch_proposal_in(
    tx: &rusqlite::Transaction<'_>,
    ctx: LaunchProposalCtx<'_>,
) -> Result<LlmMiningProposalRecord> {
    ctx.manager
        .ensure_provider_credentials_ready(ctx.provider)?;
    let defaults = Store::mining_defaults_in(tx)?;
    let usd_to_cny = Store::effective_usd_to_cny_in(tx, ctx.fallback_usd_to_cny);
    let (snapshot, effort, effective_max_candidates) = synthesize_targeted_mine_config(
        &defaults,
        ctx.arena,
        ctx.model,
        &ctx.row.record,
        ctx.approve,
    )?;
    let effective_cost_usd = ctx.approve.max_total_cost.or(ctx.row.record.max_total_cost);
    let job_max_total_cost = effective_cost_usd
        .map(|usd| cost_usd_to_currency(usd, &ctx.model.schedule.currency, usd_to_cny))
        .transpose()?;
    let effective_tokens = ctx
        .approve
        .max_total_output_tokens
        .or(ctx.row.record.max_total_output_tokens);
    let effective_rounds = ctx.approve.max_rounds.or(ctx.row.record.max_rounds);
    let title = ctx
        .row
        .record
        .title
        .clone()
        .unwrap_or_else(|| format!("定向挖掘: {}", ctx.row.record.topic));
    let submit_req = SubmitMiningJobRequest {
        mining_arena_id: ctx.arena.id,
        model_id: ctx.model.id,
        title: Some(title),
        config_toml: None,
        config_path: None,
        extra_prompt: None,
        cost_policy: CostPolicy {
            max_cost_per_factor: None,
            window_secs: defaults.window_secs,
            max_total_cost: job_max_total_cost,
            max_total_output_tokens: effective_tokens,
        },
    };
    let job = Store::submit_in(
        tx,
        &submit_req,
        &snapshot,
        effort.as_deref(),
        ctx.row.submitted_by.as_deref(),
        Some(1),
    )?;
    let stamp = timestamp(Utc::now());
    tx.execute(
        "UPDATE llm_mining_proposals
         SET status = 'approved',
             approved_model_id = ?2,
             max_candidates = ?3,
             max_rounds = ?4,
             max_total_cost = ?5,
             max_total_output_tokens = ?6,
             job_id = ?7,
             task_id = ?8,
             reviewer_subject = ?9,
             review_note = ?10,
             reviewed_at = ?11,
             updated_at = ?11
         WHERE id = ?1",
        params![
            ctx.row.record.id,
            ctx.model.id,
            effective_max_candidates as i64,
            effective_rounds.map(|v| v as i64),
            effective_cost_usd.map(|d| d.to_string()),
            effective_tokens,
            job.id,
            job.id.to_string(),
            ctx.reviewer_subject,
            ctx.review_note,
            &stamp,
        ],
    )?;
    Ok(load_proposal_in(tx, ctx.row.record.id)?.record)
}

impl JobManager {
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
        let title = clean_opt_text(input.title.as_deref());
        let guidance_notes = clean_opt_text(input.guidance_notes.as_deref());
        let preferred_groups = normalize_preferred_field_groups(&input.preferred_field_groups)
            .map_err(JobsError::Invalid)?;
        let max_two_sided_turnover = validate_turnover(input.max_two_sided_turnover)?;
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
        if input.requested_model_id.is_some_and(|id| id <= 0) {
            return Err(JobsError::Invalid(
                "requested_model_id must be positive".into(),
            ));
        }
        let groups_json = if preferred_groups.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&preferred_groups)?)
        };
        let manager_tx = self.clone();
        let fallback_usd_to_cny = self.inner.cfg.usd_to_cny;
        let submitted_by = actor.submitted_by().map(str::to_owned);
        let subject = subject.trim().to_owned();
        let arena_target = arena_target.to_owned();
        let (record, auto_launched) = self.db_pool().write_tx(move |tx| {
            let arena = FactorService::resolve_mining_arena_in(tx, &arena_target)?;
            if arena.status != MiningArenaStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "mining arena {:?} is archived and read-only",
                    arena.name
                )));
            }
            let resolved_model = match input.requested_model_id {
                Some(model_id) => Some(Store::find_model_in(tx, model_id).map_err(|err| {
                    match err {
                        JobsError::NotFound(_) => {
                            JobsError::Invalid(format!("LLM model #{model_id} does not exist"))
                        }
                        other => other,
                    }
                })?),
                None => Store::find_default_model_in(tx).ok(),
            };
            let resolved_provider = match &resolved_model {
                Some(model) => Some(Store::find_provider_in(tx, &model.provider_id)?),
                None => None,
            };
            let auto_approve = resolved_provider
                .as_ref()
                .is_some_and(|p| p.requires_approval == Some(false));
            if auto_approve
                && let Some(provider) = resolved_provider.as_ref()
            {
                manager_tx.ensure_provider_credentials_ready(provider)?;
            }
            let stamp = timestamp(Utc::now());
            tx.execute(
                "INSERT INTO llm_mining_proposals(
                    mining_arena_id, status, submitted_by, submitted_by_subject,
                    title, topic, preferred_field_groups_json, guidance_notes,
                    max_two_sided_turnover, max_ast_nodes, max_ast_depth,
                    max_candidates, max_rounds, max_total_cost, max_total_output_tokens,
                    requested_model_id, created_at, updated_at
                 ) VALUES (?1, 'pending', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?16)",
                params![
                    arena.id,
                    submitted_by,
                    subject,
                    title,
                    topic,
                    groups_json,
                    guidance_notes,
                    max_two_sided_turnover,
                    input.max_ast_nodes.map(|v| v as i64),
                    input.max_ast_depth.map(|v| v as i64),
                    max_candidates as i64,
                    input.max_rounds.map(|v| v as i64),
                    max_total_cost.map(|d| d.to_string()),
                    input.max_total_output_tokens,
                    input.requested_model_id,
                    &stamp,
                ],
            )?;
            let id = tx.last_insert_rowid();
            let row = load_proposal_in(tx, id)?;
            if auto_approve
                && let (Some(model), Some(provider)) =
                    (resolved_model.as_ref(), resolved_provider.as_ref())
            {
                let note = format!(
                    "auto-approved (provider {} requires_approval=false)",
                    provider.id
                );
                let approved = launch_proposal_in(
                    tx,
                    LaunchProposalCtx {
                        manager: &manager_tx,
                        fallback_usd_to_cny,
                        arena: &arena,
                        model,
                        provider,
                        row: &row,
                        approve: &ApproveLlmMiningProposalInput::default(),
                        reviewer_subject: "auto",
                        review_note: Some(&note),
                    },
                )?;
                Ok((approved, true))
            } else {
                Ok((row.record, false))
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
        let mut stmt = tx.prepare(&format!(
            "{PROPOSAL_SELECT}
             WHERE (?1 IS NULL OR p.status = ?1)
               AND (?2 IS NULL OR p.mining_arena_id = ?2)
               AND (?3 IS NULL OR p.submitted_by = ?3)
             ORDER BY p.created_at DESC, p.id DESC
             LIMIT ?4 OFFSET ?5"
        ))?;
        let rows = stmt.query_map(
            params![
                status_filter,
                arena_id,
                owner_filter,
                query.limit as i64,
                query.offset as i64,
            ],
            decode_proposal_row,
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?.record);
        }
        Ok(out)
    }

    pub fn get_llm_mining_proposal(
        &self,
        actor: &TaskActor,
        proposal_id: i64,
    ) -> Result<LlmMiningProposalRecord> {
        let conn = self.db_pool().read();
        let row = load_proposal_in(&conn, proposal_id)?;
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
        let (record, signal_task) = self.db_pool().write_tx(move |tx| {
            let row = load_proposal_in(tx, proposal_id)?;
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
            Ok((load_proposal_in(tx, proposal_id)?.record, to_signal))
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
        self.db_pool().write_tx(move |tx| {
            let row = load_proposal_in(tx, proposal_id)?;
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
            Ok(load_proposal_in(tx, proposal_id)?.record)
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
        if input.model_id.is_some_and(|id| id <= 0) {
            return Err(JobsError::Invalid("model_id must be positive".into()));
        }
        if input.batch_size.is_some_and(|b| !(1..=128).contains(&b)) {
            return Err(JobsError::Invalid("batch_size must be in 1..=128".into()));
        }
        if let Some(n) = input.max_candidates {
            validate_max_candidates(n)?;
        }
        if input.max_rounds == Some(0) {
            return Err(JobsError::Invalid("max_rounds must be >= 1".into()));
        }
        validate_positive_decimal(input.max_total_cost, "max_total_cost")?;
        if input.max_total_output_tokens == Some(0) {
            return Err(JobsError::Invalid(
                "max_total_output_tokens must be >= 1".into(),
            ));
        }
        let manager_tx = self.clone();
        let fallback_usd_to_cny = self.inner.cfg.usd_to_cny;
        let reviewer = reviewer_subject.trim().to_owned();
        let review_note = clean_opt_text(input.review_note.as_deref());
        let record = self.db_pool().write_tx(move |tx| {
            let row = load_proposal_in(tx, proposal_id)?;
            if row.record.status != LlmMiningProposalStatus::Pending {
                return Err(JobsError::Conflict(format!(
                    "proposal #{proposal_id} is already {}",
                    row.record.status.as_str()
                )));
            }
            let arena = FactorService::resolve_mining_arena_in(
                tx,
                &row.record.mining_arena_id.to_string(),
            )?;
            if arena.status != MiningArenaStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "mining arena {:?} is archived and read-only",
                    arena.name
                )));
            }
            let model = match input.model_id.or(row.record.requested_model_id) {
                Some(model_id) => Store::find_model_in(tx, model_id).map_err(|err| match err {
                    JobsError::NotFound(_) => {
                        JobsError::Invalid(format!("LLM model #{model_id} does not exist"))
                    }
                    other => other,
                })?,
                None => Store::find_default_model_in(tx)?,
            };
            let provider = Store::find_provider_in(tx, &model.provider_id)?;
            launch_proposal_in(
                tx,
                LaunchProposalCtx {
                    manager: &manager_tx,
                    fallback_usd_to_cny,
                    arena: &arena,
                    model: &model,
                    provider: &provider,
                    row: &row,
                    approve: &input,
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
