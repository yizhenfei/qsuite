use super::{JobsError, Result, TaskActor, TaskManager};
use qsuite_storage::tasks::{TaskKind, TaskPriority};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const POSIX_HOST_ROOTS: &[&str] = &[
    "Users/", "home/", "data/", "var/", "tmp/", "Volumes/", "opt/", "etc/", "private/", "root/",
    "mnt/", "srv/", "run/", "usr/", "proc/", "sys/",
];

fn starts_host_path(rest: &str) -> Option<u8> {
    if rest.starts_with("~/") {
        return Some(b'/');
    }
    if let Some(after_slash) = rest.strip_prefix('/')
        && POSIX_HOST_ROOTS
            .iter()
            .any(|root| after_slash.starts_with(root))
    {
        return Some(b'/');
    }
    let bytes = rest.as_bytes();
    if bytes.len() >= 3 && bytes[0].is_ascii_alphabetic() && rest[1..].starts_with(":\\") {
        return Some(b'\\');
    }
    None
}

fn is_path_hard_delim(b: u8) -> bool {
    matches!(
        b,
        b'\r' | b'\n' | b',' | b';' | b'"' | b'\'' | b'`' | b'(' | b')' | b'[' | b']' | b'{' | b'}'
    )
}

fn is_colon_delim(bytes: &[u8], idx: usize) -> bool {
    bytes[idx] == b':'
        && (idx + 1 == bytes.len()
            || bytes[idx + 1].is_ascii_whitespace()
            || is_path_hard_delim(bytes[idx + 1]))
}

/// Checks if `raw[pos..]` starts with whitespace followed by either another host path
/// or `"and"`/`"or"` + whitespace + another host path (so `"path1 and path2"` redacts both).
fn next_host_path_boundary(raw: &str, pos: usize) -> bool {
    let bytes = raw.as_bytes();
    let mut ws = pos;
    while ws < bytes.len() && matches!(bytes[ws], b' ' | b'\t') {
        ws += 1;
    }
    if ws == pos || ws >= bytes.len() {
        return false;
    }
    if starts_host_path(&raw[ws..]).is_some() {
        return true;
    }
    for conj in ["and", "or"] {
        if raw[ws..]
            .get(..conj.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(conj))
        {
            let mut after = ws + conj.len();
            let before_ws = after;
            while after < bytes.len() && matches!(bytes[after], b' ' | b'\t') {
                after += 1;
            }
            if after > before_ws && after < bytes.len() && starts_host_path(&raw[after..]).is_some()
            {
                return true;
            }
        }
    }
    false
}

/// Greedily consumes a full host path (including multi-space directory and file names such as
/// `/tmp/market with spaces/sub dir/manifest.json` or `/data/market with spaces/cn_a`) up to
/// an explicit structural delimiter so zero trailing segments leak.
fn consume_host_path(raw: &str, start: usize, quote: Option<u8>) -> usize {
    let bytes = raw.as_bytes();
    if let Some(q) = quote {
        let mut i = start;
        while i < bytes.len() && bytes[i] != q && bytes[i] != b'\r' && bytes[i] != b'\n' {
            i += 1;
        }
        return i;
    }

    let mut i = start;
    while i < bytes.len() {
        if is_path_hard_delim(bytes[i]) || is_colon_delim(bytes, i) {
            break;
        }
        if matches!(bytes[i], b' ' | b'\t') && next_host_path_boundary(raw, i) {
            break;
        }
        i += 1;
    }
    while i > start && matches!(bytes[i - 1], b' ' | b'\t') {
        i -= 1;
    }
    i
}

/// Redacts host absolute paths, Bearer tokens, and secret key/value pairs from
/// text returned to non-admin research or read-only API clients.
pub fn sanitize_public_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // Redact "Bearer <token>" (case-insensitive)
        if raw[i..]
            .get(..7)
            .is_some_and(|s| s.eq_ignore_ascii_case("bearer "))
        {
            out.push_str("Bearer [REDACTED]");
            i += 7;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            continue;
        }
        // Redact common secret key=value / key:value fragments
        let secret_prefix = ["api_key", "secret", "password", "token"]
            .into_iter()
            .find(|k| {
                raw[i..]
                    .get(..k.len())
                    .is_some_and(|s| s.eq_ignore_ascii_case(k))
                    && raw[i + k.len()..]
                        .chars()
                        .next()
                        .is_some_and(|c| c == '=' || c == ':')
                    && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            });
        if let Some(k) = secret_prefix {
            out.push_str(&raw[i..i + k.len() + 1]);
            out.push_str("[REDACTED]");
            i += k.len() + 1;
            while i < bytes.len()
                && !matches!(
                    bytes[i],
                    b' ' | b'\t' | b'\r' | b'\n' | b',' | b';' | b'"' | b'\'' | b')' | b'}'
                )
            {
                i += 1;
            }
            continue;
        }
        // Redact absolute POSIX paths, ~/ home paths, and Windows drive paths (including multi-space segments).
        let boundary = raw[..i].chars().next_back().is_none_or(|c| {
            !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-' | '.' | '/' | '\\')
        });
        if boundary && starts_host_path(&raw[i..]).is_some() {
            let quote = if i > 0 && matches!(bytes[i - 1], b'"' | b'\'' | b'`') {
                Some(bytes[i - 1])
            } else {
                None
            };
            out.push_str("[REDACTED_PATH]");
            i = consume_host_path(raw, i, quote);
            continue;
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn sanitize_json(v: &mut Value) {
    match v {
        Value::String(s) => *s = sanitize_public_text(s),
        Value::Array(arr) => arr.iter_mut().for_each(sanitize_json),
        Value::Object(map) => {
            map.retain(|k, _| {
                !matches!(
                    k.as_str(),
                    "submitted_by" | "llm_cost" | "llm_cost_usd" | "llm_currency"
                )
            });
            for val in map.values_mut() {
                sanitize_json(val);
            }
        }
        _ => {}
    }
}

type Filters = BTreeMap<String, String>;
fn invalid(field: &str) -> JobsError {
    JobsError::Invalid(format!("invalid {field}"))
}
fn number(q: &Filters, k: &str, default: i64, min: i64, max: i64) -> Result<i64> {
    match q.get(k) {
        None => Ok(default),
        Some(s) => s
            .parse()
            .ok()
            .filter(|n| (min..=max).contains(n))
            .ok_or_else(|| invalid(k)),
    }
}
fn choice<'a>(q: &'a Filters, key: &str, options: &[&str]) -> Result<Option<&'a str>> {
    let v = q.get(key).map(String::as_str);
    if v.is_some_and(|s| !options.contains(&s)) {
        return Err(invalid(key));
    }
    Ok(v)
}
fn priority(s: &str) -> Result<(TaskPriority, i64)> {
    match s {
        "high" | "4" => Ok((TaskPriority::High, 4)),
        "normal" | "2" => Ok((TaskPriority::Normal, 2)),
        "low" | "1" => Ok((TaskPriority::Low, 1)),
        _ => Err(invalid("priority")),
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskAction {
    Pause,
    Resume,
    Cancel,
    Retry,
}
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TaskProgressDto {
    pub done: i64,
    pub total: Option<i64>,
    pub unit: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct TaskStatusCountsDto {
    pub queued: i64,
    pub running: i64,
    pub pausing: i64,
    pub paused: i64,
    pub cancelling: i64,
    pub cancelled: i64,
    pub completed: i64,
    pub failed: i64,
}

impl TaskStatusCountsDto {
    fn add(&mut self, status: TaskStatus, n: i64) {
        match status {
            TaskStatus::Queued => self.queued += n,
            TaskStatus::Running => self.running += n,
            TaskStatus::Pausing => self.pausing += n,
            TaskStatus::Paused => self.paused += n,
            TaskStatus::Cancelling => self.cancelling += n,
            TaskStatus::Cancelled => self.cancelled += n,
            TaskStatus::Completed => self.completed += n,
            TaskStatus::Failed => self.failed += n,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskViewDto {
    pub task_id: i64,
    pub kind: TaskKind,
    pub title: String,
    pub study_id: Option<i64>,
    pub mining_arena_id: Option<i64>,
    pub scope_kind: &'static str,
    pub scope_id: Option<i64>,
    pub scope_name: Option<String>,
    pub source_task_id: Option<i64>,
    pub priority: i64,
    pub status: TaskStatus,
    pub stage: Option<String>,
    pub wait_reason: Option<String>,
    pub wait_started_at: Option<String>,
    pub progress_done: i64,
    pub progress_total: Option<i64>,
    pub progress_unit: Option<String>,
    pub progress: TaskProgressDto,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_remaining_secs: Option<u64>,
    pub run_epoch: i64,
    pub state_version: i64,
    pub stop_reason: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub updated_at: String,
    pub total_core_secs: f64,
    pub stage_durations: Value,
    pub biz_counters: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_input_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_output_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_cost_usd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_cost: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub llm_currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub curation_params: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub curation_summary: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub curation_active_ms: Option<i64>,
    pub allowed_actions: Vec<TaskAction>,
    pub detail_route: String,
    pub ui_route: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskPageDto {
    pub items: Vec<TaskViewDto>,
    pub total: i64,
    pub status_counts: TaskStatusCountsDto,
    pub page: i64,
    pub limit: i64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskEventDto {
    pub event_id: i64,
    pub task_id: i64,
    pub run_epoch: i64,
    pub event_kind: String,
    pub actor: Option<String>,
    pub from_status: Option<String>,
    pub to_status: Option<String>,
    pub stage: Option<String>,
    pub wait_reason: Option<String>,
    pub detail_json: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct TaskEventPageDto {
    pub items: Vec<TaskEventDto>,
    pub next_before_event_id: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AutoscalerEventDto {
    pub event_id: i64,
    pub action: String,
    pub reason: String,
    pub demand_core_secs: f64,
    pub existing_capacity_core_secs: f64,
    pub gap_core_secs: f64,
    pub gap_duration_secs: i64,
    pub target_delta: i64,
    pub related_task_ids_json: Option<String>,
    pub instance_ids_json: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AutoscalerEventPageDto {
    pub items: Vec<AutoscalerEventDto>,
    pub next_before_event_id: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SystemAlertDto {
    pub alert_id: i64,
    pub target_kind: String,
    pub target_id: String,
    pub alert_reason: String,
    pub severity: String,
    pub status: String,
    pub occurrence_count: i64,
    pub first_seen_at: String,
    pub last_seen_at: String,
    pub resolved_at: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SystemAlertPageDto {
    pub items: Vec<SystemAlertDto>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct WorkerMetricDto {
    pub granularity: String,
    pub worker_id: String,
    pub bucket_utc: String,
    pub worker_kind: String,
    pub sample_secs: i64,
    pub capacity_thread_secs: f64,
    pub busy_thread_secs: f64,
    pub remaining_core_secs_weighted: f64,
    pub inflight_chunks_peak: i64,
    pub memory_used_mb_peak: i64,
    pub memory_limit_mb: i64,
    pub cache_hits: i64,
    pub cache_requests: i64,
    pub memory_wait_ms: i64,
    pub completed_core_secs: f64,
    pub coverage_ratio: Option<f64>,
    pub utilization_weighted: Option<f64>,
    pub remaining_core_secs_avg: Option<f64>,
    pub cache_hit_ratio: Option<f64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct WorkerMetricSeriesDto {
    pub items: Vec<WorkerMetricDto>,
}

use qsuite_storage::tasks::{TaskStatus, WaitReason};

fn normalize_wait_reason_view(raw: Option<String>) -> Option<String> {
    raw.map(|s| {
        WaitReason::parse_legacy(&s)
            .map(|r| r.as_str().to_owned())
            .unwrap_or_else(|| "unknown".to_owned())
    })
}

fn slice_text_log(text: &str, offset: u64, limit: usize) -> super::LogChunk {
    let bytes = text.as_bytes();
    let file_size = bytes.len() as u64;
    let start = usize::try_from(offset)
        .unwrap_or(bytes.len())
        .min(bytes.len());
    let mut end = start.saturating_add(limit).min(bytes.len());
    while end > start && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut safe_start = start;
    while safe_start < end && !text.is_char_boundary(safe_start) {
        safe_start += 1;
    }
    let content = text[safe_start..end].to_owned();
    let next_offset = end as u64;
    super::LogChunk {
        content,
        offset,
        next_offset,
        file_size,
        eof: next_offset >= file_size,
    }
}

fn parse_obj(raw: Option<String>) -> Value {
    raw.and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}))
}

const TASK_FROM: &str = "FROM tasks t LEFT JOIN task_stats s USING(task_id) LEFT JOIN jobs j USING(task_id) LEFT JOIN llm_models lm ON lm.id=j.model_id LEFT JOIN llm_providers lp ON lp.id=lm.provider_id LEFT JOIN gru_mining_runs g USING(task_id) LEFT JOIN gp_mining_runs gpr USING(task_id) LEFT JOIN factor_eval_tasks fe USING(task_id) LEFT JOIN curation_tasks ct ON ct.task_id=t.task_id LEFT JOIN studies st ON st.id=t.study_id LEFT JOIN mining_arenas mr ON mr.id=coalesce(j.mining_arena_id,g.mining_arena_id,gpr.mining_arena_id,fe.mining_arena_id)";
const TASK: &str = "SELECT t.task_id,t.kind,t.title,t.study_id,coalesce(j.mining_arena_id,g.mining_arena_id,gpr.mining_arena_id,fe.mining_arena_id) mining_arena_id,st.name study_name,mr.name arena_name,t.source_task_id,t.submitted_by,t.priority,t.status,t.stage,t.wait_reason,t.wait_started_at,t.progress_done,t.progress_total,t.progress_unit,t.run_epoch,t.state_version,t.stop_reason,t.error_message,t.created_at,t.started_at,t.finished_at,t.updated_at,coalesce(s.total_core_secs,0) total_core_secs,coalesce(s.stage_durations_json,'{}') stage_durations_json,coalesce(s.biz_counters_json,'{}') biz_counters_json,coalesce(s.llm_input_tokens,0) llm_input_tokens,coalesce(s.llm_output_tokens,0) llm_output_tokens,coalesce(s.llm_cost_usd,'0') llm_cost_usd,j.total_cost job_total_cost,j.currency job_currency,ct.params_json curation_params_json,ct.summary_json curation_summary_json,ct.active_ms curation_active_ms,json_extract(fe.request_json, '$.kind') fe_request_kind,(SELECT r.id FROM backtest_tasks bt JOIN backtest_runs r ON r.id=bt.run_id WHERE t.kind='backtest' AND bt.task_id=t.task_id) bt_run_id,(SELECT fst.set_id FROM study_factor_set_tasks fst WHERE t.kind='factor_set' AND fst.task_id=t.task_id) fs_set_id FROM tasks t LEFT JOIN task_stats s USING(task_id) LEFT JOIN jobs j USING(task_id) LEFT JOIN llm_models lm ON lm.id=j.model_id LEFT JOIN llm_providers lp ON lp.id=lm.provider_id LEFT JOIN gru_mining_runs g USING(task_id) LEFT JOIN gp_mining_runs gpr USING(task_id) LEFT JOIN factor_eval_tasks fe USING(task_id) LEFT JOIN curation_tasks ct ON ct.task_id=t.task_id LEFT JOIN studies st ON st.id=t.study_id LEFT JOIN mining_arenas mr ON mr.id=coalesce(j.mining_arena_id,g.mining_arena_id,gpr.mining_arena_id,fe.mining_arena_id)";

fn decode_task_view(
    row: &rusqlite::Row<'_>,
    usd_to_cny: rust_decimal::Decimal,
    actor: &TaskActor,
    research_auto_mining_allowed: bool,
    estimates: &super::rolling_eta::RollingEstimates,
) -> rusqlite::Result<TaskViewDto> {
    let task_id: i64 = row.get("task_id")?;
    let kind: TaskKind = row.get("kind")?;
    let title: String = row.get("title")?;
    let study_id: Option<i64> = row.get("study_id")?;
    let mining_arena_id: Option<i64> = row.get("mining_arena_id")?;
    let study_name: Option<String> = row.get("study_name")?;
    let arena_name: Option<String> = row.get("arena_name")?;
    let (scope_kind, scope_id, scope_name) = if let Some(rid) = mining_arena_id {
        ("mining_arena", Some(rid), arena_name)
    } else if let Some(sid) = study_id {
        ("study", Some(sid), study_name)
    } else {
        ("global", None, None)
    };
    let source_task_id: Option<i64> = row.get("source_task_id")?;
    let submitted_by: Option<String> = row.get("submitted_by")?;
    let priority: i64 = row.get("priority")?;
    let status: TaskStatus = row.get("status")?;
    let stage: Option<String> = row.get("stage")?;
    let wait_reason = normalize_wait_reason_view(row.get("wait_reason")?);
    let wait_started_at: Option<String> = row.get("wait_started_at")?;
    let progress_done: i64 = row.get("progress_done")?;
    let progress_total: Option<i64> = row.get("progress_total")?;
    let progress_unit: Option<String> = row.get("progress_unit")?;
    let run_epoch: i64 = row.get("run_epoch")?;
    let state_version: i64 = row.get("state_version")?;
    let stop_reason: Option<String> = row.get("stop_reason")?;
    let mut error_message: Option<String> = row.get("error_message")?;
    let created_at: String = row.get("created_at")?;
    let started_at: Option<String> = row.get("started_at")?;
    let finished_at: Option<String> = row.get("finished_at")?;
    let updated_at: String = row.get("updated_at")?;
    let total_core_secs: f64 = row.get("total_core_secs")?;
    let stage_durations = parse_obj(row.get("stage_durations_json")?);
    let biz_counters = parse_obj(row.get("biz_counters_json")?);
    let llm_input_tokens: i64 = row.get("llm_input_tokens")?;
    let llm_output_tokens: i64 = row.get("llm_output_tokens")?;
    let mut llm_cost_usd: String = row.get("llm_cost_usd")?;
    let job_cost: Option<String> = row.get("job_total_cost")?;
    let job_currency: Option<String> = row.get("job_currency")?;
    let (llm_cost, llm_currency) =
        if let (Some(cost_raw), Some(currency)) = (job_cost, job_currency) {
            if let Ok(amount) = rust_decimal::Decimal::from_str_exact(cost_raw.trim()) {
                let usd = crate::store::cost_to_usd(amount, &currency, usd_to_cny);
                llm_cost_usd = usd.to_string();
            }
            (cost_raw, currency)
        } else {
            (llm_cost_usd.clone(), "USD".to_owned())
        };
    let (curation_params, curation_summary, curation_active_ms) = if kind == TaskKind::Curation {
        let p: Option<String> = row.get("curation_params_json")?;
        let s: Option<String> = row.get("curation_summary_json")?;
        let a: Option<i64> = row.get("curation_active_ms")?;
        (Some(parse_obj(p)), Some(parse_obj(s)), Some(a.unwrap_or(0)))
    } else {
        (None, None, None)
    };
    let bt_run_id: Option<i64> = row.get("bt_run_id")?;
    let fs_set_id: Option<i64> = row.get("fs_set_id")?;
    let fe_request_kind: Option<String> = row.get("fe_request_kind")?;
    let allowed_actions: Vec<TaskAction> = if actor.is_admin() {
        match (status, kind) {
            (TaskStatus::Running | TaskStatus::Queued, TaskKind::Curation | TaskKind::Gp) => {
                vec![TaskAction::Pause, TaskAction::Cancel]
            }
            (TaskStatus::Paused, TaskKind::Curation | TaskKind::Gp) => {
                vec![TaskAction::Resume, TaskAction::Cancel]
            }
            (
                TaskStatus::Queued | TaskStatus::Running | TaskStatus::Pausing | TaskStatus::Paused,
                _,
            ) => vec![TaskAction::Cancel],
            (TaskStatus::Completed, TaskKind::FactorSet) => Vec::new(),
            (TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Cancelled, _) => {
                vec![TaskAction::Retry]
            }
            _ => Vec::new(),
        }
    } else if matches!(
        status,
        TaskStatus::Queued | TaskStatus::Running | TaskStatus::Pausing | TaskStatus::Paused
    ) && (actor.can_cancel_task(kind, submitted_by.as_deref())
        || (kind == TaskKind::Mining && research_auto_mining_allowed))
    {
        vec![TaskAction::Cancel]
    } else {
        Vec::new()
    };
    let (llm_input_tokens, llm_output_tokens, llm_cost_usd, llm_cost, llm_currency) =
        if actor.is_admin() {
            (
                Some(llm_input_tokens),
                Some(llm_output_tokens),
                Some(llm_cost_usd),
                Some(llm_cost),
                Some(llm_currency),
            )
        } else {
            error_message = error_message.map(|m| sanitize_public_text(&m));
            (None, None, None, None, None)
        };
    let study_str = study_id.map_or_else(|| "null".to_owned(), |id| id.to_string());
    let detail_route = match kind {
        TaskKind::Mining => format!("/api/jobs/{task_id}"),
        TaskKind::Curation => format!("/api/curation/tasks/{task_id}"),
        TaskKind::SegmentEval => format!("/api/studies/{study_str}"),
        TaskKind::Seed => format!("/api/studies/{study_str}/seed-runs/{task_id}"),
        TaskKind::Combine => format!("/api/studies/{study_str}/combine-runs/{task_id}"),
        TaskKind::Gru => match mining_arena_id {
            Some(rid) => format!("/api/mining-arenas/{rid}/gru-runs/{task_id}"),
            None => format!("/api/studies/{study_str}/gru-combines/{task_id}"),
        },
        TaskKind::Gp => match mining_arena_id {
            Some(rid) => format!("/api/mining-arenas/{rid}/gp-runs/{task_id}"),
            None => format!("/api/gp-runs/{task_id}"),
        },
        TaskKind::FactorEval => match fe_request_kind.as_deref() {
            Some("factor_corr") => format!("/api/studies/{study_str}/factor-corrs/fc_{task_id}"),
            Some("score_export") => {
                format!("/api/studies/{study_str}/factor-score-exports/fe_{task_id}")
            }
            Some("market_stats") => {
                format!("/api/studies/{study_str}/data/market-stats/ms_{task_id}")
            }
            _ => match mining_arena_id {
                Some(rid) => format!("/api/mining-arenas/{rid}/factor-evals/fe_{task_id}"),
                None => format!("/api/studies/{study_str}/factor-evals/fe_{task_id}"),
            },
        },
        TaskKind::FactorSet => match fs_set_id {
            Some(id) => format!("/api/studies/{study_str}/factor-sets/{id}"),
            None => format!("/api/studies/{study_str}/factor-sets"),
        },
        TaskKind::Backtest => match bt_run_id {
            Some(run_id) => format!("/api/studies/{study_str}/backtests/{run_id}"),
            None => format!("/api/studies/{study_str}/backtest-tasks/{task_id}"),
        },
    };
    let ui_route = match kind {
        TaskKind::Mining => format!("/factor-library/mining?job={task_id}"),
        TaskKind::Curation => "/factor-library/curation".to_owned(),
        TaskKind::SegmentEval => format!("/studies/{study_str}"),
        TaskKind::Gru => match mining_arena_id {
            Some(rid) => format!("/factor-library/mining?tab=gru&arena={rid}&run={task_id}"),
            None => format!("/studies/{study_str}/combine-jobs"),
        },
        TaskKind::Gp => match mining_arena_id {
            Some(rid) => format!("/factor-library/mining?tab=gp&arena={rid}&gp={task_id}"),
            None => format!("/factor-library/mining?tab=gp&gp={task_id}"),
        },
        TaskKind::FactorEval => match mining_arena_id {
            Some(rid) => format!("/factor-library/research?arena={rid}"),
            None => format!("/studies/{study_str}/screening-factors"),
        },
        TaskKind::Seed => format!("/studies/{study_str}/screening-seeds"),
        TaskKind::FactorSet => format!("/studies/{study_str}/screening-sets"),
        TaskKind::Combine => format!("/studies/{study_str}/combine-jobs"),
        TaskKind::Backtest => format!("/studies/{study_str}/backtest-runs"),
    };
    let estimated_remaining_secs = if kind == TaskKind::FactorSet
        && status == TaskStatus::Running
        && wait_reason.is_none()
        && progress_unit.as_deref() == Some("切片")
        && let Some(total) = progress_total
    {
        estimates.seconds(
            task_id,
            run_epoch,
            progress_done,
            total,
            std::time::Instant::now(),
        )
    } else {
        None
    };
    Ok(TaskViewDto {
        task_id,
        kind,
        title,
        study_id,
        mining_arena_id,
        scope_kind,
        scope_id,
        scope_name,
        source_task_id,
        priority,
        status,
        stage,
        wait_reason,
        wait_started_at,
        progress_done,
        progress_total,
        estimated_remaining_secs,
        progress_unit: progress_unit.clone(),
        progress: TaskProgressDto {
            done: progress_done,
            total: progress_total,
            unit: progress_unit,
        },
        run_epoch,
        state_version,
        stop_reason,
        error_message,
        created_at,
        started_at,
        finished_at,
        updated_at,
        total_core_secs,
        stage_durations,
        biz_counters,
        llm_input_tokens,
        llm_output_tokens,
        llm_cost_usd,
        llm_cost,
        llm_currency,
        curation_params,
        curation_summary,
        curation_active_ms,
        allowed_actions,
        detail_route,
        ui_route,
    })
}

impl TaskManager {
    pub(super) fn task_view_in(&self, db: &Connection, id: i64) -> Result<TaskViewDto> {
        self.task_view_for_in(db, &TaskActor::Admin, id)
    }
    pub(super) fn task_view_for_in(
        &self,
        db: &Connection,
        actor: &TaskActor,
        id: i64,
    ) -> Result<TaskViewDto> {
        let rate = self.usd_to_cny();
        let (kind, submitted_by): (TaskKind, Option<String>) = db
            .query_row(
                "SELECT kind, submitted_by FROM tasks WHERE task_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .ok_or(JobsError::NotFound("task"))?;
        let auto_mining = super::tasks::is_research_owned_auto_approved_mining_task_in(
            db,
            actor,
            id,
            kind,
            submitted_by.as_deref(),
        )?;
        if !actor.can_read_task_kind(kind) && !auto_mining {
            return Err(JobsError::NotFound("task"));
        }
        db.query_row(&format!("{TASK} WHERE t.task_id=?"), [id], |row| {
            decode_task_view(row, rate, actor, auto_mining, &self.inner.rolling_estimates)
        })
        .optional()?
        .ok_or(JobsError::NotFound("task"))
    }
    pub fn task_view(&self, id: i64) -> Result<TaskViewDto> {
        self.task_view_for(&TaskActor::Admin, id)
    }
    pub fn task_view_for(&self, actor: &TaskActor, id: i64) -> Result<TaskViewDto> {
        self.task_view_for_in(&self.db_pool().read(), actor, id)
    }
    pub async fn read_task_logs(
        &self,
        actor: &TaskActor,
        id: i64,
        offset: u64,
        limit: u64,
    ) -> Result<super::LogChunk> {
        let dto = {
            let actor = actor.clone();
            self.blocking(move |m| m.task_view_for(&actor, id)).await?
        };
        let capped_limit = limit.clamp(1, 256 * 1024) as usize;
        match dto.kind {
            TaskKind::Backtest => {
                let study = dto
                    .study_id
                    .ok_or(JobsError::NotFound("backtest task study"))?
                    .to_string();
                self.read_backtest_task_logs(study, id, offset, capped_limit as u64)
                    .await
            }
            TaskKind::Combine => {
                self.blocking(move |m| {
                    let detail = m.factor_service().get_study_combine_run(id)?;
                    Ok(slice_text_log(&detail.log_text, offset, capped_limit))
                })
                .await
            }
            _ => {
                let actor = actor.clone();
                self.blocking(move |m| {
                    let events = m.task_event_page_for(
                        &actor,
                        id,
                        &BTreeMap::from([("limit".to_owned(), "200".to_owned())]),
                    )?;
                    let mut lines: Vec<String> = events
                        .items
                        .into_iter()
                        .rev()
                        .map(|ev| {
                            let status = ev
                                .to_status
                                .as_deref()
                                .map(|s| format!(" -> {s}"))
                                .unwrap_or_default();
                            let stage = ev
                                .stage
                                .as_deref()
                                .map(|s| format!(" [{s}]"))
                                .unwrap_or_default();
                            let wait = ev
                                .wait_reason
                                .as_deref()
                                .map(|s| format!(" (wait={s})"))
                                .unwrap_or_default();
                            format!("{} {}{status}{stage}{wait}", ev.created_at, ev.event_kind)
                        })
                        .collect();
                    if let Some(err) = dto.error_message.as_deref() {
                        lines.push(format!("ERROR: {err}"));
                    }
                    let text = if lines.is_empty() {
                        String::new()
                    } else {
                        format!("{}\n", lines.join("\n"))
                    };
                    Ok(slice_text_log(&text, offset, capped_limit))
                })
                .await
            }
        }
    }
    pub fn task_command(&self, id: i64, action: &str, body: &Value) -> Result<TaskViewDto> {
        self.task_command_for(&TaskActor::Admin, id, action, body)
    }
    pub fn task_command_for(
        &self,
        actor: &TaskActor,
        id: i64,
        action: &str,
        body: &Value,
    ) -> Result<TaskViewDto> {
        if !actor.is_admin() && action != "cancel" {
            return Err(JobsError::Forbidden(
                "only admin may execute this task action".into(),
            ));
        }
        let v = body["expected_state_version"]
            .as_i64()
            .filter(|v| *v > 0)
            .ok_or_else(|| invalid("expected_state_version"))?;
        match action {
            "pause" => {
                let task = self.pause(id, v)?;
                self.task_view(task.task_id)
            }
            "resume" => self
                .resume_with_snapshot(id, v, |tx, t| self.task_view_in(tx, t.task_id))
                .map(|(_, view)| view),
            "cancel" => {
                let (_, view) = self.cancel_for_actor_with_snapshot(
                    actor,
                    id,
                    Some(v),
                    None,
                    None,
                    |tx, t| self.task_view_for_in(tx, actor, t.task_id),
                )?;
                Ok(view)
            }
            "retry" => {
                let (_, view) = self.retry_checked_with_snapshot(
                    id,
                    body["op_id"]
                        .as_str()
                        .filter(|s| s.len() <= 128)
                        .ok_or_else(|| invalid("op_id"))?,
                    Some(v),
                    |tx, t| self.task_view_in(tx, t.task_id),
                )?;
                self.wake_tasks();
                Ok(view)
            }
            "priority" => {
                let p = &body["priority"];
                let task =
                    self.set_priority(id, priority(p.as_str().unwrap_or(&p.to_string()))?.0, v)?;
                self.task_view(task.task_id)
            }
            _ => Err(invalid("action")),
        }
    }
    pub fn task_page(&self, q: &Filters) -> Result<TaskPageDto> {
        self.task_page_for(&TaskActor::Admin, q)
    }
    pub fn task_page_for(&self, actor: &TaskActor, q: &Filters) -> Result<TaskPageDto> {
        let kind = choice(
            q,
            "kind",
            &[
                "mining",
                "seed",
                "combine",
                "curation",
                "backtest",
                "factor_set",
                "gru",
                "gp",
                "factor_eval",
                "segment_eval",
            ],
        )?;
        let non_admin_flag: i64 = i64::from(!actor.is_admin());
        let show_completed_factor_evals =
            match q.get("include_short_factor_evals").map(String::as_str) {
                None | Some("false" | "0") => false,
                Some("true" | "1") => true,
                Some(_) => return Err(invalid("include_short_factor_evals")),
            } || kind == Some("factor_eval");
        let allowed_status_filters = [
            "active",
            "queued",
            "running",
            "pausing",
            "paused",
            "cancelling",
            "cancelled",
            "completed",
            "failed",
        ];
        let status = choice(q, "status", &allowed_status_filters)?;
        let study = number(q, "study_id", 0, 1, i64::MAX)?;
        let mining_arena = number(q, "mining_arena_id", 0, 1, i64::MAX)?;
        let p = q
            .get("priority")
            .map(|s| priority(s))
            .transpose()?
            .map(|a| a.1);
        let search = q.get("q");
        let page = number(q, "page", 1, 1, 100000000)?;
        let limit = number(q, "limit", number(q, "page_size", 50, 1, 200)?, 1, 200)?;
        let offset = number(q, "offset", (page - 1) * limit, 0, i64::MAX)?;
        let research_principal = match actor {
            TaskActor::Research { principal_id } => Some(principal_id.as_str()),
            TaskActor::Admin | TaskActor::ReadOnly => None,
        };
        let filter = "WHERE (?1 IS NULL OR t.kind=?1) AND (?2=0 OR t.study_id=?2) AND (?3=0 OR coalesce(j.mining_arena_id,g.mining_arena_id,gpr.mining_arena_id,fe.mining_arena_id)=?3) AND (?4 IS NULL OR t.priority=?4) AND (?5 IS NULL OR instr(lower(t.title),lower(?5)) OR cast(t.task_id AS TEXT)=?5) AND (?6=1 OR NOT (t.kind='factor_eval' AND t.status='completed')) AND (?10=0 OR t.kind!='mining' OR (?11 IS NOT NULL AND t.submitted_by=?11 AND lp.requires_approval=0 AND EXISTS (SELECT 1 FROM llm_mining_proposals mp WHERE mp.job_id=t.task_id AND mp.submitted_by=?11)))";
        let conn = self.db_pool().read();
        let db = conn.unchecked_transaction()?;
        let mut counts = TaskStatusCountsDto::default();
        let mut total = 0;
        let show_flag: i64 = i64::from(show_completed_factor_evals);
        {
            let mut stmt = db.prepare(&format!(
                "SELECT t.status, count(*) {TASK_FROM} {filter} GROUP BY t.status"
            ))?;
            let mut rows = stmt.query(params![
                kind,
                study,
                mining_arena,
                p,
                search,
                show_flag,
                Option::<&str>::None,
                0i64,
                0i64,
                non_admin_flag,
                research_principal
            ])?;
            while let Some(row) = rows.next()? {
                let s: TaskStatus = row.get(0)?;
                let n: i64 = row.get(1)?;
                counts.add(s, n);
                let matches_filter = match status {
                    None => true,
                    Some("active") => matches!(
                        s,
                        TaskStatus::Queued
                            | TaskStatus::Running
                            | TaskStatus::Pausing
                            | TaskStatus::Cancelling
                    ),
                    Some(v) => matches!(
                        (s, v),
                        (TaskStatus::Queued, "queued")
                            | (TaskStatus::Running, "running")
                            | (TaskStatus::Pausing, "pausing")
                            | (TaskStatus::Paused, "paused")
                            | (TaskStatus::Cancelling, "cancelling")
                            | (TaskStatus::Cancelled, "cancelled")
                            | (TaskStatus::Completed, "completed")
                            | (TaskStatus::Failed, "failed")
                    ),
                };
                if matches_filter {
                    total += n;
                }
            }
        }
        let rate = self.usd_to_cny();
        let mut stmt = db.prepare(&format!(
            "{TASK} {filter} AND (?7 IS NULL OR (?7='active' AND t.status IN ('queued','running','pausing','cancelling')) OR t.status=?7) ORDER BY t.task_id DESC LIMIT ?8 OFFSET ?9"
        ))?;
        let items = stmt
            .query_map(
                params![
                    kind,
                    study,
                    mining_arena,
                    p,
                    search,
                    show_flag,
                    status,
                    limit,
                    offset,
                    non_admin_flag,
                    research_principal
                ],
                |row| {
                    decode_task_view(
                        row,
                        rate,
                        actor,
                        research_principal.is_some(),
                        &self.inner.rolling_estimates,
                    )
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(TaskPageDto {
            items,
            total,
            status_counts: counts,
            page,
            limit,
        })
    }
    pub fn task_event_page_for(
        &self,
        actor: &TaskActor,
        id: i64,
        q: &Filters,
    ) -> Result<TaskEventPageDto> {
        let before = number(q, "before_event_id", i64::MAX, 1, i64::MAX)?;
        let limit = number(q, "limit", 100, 1, 500)?;
        let filter = q.get("filter");
        let db = self.db_pool().read();
        let (task_kind, submitted_by): (TaskKind, Option<String>) = db
            .query_row(
                "SELECT kind, submitted_by FROM tasks WHERE task_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .ok_or(JobsError::NotFound("task"))?;
        let auto_mining = super::tasks::is_research_owned_auto_approved_mining_task_in(
            &db,
            actor,
            id,
            task_kind,
            submitted_by.as_deref(),
        )?;
        if !actor.can_read_task_kind(task_kind) && !auto_mining {
            return Err(JobsError::NotFound("task"));
        }
        let mut stmt = db.prepare(
            "SELECT event_id,task_id,run_epoch,event_kind,actor,from_status,to_status,stage,wait_reason,detail_json,created_at FROM task_events WHERE task_id=?1 AND event_id<?2 AND (?3 IS NULL OR to_status=?3 OR event_kind=?3) ORDER BY event_id DESC LIMIT ?4",
        )?;
        let items = stmt
            .query_map(params![id, before, filter, limit], |row| {
                let mut detail_json: Option<String> = row.get(9)?;
                if !actor.is_admin() {
                    detail_json = detail_json.map(|raw| {
                        serde_json::from_str::<Value>(&raw)
                            .map(|mut v| {
                                sanitize_json(&mut v);
                                v.to_string()
                            })
                            .unwrap_or_else(|_| sanitize_public_text(&raw))
                    });
                }
                Ok(TaskEventDto {
                    event_id: row.get(0)?,
                    task_id: row.get(1)?,
                    run_epoch: row.get(2)?,
                    event_kind: row.get(3)?,
                    actor: row.get(4)?,
                    from_status: row.get(5)?,
                    to_status: row.get(6)?,
                    stage: row.get(7)?,
                    wait_reason: normalize_wait_reason_view(row.get(8)?),
                    detail_json,
                    created_at: row.get(10)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next_before_event_id = items.last().map(|r| r.event_id);
        Ok(TaskEventPageDto {
            items,
            next_before_event_id,
        })
    }
    pub fn autoscaler_event_page(
        &self,
        actor: &TaskActor,
        q: &Filters,
    ) -> Result<AutoscalerEventPageDto> {
        if !actor.is_admin() {
            return Err(JobsError::Forbidden(
                "only admin may view autoscaler events".into(),
            ));
        }
        let before = number(q, "before_event_id", i64::MAX, 1, i64::MAX)?;
        let limit = number(q, "limit", 100, 1, 500)?;
        let filter = q.get("filter");
        let db = self.db_pool().read();
        let mut stmt = db.prepare(
            "SELECT event_id,action,reason,demand_core_secs,existing_capacity_core_secs,gap_core_secs,gap_duration_secs,target_delta,related_task_ids_json,instance_ids_json,created_at FROM autoscaler_events WHERE event_id<?1 AND (?2 IS NULL OR reason=?2 OR action=?2) ORDER BY event_id DESC LIMIT ?3",
        )?;
        let items = stmt
            .query_map(params![before, filter, limit], |row| {
                Ok(AutoscalerEventDto {
                    event_id: row.get(0)?,
                    action: row.get(1)?,
                    reason: row.get(2)?,
                    demand_core_secs: row.get(3)?,
                    existing_capacity_core_secs: row.get(4)?,
                    gap_core_secs: row.get(5)?,
                    gap_duration_secs: row.get(6)?,
                    target_delta: row.get(7)?,
                    related_task_ids_json: row.get(8)?,
                    instance_ids_json: row.get(9)?,
                    created_at: row.get(10)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next_before_event_id = items.last().map(|r| r.event_id);
        Ok(AutoscalerEventPageDto {
            items,
            next_before_event_id,
        })
    }
    pub fn alert_page(&self, q: &Filters) -> Result<SystemAlertPageDto> {
        let status = choice(q, "status", &["active", "resolved"])?;
        let limit = number(q, "limit", 100, 1, 500)?;
        let since = time(q, "since")?;
        let offset = number(q, "offset", 0, 0, i64::MAX)?;
        let db = self.db_pool().read();
        let mut stmt = db.prepare(
            "SELECT alert_id,target_kind,target_id,alert_reason,severity,status,occurrence_count,first_seen_at,last_seen_at,resolved_at FROM system_alerts WHERE (?1 IS NULL OR status=?1) AND (?2 IS NULL OR target_kind=?2) AND (?3 IS NULL OR target_id=?3) AND (?4 IS NULL OR julianday(last_seen_at)>=julianday(?4)) ORDER BY last_seen_at DESC,alert_id DESC LIMIT ?5 OFFSET ?6",
        )?;
        let items = stmt
            .query_map(
                params![
                    status,
                    q.get("target_kind"),
                    q.get("target_id"),
                    since,
                    limit,
                    offset
                ],
                |row| {
                    Ok(SystemAlertDto {
                        alert_id: row.get(0)?,
                        target_kind: row.get(1)?,
                        target_id: row.get(2)?,
                        alert_reason: row.get(3)?,
                        severity: row.get(4)?,
                        status: row.get(5)?,
                        occurrence_count: row.get(6)?,
                        first_seen_at: row.get(7)?,
                        last_seen_at: row.get(8)?,
                        resolved_at: row.get(9)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(SystemAlertPageDto { items })
    }
    pub fn metric_series(&self, id: &str, q: &Filters) -> Result<WorkerMetricSeriesDto> {
        let g = choice(q, "granularity", &["1m", "1h"])?.unwrap_or("1m");
        let from = time(q, "from")?;
        let to = time(q, "to")?;
        if matches!((&from,&to),(Some(a),Some(b)) if a>=b) {
            return Err(invalid("to"));
        }
        let db = self.db_pool().read();
        let mut stmt = db.prepare(
            "SELECT granularity,worker_id,bucket_utc,worker_kind,sample_secs,capacity_thread_secs,busy_thread_secs,remaining_core_secs_weighted,inflight_chunks_peak,memory_used_mb_peak,memory_limit_mb,cache_hits,cache_requests,memory_wait_ms,completed_core_secs,sample_secs/(CASE WHEN granularity='1m' THEN 60.0 ELSE 3600.0 END) coverage_ratio,busy_thread_secs/nullif(capacity_thread_secs,0) utilization_weighted,remaining_core_secs_weighted/nullif(sample_secs,0) remaining_core_secs_avg,1.0*cache_hits/nullif(cache_requests,0) cache_hit_ratio FROM worker_metrics WHERE granularity=?1 AND worker_id=?2 AND (?3 IS NULL OR julianday(bucket_utc)>=julianday(?3)) AND (?4 IS NULL OR julianday(bucket_utc)<julianday(?4)) ORDER BY bucket_utc",
        )?;
        let items = stmt
            .query_map(params![g, id, from, to], |row| {
                Ok(WorkerMetricDto {
                    granularity: row.get(0)?,
                    worker_id: row.get(1)?,
                    bucket_utc: row.get(2)?,
                    worker_kind: row.get(3)?,
                    sample_secs: row.get(4)?,
                    capacity_thread_secs: row.get(5)?,
                    busy_thread_secs: row.get(6)?,
                    remaining_core_secs_weighted: row.get(7)?,
                    inflight_chunks_peak: row.get(8)?,
                    memory_used_mb_peak: row.get(9)?,
                    memory_limit_mb: row.get(10)?,
                    cache_hits: row.get(11)?,
                    cache_requests: row.get(12)?,
                    memory_wait_ms: row.get(13)?,
                    completed_core_secs: row.get(14)?,
                    coverage_ratio: row.get(15)?,
                    utilization_weighted: row.get(16)?,
                    remaining_core_secs_avg: row.get(17)?,
                    cache_hit_ratio: row.get(18)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(WorkerMetricSeriesDto { items })
    }
}
fn time(q: &Filters, key: &str) -> Result<Option<String>> {
    q.get(key)
        .map(|s| {
            s.parse::<chrono::DateTime<chrono::Utc>>()
                .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
                .map_err(|_| invalid(key))
        })
        .transpose()
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    use crate::MiningLlmReconcileAction;
    use std::path::Path;

    #[test]
    fn rolling_eta_is_scoped_to_running_task_views_and_suppressed_while_waiting() {
        use qsuite_storage::{PathSource, StorageLayout, tasks::TaskStore};
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let task = manager.db_pool().write_tx(|tx| {
            TaskStore::create_task_in(tx, TaskKind::FactorSet, "roll", None, TaskPriority::Normal, None, "1")?;
            let task = TaskStore::claim_next_task_in(tx, 1, "2")?.unwrap();
            tx.execute("UPDATE tasks SET progress_done=2, progress_total=8, progress_unit='切片' WHERE task_id=?", [task.task_id])?;
            Ok::<_, qsuite_storage::StorageError>(task)
        }).unwrap();
        let id = task.task_id;
        let read = || serde_json::to_value(manager.task_view(id).unwrap()).unwrap();
        assert!(read().get("estimated_remaining_secs").is_none());
        let pace = manager.inner.rolling_estimates.attempt(id, task.run_epoch);
        let now = Instant::now();
        pace.observe(0, 8, now - Duration::from_secs(500));
        pace.observe(1, 8, now - Duration::from_secs(210));
        pace.observe(2, 8, now);
        let seconds = read()["estimated_remaining_secs"].as_u64().unwrap();
        assert!((1250..=1260).contains(&seconds));
        let page = manager.task_page(&Filters::default()).unwrap();
        assert_eq!(page.items[0].task_id, id);
        assert!((1250..=1260).contains(&page.items[0].estimated_remaining_secs.unwrap()));
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET wait_reason='worker' WHERE task_id=?",
                    [id],
                )
            })
            .unwrap();
        assert!(read().get("estimated_remaining_secs").is_none());
    }

    fn assert_keys_in_ts(ts: &str, dto_name: &str, value: &Value) {
        let obj = value.as_object().expect("dto must serialize as object");
        for key in obj.keys() {
            let needle = format!("{key}:");
            let opt_needle = format!("{key}?:");
            assert!(
                ts.contains(&needle) || ts.contains(&opt_needle),
                "TS contract missing key `{key}` from {dto_name}"
            );
        }
    }

    #[test]
    fn rust_enums_and_dtos_match_typescript_contract() {
        let ts_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../web/src/api/types.ts");
        let ts = std::fs::read_to_string(&ts_path).expect("read web/src/api/types.ts");

        for kind in [
            TaskKind::Mining,
            TaskKind::Gru,
            TaskKind::Curation,
            TaskKind::Seed,
            TaskKind::FactorSet,
            TaskKind::Combine,
            TaskKind::Backtest,
            TaskKind::FactorEval,
            TaskKind::SegmentEval,
        ] {
            let s = serde_json::to_value(kind).unwrap();
            let lit = format!("'{}'", s.as_str().unwrap());
            assert!(ts.contains(&lit), "TS missing TaskKind {lit}");
        }

        for status in [
            TaskStatus::Queued,
            TaskStatus::Running,
            TaskStatus::Pausing,
            TaskStatus::Paused,
            TaskStatus::Cancelling,
            TaskStatus::Cancelled,
            TaskStatus::Completed,
            TaskStatus::Failed,
        ] {
            let s = serde_json::to_value(status).unwrap();
            let lit = format!("'{}'", s.as_str().unwrap());
            assert!(ts.contains(&lit), "TS missing TaskStatus {lit}");
        }

        for wait in [
            WaitReason::Worker,
            WaitReason::Memory,
            WaitReason::Slot,
            WaitReason::TemporaryDisk,
            WaitReason::Provider,
            WaitReason::ProviderResponse,
            WaitReason::Backoff,
        ] {
            let lit = format!("'{}'", wait.as_str());
            assert!(ts.contains(&lit), "TS missing WaitReason {lit}");
            assert_eq!(serde_json::to_value(wait).unwrap(), wait.as_str());
            assert_eq!(
                normalize_wait_reason_view(Some(wait.to_string())).as_deref(),
                Some(wait.as_str())
            );
        }

        for action in [
            TaskAction::Pause,
            TaskAction::Resume,
            TaskAction::Cancel,
            TaskAction::Retry,
        ] {
            let s = serde_json::to_value(action).unwrap();
            let lit = format!("'{}'", s.as_str().unwrap());
            assert!(ts.contains(&lit), "TS missing TaskAction {lit}");
        }

        for action in [
            MiningLlmReconcileAction::DiscardAndResume,
            MiningLlmReconcileAction::Abort,
        ] {
            let s = serde_json::to_value(action).unwrap();
            let lit = format!("'{}'", s.as_str().unwrap());
            assert!(
                ts.contains(&lit),
                "TS missing MiningLlmReconcileAction {lit}"
            );
        }

        let task_view = TaskViewDto {
            task_id: 1,
            kind: TaskKind::Mining,
            title: "t".into(),
            study_id: Some(1),
            mining_arena_id: Some(1),
            scope_kind: "mining_arena",
            scope_id: Some(1),
            scope_name: Some("r".into()),
            source_task_id: None,
            priority: 2,
            status: TaskStatus::Running,
            stage: Some("mining".into()),
            wait_reason: Some("worker".into()),
            wait_started_at: None,
            progress_done: 0,
            progress_total: Some(10),
            progress_unit: Some("轮".into()),
            estimated_remaining_secs: Some(120),
            progress: TaskProgressDto {
                done: 0,
                total: Some(10),
                unit: Some("轮".into()),
            },
            run_epoch: 1,
            state_version: 1,
            stop_reason: None,
            error_message: None,
            created_at: "2026-01-01T00:00:00Z".into(),
            started_at: None,
            finished_at: None,
            updated_at: "2026-01-01T00:00:00Z".into(),
            total_core_secs: 0.0,
            stage_durations: json!({}),
            biz_counters: json!({}),
            llm_input_tokens: Some(0),
            llm_output_tokens: Some(0),
            llm_cost_usd: Some("0".into()),
            llm_cost: Some("0".into()),
            llm_currency: Some("USD".into()),
            curation_params: Some(json!({})),
            curation_summary: Some(json!({})),
            curation_active_ms: Some(0),
            allowed_actions: vec![TaskAction::Cancel],
            detail_route: "/tasks/1".into(),
            ui_route: "/factor-library/mining?job=1".into(),
        };
        let task_page = TaskPageDto {
            items: vec![task_view.clone()],
            total: 1,
            status_counts: TaskStatusCountsDto::default(),
            page: 0,
            limit: 20,
        };
        let task_events = TaskEventPageDto {
            items: vec![TaskEventDto {
                event_id: 1,
                task_id: 1,
                run_epoch: 1,
                event_kind: "status".into(),
                actor: None,
                from_status: Some("queued".into()),
                to_status: Some("running".into()),
                stage: None,
                wait_reason: None,
                detail_json: None,
                created_at: "2026-01-01T00:00:00Z".into(),
            }],
            next_before_event_id: None,
        };
        let auto_events = AutoscalerEventPageDto {
            items: vec![AutoscalerEventDto {
                event_id: 1,
                action: "hold".into(),
                reason: "no_demand".into(),
                demand_core_secs: 0.0,
                existing_capacity_core_secs: 0.0,
                gap_core_secs: 0.0,
                gap_duration_secs: 0,
                target_delta: 0,
                related_task_ids_json: None,
                instance_ids_json: None,
                created_at: "2026-01-01T00:00:00Z".into(),
            }],
            next_before_event_id: None,
        };
        let alerts = SystemAlertPageDto {
            items: vec![SystemAlertDto {
                alert_id: 1,
                target_kind: "task".into(),
                target_id: "1".into(),
                alert_reason: "task_stalled".into(),
                severity: "warn".into(),
                status: "active".into(),
                occurrence_count: 1,
                first_seen_at: "2026-01-01T00:00:00Z".into(),
                last_seen_at: "2026-01-01T00:00:00Z".into(),
                resolved_at: None,
            }],
        };
        let metrics = WorkerMetricSeriesDto {
            items: vec![WorkerMetricDto {
                granularity: "1m".into(),
                worker_id: "1".into(),
                bucket_utc: "2026-01-01T00:00:00Z".into(),
                worker_kind: "local".into(),
                sample_secs: 60,
                capacity_thread_secs: 60.0,
                busy_thread_secs: 30.0,
                remaining_core_secs_weighted: 0.0,
                inflight_chunks_peak: 1,
                memory_used_mb_peak: 100,
                memory_limit_mb: 1024,
                cache_hits: 1,
                cache_requests: 2,
                memory_wait_ms: 0,
                completed_core_secs: 30.0,
                coverage_ratio: Some(1.0),
                utilization_weighted: Some(0.5),
                remaining_core_secs_avg: Some(0.0),
                cache_hit_ratio: Some(0.5),
            }],
        };

        assert_keys_in_ts(
            &ts,
            "TaskViewDto",
            &serde_json::to_value(&task_view).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "TaskPageDto",
            &serde_json::to_value(&task_page).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "TaskStatusCountsDto",
            &serde_json::to_value(&task_page.status_counts).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "TaskEventDto",
            &serde_json::to_value(&task_events.items[0]).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "TaskEventPageDto",
            &serde_json::to_value(&task_events).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "AutoscalerEventDto",
            &serde_json::to_value(&auto_events.items[0]).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "AutoscalerEventPageDto",
            &serde_json::to_value(&auto_events).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "SystemAlertDto",
            &serde_json::to_value(&alerts.items[0]).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "SystemAlertPageDto",
            &serde_json::to_value(&alerts).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "WorkerMetricDto",
            &serde_json::to_value(&metrics.items[0]).unwrap(),
        );
        assert_keys_in_ts(
            &ts,
            "WorkerMetricSeriesDto",
            &serde_json::to_value(&metrics).unwrap(),
        );
    }
}
