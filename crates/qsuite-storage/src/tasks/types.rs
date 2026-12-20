use rusqlite::{
    ToSql,
    types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
};
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    Mining,
    Curation,
    Seed,
    Combine,
    Backtest,
    FactorSet,
    Gru,
    FactorEval,
    SegmentEval,
}
impl ToSql for TaskKind {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Mining => ToSqlOutput::from("mining"),
            Self::Curation => ToSqlOutput::from("curation"),
            Self::Seed => ToSqlOutput::from("seed"),
            Self::Combine => ToSqlOutput::from("combine"),
            Self::FactorSet => ToSqlOutput::from("factor_set"),
            Self::Gru => ToSqlOutput::from("gru"),
            Self::Backtest => ToSqlOutput::from("backtest"),
            Self::FactorEval => ToSqlOutput::from("factor_eval"),
            Self::SegmentEval => ToSqlOutput::from("segment_eval"),
        })
    }
}
impl FromSql for TaskKind {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "mining" => Ok(Self::Mining),
            "curation" => Ok(Self::Curation),
            "seed" => Ok(Self::Seed),
            "combine" => Ok(Self::Combine),
            "factor_set" => Ok(Self::FactorSet),
            "gru" => Ok(Self::Gru),
            "backtest" => Ok(Self::Backtest),
            "factor_eval" => Ok(Self::FactorEval),
            "segment_eval" => Ok(Self::SegmentEval),
            _ => Err(FromSqlError::InvalidType),
        }
    }
}
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Queued,
    Running,
    Pausing,
    Paused,
    Cancelling,
    Cancelled,
    Completed,
    Failed,
}
impl ToSql for TaskStatus {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Queued => ToSqlOutput::from("queued"),
            Self::Running => ToSqlOutput::from("running"),
            Self::Pausing => ToSqlOutput::from("pausing"),
            Self::Paused => ToSqlOutput::from("paused"),
            Self::Cancelling => ToSqlOutput::from("cancelling"),
            Self::Cancelled => ToSqlOutput::from("cancelled"),
            Self::Completed => ToSqlOutput::from("completed"),
            Self::Failed => ToSqlOutput::from("failed"),
        })
    }
}
impl FromSql for TaskStatus {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_str()? {
            "queued" => Ok(Self::Queued),
            "running" => Ok(Self::Running),
            "pausing" => Ok(Self::Pausing),
            "paused" => Ok(Self::Paused),
            "cancelling" => Ok(Self::Cancelling),
            "cancelled" => Ok(Self::Cancelled),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            _ => Err(FromSqlError::InvalidType),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    Worker,
    Memory,
    Slot,
    TemporaryDisk,
    Provider,
    Backoff,
}
impl WaitReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Memory => "memory",
            Self::Slot => "slot",
            Self::TemporaryDisk => "temporary_disk",
            Self::Provider => "provider",
            Self::Backoff => "backoff",
        }
    }
    pub fn parse_legacy(raw: &str) -> Option<Self> {
        match raw.trim() {
            "worker" | "waiting_for_workers" | "capacity" | "data_fetch" => Some(Self::Worker),
            "memory" | "memory_pressure" => Some(Self::Memory),
            "slot" => Some(Self::Slot),
            "temporary_disk" => Some(Self::TemporaryDisk),
            "provider" | "等待模型请求额度" => Some(Self::Provider),
            "backoff" => Some(Self::Backoff),
            _ => None,
        }
    }
}
impl std::fmt::Display for WaitReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
impl std::str::FromStr for WaitReason {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_legacy(s).ok_or_else(|| format!("unknown wait reason: {s}"))
    }
}
impl ToSql for WaitReason {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.as_str()))
    }
}
impl FromSql for WaitReason {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        Self::parse_legacy(value.as_str()?).ok_or(FromSqlError::InvalidType)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskPriority {
    Low,
    Normal,
    High,
}
impl ToSql for TaskPriority {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Low => ToSqlOutput::from(1),
            Self::Normal => ToSqlOutput::from(2),
            Self::High => ToSqlOutput::from(4),
        })
    }
}
impl FromSql for TaskPriority {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        match value.as_i64()? {
            1 => Ok(Self::Low),
            2 => Ok(Self::Normal),
            4 => Ok(Self::High),
            _ => Err(FromSqlError::InvalidType),
        }
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct TaskRecord {
    pub task_id: i64,
    pub kind: TaskKind,
    pub title: String,
    pub study_id: Option<i64>,
    pub source_task_id: Option<i64>,
    pub submitted_by: Option<String>,
    pub priority: TaskPriority,
    pub status: TaskStatus,
    pub stage: Option<String>,
    pub wait_reason: Option<String>,
    pub wait_started_at: Option<String>,
    pub progress_done: i64,
    pub progress_total: Option<i64>,
    pub progress_unit: Option<String>,
    pub run_epoch: i64,
    pub state_version: i64,
    pub stop_reason: Option<String>,
    pub error_message: Option<String>,
    pub created_at: String,
    pub enqueued_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub updated_at: String,
}
impl TaskRecord {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            task_id: row.get("task_id")?,
            kind: row.get("kind")?,
            title: row.get("title")?,
            study_id: row.get("study_id")?,
            source_task_id: row.get("source_task_id")?,
            submitted_by: row.get("submitted_by")?,
            priority: row.get("priority")?,
            status: row.get("status")?,
            stage: row.get("stage")?,
            wait_reason: row.get("wait_reason")?,
            wait_started_at: row.get("wait_started_at")?,
            progress_done: row.get("progress_done")?,
            progress_total: row.get("progress_total")?,
            progress_unit: row.get("progress_unit")?,
            run_epoch: row.get("run_epoch")?,
            state_version: row.get("state_version")?,
            stop_reason: row.get("stop_reason")?,
            error_message: row.get("error_message")?,
            created_at: row.get("created_at")?,
            enqueued_at: row.get("enqueued_at")?,
            started_at: row.get("started_at")?,
            finished_at: row.get("finished_at")?,
            updated_at: row.get("updated_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct TaskCheckpoint {
    pub task_id: i64,
    pub schema_version: i64,
    pub commit_seq: i64,
    pub snapshot_ref: Option<String>,
    pub cursor_json: String,
    pub artifact_refs: Option<String>,
    pub updated_at: String,
}
impl TaskCheckpoint {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            task_id: row.get("task_id")?,
            schema_version: row.get("schema_version")?,
            commit_seq: row.get("commit_seq")?,
            snapshot_ref: row.get("snapshot_ref")?,
            cursor_json: row.get("cursor_json")?,
            artifact_refs: row.get("artifact_refs")?,
            updated_at: row.get("updated_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct TaskEvent {
    pub event_id: i64,
    pub task_id: i64,
    pub run_epoch: i64,
    pub event_kind: String,
    pub actor: Option<String>,
    pub from_status: Option<TaskStatus>,
    pub to_status: Option<TaskStatus>,
    pub stage: Option<String>,
    pub wait_reason: Option<String>,
    pub detail_json: Option<String>,
    pub created_at: String,
}
impl TaskEvent {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            event_id: row.get("event_id")?,
            task_id: row.get("task_id")?,
            run_epoch: row.get("run_epoch")?,
            event_kind: row.get("event_kind")?,
            actor: row.get("actor")?,
            from_status: row.get("from_status")?,
            to_status: row.get("to_status")?,
            stage: row.get("stage")?,
            wait_reason: row.get("wait_reason")?,
            detail_json: row.get("detail_json")?,
            created_at: row.get("created_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct TaskStats {
    pub task_id: i64,
    pub last_run_epoch: i64,
    pub total_core_secs: f64,
    pub total_wall_ms: i64,
    pub stage_durations_json: String,
    pub biz_counters_json: String,
    pub llm_input_tokens: i64,
    pub llm_output_tokens: i64,
    pub llm_cost_usd: String,
    pub is_finalized: bool,
    pub updated_at: String,
}
impl TaskStats {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            task_id: row.get("task_id")?,
            last_run_epoch: row.get("last_run_epoch")?,
            total_core_secs: row.get("total_core_secs")?,
            total_wall_ms: row.get("total_wall_ms")?,
            stage_durations_json: row.get("stage_durations_json")?,
            biz_counters_json: row.get("biz_counters_json")?,
            llm_input_tokens: row.get("llm_input_tokens")?,
            llm_output_tokens: row.get("llm_output_tokens")?,
            llm_cost_usd: row.get("llm_cost_usd")?,
            is_finalized: row.get("is_finalized")?,
            updated_at: row.get("updated_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct ComputeCostStat {
    pub compute_kind: String,
    pub cost_version: i64,
    pub work_unit: String,
    pub sample_count: i64,
    pub ema_core_secs_per_unit: f64,
    pub updated_at: String,
}
impl ComputeCostStat {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            compute_kind: row.get("compute_kind")?,
            cost_version: row.get("cost_version")?,
            work_unit: row.get("work_unit")?,
            sample_count: row.get("sample_count")?,
            ema_core_secs_per_unit: row.get("ema_core_secs_per_unit")?,
            updated_at: row.get("updated_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerMetricBucket {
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
}
impl WorkerMetricBucket {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            granularity: row.get("granularity")?,
            worker_id: row.get("worker_id")?,
            bucket_utc: row.get("bucket_utc")?,
            worker_kind: row.get("worker_kind")?,
            sample_secs: row.get("sample_secs")?,
            capacity_thread_secs: row.get("capacity_thread_secs")?,
            busy_thread_secs: row.get("busy_thread_secs")?,
            remaining_core_secs_weighted: row.get("remaining_core_secs_weighted")?,
            inflight_chunks_peak: row.get("inflight_chunks_peak")?,
            memory_used_mb_peak: row.get("memory_used_mb_peak")?,
            memory_limit_mb: row.get("memory_limit_mb")?,
            cache_hits: row.get("cache_hits")?,
            cache_requests: row.get("cache_requests")?,
            memory_wait_ms: row.get("memory_wait_ms")?,
            completed_core_secs: row.get("completed_core_secs")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct AutoscalerEvent {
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
impl AutoscalerEvent {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            event_id: row.get("event_id")?,
            action: row.get("action")?,
            reason: row.get("reason")?,
            demand_core_secs: row.get("demand_core_secs")?,
            existing_capacity_core_secs: row.get("existing_capacity_core_secs")?,
            gap_core_secs: row.get("gap_core_secs")?,
            gap_duration_secs: row.get("gap_duration_secs")?,
            target_delta: row.get("target_delta")?,
            related_task_ids_json: row.get("related_task_ids_json")?,
            instance_ids_json: row.get("instance_ids_json")?,
            created_at: row.get("created_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct CloudInstanceOp {
    pub op_id: String,
    pub config_version: i64,
    pub op_kind: String,
    pub provider: String,
    pub billing_kind: Option<String>,
    pub instance_type: Option<String>,
    pub cloud_instance_id: Option<String>,
    pub status: String,
    pub error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}
impl CloudInstanceOp {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            op_id: row.get("op_id")?,
            config_version: row.get("config_version")?,
            op_kind: row.get("op_kind")?,
            provider: row.get("provider")?,
            billing_kind: row.get("billing_kind")?,
            instance_type: row.get("instance_type")?,
            cloud_instance_id: row.get("cloud_instance_id")?,
            status: row.get("status")?,
            error_message: row.get("error_message")?,
            created_at: row.get("created_at")?,
            updated_at: row.get("updated_at")?,
        })
    }
}
#[derive(Debug, Clone, PartialEq)]
pub struct SystemAlert {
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
    pub detail_json: Option<String>,
}
impl SystemAlert {
    pub fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            alert_id: row.get("alert_id")?,
            target_kind: row.get("target_kind")?,
            target_id: row.get("target_id")?,
            alert_reason: row.get("alert_reason")?,
            severity: row.get("severity")?,
            status: row.get("status")?,
            occurrence_count: row.get("occurrence_count")?,
            first_seen_at: row.get("first_seen_at")?,
            last_seen_at: row.get("last_seen_at")?,
            resolved_at: row.get("resolved_at")?,
            detail_json: row.get("detail_json")?,
        })
    }
}
