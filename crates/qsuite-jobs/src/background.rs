use crate::{JobsError, Result};
use qsuite_factor_service::CurationRunMode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, str::FromStr};

macro_rules! task_enum {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
        #[serde(rename_all = "snake_case")]
        pub enum $name { $($variant),+ }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self { $(Self::$variant => $value),+ })
            }
        }
        impl FromStr for $name {
            type Err = JobsError;
            fn from_str(s: &str) -> Result<Self> {
                match s {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(JobsError::Invalid(format!("unknown {}: {s}", stringify!($name)))),
                }
            }
        }
    }
}

task_enum!(BackgroundTaskKind { FactorCuration => "factor_curation" });
task_enum!(BackgroundTaskStatus {
    Queued => "queued", Running => "running", Pausing => "pausing", Paused => "paused",
    Cancelling => "cancelling", Completed => "completed", Failed => "failed", Cancelled => "cancelled",
});
task_enum!(BackgroundTaskFilter {
    Active => "active", Queued => "queued", Running => "running", Pausing => "pausing", Paused => "paused",
    Cancelling => "cancelling", Completed => "completed", Failed => "failed", Cancelled => "cancelled",
});

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackgroundTaskCounts {
    pub total: usize,
    pub active: usize,
    pub paused: usize,
    pub completed: usize,
    pub failed: usize,
    pub cancelled: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackgroundTask {
    pub id: i64,
    pub kind: BackgroundTaskKind,
    pub title: String,
    pub status: BackgroundTaskStatus,
    pub stage: String,
    pub progress_done: usize,
    pub progress_total: usize,
    pub params: Value,
    pub summary: Value,
    pub error_message: Option<String>,
    pub active_ms: u64,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub updated_at: String,
}

/// Managed curation progress. A task may span multiple historical runs.
#[derive(Debug, Serialize)]
pub struct CurationTask {
    pub task_id: i64,
    /// Most recently started wave, absent until this task starts a run.
    pub curation_run_id: Option<i64>,
    pub market: String,
    pub mode: CurationRunMode,
    pub status: BackgroundTaskStatus,
    pub scanned_count: usize,
    pub kept_count: usize,
    pub dup_count: usize,
    pub low_quality_count: usize,
    pub detail: BTreeMap<String, usize>,
    pub anchor_config: qsuite_factor_types::CurationRunAnchorConfig,
    pub elapsed_ms: u64,
    pub error_message: Option<String>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
}

impl CurationTask {
    pub(crate) fn from_task(task: BackgroundTask, curation_run_id: Option<i64>) -> Result<Self> {
        let params = CurationParams::parse(task.params)?;
        let summary: CurationSummary = serde_json::from_value(task.summary)?;
        Ok(Self {
            task_id: task.id,
            curation_run_id,
            market: params.market.as_str().to_owned(),
            mode: params.mode,
            status: task.status,
            scanned_count: task.progress_done,
            kept_count: summary.kept_count,
            dup_count: summary.dup_count,
            low_quality_count: summary.low_quality_count,
            detail: summary.detail,
            anchor_config: summary.anchor_config,
            elapsed_ms: task.active_ms,
            error_message: task.error_message,
            started_at: task.started_at,
            finished_at: task.finished_at,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BackgroundTaskPage {
    pub items: Vec<BackgroundTask>,
    pub total: usize,
    pub counts: BackgroundTaskCounts,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitBackgroundTaskInput {
    pub kind: BackgroundTaskKind,
    #[serde(default)]
    pub params: Value,
}

fn default_cn_a_market() -> qsuite_core::MarketDomain {
    qsuite_core::MarketDomain::CnA
}

#[derive(Serialize, Deserialize)]
pub(crate) struct CurationParams {
    #[serde(
        default = "default_cn_a_market",
        with = "qsuite_factor_types::display_serde"
    )]
    pub market: qsuite_core::MarketDomain,
    #[serde(default = "incremental")]
    pub mode: CurationRunMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_config: Option<qsuite_factor_types::CurationAnchorConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
}

fn incremental() -> CurationRunMode {
    CurationRunMode::Incremental
}

impl CurationParams {
    pub fn parse(value: Value) -> Result<Self> {
        if !value.is_object() && !value.is_null() {
            return Err(JobsError::Invalid(
                "curation params must be an object".into(),
            ));
        }
        let params: Self = serde_json::from_value(if value.is_null() {
            serde_json::json!({})
        } else {
            value
        })
        .map_err(|err| JobsError::Invalid(err.to_string()))?;
        if params.batch_size == Some(0) {
            return Err(JobsError::Invalid("batch_size must be positive".into()));
        }
        if let Some(cfg) = params.anchor_config {
            cfg.validate().map_err(JobsError::Invalid)?;
        }
        Ok(params)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct CurationSummary {
    #[serde(default = "default_cn_a_market_str")]
    pub market: String,
    #[serde(default = "incremental")]
    pub mode: CurationRunMode,
    pub kept_count: usize,
    pub dup_count: usize,
    pub low_quality_count: usize,
    pub detail: BTreeMap<String, usize>,
    pub anchor_config: qsuite_factor_types::CurationRunAnchorConfig,
}

impl Default for CurationSummary {
    fn default() -> Self {
        Self {
            market: default_cn_a_market_str(),
            mode: incremental(),
            kept_count: 0,
            dup_count: 0,
            low_quality_count: 0,
            detail: BTreeMap::new(),
            anchor_config: qsuite_factor_types::CurationRunAnchorConfig::default(),
        }
    }
}

fn default_cn_a_market_str() -> String {
    "cn_a".to_owned()
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WaveBase {
    pub run_id: i64,
    pub done: usize,
    pub active_ms: u64,
    pub summary: CurationSummary,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Checkpoint {
    pub initialized: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wave: Option<WaveBase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<i64>,
}
