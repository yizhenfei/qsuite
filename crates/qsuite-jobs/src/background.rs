use crate::{JobsError, Result};
use qsuite_factor_store::CurationRunMode;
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

#[derive(Serialize, Deserialize)]
pub(crate) struct CurationParams {
    #[serde(default = "incremental")]
    pub mode: CurationRunMode,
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
        Ok(params)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct CurationSummary {
    #[serde(default = "incremental")]
    pub mode: CurationRunMode,
    pub kept_count: usize,
    pub dup_count: usize,
    pub low_quality_count: usize,
    pub detail: BTreeMap<String, usize>,
    pub stock_anchor_range: Option<String>,
    pub etf_anchor_range: Option<String>,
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
