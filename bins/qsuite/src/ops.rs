use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TaskSummary {
    pub task_id: i64,
    pub kind: String,
    pub status: String,
    pub state_version: i64,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TaskPage {
    pub items: Vec<TaskSummary>,
    pub total: i64,
    pub page: i64,
    pub limit: i64,
    #[serde(default)]
    pub status_counts: Value,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TaskEventsPage {
    pub items: Vec<Value>,
    pub next_before_event_id: Option<i64>,
}

#[derive(Subcommand)]
pub enum Gru {
    Start {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        factor_set: Option<i64>,
        #[arg(long)]
        wait: bool,
    },
    List,
    Show {
        run_id: i64,
    },
    Cancel {
        run_id: i64,
    },
}

impl Gru {
    pub fn run(self, c: &Client) -> Result<Value> {
        let path = format!("{}/gru-combines", c.cfg.study_path(None)?);
        match self {
            Self::List => c.get(&path),
            Self::Show { run_id } => c.get(&format!("{path}/{run_id}")),
            Self::Cancel { run_id } => c.post(&format!("{path}/{run_id}/cancel"), json!({})),
            Self::Start {
                config,
                factor_set,
                wait,
            } => {
                let raw = fs::read_to_string(&config)?;
                let mut body: Value = serde_json::from_str(&raw)?;
                let obj = body.as_object_mut().ok_or_else(|| {
                    CliError::invalid_argument("--config must contain a JSON object")
                })?;
                if let Some(fs_id) = factor_set {
                    obj.insert("factor_set_id".into(), json!(fs_id));
                }
                let run = c.post(&path, body)?;
                if wait {
                    let run_id = id(&run, "id")?;
                    c.poll(&format!("{path}/{run_id}"), run)
                } else {
                    Ok(run)
                }
            }
        }
    }
}

#[derive(Subcommand)]
pub enum Tasks {
    List {
        #[arg(long)]
        study_id: Option<i64>,
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        priority: Option<String>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        page: Option<i64>,
        #[arg(long)]
        limit: Option<i64>,
        #[arg(long)]
        offset: Option<i64>,
        #[arg(long)]
        include_short_factor_evals: bool,
    },
    Show {
        task_id: i64,
    },
    Events {
        task_id: i64,
        #[arg(long)]
        before_event_id: Option<i64>,
        #[arg(long)]
        filter: Option<String>,
        #[arg(long)]
        limit: Option<i64>,
    },
    Cancel {
        task_id: i64,
        #[arg(long)]
        expected_state_version: Option<i64>,
    },
}

impl Tasks {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::List {
                study_id,
                kind,
                status,
                priority,
                q,
                page,
                limit,
                offset,
                include_short_factor_evals,
            } => {
                let raw = c.get(&query(
                    "tasks",
                    json!({
                        "study_id": study_id,
                        "kind": kind,
                        "status": status,
                        "priority": priority,
                        "q": q,
                        "page": page,
                        "limit": limit,
                        "offset": offset,
                        "include_short_factor_evals": include_short_factor_evals.then_some(true),
                    }),
                ))?;
                let typed: TaskPage = serde_json::from_value(raw)
                    .map_err(|e| CliError::invalid_response(format!("invalid task page: {e}")))?;
                Ok(serde_json::to_value(typed)?)
            }
            Self::Show { task_id } => {
                let raw = c.get(&format!("tasks/{task_id}"))?;
                let typed: TaskSummary = serde_json::from_value(raw)
                    .map_err(|e| CliError::invalid_response(format!("invalid task record: {e}")))?;
                Ok(serde_json::to_value(typed)?)
            }
            Self::Events {
                task_id,
                before_event_id,
                filter,
                limit,
            } => {
                let raw = c.get(&query(
                    &format!("tasks/{task_id}/events"),
                    json!({
                        "before_event_id": before_event_id,
                        "filter": filter,
                        "limit": limit,
                    }),
                ))?;
                let typed: TaskEventsPage = serde_json::from_value(raw).map_err(|e| {
                    CliError::invalid_response(format!("invalid task events page: {e}"))
                })?;
                Ok(serde_json::to_value(typed)?)
            }
            Self::Cancel {
                task_id,
                expected_state_version,
            } => {
                let version = match expected_state_version {
                    Some(v) if v > 0 => v,
                    Some(_) => {
                        return Err(CliError::invalid_argument(
                            "--expected-state-version must be positive",
                        )
                        .into());
                    }
                    None => {
                        let raw = c.get(&format!("tasks/{task_id}"))?;
                        let typed: TaskSummary = serde_json::from_value(raw).map_err(|e| {
                            CliError::invalid_response(format!("invalid task record: {e}"))
                        })?;
                        typed.state_version
                    }
                };
                let raw = c.post(
                    &format!("tasks/{task_id}/cancel"),
                    json!({"expected_state_version": version}),
                )?;
                let typed: TaskSummary = serde_json::from_value(raw)
                    .map_err(|e| CliError::invalid_response(format!("invalid task record: {e}")))?;
                Ok(serde_json::to_value(typed)?)
            }
        }
    }
}
