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
        /// JSON request file. Set feature_neutralize, scope_universe and predict_scope under gru_config for training or mine_config.walk_forward for search.
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        factor_set: Option<i64>,
        /// Return immediately with task_id instead of waiting for completion
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Explicitly wait for completion (default behavior)
        #[arg(long)]
        wait: bool,
    },
    List,
    Show {
        run_id: i64,
    },
    Wait {
        run_id: i64,
    },
    Cancel {
        run_id: i64,
    },
}

fn gru_start_payload(config: &Path, factor_set: Option<i64>) -> Result<Value> {
    let raw = fs::read_to_string(config)?;
    let mut body = research::parse_json_strict(&raw).map_err(CliError::invalid_argument)?;
    let obj = body
        .as_object_mut()
        .ok_or_else(|| CliError::invalid_argument("--config must contain a JSON object"))?;
    if let Some(fs_id) = factor_set {
        obj.insert("factor_set_id".into(), json!(fs_id));
    }
    Ok(body)
}

#[cfg(test)]
mod feature_neutralize;

impl Gru {
    pub fn run(self, c: &Client) -> Result<Value> {
        let path = format!("{}/gru-combines", c.cfg.study_path(None)?);
        match self {
            Self::List => c.get(&path),
            Self::Show { run_id } => c.get(&format!("{path}/{run_id}")),
            Self::Wait { run_id } => c.poll_task(run_id, |c, _| c.get(&format!("{path}/{run_id}"))),
            Self::Cancel { run_id } => c.post(&format!("{path}/{run_id}/cancel"), json!({})),
            Self::Start {
                config,
                factor_set,
                no_wait,
                wait: _,
            } => {
                let body = gru_start_payload(&config, factor_set)?;
                let run = c.post(&path, body)?;
                if no_wait {
                    return Ok(run);
                }
                let task_id = run["task_id"]
                    .as_i64()
                    .or_else(|| run["id"].as_i64())
                    .ok_or("missing task_id in GRU start response")?;
                c.poll_task(task_id, |c, _| c.get(&format!("{path}/{task_id}")))
            }
        }
    }
}

#[derive(Subcommand)]
pub enum Gp {
    /// Submit a GP run and return its record with task_id immediately by default
    Start {
        #[arg(long)]
        arena: String,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        seed_mode: Option<enums::GpSeedModeArg>,
        /// Comma-separated GP field groups (canonical: ohlcv,cap_valuation,flow_margin,fundamental,event,intraday,ownership; legacy aliases: price_volume,daily_basic,money_flow,margin_trading,financial_report,events).
        #[arg(long)]
        field_groups: Option<String>,
        #[arg(long)]
        generations: Option<usize>,
        #[arg(long)]
        population: Option<usize>,
        #[command(flatten)]
        style: Box<StyleGateArgs>,
        /// Wait for completion and return the final run record. Use gp show for generations and elites
        #[arg(long)]
        wait: bool,
    },
    List {
        #[arg(long)]
        arena: Option<String>,
        #[arg(long)]
        status: Option<String>,
    },
    /// Show the full GP detail, including run, generations and elites
    Show {
        run_id: i64,
        #[arg(long)]
        arena: String,
    },
    Pause {
        run_id: i64,
        #[arg(long)]
        arena: String,
    },
    Resume {
        run_id: i64,
        #[arg(long)]
        arena: String,
    },
    Cancel {
        run_id: i64,
        #[arg(long)]
        arena: String,
    },
}

impl Gp {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::List { arena, status } => {
                let path = match arena {
                    Some(r) => format!("mining-arenas/{}/gp-runs", encode(&r)),
                    None => "gp-runs".into(),
                };
                c.get(&query(&path, json!({ "status": status })))
            }
            Self::Show { run_id, arena } => c.get(&format!(
                "mining-arenas/{}/gp-runs/{run_id}",
                encode(&arena)
            )),
            Self::Pause { run_id, arena } => c.post(
                &format!("mining-arenas/{}/gp-runs/{run_id}/pause", encode(&arena)),
                json!({}),
            ),
            Self::Resume { run_id, arena } => c.post(
                &format!("mining-arenas/{}/gp-runs/{run_id}/resume", encode(&arena)),
                json!({}),
            ),
            Self::Cancel { run_id, arena } => c.post(
                &format!("mining-arenas/{}/gp-runs/{run_id}/cancel", encode(&arena)),
                json!({}),
            ),
            Self::Start {
                arena,
                config,
                name,
                seed_mode,
                field_groups,
                generations,
                population,
                style,
                wait,
            } => {
                let mut cfg: Value = if let Some(path) = config {
                    let raw = fs::read_to_string(&path)?;
                    if path.extension().and_then(|s| s.to_str()) == Some("json") {
                        serde_json::from_str(&raw)?
                    } else {
                        let tbl: toml::Value = toml::from_str(&raw)?;
                        if let Some(gate) = tbl.get("style_gate").and_then(toml::Value::as_table) {
                            for (key, value) in gate {
                                if value.as_float().is_some_and(|v| !v.is_finite()) {
                                    return Err(CliError::invalid_argument(format!(
                                        "style_gate.{key} must be finite"
                                    ))
                                    .into());
                                }
                            }
                        }
                        serde_json::to_value(tbl)?
                    }
                } else {
                    json!({})
                };
                let obj = cfg.as_object_mut().ok_or_else(|| {
                    CliError::invalid_argument("--config must contain a TOML or JSON object")
                })?;
                let overrides = style.apply(json!({}));
                if let Value::Object(fields) = overrides
                    && (!fields.is_empty() || obj.contains_key("style_gate"))
                {
                    obj.entry("style_gate")
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                        .ok_or_else(|| CliError::invalid_argument("style_gate must be an object"))?
                        .extend(fields);
                }
                if let Some(m) = seed_mode {
                    let seed = obj.entry("seed").or_insert_with(|| json!({}));
                    if let Some(s) = seed.as_object_mut() {
                        s.insert("mode".into(), json!(m.as_str()));
                    }
                }
                if let Some(groups) = field_groups {
                    let raw: Vec<String> = groups.split(',').map(str::to_owned).collect();
                    let list = parse_explicit_field_groups("--field-groups", Some(raw))?
                        .unwrap_or_default();
                    let space = obj.entry("space").or_insert_with(|| json!({}));
                    if let Some(s) = space.as_object_mut() {
                        s.insert("field_groups".into(), json!(list));
                    }
                }
                if let Some(g) = generations {
                    let evo = obj.entry("evolution").or_insert_with(|| json!({}));
                    if let Some(e) = evo.as_object_mut() {
                        e.insert("generations".into(), json!(g));
                    }
                }
                if let Some(p) = population {
                    let evo = obj.entry("evolution").or_insert_with(|| json!({}));
                    if let Some(e) = evo.as_object_mut() {
                        e.insert("population_size".into(), json!(p));
                    }
                }
                let mut body = json!({ "config": cfg });
                if let Some(n) = name {
                    body["name"] = json!(n);
                }
                let path = format!("mining-arenas/{}/gp-runs", encode(&arena));
                let run = c.post(&path, body)?;
                if wait {
                    wait_gp_run(c, &path, run)
                } else {
                    Ok(run)
                }
            }
        }
    }
}

fn wait_gp_run(c: &Client, path: &str, run: Value) -> Result<Value> {
    let task_id = run["task_id"]
        .as_i64()
        .filter(|&id| id > 0)
        .ok_or_else(|| CliError::invalid_response("missing or invalid task_id in GP submission"))?;
    let path = format!("{path}/{task_id}");
    c.poll_with(&path, run, |mut detail| {
        let record = detail
            .get_mut("run")
            .filter(|r| r["task_id"] == task_id)
            .ok_or_else(|| {
                CliError::invalid_response(format!("expected run.task_id {task_id} from {path}"))
            })?;
        Ok(record.take())
    })
    .map_err(|err| {
        let mut err = CliError::from_boxed(err.as_ref());
        err.task_id = Some(task_id.to_string());
        err.into()
    })
}

fn parse_positive_decimal_arg(raw: &str) -> std::result::Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("expected a positive decimal number".into());
    }
    let mut parts = trimmed.split('.');
    let int_part = parts.next().unwrap_or_default();
    let frac_part = parts.next();
    if parts.next().is_some()
        || int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || frac_part.is_some_and(|f| f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(format!(
            "invalid positive decimal value '{trimmed}' (expected plain digits like 5 or 5.00)"
        ));
    }
    let non_zero = int_part.bytes().any(|b| b != b'0')
        || frac_part.is_some_and(|f| f.bytes().any(|b| b != b'0'));
    if !non_zero {
        return Err("value must be greater than 0".into());
    }
    Ok(trimmed.to_owned())
}

fn parse_finite_json_number(raw: &str) -> std::result::Result<serde_json::Number, String> {
    let trimmed = raw.trim();
    let n: serde_json::Number = trimmed
        .parse()
        .map_err(|_| format!("invalid finite number '{trimmed}'"))?;
    if !n.as_f64().is_some_and(f64::is_finite) {
        return Err(format!("number '{trimmed}' is outside finite f64 range"));
    }
    Ok(n)
}

fn parse_explicit_field_groups(
    flag: &str,
    raw: Option<Vec<String>>,
) -> Result<Option<Vec<String>>> {
    let Some(items) = raw else {
        return Ok(None);
    };
    let parsed: Vec<String> = items.into_iter().map(|s| s.trim().to_owned()).collect();
    if parsed.is_empty() || parsed.iter().any(String::is_empty) {
        return Err(CliError::invalid_argument(format!(
            "{flag} must specify at least one non-empty comma-separated field group name"
        ))
        .into());
    }
    Ok(Some(parsed))
}

#[derive(clap::Args)]
pub(crate) struct StyleGateArgs {
    /// Optional lower bound on volatility style correlation (corr_vol) in [-1.0, 1.0].
    #[arg(long, allow_hyphen_values = true, value_parser = parse_finite_json_number)]
    min_corr_vol: Option<serde_json::Number>,
    /// Optional lower bound on size style correlation (corr_size) in [-1.0, 1.0].
    #[arg(long, allow_hyphen_values = true, value_parser = parse_finite_json_number)]
    min_corr_size: Option<serde_json::Number>,
    /// Optional upper bound on volatility style correlation in [-1, 1].
    #[arg(long, allow_hyphen_values = true, value_parser = parse_finite_json_number)]
    max_corr_vol: Option<serde_json::Number>,
    /// Optional upper bound on absolute volatility style correlation in [0, 1].
    #[arg(long, allow_hyphen_values = true, value_parser = parse_finite_json_number)]
    max_abs_corr_vol: Option<serde_json::Number>,
    /// Optional upper bound on size style correlation in [-1, 1].
    #[arg(long, allow_hyphen_values = true, value_parser = parse_finite_json_number)]
    max_corr_size: Option<serde_json::Number>,
    /// Optional upper bound on absolute size style correlation in [0, 1].
    #[arg(long, allow_hyphen_values = true, value_parser = parse_finite_json_number)]
    max_abs_corr_size: Option<serde_json::Number>,
}

impl StyleGateArgs {
    pub(crate) fn apply(self, mut body: Value) -> Value {
        for (key, value) in [
            ("min_corr_vol", self.min_corr_vol),
            ("min_corr_size", self.min_corr_size),
            ("max_corr_vol", self.max_corr_vol),
            ("max_abs_corr_vol", self.max_abs_corr_vol),
            ("max_corr_size", self.max_corr_size),
            ("max_abs_corr_size", self.max_abs_corr_size),
        ] {
            if let Some(n) = value {
                body[key] = Value::Number(n);
            }
        }
        body
    }
}

/// Arguments for submitting a new targeted LLM mining proposal.
#[derive(clap::Args)]
pub struct LlmMineProposeArgs {
    /// Target active mining arena (ID or name).
    #[arg(long)]
    arena: String,
    /// Research topic guiding candidate factor generation.
    #[arg(long)]
    topic: String,
    /// Execution model ID (required; run `qsuite llm-mine models` to list available IDs).
    #[arg(long)]
    model_id: i64,
    /// Optional short proposal title.
    #[arg(long)]
    title: Option<String>,
    /// Preferred factor field groups (comma-separated snake_case names).
    #[arg(long, value_delimiter = ',')]
    prefer_groups: Option<Vec<String>>,
    /// Hard-excluded factor field groups (comma-separated snake_case names).
    #[arg(long, value_delimiter = ',')]
    exclude_groups: Option<Vec<String>>,
    /// Disable automatic sign flipping of negative-IC candidates.
    #[arg(long)]
    no_auto_flip: bool,
    #[command(flatten)]
    style: StyleGateArgs,
    /// Optional additional research guidance notes.
    #[arg(long)]
    guidance: Option<String>,
    /// Optional reasoning effort level supported by the selected model.
    #[arg(long)]
    reasoning_effort: Option<String>,
    /// Optional sampling temperature in [0.0, 2.0] (only for models supporting temperature).
    #[arg(long, value_parser = parse_finite_json_number)]
    temperature: Option<serde_json::Number>,
    /// Optional candidate batch size per LLM round (1..=128).
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=128))]
    batch_size: Option<u16>,
    /// Maximum number of candidate factors to evaluate (1..=1000, default 48).
    #[arg(long)]
    max_candidates: Option<usize>,
    /// Maximum LLM generation rounds (>= 1; auto-derived from max_candidates if omitted).
    #[arg(long)]
    max_rounds: Option<usize>,
    /// Optional tighter upper bound on two-sided turnover in (0.0, 2.0].
    #[arg(long, value_parser = parse_finite_json_number)]
    max_turnover: Option<serde_json::Number>,
    /// Optional tighter upper bound on AST node count (>= 4).
    #[arg(long)]
    max_ast_nodes: Option<usize>,
    /// Optional tighter upper bound on AST depth (>= 2).
    #[arg(long)]
    max_ast_depth: Option<usize>,
    /// Optional total LLM cost budget in USD (exact positive decimal string, e.g. 5.00).
    #[arg(long, value_parser = parse_positive_decimal_arg)]
    max_total_cost: Option<String>,
    /// Optional total LLM output token budget (>= 1).
    #[arg(long)]
    max_output_tokens: Option<u64>,
}

/// Targeted LLM factor mining proposal commands.
#[derive(Subcommand)]
pub enum LlmMine {
    /// List sanitized LLM models currently available for targeted mining proposals.
    Models,
    /// Submit a new targeted LLM mining proposal for admin approval.
    Propose(Box<LlmMineProposeArgs>),
    /// List targeted LLM mining proposals.
    List {
        /// Filter by proposal status (pending, approved, rejected, cancelled).
        #[arg(long)]
        status: Option<enums::LlmProposalStatusArg>,
        /// Filter by mining arena (ID or name).
        #[arg(long)]
        arena: Option<String>,
        /// Maximum number of proposals to return (1..=200).
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        /// Pagination offset.
        #[arg(long)]
        offset: Option<usize>,
    },
    /// Show details and sanitized progress of a single proposal.
    Show {
        /// Proposal ID.
        proposal_id: i64,
    },
    /// Wait until a proposal is rejected, cancelled, or its approved mining job finishes.
    Wait {
        /// Proposal ID.
        proposal_id: i64,
        /// Polling interval in seconds (1..=3600).
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..=3600))]
        interval: Option<u64>,
    },
    /// Cancel a pending proposal or cascade-cancel an approved active mining job.
    Cancel {
        /// Proposal ID.
        proposal_id: i64,
    },
    /// Approve a pending proposal as-is and launch its single-wave mining job (Admin only).
    Approve {
        /// Proposal ID.
        proposal_id: i64,
        /// Optional review note recorded on approval.
        #[arg(long)]
        note: Option<String>,
    },
    /// Reject a pending proposal with a reason (Admin only).
    Reject {
        /// Proposal ID.
        proposal_id: i64,
        /// Required reason explaining why the proposal was rejected.
        #[arg(long)]
        note: String,
    },
}

impl LlmMine {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::Models => {
                let caps = c.get("capabilities")?;
                Ok(caps
                    .pointer("/llm_mining/models")
                    .cloned()
                    .unwrap_or_else(|| json!([])))
            }
            Self::Propose(args) => {
                let LlmMineProposeArgs {
                    arena,
                    topic,
                    model_id,
                    title,
                    prefer_groups,
                    exclude_groups,
                    no_auto_flip,
                    style,
                    guidance,
                    reasoning_effort,
                    temperature,
                    batch_size,
                    max_candidates,
                    max_rounds,
                    max_turnover,
                    max_ast_nodes,
                    max_ast_depth,
                    max_total_cost,
                    max_output_tokens,
                } = *args;
                let groups = parse_explicit_field_groups("--prefer-groups", prefer_groups)?;
                let excluded = parse_explicit_field_groups("--exclude-groups", exclude_groups)?;
                let body = compact(json!({
                    "title": title,
                    "topic": topic,
                    "preferred_field_groups": groups,
                    "excluded_field_groups": excluded,
                    "auto_flip_sign": if no_auto_flip { json!(false) } else { Value::Null },
                    "guidance_notes": guidance,
                    "requested_model_id": model_id,
                    "reasoning_effort": reasoning_effort,
                    "temperature": temperature,
                    "batch_size": batch_size,
                    "max_candidates": max_candidates,
                    "max_rounds": max_rounds,
                    "max_two_sided_turnover": max_turnover,
                    "max_ast_nodes": max_ast_nodes,
                    "max_ast_depth": max_ast_depth,
                    "max_total_cost": max_total_cost,
                    "max_total_output_tokens": max_output_tokens,
                }));
                c.post(
                    &format!("mining-arenas/{}/llm-proposals", encode(&arena)),
                    style.apply(body),
                )
            }
            Self::List {
                status,
                arena,
                limit,
                offset,
            } => c.get(&query(
                "llm-proposals",
                json!({
                    "status": status.map(|s| s.as_str()),
                    "arena": arena,
                    "limit": limit,
                    "offset": offset,
                }),
            )),
            Self::Show { proposal_id } => c.get(&format!("llm-proposals/{proposal_id}")),
            Self::Cancel { proposal_id } => {
                c.post(&format!("llm-proposals/{proposal_id}/cancel"), json!({}))
            }
            Self::Approve { proposal_id, note } => {
                let body = compact(json!({
                    "review_note": note,
                }));
                c.post(&format!("llm-proposals/{proposal_id}/approve"), body)
            }
            Self::Reject { proposal_id, note } => c.post(
                &format!("llm-proposals/{proposal_id}/reject"),
                json!({ "review_note": note }),
            ),
            Self::Wait {
                proposal_id,
                interval,
            } => {
                let path = format!("llm-proposals/{proposal_id}");
                let poll_step = interval
                    .map(std::time::Duration::from_secs)
                    .unwrap_or_else(|| c.interval());
                let start = std::time::Instant::now();
                let mut last_sig: Option<(String, Option<String>, u64, u64)> = None;
                let mut consecutive_errors = 0u32;
                let mut last_task_id: Option<String> = None;
                let mut last_status: Option<String> = None;
                loop {
                    let left = || c.limit().map(|d| d.saturating_sub(start.elapsed()));
                    let value = match c.get_with_limit(&path, left()) {
                        Ok(v) => {
                            consecutive_errors = 0;
                            v
                        }
                        Err(err) if crate::client::is_retryable_poll_error(err.as_ref()) => {
                            consecutive_errors += 1;
                            if consecutive_errors > crate::client::MAX_POLL_RETRIES {
                                let ctx = last_task_id
                                    .as_deref()
                                    .map(|tid| format!(" (task_id={tid})"))
                                    .unwrap_or_default();
                                return Err(CliError::task_error(
                                    "poll_retries_exhausted",
                                    format!(
                                        "polling {path}{ctx} failed {} times in a row ({err})",
                                        crate::client::MAX_POLL_RETRIES
                                    ),
                                    last_task_id.clone(),
                                    last_status.clone(),
                                )
                                .into());
                            }
                            let delay = crate::client::backoff_delay(consecutive_errors);
                            eprintln!(
                                "[proposal {proposal_id}] poll error ({err}); retry {consecutive_errors}/{} in {}s",
                                crate::client::MAX_POLL_RETRIES,
                                delay.as_secs()
                            );
                            let sleep_for = left().map_or(delay, |rem| rem.min(delay));
                            std::thread::sleep(sleep_for);
                            if left() == Some(std::time::Duration::ZERO) {
                                let ctx = last_task_id
                                    .as_deref()
                                    .map(|tid| format!(" (task_id={tid})"))
                                    .unwrap_or_default();
                                return Err(CliError::timeout(
                                    format!("wait timeout for proposal #{proposal_id}{ctx}"),
                                    last_task_id.clone(),
                                    last_status.clone(),
                                )
                                .into());
                            }
                            continue;
                        }
                        Err(err) => return Err(err),
                    };
                    let status = value["status"].as_str().unwrap_or_default().to_owned();
                    let job_status = value
                        .get("job_progress")
                        .and_then(|p| p.get("job_status"))
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let linked_task_id = value["task_id"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .or_else(|| value["job_id"].as_i64().map(|id| id.to_string()));
                    if linked_task_id.is_some() {
                        last_task_id.clone_from(&linked_task_id);
                    }
                    last_status = Some(job_status.clone().unwrap_or_else(|| status.clone()));
                    let generated = value
                        .get("job_progress")
                        .and_then(|p| p.get("generated_candidates"))
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let accepted = value
                        .get("job_progress")
                        .and_then(|p| p.get("accepted_count"))
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let task_ctx = linked_task_id
                        .as_deref()
                        .map(|tid| format!(" (task_id={tid})"))
                        .unwrap_or_default();
                    match status.as_str() {
                        "rejected" => {
                            let note = value["review_note"].as_str().unwrap_or("rejected");
                            return Err(CliError::task_error(
                                "proposal_rejected",
                                format!("proposal #{proposal_id} rejected: {note}"),
                                linked_task_id,
                                Some(status),
                            )
                            .into());
                        }
                        "cancelled" => {
                            return Err(CliError::task_error(
                                "task_cancelled",
                                format!("proposal #{proposal_id} cancelled{task_ctx}"),
                                linked_task_id,
                                Some(status),
                            )
                            .into());
                        }
                        "approved" => match job_status.as_deref() {
                            Some("completed") => return Ok(value),
                            Some("failed") => {
                                return Err(CliError::task_error(
                                    "task_failed",
                                    format!("proposal #{proposal_id} mining job failed{task_ctx}"),
                                    linked_task_id,
                                    Some("failed".into()),
                                )
                                .into());
                            }
                            Some("cancelled") => {
                                return Err(CliError::task_error(
                                    "task_cancelled",
                                    format!(
                                        "proposal #{proposal_id} mining job cancelled{task_ctx}"
                                    ),
                                    linked_task_id,
                                    Some("cancelled".into()),
                                )
                                .into());
                            }
                            _ => {}
                        },
                        "pending" => {}
                        _ => {
                            return Err(CliError::invalid_response(format!(
                                "unexpected status '{status}' in response from {path}"
                            ))
                            .into());
                        }
                    }
                    let sig = (status.clone(), job_status.clone(), generated, accepted);
                    if last_sig.as_ref() != Some(&sig) {
                        let detail = match &job_status {
                            Some(js) => {
                                format!("job={js} generated={generated} accepted={accepted}")
                            }
                            None => "waiting for admin approval".into(),
                        };
                        eprintln!("[proposal {proposal_id}] {status} | {detail}");
                        last_sig = Some(sig);
                    }
                    let sleep_for = left().map_or(poll_step, |rem| rem.min(poll_step));
                    std::thread::sleep(sleep_for);
                    if left() == Some(std::time::Duration::ZERO) {
                        return Err(CliError::timeout(
                            format!("wait timeout for proposal #{proposal_id}{task_ctx}"),
                            linked_task_id,
                            Some(status),
                        )
                        .into());
                    }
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
        kind: Option<enums::TaskKindArg>,
        #[arg(long)]
        status: Option<enums::TaskStatusArg>,
        #[arg(long)]
        priority: Option<String>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        page: Option<i64>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<i64>,
        #[arg(long)]
        include_short_factor_evals: bool,
    },
    Show {
        task_id: i64,
    },
    Wait {
        task_id: i64,
    },
    Logs {
        task_id: i64,
        #[arg(long)]
        offset: Option<u64>,
        #[arg(long)]
        limit: Option<u64>,
    },
    Events {
        task_id: i64,
        #[arg(long)]
        before_event_id: Option<i64>,
        #[arg(long)]
        filter: Option<String>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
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
                        "kind": kind.map(|k| k.as_str()),
                        "status": status.map(|s| s.as_str()),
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
            Self::Wait { task_id } => c.poll_task(task_id, |c, done| {
                let route = done["detail_route"].as_str().unwrap_or_default();
                let api_path = route.strip_prefix("/api/").unwrap_or_default();
                if api_path.is_empty()
                    || api_path.starts_with("tasks/")
                    || api_path.starts_with("curation/tasks/")
                {
                    Ok(done.clone())
                } else {
                    let is_mining_job_detail = done["kind"].as_str() == Some("mining")
                        && api_path == format!("jobs/{task_id}");
                    match c.get(api_path) {
                        Ok(detail) => Ok(detail),
                        Err(err)
                            if is_mining_job_detail
                                && err
                                    .downcast_ref::<crate::client::HttpError>()
                                    .is_some_and(|e| e.status == 403) =>
                        {
                            Ok(done.clone())
                        }
                        Err(err) => Err(err),
                    }
                }
            }),
            Self::Logs {
                task_id,
                offset,
                limit,
            } => c.get(&query(
                &format!("tasks/{task_id}/logs"),
                json!({ "offset": offset, "limit": limit }),
            )),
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

pub fn llm_models_table(v: &Value) -> String {
    use std::fmt::Write;
    let Some(items) = v.as_array() else {
        return format!("{v:#}\n");
    };
    if items.is_empty() {
        return "No available LLM models configured.\n".to_owned();
    }
    let headers = [
        "ID",
        "PROVIDER",
        "DISPLAY_NAME",
        "API_MODEL",
        "APPROVAL",
        "EFFORTS",
        "TEMP",
        "BATCH",
        "CURRENCY",
        "RATES(hit/miss/out /1M)",
        "DEFAULT",
    ];
    let mut rows: Vec<[String; 11]> = Vec::with_capacity(items.len());
    for m in items {
        let id = m["id"]
            .as_i64()
            .map(|n| n.to_string())
            .unwrap_or_else(|| "-".into());
        let provider = m["provider_name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| m["provider_id"].as_str())
            .unwrap_or("-")
            .to_owned();
        let display = m["display_name"].as_str().unwrap_or("-").to_owned();
        let api_model = m["api_model"].as_str().unwrap_or("-").to_owned();
        let approval = match m["requires_approval"].as_bool() {
            Some(false) => "auto".into(),
            Some(true) => "required".into(),
            None => "-".into(),
        };
        let efforts = m["reasoning_efforts"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "-".into());
        let temp = if m["supports_temperature"].as_bool() == Some(false) {
            "no".into()
        } else if let Some(t) = m["default_temperature"].as_f64() {
            format!("{t}")
        } else {
            "yes".into()
        };
        let batch = m["default_batch_size"]
            .as_u64()
            .map(|n| n.to_string())
            .unwrap_or_else(|| "default".into());
        let currency = m["currency"].as_str().unwrap_or("-").to_owned();
        let rates = &m["reference_rates"];
        let rate_str = format!(
            "{}/{}/{}",
            rates["input_cache_hit_per_1m"].as_str().unwrap_or("-"),
            rates["input_cache_miss_per_1m"].as_str().unwrap_or("-"),
            rates["output_per_1m"].as_str().unwrap_or("-"),
        );
        let is_default = if m["is_default"].as_bool() == Some(true) {
            "*".into()
        } else {
            String::new()
        };
        rows.push([
            id, provider, display, api_model, approval, efforts, temp, batch, currency, rate_str,
            is_default,
        ]);
    }
    let mut widths: [usize; 11] = std::array::from_fn(|i| headers[i].len());
    for r in &rows {
        for (i, cell) in r.iter().enumerate() {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }
    let mut out = String::new();
    for (i, h) in headers.iter().enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        let _ = write!(out, "{h:<width$}", width = widths[i]);
    }
    out.push('\n');
    for r in &rows {
        for (i, cell) in r.iter().enumerate() {
            if i > 0 {
                out.push_str("  ");
            }
            let pad = widths[i].saturating_sub(cell.chars().count());
            out.push_str(cell);
            for _ in 0..pad {
                out.push(' ');
            }
        }
        out.push('\n');
    }
    out
}
