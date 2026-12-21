use crate::*;
mod compare;
mod phase;
mod sweep;
pub use compare::{multi_table, table};
pub use sweep::table as sweep_table;
mod export;

fn parse_factor_binding_pairs(raw: &[String]) -> Result<Vec<(String, String)>> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        let (slot, target) = entry
            .split_once('=')
            .ok_or_else(|| CliError::invalid_argument("expected --factor SLOT=TARGET"))?;
        let slot = slot.trim();
        let target = target.trim();
        if slot.is_empty() || target.is_empty() {
            return Err(
                CliError::invalid_argument("factor slot and target cannot be empty").into(),
            );
        }
        if !seen.insert(slot.to_owned()) {
            return Err(
                CliError::invalid_argument(format!("duplicate factor slot: {slot}")).into(),
            );
        }
        out.push((slot.to_owned(), target.to_owned()));
    }
    Ok(out)
}

fn resolve_factor_bindings(c: &Client, raw: Vec<String>) -> Result<Vec<Value>> {
    let pairs = parse_factor_binding_pairs(&raw)?;
    if pairs.is_empty() {
        return Ok(Vec::new());
    }
    let mut study_meta: Option<(i64, i32)> = None;
    let mut out = Vec::with_capacity(pairs.len());
    for (slot, target) in pairs {
        let factor_id = if let Some(name) = target.strip_prefix("name:") {
            let name = name.trim();
            if name.is_empty() {
                return Err(CliError::invalid_argument(
                    "factor name after 'name:' cannot be empty",
                )
                .into());
            }
            let (study_id, max_seg) = match study_meta {
                Some(meta) => meta,
                None => {
                    let detail = c.get(&c.cfg.study_path(None)?)?;
                    let sid = detail["study"]["id"]
                        .as_i64()
                        .ok_or_else(|| CliError::invalid_response("missing study id"))?;
                    let seg = detail["study"]["current_segment_seq"].as_i64().unwrap_or(1) as i32;
                    study_meta = Some((sid, seg));
                    (sid, seg)
                }
            };
            resolve_factor_id_by_name(c, study_id, max_seg, name)?
        } else if let Ok(id) = target.parse::<i64>() {
            if id <= 0 {
                return Err(CliError::invalid_argument(format!(
                    "factor id must be positive: {target}"
                ))
                .into());
            }
            id
        } else {
            let (study_id, max_seg) = match study_meta {
                Some(meta) => meta,
                None => {
                    let detail = c.get(&c.cfg.study_path(None)?)?;
                    let sid = detail["study"]["id"]
                        .as_i64()
                        .ok_or_else(|| CliError::invalid_response("missing study id"))?;
                    let seg = detail["study"]["current_segment_seq"].as_i64().unwrap_or(1) as i32;
                    study_meta = Some((sid, seg));
                    (sid, seg)
                }
            };
            resolve_factor_id_by_name(c, study_id, max_seg, &target)?
        };
        out.push(json!({"slot": slot, "factor_id": factor_id}));
    }
    Ok(out)
}

fn resolve_factor_id_by_name(c: &Client, study_id: i64, max_seg: i32, name: &str) -> Result<i64> {
    let page = c.get(&query(
        "factors",
        json!({
            "study_id": study_id,
            "segment_seq": max_seg,
            "q": name,
            "limit": 200,
        }),
    ))?;
    let items = page["items"]
        .as_array()
        .ok_or_else(|| CliError::invalid_response("missing items in factors response"))?;
    let matches: Vec<i64> = items
        .iter()
        .filter(|it| it["name"].as_str() == Some(name))
        .filter_map(|it| it["id"].as_i64())
        .collect();
    match matches.as_slice() {
        [id] => Ok(*id),
        [] => Err(CliError::invalid_argument(format!(
            "factor '{name}' not found in current study/segment"
        ))
        .into()),
        many => Err(CliError::invalid_argument(format!(
            "factor name '{name}' is ambiguous ({} matches: {many:?})",
            many.len()
        ))
        .into()),
    }
}

pub fn tasks_table(v: &Value) -> String {
    use std::fmt::Write;
    let Some(items) = v.as_array() else {
        return format!("{v:#}\n");
    };
    if items.is_empty() {
        return "No backtest tasks found.\n".into();
    }
    let cell = |item: &Value, key: &str| -> String {
        match &item[key] {
            Value::Null => "—".into(),
            Value::String(s) => s.clone(),
            other => other.to_string(),
        }
    };
    let mut out = format!(
        "{:<8} {:<8} {:<10} {:<14} {:<12} {:<16} {:<20} {}\n",
        "TASK", "RUN", "STATUS", "WAIT", "STAGE", "STRATEGY", "NAME", "ERROR"
    );
    for item in items {
        let _ = writeln!(
            out,
            "{:<8} {:<8} {:<10} {:<14} {:<12} {:<16} {:<20} {}",
            cell(item, "task_id"),
            cell(item, "run_id"),
            cell(item, "status"),
            cell(item, "wait_reason"),
            cell(item, "stage"),
            cell(item, "strategy_name"),
            cell(item, "name"),
            cell(item, "error_message"),
        );
    }
    out
}

pub fn holdout_pairs_table(v: &Value) -> String {
    use std::fmt::Write;
    let Some(items) = v.get("items").and_then(Value::as_array) else {
        return format!("{v:#}\n");
    };
    if items.is_empty() {
        return "No holdout backtest audits found.\n".into();
    }
    let scaled_bps = |metrics: &Value, key: &str| -> Option<i128> {
        let raw = match metrics.get(key)? {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.clone(),
            _ => return None,
        };
        let (units, scale) = decimal_parts(&raw)?;
        if scale <= 4 {
            units.checked_mul(10_i128.checked_pow(4 - scale)?)
        } else {
            let div = 10_i128.checked_pow(scale - 4)?;
            let rounded = units.abs().checked_mul(2)?.checked_add(div)? / (div.checked_mul(2)?);
            Some(if units < 0 { -rounded } else { rounded })
        }
    };
    let fmt_pct = |metrics: &Value, key: &str| -> String {
        let Some(bps) = scaled_bps(metrics, key) else {
            return "—".into();
        };
        let sign = if bps < 0 { "-" } else { "+" };
        let abs = bps.abs();
        format!("{sign}{}.{:02}%", abs / 100, abs % 100)
    };
    let fmt_dd = |metrics: &Value| -> String {
        let Some(bps) = scaled_bps(metrics, "max_drawdown") else {
            return "—".into();
        };
        let abs = bps.abs();
        format!("{}.{:02}%", abs / 100, abs % 100)
    };
    let fmt_num = |metrics: &Value, key: &str| -> String {
        metrics
            .get(key)
            .and_then(Value::as_f64)
            .map_or_else(|| "—".into(), |x| format!("{x:.2}"))
    };
    let mut out = format!(
        "{:<8} {:<8} {:<18} {:<11} {:<11} {:<10} {:<10} {:<10} {}\n",
        "HOLDOUT",
        "SOURCE",
        "STRATEGY",
        "VAL_EXCESS",
        "OOS_EXCESS",
        "VAL_SHARPE",
        "OOS_SHARPE",
        "OOS_MAXDD",
        "NAME"
    );
    for item in items {
        let h = &item["holdout"];
        let u = &item["upstream"];
        let strat = match item["build_seq"].as_i64() {
            Some(seq) => format!("{} v{seq}", h["strategy_name"].as_str().unwrap_or("—")),
            None => h["strategy_name"].as_str().unwrap_or("—").to_owned(),
        };
        let label = u["name"]
            .as_str()
            .or_else(|| h["name"].as_str())
            .unwrap_or("—");
        let _ = writeln!(
            out,
            "{:<8} {:<8} {:<18} {:<11} {:<11} {:<10} {:<10} {:<10} {}",
            scalar(&h["id"]),
            scalar(&u["id"]),
            strat,
            fmt_pct(&u["metrics"], "annualized_excess_return"),
            fmt_pct(&h["metrics"], "annualized_excess_return"),
            fmt_num(&u["metrics"], "sharpe_ratio"),
            fmt_num(&h["metrics"], "sharpe_ratio"),
            fmt_dd(&h["metrics"]),
            label,
        );
    }
    out
}

fn normalize_status_filter(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    if raw.is_empty() {
        return Err("status filter cannot be empty".into());
    }
    let mut out = Vec::new();
    for item in raw.split(',') {
        let token = item.trim();
        match token {
            "queued" | "running" | "completed" | "failed" | "cancelled" => {
                if !out.contains(&token) {
                    out.push(token);
                }
            }
            "" => return Err("status filter contains empty item".into()),
            other => return Err(format!("unknown backtest task status: {other}").into()),
        }
    }
    Ok(Some(out.join(",")))
}

// Decimal on the server stores a signed 96-bit magnitude and at most 28 places.
fn decimal_parts(raw: &str) -> Option<(i128, u32)> {
    let raw = raw.trim();
    let unsigned = raw.strip_prefix(['-', '+']).unwrap_or(raw);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if fraction.len() > 28
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}").parse::<i128>().ok()?;
    if digits >= 1_i128 << 96 {
        return None;
    }
    let mut value = if raw.starts_with('-') {
        -digits
    } else {
        digits
    };
    let mut scale = fraction.len() as u32;
    while scale > 0 && value % 10 == 0 {
        value /= 10;
        scale -= 1;
    }
    Some((value, scale))
}

fn slippage(raw: &str) -> std::result::Result<String, String> {
    if decimal_parts(raw)
        .is_some_and(|(value, scale)| value >= 0 && value / 10_i128.pow(scale) < 10_000)
    {
        Ok(raw.trim().to_owned())
    } else {
        Err("expected exact decimal basis points in [0, 10000)".into())
    }
}

fn annual_rate(raw: &str) -> std::result::Result<String, String> {
    if decimal_parts(raw).is_some_and(|(value, scale)| value > -10_i128.pow(scale)) {
        Ok(raw.trim().to_owned())
    } else {
        Err("expected exact annual rate greater than -1 (0.02 means 2%)".into())
    }
}

#[derive(Subcommand)]
pub enum Backtest {
    Run {
        #[arg(long)]
        strategy: String,
        #[arg(long)]
        build_id: Option<i64>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        factor: Vec<String>,
        /// Strategy KEY=VALUE. Stock studies can request comma-separated safe-haven ETFs, e.g.
        /// safe_haven_etf=511260.SH,518880.SH (see capabilities for coverage; 511990.SH also needs
        /// safe_haven_income=price_only). Pre-listing days are degraded with an explicit notice.
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        cash: Option<String>,
        /// One-way slippage in basis points, added to ticks and clamped to price limits (default 0)
        #[arg(long, value_parser = slippage)]
        slippage_bps: Option<String>,
        /// Extra adverse ticks per fill (default 0)
        #[arg(long)]
        slippage_ticks: Option<u32>,
        /// Annual risk-free rate, e.g. 0.02 for 2%, divided by 252 (default 0)
        #[arg(long, allow_hyphen_values = true, value_parser = annual_rate)]
        risk_free_rate: Option<String>,
        /// Shift the start by 0..N-1 sessions, keeping equal lengths inside the unlocked segment
        #[arg(long, value_parser = clap::value_parser!(u8).range(2..=20))]
        phase_sweep: Option<u8>,
        /// Include end-of-day style, liquidity, capacity and index exposures (automatic for sweeps)
        #[arg(long)]
        holdings_attribution: bool,
        #[arg(long)]
        wait: bool,
    },
    List {
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long)]
        limit: Option<usize>,
    },
    Show {
        run_id: i64,
    },
    Compare {
        #[arg(required = true, num_args = 2..=257)]
        run_ids: Vec<i64>,
        #[arg(long)]
        baseline: Option<i64>,
        #[arg(long)]
        sort: Option<String>,
        /// Return the original HTTP array without deltas or warnings
        #[arg(long)]
        legacy_array: bool,
    },
    Sweep {
        #[arg(long)]
        strategy: String,
        #[arg(long)]
        build_id: Option<i64>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        factor: Vec<String>,
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        cash: Option<String>,
        #[arg(long, value_parser = slippage)]
        slippage_bps: Option<String>,
        #[arg(long)]
        slippage_ticks: Option<u32>,
        #[arg(long, allow_hyphen_values = true, value_parser = annual_rate)]
        risk_free_rate: Option<String>,
        #[arg(long)]
        holdings_attribution: bool,
        /// Parameter grid dimension KEY=V1,V2,... (repeatable; Cartesian product)
        #[arg(long, conflicts_with = "cases")]
        grid: Vec<String>,
        /// Explicit cases file (.json or .toml, max 1 MiB)
        #[arg(long, conflicts_with = "grid")]
        cases: Option<PathBuf>,
        /// Validate and print expanded cases without submitting tasks
        #[arg(long)]
        dry_run: bool,
        /// Confirm execution when sweep exceeds 32 cases
        #[arg(long)]
        yes: bool,
        /// Maximum in-flight tasks (1..=8)
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=8))]
        max_concurrency: u8,
        /// Existing baseline run ID in the current segment for N-way comparison
        #[arg(long)]
        baseline: Option<i64>,
    },
    Trades {
        run_id: i64,
        #[arg(long)]
        q: Option<String>,
        #[arg(long,value_parser=["buy","sell"])]
        side: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long)]
        offset: Option<usize>,
    },
    Logs {
        #[arg(required_unless_present = "run_id", conflicts_with = "run_id")]
        task_id: Option<i64>,
        #[arg(long, required_unless_present = "task_id", conflicts_with = "task_id")]
        run_id: Option<i64>,
        #[arg(long)]
        offset: Option<u64>,
        #[arg(long)]
        limit: Option<u64>,
    },
    Tasks {
        #[arg(long)]
        status: Option<String>,
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u16).range(1..=200))]
        limit: u16,
        #[arg(long)]
        segment: Option<i32>,
    },
    Cancel {
        task_id: i64,
    },
    Export {
        run_id: i64,
        #[arg(long)]
        out: PathBuf,
        /// Write end-of-session ledger rows to positions.csv
        #[arg(long)]
        include_positions: bool,
        /// Write archived strategy output to logs.txt
        #[arg(long)]
        include_logs: bool,
    },
    /// Replay frozen upstream backtest runs on the unlocked holdout_audit segment with zero tuning
    Replay {
        #[arg(required = true, num_args = 1..=20)]
        source_run_ids: Vec<i64>,
        #[arg(long)]
        wait: bool,
    },
    /// List paired upstream vs holdout backtest runs in the current study
    HoldoutList {
        #[arg(long)]
        strategy_id: Option<i64>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        sort: Option<String>,
        #[arg(long, value_parser = ["asc", "desc"])]
        order: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
    },
}
impl Backtest {
    pub fn run(self, c: &Client, json_output: bool) -> Result<Value> {
        let root = c.cfg.study_path(None)?;
        let runs = format!("{root}/backtests");
        let tasks = format!("{root}/backtest-tasks");
        let detail = |run_id: i64| -> Result<Value> {
            let mut run = c.get(&format!("{runs}/{run_id}"))?;
            if json_output {
                let summary_id = run["summary"]["id"]
                    .as_i64()
                    .ok_or("invalid backtest summary.id")?;
                if run
                    .get("id")
                    .is_some_and(|v| v.as_i64() != Some(summary_id))
                {
                    return Err("backtest id conflicts with summary.id".into());
                }
                run["id"] = summary_id.into();
            }
            Ok(run)
        };
        match self {
            Self::Run {
                strategy,
                build_id,
                name,
                factor,
                param,
                start,
                end,
                cash,
                slippage_bps,
                slippage_ticks,
                risk_free_rate,
                phase_sweep,
                holdings_attribution,
                wait,
            } => {
                let factors = resolve_factor_bindings(c, factor)?;
                let request = compact(json!({
                    "factor_bindings": factors,
                    "params": pairs(param)?,
                    "start_date": start,
                    "end_date": end,
                    "initial_cash": cash,
                    "slippage_bps": slippage_bps,
                    "slippage_ticks": slippage_ticks,
                    "holdings_attribution": holdings_attribution || phase_sweep.is_some(),
                    "risk_free_rate": risk_free_rate
                }));
                let body = compact(json!({
                    "strategy":strategy,
                    "strategy_build_id":build_id,
                    "name":name,
                    "request":request
                }));
                if let Some(count) = phase_sweep {
                    let records = c.post(&tasks, json!({"phase_sweep":count,"experiment":body}))?;
                    return phase::collect(c, &tasks, &runs, records, count, wait);
                }
                let task = c.post(&tasks, body)?;
                if !wait {
                    return Ok(task);
                }
                let result = c.poll(&format!("{tasks}/{}", id(&task, "id")?), task)?;
                let run_id = result["run_id"].as_i64().ok_or("missing backtest run_id")?;
                detail(run_id)
            }
            Self::List { segment, limit } => {
                c.get(&query(&runs, json!({"segment_seq":segment,"limit":limit})))
            }
            Self::Show { run_id } => detail(run_id),
            Self::Compare {
                run_ids,
                baseline,
                sort,
                legacy_array,
            } => {
                if run_ids.len() == 2 && baseline.is_none() && sort.is_none() {
                    let (run_a, run_b) = (run_ids[0], run_ids[1]);
                    let response = c.get(&format!("{runs}/compare?ids={run_a},{run_b}"))?;
                    if legacy_array {
                        Ok(response)
                    } else {
                        compare::comparison(response, run_a, run_b)
                    }
                } else {
                    if legacy_array {
                        return Err("--legacy-array is only supported for two-run compare without --baseline or --sort".into());
                    }
                    let baseline_id = baseline.unwrap_or(run_ids[0]);
                    let joined = run_ids
                        .iter()
                        .map(i64::to_string)
                        .collect::<Vec<_>>()
                        .join(",");
                    let summaries = c.get(&format!("{runs}/summaries?ids={joined}"))?;
                    compare::multi_comparison(summaries, &run_ids, baseline_id, sort.as_deref())
                }
            }
            Self::Sweep {
                strategy,
                build_id,
                name,
                factor,
                param,
                start,
                end,
                cash,
                slippage_bps,
                slippage_ticks,
                risk_free_rate,
                holdings_attribution,
                grid,
                cases,
                dry_run,
                yes,
                max_concurrency,
                baseline,
            } => sweep::run_sweep(
                c,
                sweep::SweepSpec {
                    strategy,
                    build_id,
                    name,
                    factor,
                    param,
                    start,
                    end,
                    cash,
                    slippage_bps,
                    slippage_ticks,
                    risk_free_rate,
                    holdings_attribution,
                    grid,
                    cases_file: cases,
                    dry_run,
                    yes,
                    max_concurrency,
                    baseline,
                },
            ),
            Self::Trades {
                run_id,
                q,
                side,
                limit,
                offset,
            } => c.get(&query(
                &format!("{runs}/{run_id}/trades"),
                json!({"q":q,"side":side,"limit":limit,"offset":offset}),
            )),
            Self::Logs {
                task_id,
                run_id,
                offset,
                limit,
            } => {
                let path = match (task_id, run_id) {
                    (Some(id), None) => format!("{tasks}/{id}/logs"),
                    (None, Some(id)) => format!("{runs}/{id}/logs"),
                    _ => return Err("specify either <TASK_ID> or --run-id <RUN_ID>".into()),
                };
                c.get(&query(&path, json!({"offset": offset, "limit": limit})))
            }
            Self::Tasks {
                status,
                limit,
                segment,
            } => {
                let normalized_status = normalize_status_filter(status.as_deref())?;
                let response = c.get(&query(
                    &tasks,
                    json!({
                        "view": "summary",
                        "status": normalized_status,
                        "limit": limit,
                        "segment_seq": segment,
                    }),
                ))?;
                if response.is_array() {
                    return Err(
                        "server does not support backtest task summary view (received legacy array response)"
                            .into(),
                    );
                }
                let items = response
                    .get("items")
                    .and_then(Value::as_array)
                    .cloned()
                    .ok_or("invalid backtest task summary response: missing items array")?;
                Ok(Value::Array(items))
            }
            Self::Cancel { task_id } => c.post(&format!("{tasks}/{task_id}/cancel"), json!({})),
            Self::Export {
                run_id,
                out,
                include_positions,
                include_logs,
            } => export::save(
                c,
                &format!("{runs}/{run_id}/export"),
                &out,
                include_positions,
                include_logs,
            ),
            Self::Replay {
                source_run_ids,
                wait,
            } => {
                let holdout_root = format!("{root}/holdout-backtests");
                let submitted =
                    c.post(&holdout_root, json!({ "source_run_ids": source_run_ids }))?;
                if !wait {
                    return Ok(submitted);
                }
                let task_list = submitted["tasks"]
                    .as_array()
                    .ok_or("missing tasks array in replay response")?;
                let mut holdout_ids = Vec::with_capacity(task_list.len());
                for item in task_list {
                    let tid = id(item, "id")?;
                    let done = c.poll(&format!("{tasks}/{tid}"), item.clone())?;
                    let rid = done["run_id"]
                        .as_i64()
                        .ok_or("missing backtest run_id on completed holdout replay")?;
                    holdout_ids.push(rid);
                }
                let mut items = Vec::with_capacity(holdout_ids.len());
                for rid in holdout_ids {
                    let pair = c.get(&format!("{holdout_root}/{rid}"))?;
                    items.push(json!({
                        "holdout": pair["holdout"]["summary"],
                        "upstream": pair["upstream"]["summary"],
                        "build_seq": pair["holdout"]["build_seq"],
                    }));
                }
                Ok(json!({
                    "total": items.len(),
                    "items": items,
                }))
            }
            Self::HoldoutList {
                strategy_id,
                q,
                sort,
                order,
                limit,
            } => c.get(&query(
                &format!("{root}/holdout-backtests"),
                json!({
                    "strategy_id": strategy_id,
                    "q": q,
                    "sort": sort,
                    "order": order,
                    "limit": limit,
                }),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn status_filter_dedups_and_rejects_invalid_inputs() {
        assert_eq!(normalize_status_filter(None).unwrap(), None);
        assert_eq!(
            normalize_status_filter(Some("failed,running,failed,queued")).unwrap(),
            Some("failed,running,queued".into())
        );
        for bad in ["", "failed,", ",failed", "unknown", "paused"] {
            assert!(normalize_status_filter(Some(bad)).is_err(), "bad={bad}");
        }
    }

    #[test]
    fn tasks_table_formats_rows_and_empty_state() {
        assert_eq!(tasks_table(&json!([])), "No backtest tasks found.\n");
        let rendered = tasks_table(&json!([{
            "task_id": 12,
            "run_id": null,
            "status": "failed",
            "wait_reason": null,
            "stage": "准备数据",
            "strategy_name": "alpha",
            "name": "probe",
            "error_message": "boom"
        }]));
        assert!(rendered.contains("TASK"), "{rendered}");
        assert!(rendered.contains("12"), "{rendered}");
        assert!(rendered.contains("failed"), "{rendered}");
        assert!(rendered.contains("alpha"), "{rendered}");
        assert!(rendered.contains("boom"), "{rendered}");
    }

    #[test]
    fn logs_and_tasks_cli_argument_validation() {
        assert!(Cli::try_parse_from(["qsuite", "backtest", "logs"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "logs", "5", "--run-id", "7"]).is_err());
        assert!(
            Cli::try_parse_from([
                "qsuite", "backtest", "logs", "5", "--offset", "10", "--limit", "50"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite", "backtest", "logs", "--run-id", "7", "--offset", "0", "--limit", "20"
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["qsuite", "backtest", "tasks", "--limit", "0"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "tasks", "--limit", "201"]).is_err());
        match Cli::try_parse_from(["qsuite", "backtest", "tasks"])
            .unwrap()
            .command
        {
            Command::Backtest(Backtest::Tasks { limit, .. }) => assert_eq!(limit, 50),
            _ => panic!("expected Backtest::Tasks"),
        }
        assert!(Cli::try_parse_from(["qsuite", "backtest", "replay"]).is_err());
        assert!(
            Cli::try_parse_from(["qsuite", "backtest", "replay", "186", "191", "--wait"]).is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "backtest",
                "holdout-list",
                "--sort",
                "sharpe_ratio",
                "--order",
                "desc"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "study",
                "holdout-eval",
                "--role",
                "models",
                "--wait"
            ])
            .is_ok()
        );
    }

    #[test]
    fn holdout_pairs_table_formats_rows_and_empty_state() {
        assert_eq!(
            holdout_pairs_table(&json!({"items": []})),
            "No holdout backtest audits found.\n"
        );
        let rendered = holdout_pairs_table(&json!({
            "items": [{
                "build_seq": 4,
                "upstream": {
                    "id": 186,
                    "name": "top40_base",
                    "strategy_name": "csi300_opt",
                    "metrics": {
                        "annualized_excess_return": 0.192,
                        "sharpe_ratio": 1.84,
                        "max_drawdown": 0.086
                    }
                },
                "holdout": {
                    "id": 214,
                    "name": "top40_base [样本外]",
                    "strategy_name": "csi300_opt",
                    "metrics": {
                        "annualized_excess_return": 0.156,
                        "sharpe_ratio": 1.68,
                        "max_drawdown": 0.079
                    }
                }
            }]
        }));
        assert!(rendered.contains("HOLDOUT"), "{rendered}");
        assert!(rendered.contains("214"), "{rendered}");
        assert!(rendered.contains("186"), "{rendered}");
        assert!(rendered.contains("csi300_opt v4"), "{rendered}");
        assert!(rendered.contains("+15.60%"), "{rendered}");
    }
}
