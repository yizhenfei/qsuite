use crate::*;
mod arena_intake;
mod cne5;
mod cne5_screening;
mod period_gates;
use arena_intake::{ArenaSelection, ImportSnapshot};
#[derive(Subcommand)]
pub enum Factor {
    /// Diagnose style exposure and residual alpha, reusing cached results.
    Cne5(cne5::Submit),
    /// Read a cached diagnosis, optionally including daily observations.
    Cne5Show(cne5::Show),
    /// Preview a page of missing diagnoses or dispatch it with --apply.
    Cne5Backfill(cne5::Backfill),
    Check {
        file: PathBuf,
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        market: Option<String>,
        #[arg(long)]
        arena: Option<String>,
    },
    Create {
        file: PathBuf,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        desc: Option<String>,
        #[arg(long)]
        parent: Vec<String>,
        #[arg(long)]
        market: Option<enums::MarketArg>,
        /// Optional discovery_end_date watermark (YYYY-MM-DD) for manual factor firewalling
        #[arg(long)]
        watermark: Option<String>,
    },
    /// Attach one global factor or import accepted arena factors as study drafts.
    Attach {
        #[arg(
            required_unless_present = "from_arena",
            conflicts_with = "arena_selection"
        )]
        target: Option<String>,
        #[command(flatten)]
        selection: ArenaSelection,
        /// Preview batch additions and skipped factors without attaching them.
        #[arg(long, requires = "from_arena", conflicts_with = "target")]
        dry_run: bool,
    },
    Eval {
        target: String,
        #[arg(long)]
        arena: Option<String>,
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        exec_price: Option<enums::ExecPriceArg>,
        #[arg(long)]
        neutralize: Option<enums::NeutralizeArg>,
        #[arg(long)]
        decay: Option<u32>,
        #[arg(long)]
        truncation: Option<serde_json::Number>,
        #[arg(long)]
        min_list_days: Option<i32>,
        #[arg(long)]
        booksize: Option<serde_json::Number>,
        #[arg(long)]
        ic_horizon: Option<usize>,
        #[arg(long)]
        no_quantiles: bool,
        #[arg(long)]
        position_mode: Option<enums::PositionModeArg>,
        #[arg(long)]
        fee_bps: Option<serde_json::Number>,
        #[arg(long)]
        norm_window: Option<usize>,
        #[arg(long)]
        z_max: Option<serde_json::Number>,
        /// Return immediately with task_id and eval_id instead of waiting for completion
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Explicitly wait for completion (default behavior)
        #[arg(long)]
        wait: bool,
        #[arg(long, conflicts_with = "no_wait")]
        daily_csv: Option<PathBuf>,
        #[arg(long, conflicts_with = "no_wait")]
        ic_csv: Option<PathBuf>,
        #[arg(long, conflicts_with = "no_wait")]
        out: Option<PathBuf>,
    },
    /// Preview missing research summaries or stale fee_bps evaluations in the current segment, or rebuild a bounded page.
    EvalBackfill {
        #[arg(long)]
        segment: i32,
        #[arg(long)]
        kind: Option<enums::FactorKindArg>,
        #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(i64).range(0..))]
        after: i64,
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..=100))]
        limit: u32,
        /// Submit one evaluation at a time and stop at the first failure.
        #[arg(long)]
        apply: bool,
    },
    List {
        #[arg(long)]
        market: Option<enums::MarketArg>,
        #[arg(long)]
        arena: Option<i64>,
        /// Filter mined factors attributed to a specific LLM mining proposal ID (respects RBAC visibility)
        #[arg(long)]
        proposal: Option<i64>,
        /// Filter mined factors attributed to a specific mining job / task ID (respects RBAC visibility)
        #[arg(long)]
        job: Option<i64>,
        #[arg(long)]
        verdict: Option<String>,
        /// Thresholds as JSON or comma-separated key=value pairs (e.g. max_r2_total=0.2,min_abs_pure_ic_ir_5d=1.5).
        #[arg(long)]
        filter: Option<String>,
        /// Return convention for a CNE5 filter or sort (default o2o).
        #[arg(long)]
        cne5_ret_kind: Option<enums::Cne5ReturnKindArg>,
        #[arg(long)]
        order: Option<enums::SortOrderArg>,
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long)]
        kind: Option<enums::FactorKindArg>,
        #[arg(long, value_parser = ["models", "factors"])]
        signal_role: Option<String>,
        #[arg(long)]
        status: Option<enums::FactorStatusArg>,
        #[arg(long)]
        source: Option<enums::FactorSourceArg>,
        /// Exclude factors from one or more sources (repeatable or comma-separated)
        #[arg(long = "exclude-source", value_enum, value_delimiter = ',')]
        exclude_source: Vec<enums::FactorSourceArg>,
        /// Filter factors belonging to any of the given field groups (repeatable or comma-separated)
        #[arg(long = "field-group", value_enum, value_delimiter = ',')]
        field_group: Vec<enums::FieldGroupArg>,
        /// Only include factors with discovery_end_date <= YYYY-MM-DD (excludes NULL watermarks)
        #[arg(long = "max-discovery-end-date")]
        max_discovery_end_date: Option<String>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        sort: Option<enums::FactorSortArg>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    EvalShow {
        eval_id: String,
    },
    EvalCancel {
        eval_id: String,
    },
    Show {
        target: String,
    },
    Status {
        target: String,
        status: String,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        desc: Option<String>,
    },
    ExportScores {
        factor: String,
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long, default_value_t = 200, value_parser = clap::value_parser!(u16).range(1..=500))]
        top_k: u16,
        #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u16).range(0..=500))]
        bottom_k: u16,
        #[arg(long)]
        format: Option<enums::ExportFormatArg>,
        #[arg(long)]
        out: PathBuf,
    },
    /// Compute exact full-segment cross-sectional Spearman rank correlations.
    Corr {
        #[arg(long, value_delimiter = ',', required = true)]
        factors: Vec<i64>,
        #[arg(long)]
        against_set: Option<i64>,
        #[arg(long)]
        segment: Option<i32>,
        /// Return immediately with task_id and corr_id instead of waiting for completion
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Explicitly wait for completion (default behavior)
        #[arg(long)]
        wait: bool,
    },
}
fn input(file: PathBuf) -> Result<String> {
    Ok(if file == Path::new("-") {
        std::io::read_to_string(std::io::stdin())?
    } else {
        fs::read_to_string(file)?
    })
}
fn study_id(c: &Client) -> Result<Option<i64>> {
    let Some(target) = &c.cfg.study else {
        return Ok(None);
    };
    let detail = c.get(&c.cfg.study_path(Some(target))?)?;
    Ok(Some(
        detail["study"]["id"].as_i64().ok_or("missing study id")?,
    ))
}
impl Factor {
    pub fn run(self, c: &Client, raw: bool) -> Result<Value> {
        match self {
            Self::Cne5(args) => args.run(c),
            Self::Cne5Show(args) => args.run(c),
            Self::Cne5Backfill(args) => args.run(c),
            Self::Check {
                file,
                param,
                market,
                arena,
            } => c.post(
                "factors/check",
                compact(json!({
                    "toml": input(file)?,
                    "params": pairs(param)?,
                    "market": market,
                    "mining_arena": arena,
                    "study": c.cfg.study
                })),
            ),
            Self::Create {
                file,
                name,
                desc,
                parent,
                market,
                watermark,
            } => c.post(
                "factors",
                compact(json!({
                    "market": market.map(|m| m.as_str()),
                    "watermark": watermark,
                    "toml": input(file)?,
                    "name": name,
                    "description": desc,
                    "parents": parent,
                    "study": c.cfg.study,
                })),
            ),
            Self::Attach { target, selection, dry_run } => {
                let path = format!("{}/factors", c.cfg.study_path(None)?);
                if let Some(target) = target {
                    c.post(&path, json!({ "factor": target }))
                } else {
                    c.post(&format!("{path}/attach-from-arenas"), selection.body(dry_run))
                }
            }
            Self::Eval {
                target,
                arena,
                segment,
                param,
                exec_price,
                neutralize,
                decay,
                truncation,
                min_list_days,
                booksize,
                ic_horizon,
                no_quantiles,
                position_mode,
                fee_bps,
                norm_window,
                z_max,
                no_wait,
                wait: _,
                daily_csv,
                ic_csv,
                out,
            } => {
                let path = if let Some(arena_target) = &arena {
                    if segment.is_some() {
                        return Err("--arena and --segment are mutually exclusive".into());
                    }
                    format!("mining-arenas/{}/factor-evals", encode(arena_target))
                } else {
                    format!("{}/factor-evals", c.cfg.study_path(None)?)
                };
                let overrides = compact(json!({
                    "exec_price": exec_price.map(|e| e.as_str()),
                    "neutralize": neutralize.map(|n| n.as_str()),
                    "decay": decay,
                    "truncation": truncation,
                    "min_list_days": min_list_days,
                    "booksize": booksize,
                    "ic_horizon": ic_horizon,
                    "quantiles": no_quantiles.then_some(false),
                    "position_mode": position_mode.map(|p| p.as_str()),
                    "fee_bps": fee_bps,
                    "norm_window_bars": norm_window,
                    "z_max": z_max,
                }));
                let body = compact(json!({
                    "factor": target,
                    "segment_seq": segment,
                    "params": pairs(param)?,
                    "overrides": overrides,
                    "include_series": daily_csv.is_some()||ic_csv.is_some(),
                }));
                let job = c.post(&path, body)?;
                if no_wait {
                    return Ok(job);
                }
                let eval_id = id(&job, "eval_id")?;
                let v = if let Some(task_id) = job["task_id"].as_i64() {
                    c.poll_task(task_id, |c, _| c.get(&format!("{path}/{eval_id}")))?
                } else {
                    c.poll(&format!("{path}/{eval_id}"), job)?
                };
                if let Some(report) = v["report"].as_object() {
                    if let Some(path) = daily_csv {
                        csv(path, report, "daily")?
                    }
                    if let Some(path) = ic_csv {
                        csv(path, report, "ic_series")?
                    }
                    if let Some(path) = out {
                        fs::write(path, serde_json::to_vec_pretty(&v)?)?
                    }
                    if raw {
                        return Ok(v);
                    }
                    Ok(json!({
                        "task_id": v["task_id"],
                        "eval_id": v["eval_id"],
                        "factor": target,
                        "factor_id": v["factor_id"],
                        "factor_name": v["factor_name"],
                        "status": v["status"],
                        "eval": v["eval"],
                    }))
                } else if let Some(ts_report) = v["ts_report"].as_object() {
                    if ic_csv.is_some() {
                        return Err(CliError::invalid_argument(
                            "time-series crypto factor evaluation has no cross-sectional ic_series; remove --ic-csv",
                        )
                        .into());
                    }
                    if let Some(path) = daily_csv {
                        ts_daily_csv(path, ts_report)?;
                    }
                    if let Some(path) = out {
                        fs::write(path, serde_json::to_vec_pretty(&v)?)?
                    }
                    if raw {
                        return Ok(v);
                    }
                    Ok(json!({"task_id": v["task_id"], "eval_id": v["eval_id"], "factor":target,"status":v["status"],"ts_report":v["ts_report"]}))
                } else {
                    Err("missing factor evaluation report".into())
                }
            }
            Self::EvalBackfill {segment, kind, after, limit, apply} => {
                let study = study_id(c)?.ok_or("backfill requires a study")?;
                let path = format!("studies/{study}/factor-evals");
                let page = c.get(&query("factors", json!({
                    "study_id":study, "segment_seq":segment, "kind":kind.map(|k| k.as_str()), "sort":"id", "order":"asc",
                    "missing_research_after":after, "limit":limit
                })))?;
                let items = page["items"].as_array().ok_or("missing factor page")?;
                if items.len() > limit as usize { return Err("backfill page exceeds limit".into()); }
                let mut cursor = after;
                let mut selected = Vec::new();
                for item in items {
                    let factor = item["factor"]["id"].as_i64().filter(|id| *id > cursor)
                        .ok_or("invalid backfill cursor")?;
                    let eval = &item["eval"];
                    let target = json!({"eval_id":eval["id"].as_i64().ok_or("missing evaluation id")?,
                        "eval_config_hash":eval["eval_config_hash"].as_str().ok_or("missing evaluation hash")?,
                        "evaluated_at":eval["evaluated_at"].as_str().ok_or("missing evaluation timestamp")?});
                    if apply {
                        let job = c.post(&path, json!({
                            "factor":factor.to_string(), "segment_seq":segment, "backfill":target
                        }))?;
                        let result = c.poll(&format!("{path}/{}",id(&job, "eval_id")?), job)?;
                        if !matches!(result["status"].as_str(), Some("succeeded" | "completed")) {
                            return Err(format!("backfill stopped at factor {factor}").into());
                        }
                    }
                    selected.push(json!({"factor_id":factor,"eval_id":eval["id"]}));
                    cursor = factor;
                }
                Ok(json!({"applied":apply,"missing_before":page["total"],"items":selected,"next_after":cursor}))
            }
            Self::List {
                market,
                arena,
                proposal,
                job,
                verdict,
                filter,
                cne5_ret_kind,
                order,
                segment,
                kind,
                signal_role,
                status,
                source,
                exclude_source,
                field_group,
                max_discovery_end_date,
                q,
                sort,
                limit,
                offset,
            } => {
                if c.cfg.study_explicit && (arena.is_some() || proposal.is_some() || job.is_some())
                {
                    return Err(CliError::invalid_argument(
                        "--study cannot be combined with --arena, --proposal, or --job",
                    )
                    .into());
                }
                if let Some(raw) = max_discovery_end_date.as_deref()
                    && raw.trim().is_empty()
                {
                    return Err(CliError::invalid_argument(
                        "--max-discovery-end-date cannot be empty",
                    )
                    .into());
                }
                let join_dedup = |items: Vec<&'static str>| -> Option<String> {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        if !out.contains(&item) {
                            out.push(item);
                        }
                    }
                    (!out.is_empty()).then(|| out.join(","))
                };
                let exclude_source_param =
                    join_dedup(exclude_source.into_iter().map(|s| s.as_str()).collect());
                let field_group_param =
                    join_dedup(field_group.into_iter().map(|g| g.as_str()).collect());
                let global = market.is_some()
                    || arena.is_some()
                    || verdict.is_some()
                    || proposal.is_some()
                    || job.is_some();
                let filter = cne5_screening::list_filter(
                    filter,
                    sort,
                    cne5_ret_kind,
                    !global && c.cfg.study.is_some(),
                )?;
                let path = query(
                    "factors",
                    json!({
                        "study_id": if global { None } else { study_id(c)? },
                        "market": market.map(|m| m.as_str()),
                        "mining_arena_id": arena,
                        "proposal_id": proposal,
                        "job_id": job,
                        "verdict": verdict,
                        "segment_seq": segment,
                        "filter": filter,
                        "cne5_ret_kind": cne5_ret_kind.map(|k| k.as_str()),
                        "order": order.map(|o| o.as_str()),
                        "kind": kind.map(|k| k.as_str()),
                        "signal_role": signal_role,
                        "status": status.map(|s| s.as_str()),
                        "source": source.map(|s| s.as_str()),
                        "exclude_source": exclude_source_param,
                        "field_group": field_group_param,
                        "max_discovery_end_date": max_discovery_end_date,
                        "q": q,
                        "sort": sort.map(|s| s.as_str()),
                        "limit": limit,
                        "offset": offset,
                    }),
                );
                cne5_screening::with_diagnostics(c, || c.get(&path))
            }
            Self::EvalShow { eval_id } => c.get(&format!(
                "{}/factor-evals/{}",
                c.cfg.study_path(None)?,
                encode(&eval_id)
            )),
            Self::EvalCancel { eval_id } => c.post(
                &format!(
                    "{}/factor-evals/{}/cancel",
                    c.cfg.study_path(None)?,
                    encode(&eval_id)
                ),
                json!({}),
            ),
            Self::Show { target } => c.get(&query(&format!("factors/{}", encode(&target)),json!({"study_id":study_id(c)?}))),
            Self::ExportScores {
                factor,
                segment,
                start,
                end,
                top_k,
                bottom_k,
                format,
                out,
            } => export_scores(
                c,
                factor,
                segment,
                start,
                end,
                top_k,
                bottom_k,
                format.map(|f| f.as_str()),
                &out,
            ),
            Self::Corr {
                factors,
                against_set,
                segment,
                no_wait,
                wait: _,
            } => {
                validate_corr_factor_ids(&factors)?;
                let root = c.cfg.study_path(None)?;
                let path = format!("{root}/factor-corrs");
                let job = c.post(
                    &path,
                    compact(json!({
                        "factor_ids": factors,
                        "segment_seq": segment,
                        "against_set_id": against_set,
                    })),
                )?;
                if no_wait {
                    return Ok(job);
                }
                let corr_id = required(&job, "corr_id")?.to_owned();
                if let Some(task_id) = job["task_id"].as_i64() {
                    c.poll_task(task_id, |c, _| c.get(&format!("{path}/{corr_id}")))
                } else {
                    c.poll(&format!("{path}/{corr_id}"), job)
                }
            }
            Self::Status {
                target,
                status,
                note,
                name,
                desc,
            } => c.put(
                &format!("factors/{}", encode(&target)),
                compact(json!({"study_id":study_id(c)?,"status":status,"status_note":note,"name":name,"description":desc})),
            ),
        }
    }
}
fn cell(s: String) -> String {
    if s.contains([',', '"', '\r', '\n']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s
    }
}
fn csv(path: PathBuf, report: &serde_json::Map<String, Value>, key: &str) -> Result<()> {
    use std::io::Write;
    let rows = report
        .get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| format!("missing {key} series"))?;
    let mut file = std::io::BufWriter::new(fs::File::create(path)?);
    if let Some(row) = rows.first() {
        let cols = row
            .as_object()
            .ok_or("expected series records")?
            .keys()
            .collect::<Vec<_>>();
        writeln!(
            file,
            "{}",
            cols.iter()
                .map(|k| cell(k.to_string()))
                .collect::<Vec<_>>()
                .join(",")
        )?;
        for row in rows {
            writeln!(
                file,
                "{}",
                cols.iter()
                    .map(|k| if row[*k].is_null() {
                        String::new()
                    } else {
                        cell(scalar(&row[*k]))
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            )?;
        }
    }
    file.flush()?;
    Ok(())
}

/// Converts Unix epoch milliseconds to UTC ISO date `YYYY-MM-DD` (Howard Hinnant civil-from-days).
fn format_utc_date_from_ms(ms: i64) -> String {
    let z = ms.div_euclid(86_400_000) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

fn ts_daily_csv(path: PathBuf, ts_report: &serde_json::Map<String, Value>) -> Result<()> {
    use std::io::Write;
    const HEADER: &str = "day_utc_ms,day_utc,avg_position,net_return,gross_return,fee_drag,funding_drag,turnover,equity,benchmark_equity";
    const VALUE_COLS: [&str; 8] = [
        "avg_position",
        "net_return",
        "gross_return",
        "fee_drag",
        "funding_drag",
        "turnover",
        "equity",
        "benchmark_equity",
    ];
    let rows = ts_report
        .get("daily_curve")
        .and_then(Value::as_array)
        .ok_or("missing daily_curve series")?;
    let mut file = std::io::BufWriter::new(fs::File::create(path)?);
    writeln!(file, "{HEADER}")?;
    for row in rows {
        let obj = row.as_object().ok_or("expected daily_curve records")?;
        let day_ms = obj
            .get("day_utc_ms")
            .and_then(Value::as_i64)
            .ok_or("missing day_utc_ms in daily_curve row")?;
        let day_utc = format_utc_date_from_ms(day_ms);
        let mut fields = Vec::with_capacity(2 + VALUE_COLS.len());
        fields.push(day_ms.to_string());
        fields.push(day_utc);
        for col in VALUE_COLS {
            let val = match obj.get(col) {
                None | Some(Value::Null) => String::new(),
                Some(v) => cell(scalar(v)),
            };
            fields.push(val);
        }
        writeln!(file, "{}", fields.join(","))?;
    }
    file.flush()?;
    Ok(())
}

#[derive(Subcommand)]
pub enum Curate {
    Stats {
        #[arg(long, value_enum)]
        market: Option<crate::enums::MarketArg>,
    },
    Run {
        #[arg(long, value_enum)]
        market: Option<crate::enums::MarketArg>,
        #[arg(long)]
        mode: Option<String>,
        #[arg(long)]
        wait: bool,
    },
    Show {
        factor: String,
    },
    Override {
        factor: String,
        #[arg(long)]
        state: String,
    },
}
impl Curate {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::Stats { market } => match market {
                Some(m) => c.get(&format!("curation/stats?market={}", m.as_str())),
                None => c.get("curation/stats"),
            },
            Self::Run { market, mode, wait } => {
                let mut body = json!({"wait": false});
                if let Some(m) = market {
                    body["market"] = json!(m.as_str());
                }
                if let Some(md) = mode {
                    body["mode"] = json!(md);
                }
                let run = c.post("curation/run", body)?;
                if wait {
                    c.poll(&format!("curation/tasks/{}", id(&run, "task_id")?), run)
                } else {
                    Ok(run)
                }
            }
            Self::Show { factor } => c.get(&format!("factors/{}/curation", encode(&factor))),
            Self::Override { factor, state } => {
                let value = if state == "clear" { None } else { Some(state) };
                c.put(
                    &format!("factors/{}/curation-override", encode(&factor)),
                    json!({"override":value}),
                )
            }
        }
    }
}
#[derive(Subcommand)]
pub enum SeedRuns {
    List,
    Show {
        run_id: i64,
    },
    Cancel {
        run_id: i64,
    },
    Retry {
        run_id: i64,
        #[arg(long)]
        wait: bool,
    },
}
#[derive(Subcommand)]
pub enum Study {
    List {
        #[arg(long)]
        market: Option<enums::MarketArg>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        status: Option<enums::StudyStatusArg>,
        #[arg(long)]
        universe: Option<String>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    Show {
        target: Option<String>,
    },
    Create {
        #[arg(long, default_value = "cn_a")]
        market: enums::MarketArg,
        #[arg(long)]
        bar_interval: Option<String>,
        /// One-sided transaction fee in bps (0..=500)
        #[arg(long)]
        fee_bps: Option<serde_json::Number>,
        #[arg(long)]
        name: String,
        #[arg(long)]
        template: String,
        #[arg(long)]
        universe: String,
        #[arg(long)]
        neutralize: Option<enums::NeutralizeArg>,
        #[arg(long, value_name = "START:END", required = true)]
        segment: Vec<String>,
        #[arg(long)]
        benchmark: Option<String>,
        #[arg(long)]
        exec_price: Option<enums::ExecPriceArg>,
        #[arg(long)]
        min_list_days: Option<i32>,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        ignore_discovery_watermark: Option<bool>,
        #[arg(long)]
        holdout_policy: Option<enums::HoldoutPolicyArg>,
        #[arg(long)]
        set_default: bool,
    },
    /// Update study metadata, draft contract fields, or close an active study (`research` role may close active studies via `--status completed|voided`; setting `--status active` returns 403, and advancing studies via `POST /api/studies/{target}/advance` is admin-only)
    Update {
        target: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        universe: Option<String>,
        #[arg(long)]
        benchmark: Option<String>,
        #[arg(long)]
        neutralize: Option<enums::NeutralizeArg>,
        /// One-sided transaction fee in bps (0..=500, draft studies only)
        #[arg(long)]
        fee_bps: Option<serde_json::Number>,
        #[arg(long)]
        exec_price: Option<enums::ExecPriceArg>,
        #[arg(long)]
        min_list_days: Option<i32>,
        #[arg(long)]
        ignore_discovery_watermark: Option<bool>,
        #[arg(long)]
        holdout_policy: Option<enums::HoldoutPolicyArg>,
        /// Target study status (`research` role may only close active studies to `completed` or `voided`; `active` returns 403, and closed studies are irreversibly read-only)
        #[arg(long)]
        status: Option<enums::StudyStatusArg>,
    },
    SingleFactorBenchmark {
        target: Option<String>,
        #[arg(long)]
        segment: Option<i32>,
    },
    HoldoutEval {
        target: Option<String>,
        #[arg(long, value_parser = ["all", "models", "factors"], default_value = "all")]
        role: String,
        #[arg(long)]
        wait: bool,
    },
    Seed {
        target: Option<String>,
        #[arg(long)]
        wait: bool,
    },
    #[command(subcommand)]
    SeedRuns(SeedRuns),
}
impl Study {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::List {
                market,
                q,
                status,
                universe,
                limit,
                offset,
            } => c.get(&query(
                "studies",
                json!({
                    "market": market.map(|m| m.as_str()),
                    "q": q,
                    "status": status.map(|s| s.as_str()),
                    "universe": universe,
                    "limit": limit,
                    "offset": offset,
                }),
            )),
            Self::Show { target } => c.get(&c.cfg.study_path(target.as_deref())?),
            Self::SingleFactorBenchmark { target, segment } => c.get(&query(
                &format!(
                    "{}/single-factor-benchmark",
                    c.cfg.study_path(target.as_deref())?
                ),
                json!({ "segment_seq": segment }),
            )),
            Self::Update {
                target,
                name,
                description,
                universe,
                benchmark,
                neutralize,
                fee_bps,
                exec_price,
                min_list_days,
                ignore_discovery_watermark,
                holdout_policy,
                status,
            } => {
                let body = compact(json!({
                    "name": name,
                    "description": description,
                    "universe": universe,
                    "benchmark": benchmark,
                    "neutralize": neutralize.map(|n| n.as_str()),
                    "fee_bps": fee_bps,
                    "exec_price": exec_price.map(|e| e.as_str()),
                    "min_list_days": min_list_days,
                    "ignore_discovery_watermark": ignore_discovery_watermark,
                    "holdout_policy": holdout_policy.map(|p| p.as_str()),
                    "status": status.map(|s| s.as_str()),
                }));
                if body.as_object().is_none_or(serde_json::Map::is_empty) {
                    return Err(CliError::invalid_argument(
                        "study update requires at least one field flag",
                    )
                    .into());
                }
                c.put(&c.cfg.study_path(target.as_deref())?, body)
            }
            Self::HoldoutEval { target, role, wait } => {
                let root = c.cfg.study_path(target.as_deref())?;
                let body = compact(json!({
                    "signal_role": (role != "all").then_some(role),
                }));
                let submitted = c.post(&format!("{root}/holdout-evals"), body)?;
                if !wait {
                    return Ok(submitted);
                }
                if let Some(tid) = submitted["segment_eval_task_id"].as_i64() {
                    let initial = c.get(&format!("tasks/{tid}"))?;
                    c.poll(&format!("tasks/{tid}"), initial)?;
                }
                if let Some(ids) = submitted["factor_eval_task_ids"].as_array() {
                    for tid in ids.iter().filter_map(Value::as_i64) {
                        let initial = c.get(&format!("tasks/{tid}"))?;
                        c.poll(&format!("tasks/{tid}"), initial)?;
                    }
                }
                Ok(json!({
                    "study_id": submitted["study_id"],
                    "segment_seq": submitted["segment_seq"],
                    "enqueued_count": submitted["enqueued_count"],
                    "segment_eval_task_id": submitted["segment_eval_task_id"],
                    "factor_eval_task_ids": submitted["factor_eval_task_ids"],
                    "status": "completed",
                }))
            }
            Self::SeedRuns(action) => {
                let root = format!("{}/seed-runs", c.cfg.study_path(None)?);
                match action {
                    SeedRuns::List => c.get(&root),
                    SeedRuns::Show { run_id } => c.get(&format!("{root}/{run_id}")),
                    SeedRuns::Cancel { run_id } => {
                        c.post(&format!("{root}/{run_id}/cancel"), json!({}))
                    }
                    SeedRuns::Retry { run_id, wait } => {
                        let retried = c.post(&format!("{root}/{run_id}/retry"), json!({}))?;
                        if wait {
                            let new_id = id(&retried, "id")?;
                            c.poll(&format!("{root}/{new_id}"), retried)
                        } else {
                            Ok(retried)
                        }
                    }
                }
            }
            Self::Seed { target, wait } => {
                let root = c.cfg.study_path(target.as_deref())?;
                let run = c.post(&format!("{root}/seed"), json!({}))?;
                if wait {
                    c.poll(&format!("{root}/seed-runs/{}", id(&run, "id")?), run)
                } else {
                    Ok(run)
                }
            }
            Self::Create {
                market,
                bar_interval,
                fee_bps,
                name,
                template,
                universe,
                neutralize,
                segment,
                benchmark,
                exec_price,
                min_list_days,
                description,
                ignore_discovery_watermark,
                holdout_policy,
                set_default,
            } => {
                let templates = c.get("study-templates")?;
                let t = templates
                    .as_array()
                    .and_then(|a| {
                        a.iter()
                            .find(|v| v["key"] == template || v["name"] == template)
                    })
                    .ok_or("unknown study template")?;
                let template_segments = t["segments"]
                    .as_array()
                    .ok_or("missing template segments")?;
                if segment.len() != template_segments.len() {
                    return Err(CliError::invalid_argument(format!(
                        "expected {} --segment START:END ranges in template order",
                        template_segments.len()
                    ))
                    .into());
                }
                let mut segments = Vec::new();
                for (definition, range) in template_segments.iter().zip(segment) {
                    let (start, end) = range.split_once(':').ok_or_else(|| {
                        CliError::invalid_argument("expected --segment START:END")
                    })?;
                    segments.push(json!({
                        "name": required(definition,"name")?,
                        "start_date": start,
                        "end_date": (!end.is_empty()).then_some(end)
                    }));
                }
                let body = json!({
                    "market": market.as_str(),
                    "bar_interval": bar_interval,
                    "fee_bps": fee_bps,
                    "name": name,
                    "description": description,
                    "set_default": set_default,
                    "universe": universe,
                    "benchmark": benchmark,
                    "neutralize": neutralize.map(|n| n.as_str()),
                    "exec_price": exec_price.map(|e| e.as_str()),
                    "min_list_days": min_list_days,
                    "ignore_discovery_watermark": ignore_discovery_watermark,
                    "holdout_policy": holdout_policy.map(|p| p.as_str()),
                    "segments": segments,
                    "phases": t["phases"]
                });
                c.post("studies", compact(body))
            }
        }
    }
}
/// Manage global mining arenas.
///
/// Permissions: `create` is available to `research` and `admin`; `update` and `archive`
/// (both via `PUT /api/mining-arenas/{target}`) are `admin`-only. Mining arena deletion
/// is not supported (no `DELETE` endpoint or `delete` subcommand).
#[derive(Subcommand)]
pub enum MiningArena {
    List {
        #[arg(long)]
        market: Option<enums::MarketArg>,
        #[arg(long)]
        status: Option<enums::ArenaStatusArg>,
    },
    Show {
        target: String,
    },
    /// Create a new mining arena (research / admin).
    ///
    /// Available to both `research` and `admin` roles (aligned with `study create`).
    /// Modifying or archiving an existing arena (`update` / `archive`, via `PUT /api/mining-arenas/{target}`)
    /// remains `admin`-only; arena deletion is not supported.
    Create {
        #[arg(long)]
        name: String,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        market: Option<enums::MarketArg>,
        #[arg(long)]
        bar_interval: Option<String>,
        #[arg(long)]
        fee_bps: Option<serde_json::Number>,
        #[arg(long)]
        universe: String,
        #[arg(long)]
        benchmark: String,
        #[arg(long)]
        min_list_days: Option<i32>,
        #[arg(long)]
        neutralize: Option<enums::NeutralizeArg>,
        #[arg(long)]
        exec_price: Option<enums::ExecPriceArg>,
        #[arg(long)]
        start_date: String,
        #[arg(long)]
        end_date: String,
        /// Primary RankIC evaluation & admission horizon (`1d` or `5d`; also accepts `1` / `5`; default `1d`).
        #[arg(long)]
        ic_horizon: Option<enums::ArenaIcHorizonArg>,
        #[arg(long)]
        max_turnover: Option<serde_json::Number>,
        #[arg(long)]
        min_margin_bps: Option<serde_json::Number>,
        #[arg(long, allow_hyphen_values = true)]
        min_rank_autocorr: Option<serde_json::Number>,
        /// Minimum primary-horizon RankIC mean floor within (0.0, 1.0] (baseline for this arena, e.g. 0.009).
        #[arg(long)]
        min_rank_ic: Option<serde_json::Number>,
        /// Minimum primary-horizon annualized RankIC IR (> 0.0; = per_period_icir * sqrt(242 / ic_horizon) for cn_a, e.g. 5d per-period 0.22 ≈ 1.531).
        #[arg(long)]
        min_rank_ic_ann_ir: Option<serde_json::Number>,
        #[command(flatten)]
        style: ops::StyleGateArgs,
        #[command(flatten)]
        periods: period_gates::PeriodGateArgs,
    },
    /// Update an existing mining arena, including admission gates or status (admin-only).
    ///
    /// Calls `PUT /api/mining-arenas/{target}` and requires the `admin` role.
    /// Arena deletion is not supported; use `archive` or `--status archived` instead.
    Update {
        target: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        bar_interval: Option<String>,
        #[arg(long)]
        fee_bps: Option<serde_json::Number>,
        #[arg(long)]
        universe: Option<String>,
        #[arg(long)]
        benchmark: Option<String>,
        #[arg(long)]
        min_list_days: Option<i32>,
        #[arg(long)]
        neutralize: Option<enums::NeutralizeArg>,
        #[arg(long)]
        exec_price: Option<enums::ExecPriceArg>,
        #[arg(long)]
        start_date: Option<String>,
        #[arg(long)]
        end_date: Option<String>,
        #[arg(long)]
        status: Option<enums::ArenaStatusArg>,
        /// Primary RankIC evaluation & admission horizon (`1d` or `5d`; also accepts `1` / `5`).
        #[arg(long)]
        ic_horizon: Option<enums::ArenaIcHorizonArg>,
        #[arg(long, conflicts_with = "clear_max_turnover")]
        max_turnover: Option<serde_json::Number>,
        #[arg(long)]
        clear_max_turnover: bool,
        #[arg(long, conflicts_with = "clear_min_margin_bps")]
        min_margin_bps: Option<serde_json::Number>,
        #[arg(long)]
        clear_min_margin_bps: bool,
        #[arg(
            long,
            allow_hyphen_values = true,
            conflicts_with = "clear_min_rank_autocorr"
        )]
        min_rank_autocorr: Option<serde_json::Number>,
        #[arg(long)]
        clear_min_rank_autocorr: bool,
        /// Minimum primary-horizon RankIC mean floor within (0.0, 1.0].
        #[arg(long, conflicts_with = "clear_min_rank_ic")]
        min_rank_ic: Option<serde_json::Number>,
        #[arg(long)]
        clear_min_rank_ic: bool,
        /// Minimum primary-horizon annualized RankIC IR (> 0.0; = per_period_icir * sqrt(242 / ic_horizon) for cn_a, e.g. 5d per-period 0.22 ≈ 1.531).
        #[arg(long, conflicts_with = "clear_min_rank_ic_ann_ir")]
        min_rank_ic_ann_ir: Option<serde_json::Number>,
        #[command(flatten)]
        style: ops::StyleGateArgs,
        #[command(flatten)]
        periods: period_gates::PeriodGateArgs,
        #[arg(long)]
        clear_min_rank_ic_ann_ir: bool,
        #[arg(long, conflicts_with = "min_corr_vol")]
        clear_min_corr_vol: bool,
        #[arg(long, conflicts_with = "min_corr_size")]
        clear_min_corr_size: bool,
        #[arg(long, conflicts_with = "max_corr_vol")]
        clear_max_corr_vol: bool,
        #[arg(long, conflicts_with = "max_abs_corr_vol")]
        clear_max_abs_corr_vol: bool,
        #[arg(long, conflicts_with = "max_corr_size")]
        clear_max_corr_size: bool,
        #[arg(long, conflicts_with = "max_abs_corr_size")]
        clear_max_abs_corr_size: bool,
    },
    /// Archive an existing mining arena (admin-only).
    ///
    /// Calls `PUT /api/mining-arenas/{target}` with `{"status": "archived"}` and requires the `admin` role.
    /// Arena deletion is not supported.
    Archive {
        target: String,
    },
    Factors {
        target: String,
        #[arg(long)]
        kind: Option<enums::FactorKindArg>,
        #[arg(long)]
        status: Option<enums::ArenaFactorStatusArg>,
        #[arg(long)]
        origin: Option<enums::ArenaFactorOriginArg>,
        /// Filter arena factors attributed to a specific LLM mining proposal ID (respects RBAC visibility)
        #[arg(long)]
        proposal: Option<i64>,
        /// Filter arena factors attributed to a specific mining job / task ID (respects RBAC visibility)
        #[arg(long)]
        job: Option<i64>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        sort: Option<enums::ArenaFactorSortArg>,
        #[arg(long)]
        order: Option<enums::SortOrderArg>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    Rejections {
        target: String,
        #[arg(long)]
        origin: Option<enums::ArenaRejectionOriginArg>,
        #[arg(long)]
        reason: Option<String>,
        /// Filter arena rejections attributed to a specific LLM mining proposal ID (respects RBAC visibility)
        #[arg(long)]
        proposal: Option<i64>,
        /// Filter arena rejections attributed to a specific mining job / task ID (respects RBAC visibility)
        #[arg(long)]
        job: Option<i64>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    /// Batch-evaluate and admit existing global factors into a mining arena.
    Import {
        target: String,
        #[arg(long = "source-arena")]
        source_arena: Vec<String>,
        #[arg(long = "source-study")]
        source_study: Option<String>,
        #[arg(long = "factors", value_delimiter = ',')]
        factors: Option<Vec<i64>>,
        #[arg(long = "kinds", value_delimiter = ',')]
        kinds: Option<Vec<enums::FactorKindArg>>,
        #[arg(long = "exclude-sources", value_delimiter = ',')]
        exclude_sources: Option<Vec<enums::FactorSourceArg>>,
        #[arg(long = "exclude-groups", value_delimiter = ',')]
        exclude_groups: Option<Vec<String>>,
        #[arg(long = "max-discovery-end-date")]
        max_discovery_end_date: Option<String>,
        #[arg(long = "max-abs-rank-corr")]
        max_abs_rank_corr: Option<serde_json::Number>,
        #[arg(long = "recheck-rejected")]
        recheck_rejected: bool,
        #[arg(long = "record-rejections", conflicts_with = "no_record_rejections")]
        record_rejections: bool,
        #[arg(long = "no-record-rejections")]
        no_record_rejections: bool,
        #[arg(long = "dry-run")]
        dry_run: bool,
        #[arg(long, conflicts_with = "no_wait")]
        wait: bool,
        #[arg(long = "no-wait")]
        no_wait: bool,
    },
    /// List batch import runs for a mining arena.
    Imports {
        target: String,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    /// Show a batch import run and paginated per-factor items.
    ImportShow {
        target: String,
        run_id: i64,
        #[arg(long)]
        outcome: Option<enums::ArenaImportOutcomeArg>,
        #[arg(long = "items-limit", value_parser = clap::value_parser!(u32).range(1..=200))]
        items_limit: Option<u32>,
        #[arg(long = "items-offset")]
        items_offset: Option<usize>,
    },
    /// Cancel an active batch import run for a mining arena.
    ImportCancel {
        target: String,
        run_id: i64,
    },
}
impl MiningArena {
    pub fn run(self, c: &Client) -> Result<Value> {
        match self {
            Self::List { market, status } => c.get(&query(
                "mining-arenas",
                json!({
                    "market": market.map(|m| m.as_str()),
                    "status": status.map(|s| s.as_str()),
                }),
            )),
            Self::Show { target } => c.get(&format!("mining-arenas/{}", encode(&target))),
            Self::Create {
                name,
                description,
                market,
                bar_interval,
                fee_bps,
                universe,
                benchmark,
                min_list_days,
                neutralize,
                exec_price,
                start_date,
                end_date,
                ic_horizon,
                max_turnover,
                min_margin_bps,
                min_rank_autocorr,
                min_rank_ic,
                min_rank_ic_ann_ir,
                style,
                periods,
            } => c.post(
                "mining-arenas",
                periods.apply(
                    style.apply(compact(json!({
                        "name": name,
                        "description": description,
                        "market": market.map(|m| m.as_str()),
                        "bar_interval": bar_interval,
                        "fee_bps": fee_bps,
                        "universe": universe,
                        "benchmark": benchmark,
                        "min_list_days": min_list_days,
                        "neutralize": neutralize.map(|n| n.as_str()),
                        "exec_price": exec_price.map(|e| e.as_str()),
                        "start_date": start_date,
                        "end_date": end_date,
                        "ic_horizon": ic_horizon.map(enums::ArenaIcHorizonArg::as_days),
                        "max_two_sided_turnover": max_turnover,
                        "min_margin_bps": min_margin_bps,
                        "min_rank_autocorr_1d": min_rank_autocorr,
                        "min_rank_ic": min_rank_ic,
                        "min_rank_ic_ann_ir": min_rank_ic_ann_ir,
                    }))),
                    true,
                ),
            ),
            Self::Update {
                target,
                name,
                description,
                bar_interval,
                fee_bps,
                universe,
                benchmark,
                min_list_days,
                neutralize,
                exec_price,
                start_date,
                end_date,
                status,
                ic_horizon,
                max_turnover,
                clear_max_turnover,
                min_margin_bps,
                clear_min_margin_bps,
                min_rank_autocorr,
                clear_min_rank_autocorr,
                min_rank_ic,
                clear_min_rank_ic,
                min_rank_ic_ann_ir,
                style,
                periods,
                clear_min_rank_ic_ann_ir,
                clear_min_corr_vol,
                clear_min_corr_size,
                clear_max_corr_vol,
                clear_max_abs_corr_vol,
                clear_max_corr_size,
                clear_max_abs_corr_size,
            } => {
                let mut body = compact(json!({
                    "name": name,
                    "description": description,
                    "bar_interval": bar_interval,
                    "fee_bps": fee_bps,
                    "universe": universe,
                    "benchmark": benchmark,
                    "min_list_days": min_list_days,
                    "neutralize": neutralize.map(|n| n.as_str()),
                    "exec_price": exec_price.map(|e| e.as_str()),
                    "start_date": start_date,
                    "end_date": end_date,
                    "status": status.map(|s| s.as_str()),
                    "ic_horizon": ic_horizon.map(enums::ArenaIcHorizonArg::as_days),
                    "max_two_sided_turnover": max_turnover,
                    "min_margin_bps": min_margin_bps,
                    "min_rank_autocorr_1d": min_rank_autocorr,
                    "min_rank_ic": min_rank_ic,
                    "min_rank_ic_ann_ir": min_rank_ic_ann_ir,
                }));
                if let Some(obj) = body.as_object_mut() {
                    for (name, clear) in [
                        ("min_corr_vol", clear_min_corr_vol),
                        ("min_corr_size", clear_min_corr_size),
                        ("max_corr_vol", clear_max_corr_vol),
                        ("max_abs_corr_vol", clear_max_abs_corr_vol),
                        ("max_corr_size", clear_max_corr_size),
                        ("max_abs_corr_size", clear_max_abs_corr_size),
                    ] {
                        if clear {
                            obj.insert(name.into(), Value::Null);
                        }
                    }
                    if clear_max_turnover {
                        obj.insert("max_two_sided_turnover".into(), Value::Null);
                    }
                    if clear_min_margin_bps {
                        obj.insert("min_margin_bps".into(), Value::Null);
                    }
                    if clear_min_rank_autocorr {
                        obj.insert("min_rank_autocorr_1d".into(), Value::Null);
                    }
                    if clear_min_rank_ic {
                        obj.insert("min_rank_ic".into(), Value::Null);
                    }
                    if clear_min_rank_ic_ann_ir {
                        obj.insert("min_rank_ic_ann_ir".into(), Value::Null);
                    }
                }
                c.put(
                    &format!("mining-arenas/{}", encode(&target)),
                    periods.apply(style.apply(body), false),
                )
            }
            Self::Archive { target } => c.put(
                &format!("mining-arenas/{}", encode(&target)),
                json!({ "status": "archived" }),
            ),
            Self::Factors {
                target,
                kind,
                status,
                origin,
                proposal,
                job,
                q,
                sort,
                order,
                limit,
                offset,
            } => c.get(&query(
                &format!("mining-arenas/{}/factors", encode(&target)),
                json!({
                    "kind": kind.map(|k| k.as_str()),
                    "status": status.map(|s| s.as_str()),
                    "origin": origin.map(|o| o.as_str()),
                    "proposal_id": proposal,
                    "job_id": job,
                    "q": q,
                    "sort": sort.map(|s| s.as_str()),
                    "order": order.map(|o| o.as_str()),
                    "limit": limit,
                    "offset": offset,
                }),
            )),
            Self::Rejections {
                target,
                origin,
                reason,
                proposal,
                job,
                limit,
                offset,
            } => c.get(&query(
                &format!("mining-arenas/{}/rejections", encode(&target)),
                json!({
                    "origin": origin.map(|o| o.as_str()),
                    "reason": reason,
                    "proposal_id": proposal,
                    "job_id": job,
                    "limit": limit,
                    "offset": offset,
                }),
            )),
            Self::Import {
                target,
                source_arena,
                source_study,
                factors,
                kinds,
                exclude_sources,
                exclude_groups,
                max_discovery_end_date,
                max_abs_rank_corr,
                recheck_rejected,
                record_rejections,
                no_record_rejections,
                dry_run,
                wait: _,
                no_wait,
            } => {
                let record = if no_record_rejections {
                    Some(false)
                } else if record_rejections {
                    Some(true)
                } else {
                    None
                };
                let body = compact(json!({
                    "source_arena_ids": (!source_arena.is_empty()).then_some(source_arena),
                    "source_study_id": source_study,
                    "factor_ids": factors,
                    "kinds": kinds.map(|ks| ks.into_iter().map(|k| k.as_str()).collect::<Vec<_>>()),
                    "exclude_sources": exclude_sources.map(|xs| xs.into_iter().map(|s| s.as_str()).collect::<Vec<_>>()),
                    "exclude_field_groups": exclude_groups,
                    "max_discovery_end_date": max_discovery_end_date,
                    "max_abs_rank_corr": max_abs_rank_corr,
                    "recheck_rejected": recheck_rejected.then_some(true),
                    "record_rejections": record,
                    "dry_run": dry_run,
                }));
                let path = format!("mining-arenas/{}/imports", encode(&target));
                let created = c.post(&path, body)?;
                if dry_run || no_wait {
                    return Ok(created);
                }
                let run_id = created["run_id"]
                    .as_i64()
                    .or_else(|| created["task_id"].as_i64())
                    .ok_or("missing run_id in import response")?;
                let detail_path = format!("{path}/{run_id}");
                if matches!(created["status"].as_str(), Some("queued" | "running")) {
                    c.poll_task(run_id, |cli, _| cli.get(&detail_path))
                } else {
                    Ok(created)
                }
            }
            Self::Imports {
                target,
                limit,
                offset,
            } => c.get(&query(
                &format!("mining-arenas/{}/imports", encode(&target)),
                json!({ "limit": limit, "offset": offset }),
            )),
            Self::ImportShow {
                target,
                run_id,
                outcome,
                items_limit,
                items_offset,
            } => c.get(&query(
                &format!("mining-arenas/{}/imports/{run_id}", encode(&target)),
                json!({
                    "outcome": outcome.map(|o| o.as_str()),
                    "items_limit": items_limit,
                    "items_offset": items_offset,
                }),
            )),
            Self::ImportCancel { target, run_id } => c.post(
                &format!("mining-arenas/{}/imports/{run_id}/cancel", encode(&target)),
                json!({}),
            ),
        }
    }
}
#[derive(Subcommand)]
pub enum FactorSet {
    /// Import a fixed snapshot of accepted arena expressions, or replace one after preview.
    Import(ImportSnapshot),
    List {
        #[arg(long)]
        tag: Vec<String>,
        #[arg(long)]
        include_archived: bool,
    },
    Show {
        set_id: i64,
    },
    Wait {
        set_id: i64,
    },
    Cancel {
        set_id: i64,
    },
    Retry {
        set_id: i64,
        #[arg(long)]
        wait: bool,
    },
    Update {
        set_id: i64,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        description: Option<String>,
    },
    Tag {
        set_id: i64,
        #[arg(long)]
        add: Vec<String>,
        #[arg(long)]
        remove: Vec<String>,
        #[arg(long)]
        note: Option<String>,
    },
    Archive {
        set_id: i64,
    },
    Unarchive {
        set_id: i64,
    },
    Create {
        #[arg(long)]
        name: String,
        /// Save a fixed list of factor IDs (comma-separated). Choose exactly one of --factors and --spec.
        #[arg(long, value_delimiter = ',', conflicts_with = "spec")]
        factors: Vec<i64>,
        /// Filter spec JSON or @path.json (@- for stdin). For an all-stock study, set scope_universe to an index code with rolling, eval_start or eval_end.
        /// When study.fee_bps > 0, omit round_trip_cost_bps (defaults to 0.0 to avoid double-counting fees). Passing 35.0 explicitly adds extra post-hoc cost on top of net returns.
        #[arg(long, conflicts_with = "factors")]
        spec: Option<String>,
        /// Exclude all members of existing factor sets (comma-separated IDs). Requires --spec.
        #[arg(long, value_delimiter = ',')]
        exclude_set: Vec<i64>,
        /// Return after any required CNE5 diagnostics, without waiting for the build.
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Explicitly wait for completion (default behavior)
        #[arg(long)]
        wait: bool,
        #[arg(long, conflicts_with = "note")]
        description: Option<String>,
        #[arg(long, conflicts_with = "description")]
        note: Option<String>,
        #[arg(long)]
        tag: Vec<String>,
    },
    Preview {
        /// Filter JSON or @path.json (@- for stdin). When study.fee_bps > 0, omit round_trip_cost_bps (defaults to 0.0 to avoid double-counting fees); passing 35.0 explicitly adds extra post-hoc cost on top of net returns.
        #[arg(long, visible_alias = "spec", default_value = "{}")]
        filter: String,
    },
}
impl FactorSet {
    pub fn run(self, c: &Client) -> Result<Value> {
        let path = format!("{}/factor-sets", c.cfg.study_path(None)?);
        match self {
            Self::Import(input) => input.run(c, &path),
            Self::List {
                tag,
                include_archived,
            } => {
                let tag_param = (!tag.is_empty()).then(|| tag.join(","));
                c.get(&query(
                    &path,
                    json!({
                        "tag": tag_param,
                        "include_archived": include_archived.then_some(true),
                    }),
                ))
            }
            Self::Show { set_id } => c.get(&format!("{path}/{set_id}")),
            Self::Wait { set_id } => {
                let current = c.get(&format!("{path}/{set_id}"))?;
                if current["status"].as_str() == Some("ready") {
                    return Ok(current);
                }
                if let Some(tid) = current["build_task_id"]
                    .as_i64()
                    .or_else(|| current["task_id"].as_i64())
                {
                    c.poll_task(tid, |c, _| c.get(&format!("{path}/{set_id}")))
                } else {
                    c.poll(&format!("{path}/{set_id}"), current)
                }
            }
            Self::Cancel { set_id } => c.post(&format!("{path}/{set_id}/cancel"), json!({})),
            Self::Retry { set_id, wait } => {
                let retried = c.post(&format!("{path}/{set_id}/retry"), json!({}))?;
                if wait && retried["status"].as_str() != Some("ready") {
                    if let Some(tid) = retried["build_task_id"]
                        .as_i64()
                        .or_else(|| retried["task_id"].as_i64())
                    {
                        c.poll_task(tid, |c, _| c.get(&format!("{path}/{set_id}")))
                    } else {
                        c.poll(&format!("{path}/{set_id}"), retried)
                    }
                } else {
                    Ok(retried)
                }
            }
            Self::Update {
                set_id,
                name,
                description,
            } => {
                let body = compact(json!({ "name": name, "description": description }));
                if body.as_object().is_none_or(serde_json::Map::is_empty) {
                    return Err(CliError::invalid_argument(
                        "factor-set update requires --name or --description",
                    )
                    .into());
                }
                c.put(&format!("{path}/{set_id}"), body)
            }
            Self::Tag {
                set_id,
                add,
                remove,
                note,
            } => {
                if add.is_empty() && remove.is_empty() && note.is_none() {
                    return Err(CliError::invalid_argument(
                        "factor-set tag requires --add, --remove, or --note",
                    )
                    .into());
                }
                c.patch(
                    &format!("{path}/{set_id}/meta"),
                    compact(json!({
                        "add_tags": add,
                        "remove_tags": remove,
                        "note": note,
                    })),
                )
            }
            Self::Archive { set_id } => c.patch(
                &format!("{path}/{set_id}/meta"),
                json!({ "archived": true }),
            ),
            Self::Unarchive { set_id } => c.patch(
                &format!("{path}/{set_id}/meta"),
                json!({ "archived": false }),
            ),
            Self::Preview { filter } => {
                let parsed = cne5_screening::set_spec(&filter)?;
                cne5_screening::with_diagnostics(c, || {
                    c.post(&format!("{path}/preview"), parsed.clone())
                })
            }
            Self::Create {
                name,
                factors,
                spec,
                exclude_set,
                no_wait,
                wait: _,
                description,
                note,
                tag,
            } => {
                let desc = description.or(note).unwrap_or_default();
                let body = match (factors.is_empty(), spec) {
                    (false, None) => {
                        if !exclude_set.is_empty() {
                            return Err(CliError::invalid_argument(
                                "--exclude-set requires --spec mode",
                            )
                            .into());
                        }
                        json!({
                            "name": name,
                            "factor_ids": factors,
                            "description": desc,
                            "tags": tag,
                        })
                    }
                    (true, Some(raw_spec)) => {
                        let mut spec = cne5_screening::set_spec(&raw_spec)?;
                        let obj = spec.as_object_mut().ok_or("--spec must be a JSON object")?;
                        if let Some(flag) = obj.get("exact_orthogonal")
                            && flag.as_bool() != Some(true)
                        {
                            return Err("spec.exact_orthogonal must be true".into());
                        }
                        obj.insert("exact_orthogonal".into(), json!(true));
                        if !exclude_set.is_empty() {
                            let mut merged: Vec<i64> = obj
                                .get("exclude_set_ids")
                                .and_then(Value::as_array)
                                .into_iter()
                                .flatten()
                                .filter_map(Value::as_i64)
                                .collect();
                            for sid in exclude_set {
                                if sid <= 0 {
                                    return Err(CliError::invalid_argument(
                                        "--exclude-set must contain positive integers",
                                    )
                                    .into());
                                }
                                if !merged.contains(&sid) {
                                    merged.push(sid);
                                }
                            }
                            obj.insert("exclude_set_ids".into(), json!(merged));
                        }
                        json!({
                            "name": name,
                            "source_kind": "derived",
                            "description": desc,
                            "tags": tag,
                            "spec": spec,
                        })
                    }
                    (true, None) => {
                        return Err("one of --factors or --spec is required".into());
                    }
                    (false, Some(_)) => {
                        return Err("--factors and --spec are mutually exclusive".into());
                    }
                };
                let created = cne5_screening::with_diagnostics(c, || c.post(&path, body.clone()))?;
                if !no_wait && matches!(created["status"].as_str(), Some("queued" | "running")) {
                    let set_id = id(&created, "id")?;
                    let polled = if let Some(tid) = created["build_task_id"]
                        .as_i64()
                        .or_else(|| created["task_id"].as_i64())
                    {
                        c.poll_task(tid, |c, _| c.get(&format!("{path}/{set_id}")))
                    } else {
                        c.poll(&format!("{path}/{set_id}"), created)
                    };
                    polled.map_err(|e| {
                        format!("factor set #{set_id} wait ended ({e}); task remains on server, inspect with `qsuite factor-set show {set_id}`").into()
                    })
                } else {
                    Ok(created)
                }
            }
        }
    }
}
#[derive(Subcommand)]
pub enum Combine {
    List {
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        status: Option<enums::CombineStatusArg>,
        #[arg(long)]
        tag: Vec<String>,
        #[arg(long)]
        include_archived: bool,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    Show {
        run_id: i64,
    },
    Wait {
        run_id: i64,
    },
    Cancel {
        run_id: i64,
    },
    Tag {
        run_id: i64,
        #[arg(long)]
        add: Vec<String>,
        #[arg(long)]
        remove: Vec<String>,
        #[arg(long)]
        note: Option<String>,
    },
    Archive {
        run_id: i64,
    },
    Unarchive {
        run_id: i64,
    },
    Run {
        /// Study factor set ID (required for all modes except fixed_weights)
        #[arg(long, conflicts_with = "factors")]
        factor_set: Option<i64>,
        /// Comma-separated study factor/model IDs for fixed_weights multi-leg meta-combine (expr/lgbm/linear/gru)
        #[arg(long, value_delimiter = ',', conflicts_with = "factor_set")]
        factors: Vec<i64>,
        /// Comma-separated positive weights aligned 1:1 with --factors (auto-normalized to sum to 1)
        #[arg(long, value_delimiter = ',', requires = "factors")]
        weights: Vec<f64>,
        /// Cross-sectional leg preprocessing for fixed_weights: cs_zscore (default) or cs_rank
        #[arg(long, value_parser = ["cs_zscore", "cs_rank"])]
        preprocess: Option<String>,
        /// Missing leg handling for fixed_weights: zero_fill (default) or renormalize
        #[arg(long, value_parser = ["zero_fill", "renormalize"])]
        missing_policy: Option<String>,
        /// Target result factor name (overrides auto-naming)
        #[arg(long, value_name = "TARGET_NAME")]
        name: Option<String>,
        /// Shortcut for model family: lgbm, ridge, elastic_net, huber, equal_rank, winsor_zscore, ic_ir_linear, fixed_weights
        #[arg(
            long,
            value_parser = [
                "lgbm",
                "ridge",
                "elastic_net",
                "huber",
                "equal_rank",
                "winsor_zscore",
                "ic_ir_linear",
                "fixed_weights"
            ]
        )]
        model_type: Option<String>,
        /// Return immediately with task_id instead of waiting for completion
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Explicitly wait for completion (default behavior)
        #[arg(long)]
        tag: Vec<String>,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        wait: bool,
        /// Validate overrides and print resolved_config without starting training
        #[arg(long)]
        dry_run: bool,
        /// Partial override JSON or @path.json (@- for stdin). scope_universe inherits the selected factor set. Use predict_scope=all to extend subpool predictions to the parent study.
        #[arg(long, default_value = "{}", conflicts_with = "overrides_file")]
        overrides: String,
        /// Read partial override JSON from file
        #[arg(long, conflicts_with = "overrides")]
        overrides_file: Option<PathBuf>,
    },
}
impl Combine {
    pub fn run(self, c: &Client) -> Result<Value> {
        let path = format!("{}/combine-runs", c.cfg.study_path(None)?);
        match self {
            Self::List {
                q,
                status,
                tag,
                include_archived,
                limit,
                offset,
            } => {
                let tag_param = (!tag.is_empty()).then(|| tag.join(","));
                c.get(&query(
                    &path,
                    json!({
                        "q": q,
                        "status": status.map(|s| s.as_str()),
                        "tag": tag_param,
                        "include_archived": include_archived.then_some(true),
                        "limit": limit,
                        "offset": offset,
                    }),
                ))
            }
            Self::Show { run_id } => c.get(&format!("{path}/{run_id}")),
            Self::Wait { run_id } => c.poll_task(run_id, |c, _| c.get(&format!("{path}/{run_id}"))),
            Self::Cancel { run_id } => c.post(&format!("{path}/{run_id}/cancel"), json!({})),
            Self::Tag {
                run_id,
                add,
                remove,
                note,
            } => {
                if add.is_empty() && remove.is_empty() && note.is_none() {
                    return Err(CliError::invalid_argument(
                        "combine tag requires --add, --remove, or --note",
                    )
                    .into());
                }
                c.patch(
                    &format!("{path}/{run_id}/meta"),
                    compact(json!({
                        "add_tags": add,
                        "remove_tags": remove,
                        "note": note,
                    })),
                )
            }
            Self::Archive { run_id } => c.patch(
                &format!("{path}/{run_id}/meta"),
                json!({ "archived": true }),
            ),
            Self::Unarchive { run_id } => c.patch(
                &format!("{path}/{run_id}/meta"),
                json!({ "archived": false }),
            ),
            Self::Run {
                factor_set,
                factors,
                weights,
                preprocess,
                missing_policy,
                name,
                model_type,
                no_wait,
                tag,
                note,
                wait: _,
                dry_run,
                overrides,
                overrides_file,
            } => {
                let mut parsed = if let Some(file) = overrides_file {
                    load_json_file(&file)?
                } else {
                    parse_json_arg(&overrides)?
                };
                {
                    let fields = parsed.as_object_mut().ok_or_else(|| {
                        CliError::invalid_argument("--overrides must contain a JSON object")
                    })?;
                    if let Some(name) = name {
                        let trimmed = name.trim();
                        if trimmed.is_empty() {
                            return Err(CliError::invalid_argument("--name cannot be empty").into());
                        }
                        if fields.get("target_name").is_some_and(|v| !v.is_null()) {
                            return Err(CliError::invalid_argument(
                                "cannot specify both --name and overrides.target_name",
                            )
                            .into());
                        }
                        fields.insert("target_name".into(), json!(trimmed));
                    }
                    if !tag.is_empty() {
                        fields.insert("tags".into(), json!(tag));
                    }
                    if let Some(note) = note {
                        if fields.contains_key("description") {
                            return Err(
                                "cannot specify both --note and overrides.description".into()
                            );
                        }
                        fields.insert("description".into(), json!(note));
                    }
                }
                let effective_model_type = if !factors.is_empty() {
                    if let Some(mt) = model_type.as_deref()
                        && mt != "fixed_weights"
                    {
                        return Err(CliError::invalid_argument(format!(
                            "--factors is only valid with --model-type fixed_weights (got {mt})"
                        ))
                        .into());
                    }
                    Some("fixed_weights")
                } else {
                    model_type.as_deref()
                };
                let mut body = normalize_combine_payload(&mut parsed, factor_set)?;
                validate_override_weights_unique_ids(&body)?;
                let is_fw_override = body
                    .pointer("/combine_config/linear/method")
                    .and_then(Value::as_str)
                    == Some("fixed_weights");
                let is_fixed_weights =
                    effective_model_type == Some("fixed_weights") || is_fw_override;
                if is_fixed_weights {
                    if factor_set.is_some() {
                        return Err(CliError::invalid_argument(
                            "--factor-set cannot be used with fixed_weights; pass --factors and --weights",
                        )
                        .into());
                    }
                    if !factors.is_empty() {
                        if factors.len() < 2 {
                            return Err(CliError::invalid_argument(
                                "--factors requires at least 2 factor IDs",
                            )
                            .into());
                        }
                        if weights.len() != factors.len() {
                            return Err(CliError::invalid_argument(format!(
                                "--weights length ({}) must equal --factors length ({})",
                                weights.len(),
                                factors.len()
                            ))
                            .into());
                        }
                        let mut seen = std::collections::HashSet::with_capacity(factors.len());
                        let mut weight_map = serde_json::Map::new();
                        for (&fid, &w) in factors.iter().zip(&weights) {
                            if fid <= 0 {
                                return Err(CliError::invalid_argument(
                                    "--factors must contain only positive factor IDs",
                                )
                                .into());
                            }
                            if !seen.insert(fid) {
                                return Err(CliError::invalid_argument(format!(
                                    "duplicate factor id {fid} in --factors"
                                ))
                                .into());
                            }
                            if !(w.is_finite() && w > 0.0) {
                                return Err(CliError::invalid_argument(format!(
                                    "weight for factor #{fid} must be finite and positive"
                                ))
                                .into());
                            }
                            let num = serde_json::Number::from_f64(w).ok_or_else(|| {
                                CliError::invalid_argument(format!(
                                    "weight for factor #{fid} is not a valid JSON number"
                                ))
                            })?;
                            weight_map.insert(fid.to_string(), Value::Number(num));
                        }
                        let body_obj = body.as_object_mut().expect("body is object");
                        if body_obj
                            .get("input_factor_ids")
                            .is_some_and(|v| !v.is_null())
                        {
                            return Err(CliError::invalid_argument(
                                "cannot specify both --factors and overrides.input_factor_ids",
                            )
                            .into());
                        }
                        body_obj.insert("input_factor_ids".into(), json!(factors));
                        let settings = body_obj
                            .get_mut("combine_config")
                            .and_then(Value::as_object_mut)
                            .expect("combine_config is object");
                        let lin_val = settings.entry("linear").or_insert_with(|| json!({}));
                        if lin_val.is_null() {
                            *lin_val = json!({});
                        }
                        let lin_obj = lin_val
                            .as_object_mut()
                            .ok_or("combine_config.linear must be an object")?;
                        if lin_obj.get("weights").is_some_and(|v| !v.is_null()) {
                            return Err(CliError::invalid_argument(
                                "cannot specify both --weights and overrides.linear.weights",
                            )
                            .into());
                        }
                        lin_obj.insert("weights".into(), Value::Object(weight_map));
                    }
                } else if factor_set.is_none()
                    && body.get("factor_set_id").is_none_or(Value::is_null)
                {
                    return Err(CliError::invalid_argument(
                        "--factor-set is required unless using --model-type fixed_weights / --factors",
                    )
                    .into());
                }
                if let Some(settings) = body
                    .get_mut("combine_config")
                    .and_then(Value::as_object_mut)
                {
                    apply_combine_model_type(settings, effective_model_type)?;
                    if let Some(pp) = preprocess {
                        if settings.get("preprocess").is_some_and(|v| !v.is_null()) {
                            return Err(CliError::invalid_argument(
                                "cannot specify both --preprocess and overrides.preprocess",
                            )
                            .into());
                        }
                        settings.insert("preprocess".into(), json!(pp));
                    }
                    if let Some(mp) = missing_policy {
                        if !is_fixed_weights {
                            return Err(CliError::invalid_argument(
                                "--missing-policy is only valid with --model-type fixed_weights",
                            )
                            .into());
                        }
                        let lin = settings
                            .entry("linear")
                            .or_insert_with(|| json!({}))
                            .as_object_mut()
                            .ok_or("combine_config.linear must be an object")?;
                        if lin.get("missing_policy").is_some_and(|v| !v.is_null()) {
                            return Err(CliError::invalid_argument(
                                "cannot specify both --missing-policy and overrides.linear.missing_policy",
                            )
                            .into());
                        }
                        lin.insert("missing_policy".into(), json!(mp));
                    }
                }
                if dry_run {
                    return c.post(&format!("{path}/dry-run"), body);
                }
                let run = c.post(&path, body)?;
                if no_wait {
                    return Ok(run);
                }
                let task_id = run["task_id"]
                    .as_i64()
                    .or_else(|| run["id"].as_i64())
                    .ok_or("missing task_id in combine run response")?;
                c.poll_task(task_id, |c, _| c.get(&format!("{path}/{task_id}")))
            }
        }
    }
}

fn apply_combine_model_type(
    settings: &mut serde_json::Map<String, Value>,
    model_type: Option<&str>,
) -> Result<()> {
    let Some(kind) = model_type else {
        return Ok(());
    };
    if kind == "lgbm" {
        if settings.get("linear").is_some_and(|v| !v.is_null()) {
            return Err("--model-type lgbm conflicts with combine_config.linear".into());
        }
        return Ok(());
    }
    let linear_val = settings.entry("linear").or_insert_with(|| json!({}));
    if linear_val.is_null() {
        *linear_val = json!({});
    }
    let linear = linear_val
        .as_object_mut()
        .ok_or("combine_config.linear must be an object")?;

    let enforce_str =
        |obj: &mut serde_json::Map<String, Value>, field: &str, expected: &str| -> Result<()> {
            match obj.get(field) {
                None | Some(Value::Null) => {
                    obj.insert(field.into(), json!(expected));
                    Ok(())
                }
                Some(Value::String(existing)) if existing == expected => Ok(()),
                Some(other) => Err(format!(
                    "--model-type {kind} conflicts with combine_config.linear.{field}={other}"
                )
                .into()),
            }
        };

    match kind {
        "ridge" => {
            enforce_str(linear, "method", "regularized")?;
            enforce_str(linear, "loss", "squared")?;
            match linear.get("l1_ratio") {
                None | Some(Value::Null) => {
                    linear.insert("l1_ratio".into(), json!(0.0));
                }
                Some(v) if v.as_f64() == Some(0.0) => {}
                Some(other) => {
                    return Err(format!(
                        "--model-type ridge conflicts with combine_config.linear.l1_ratio={other}"
                    )
                    .into());
                }
            }
        }
        "elastic_net" => {
            enforce_str(linear, "method", "regularized")?;
            enforce_str(linear, "loss", "squared")?;
            if matches!(linear.get("l1_ratio"), None | Some(Value::Null)) {
                linear.insert("l1_ratio".into(), json!(0.5));
            }
        }
        "huber" => {
            enforce_str(linear, "method", "regularized")?;
            enforce_str(linear, "loss", "huber")?;
        }
        "equal_rank" => {
            enforce_str(linear, "method", "equal_rank")?;
        }
        "winsor_zscore" => {
            enforce_str(linear, "method", "winsor_zscore")?;
        }
        "ic_ir_linear" => {
            enforce_str(linear, "method", "ic_ir_linear")?;
            if matches!(settings.get("valid_window"), None | Some(Value::Null)) {
                settings.insert("valid_window".into(), json!(0));
            }
        }
        "fixed_weights" => {
            enforce_str(linear, "method", "fixed_weights")?;
        }
        other => {
            return Err(format!("unsupported --model-type {other}").into());
        }
    }
    Ok(())
}

const COMBINE_CONFIG_KEYS: &[&str] = &[
    "window_mode",
    "train_window",
    "valid_window",
    "retrain_every",
    "embargo_days",
    "label_horizon",
    "label_mode",
    "preprocess",
    "feature_neutralize",
    "label_neutralize",
    "sample_weight_mode",
    "ensemble_seeds",
    "signal_ema_halflife",
    "post_neutralize",
    "scope_universe",
    "sample_filter",
    "rank_within_filtered",
    "predict_scope",
    "extra_factor_ids",
    "ts_zscore_factor_ids",
    "monotone_by_factor",
    "ts_norm_window",
    "vol_halflife_bars",
    "lgbm",
    "linear",
];

const COMBINE_REQUEST_KEYS: &[&str] = &[
    "factor_set_id",
    "target_name",
    "description",
    "tags",
    "base_factor_id",
    "input_factor_ids",
    "combine_config",
];

fn normalize_combine_payload(overrides: &mut Value, factor_set: Option<i64>) -> Result<Value> {
    let fields = overrides
        .as_object_mut()
        .ok_or_else(|| CliError::invalid_argument("--overrides must contain a JSON object"))?;
    if let Some(set_id) = factor_set {
        fields.insert("factor_set_id".into(), json!(set_id));
    }
    let has_explicit_config = fields.contains_key("combine_config");
    let mut config = fields.remove("combine_config").unwrap_or_else(|| json!({}));
    let settings = config
        .as_object_mut()
        .ok_or_else(|| CliError::invalid_argument("combine_config must be a JSON object"))?;
    let keys: Vec<String> = fields.keys().cloned().collect();
    for name in keys {
        if COMBINE_CONFIG_KEYS.contains(&name.as_str()) {
            let value = fields.remove(&name).expect("key exists");
            if settings.insert(name.clone(), value).is_some() {
                return Err(
                    CliError::invalid_argument(format!("duplicate combine_config.{name}")).into(),
                );
            }
        } else if !has_explicit_config && !COMBINE_REQUEST_KEYS.contains(&name.as_str()) {
            // Route unknown flat keys into combine_config so server 422 reports
            // combine_config.<key> with spelling suggestions against CombineConfig fields.
            let value = fields.remove(&name).expect("key exists");
            settings.insert(name, value);
        }
    }
    fields.insert("combine_config".into(), config);
    Ok(overrides.clone())
}

fn validate_override_weights_unique_ids(body: &Value) -> Result<()> {
    let Some(weights) = body
        .pointer("/combine_config/linear/weights")
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    let mut seen = std::collections::HashSet::with_capacity(weights.len());
    for key in weights.keys() {
        if let Ok(id) = key.parse::<i64>()
            && !seen.insert(id)
        {
            return Err(CliError::invalid_argument(format!(
                "duplicate factor id {id} in combine_config.linear.weights"
            ))
            .into());
        }
    }
    Ok(())
}

const MAX_JSON_FILE_BYTES: u64 = 1024 * 1024;
const MAX_JSON_DEPTH: usize = 128;

/// Strict RFC 8259 JSON parser that constructs `serde_json::Value` directly from
/// lexical grammar tokens without routing through `deserialize_any`.
///
/// Why not `serde::Deserialize` via `deserialize_any`: when workspace feature
/// unification enables `serde_json/arbitrary_precision` (e.g. via `qsuite-ingest`
/// in release builds), `serde_json`'s `deserialize_any` emits decimal/exponent
/// numbers through `visit_map` with synthetic key `"$serde_json::private::Number"`.
/// Dispatching directly on RFC 8259 syntax keeps real objects (even with that
/// literal key) as `Value::Object`, keeps numeric strings as `Value::String`,
/// preserves exact `serde_json::Number` representation (including arbitrary
/// precision when enabled, with zero `f64` down-conversion), and rejects
/// duplicate object keys before insertion.
struct StrictJsonParser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> StrictJsonParser<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            depth: 0,
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn err_at(&self, offset: usize, msg: impl std::fmt::Display) -> String {
        let mut line = 1usize;
        let mut col = 0usize;
        for &b in &self.bytes[..offset.min(self.bytes.len())] {
            if b == b'\n' {
                line += 1;
                col = 0;
            } else {
                col += 1;
            }
        }
        format!("{msg} at line {line} column {col}")
    }

    fn parse_document(mut self) -> std::result::Result<Value, String> {
        self.skip_ws();
        let value = self.parse_value()?;
        self.skip_ws();
        if self.pos != self.bytes.len() {
            return Err(self.err_at(self.pos, "trailing characters"));
        }
        Ok(value)
    }

    fn parse_value(&mut self) -> std::result::Result<Value, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'{') => self.parse_object(),
            Some(b'[') => self.parse_array(),
            Some(b'"') => self.parse_string().map(Value::String),
            Some(b't') => self.expect_literal(b"true", Value::Bool(true)),
            Some(b'f') => self.expect_literal(b"false", Value::Bool(false)),
            Some(b'n') => self.expect_literal(b"null", Value::Null),
            Some(b'-' | b'0'..=b'9') => self.parse_number().map(Value::Number),
            None => Err(self.err_at(self.pos, "EOF while parsing a value")),
            Some(_) => Err(self.err_at(self.pos, "expected value")),
        }
    }

    fn expect_literal(&mut self, lit: &[u8], val: Value) -> std::result::Result<Value, String> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(val)
        } else {
            Err(self.err_at(self.pos, "expected ident"))
        }
    }

    fn parse_object(&mut self) -> std::result::Result<Value, String> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err(self.err_at(self.pos, "recursion limit exceeded"));
        }
        self.depth += 1;
        self.pos += 1;
        self.skip_ws();
        let mut map = serde_json::Map::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(Value::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(self.err_at(self.pos, "key must be a string"));
            }
            let key_pos = self.pos;
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(self.err_at(self.pos, "expected `:`"));
            }
            self.pos += 1;
            let val = self.parse_value()?;
            if map.insert(key.clone(), val).is_some() {
                return Err(self.err_at(key_pos, format!("duplicate JSON key {key:?}")));
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    self.depth -= 1;
                    return Ok(Value::Object(map));
                }
                None => return Err(self.err_at(self.pos, "EOF while parsing an object")),
                Some(_) => return Err(self.err_at(self.pos, "expected `,` or `}`")),
            }
        }
    }

    fn parse_array(&mut self) -> std::result::Result<Value, String> {
        if self.depth >= MAX_JSON_DEPTH {
            return Err(self.err_at(self.pos, "recursion limit exceeded"));
        }
        self.depth += 1;
        self.pos += 1;
        self.skip_ws();
        let mut vec = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            self.depth -= 1;
            return Ok(Value::Array(vec));
        }
        loop {
            vec.push(self.parse_value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    self.depth -= 1;
                    return Ok(Value::Array(vec));
                }
                None => return Err(self.err_at(self.pos, "EOF while parsing a list")),
                Some(_) => return Err(self.err_at(self.pos, "expected `,` or `]`")),
            }
        }
    }

    fn parse_string(&mut self) -> std::result::Result<String, String> {
        let start = self.pos;
        self.pos += 1;
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b'"' => {
                    self.pos += 1;
                    let slice = &self.src[start..self.pos];
                    return serde_json::from_str::<String>(slice)
                        .map_err(|e| self.err_at(start, e));
                }
                b'\\' => {
                    self.pos += 1;
                    let Some(ch) = self.src[self.pos..].chars().next() else {
                        return Err(self.err_at(self.pos, "EOF while parsing a string"));
                    };
                    self.pos += ch.len_utf8();
                }
                0x00..=0x1F => {
                    return Err(
                        self.err_at(self.pos, "control character found while parsing a string")
                    );
                }
                _ => self.pos += 1,
            }
        }
        Err(self.err_at(self.pos, "EOF while parsing a string"))
    }

    fn parse_number(&mut self) -> std::result::Result<serde_json::Number, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(self.err_at(self.pos, "invalid number"));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(self.err_at(self.pos, "invalid number")),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err_at(self.pos, "invalid number"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.err_at(self.pos, "invalid number"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let slice = &self.src[start..self.pos];
        serde_json::from_str::<serde_json::Number>(slice).map_err(|e| self.err_at(start, e))
    }
}

pub(crate) fn parse_json_strict(raw: &str) -> std::result::Result<Value, String> {
    StrictJsonParser::new(raw).parse_document()
}

pub(crate) fn load_json_file(path: &Path) -> Result<Value> {
    use std::io::Read;
    let file = fs::File::open(path).map_err(|e| {
        CliError::invalid_argument(format!("cannot open JSON file {}: {e}", path.display()))
    })?;
    let meta = file.metadata()?;
    if meta.len() > MAX_JSON_FILE_BYTES {
        return Err(CliError::invalid_argument(format!(
            "JSON file {} exceeds 1 MiB limit",
            path.display()
        ))
        .into());
    }
    let mut buf = String::new();
    file.take(MAX_JSON_FILE_BYTES + 1)
        .read_to_string(&mut buf)?;
    if buf.len() as u64 > MAX_JSON_FILE_BYTES {
        return Err(CliError::invalid_argument(format!(
            "JSON file {} exceeds 1 MiB limit",
            path.display()
        ))
        .into());
    }
    parse_json_strict(&buf).map_err(|e| {
        CliError::invalid_argument(format!("invalid JSON in {}: {e}", path.display())).into()
    })
}

pub(crate) fn parse_json_arg(raw: &str) -> Result<Value> {
    use std::io::Read;
    if let Some(target) = raw.strip_prefix('@') {
        if target == "-" {
            let mut content = String::new();
            std::io::stdin()
                .take(MAX_JSON_FILE_BYTES + 1)
                .read_to_string(&mut content)?;
            if content.len() as u64 > MAX_JSON_FILE_BYTES {
                return Err(CliError::invalid_argument("JSON stdin exceeds 1 MiB limit").into());
            }
            return parse_json_strict(&content).map_err(|e| {
                CliError::invalid_argument(format!("invalid JSON from stdin: {e}")).into()
            });
        }
        return load_json_file(Path::new(target));
    }
    parse_json_strict(raw)
        .map_err(|e| CliError::invalid_argument(format!("invalid JSON argument: {e}")).into())
}

fn validate_corr_factor_ids(ids: &[i64]) -> Result<()> {
    if ids.is_empty() || ids.len() > 200 {
        return Err("--factors must contain between 1 and 200 positive factor IDs".into());
    }
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    for &id in ids {
        if id <= 0 {
            return Err("--factors must contain only positive integers".into());
        }
        if !seen.insert(id) {
            return Err(format!("duplicate factor id {id} in --factors").into());
        }
    }
    Ok(())
}

fn resolve_export_format(out: &Path, explicit: Option<&str>) -> Result<&'static str> {
    let inferred = match out
        .extension()
        .and_then(|s| s.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        None => Some("parquet"),
        Some("parquet") => Some("parquet"),
        Some("csv") => Some("csv"),
        Some(other) => {
            if explicit.is_none() {
                return Err(format!(
                    "cannot infer export format from extension .{other}; pass --format parquet|csv"
                )
                .into());
            }
            None
        }
    };
    match (explicit, inferred) {
        (Some(exp), Some(inf)) if out.extension().is_some() && exp != inf => {
            Err(format!("--format {exp} conflicts with output file extension (.{inf})").into())
        }
        (Some("parquet"), _) => Ok("parquet"),
        (Some("csv"), _) => Ok("csv"),
        (Some(other), _) => Err(format!("unsupported export format: {other}").into()),
        (None, Some(inf)) => Ok(inf),
        (None, None) => Err("missing export format".into()),
    }
}

#[allow(clippy::too_many_arguments)]
fn export_scores(
    c: &Client,
    factor: String,
    segment: Option<i32>,
    start: Option<String>,
    end: Option<String>,
    top_k: u16,
    bottom_k: u16,
    explicit_format: Option<&str>,
    out: &Path,
) -> Result<Value> {
    use sha2::{Digest, Sha256};
    use std::io::Write;
    let fmt = resolve_export_format(out, explicit_format)?;
    if out.symlink_metadata().is_ok() {
        return Err(format!("output file already exists: {}", out.display()).into());
    }
    let root = c.cfg.study_path(None)?;
    let exports_path = format!("{root}/factor-score-exports");
    let body = compact(json!({
        "factor": factor,
        "segment_seq": segment,
        "start_date": start,
        "end_date": end,
        "top_k": top_k,
        "bottom_k": bottom_k,
        "format": fmt,
    }));
    let submitted = c.post(&exports_path, body)?;
    let export_id = id(&submitted, "export_id")?;
    let done = c.poll(&format!("{exports_path}/{export_id}"), submitted)?;
    let chunk_count = done["chunk_count"]
        .as_u64()
        .ok_or("export response missing chunk_count")? as usize;
    let expected_bytes = done["total_bytes"]
        .as_u64()
        .ok_or("export response missing total_bytes")?;
    let expected_sha = done["file_sha256"]
        .as_str()
        .ok_or("export response missing file_sha256")?;

    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp_path = parent.join(format!(".qsuite-export-{}-{stamp}.tmp", std::process::id()));
    let write_result = (|| -> Result<()> {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        let mut hasher = Sha256::new();
        let mut written: u64 = 0;
        for part in 0..chunk_count {
            let (bytes, header_sha) =
                c.get_bytes(&format!("{exports_path}/{export_id}/chunks/{part}"))?;
            let actual_chunk_sha = format!("{:x}", Sha256::digest(&bytes));
            if let Some(exp_chunk_sha) = header_sha
                && !exp_chunk_sha.eq_ignore_ascii_case(&actual_chunk_sha)
            {
                return Err(format!(
                    "chunk {part} SHA-256 mismatch: expected {exp_chunk_sha}, got {actual_chunk_sha}"
                )
                .into());
            }
            hasher.update(&bytes);
            written = written.saturating_add(bytes.len() as u64);
            file.write_all(&bytes)?;
        }
        if written != expected_bytes {
            return Err(format!(
                "export file size mismatch: expected {expected_bytes}, got {written}"
            )
            .into());
        }
        let actual_sha = format!("{:x}", hasher.finalize());
        if !actual_sha.eq_ignore_ascii_case(expected_sha) {
            return Err(format!(
                "export file SHA-256 mismatch: expected {expected_sha}, got {actual_sha}"
            )
            .into());
        }
        file.flush()?;
        file.sync_all()?;
        drop(file);
        fs::hard_link(&tmp_path, out)?;
        let _ = fs::remove_file(&tmp_path);
        Ok(())
    })();
    if let Err(err) = write_result {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    Ok(json!({
        "export_id": done["export_id"],
        "task_id": done["task_id"],
        "study_id": done["study_id"],
        "factor_id": done["factor_id"],
        "factor_name": done["factor_name"],
        "factor_kind": done["factor_kind"],
        "segment_seq": done["segment_seq"],
        "start_date": done["start_date"],
        "end_date": done["end_date"],
        "top_k": done["top_k"],
        "bottom_k": done["bottom_k"],
        "format": done["format"],
        "row_count": done["row_count"],
        "day_count": done["day_count"],
        "total_bytes": done["total_bytes"],
        "file_sha256": done["file_sha256"],
        "out_path": out.display().to_string(),
    }))
}

#[cfg(test)]
mod feature_neutralize;

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn export_scores_format_inference_and_cli_bounds() {
        assert_eq!(
            resolve_export_format(Path::new("a/b.parquet"), None).unwrap(),
            "parquet"
        );
        assert_eq!(
            resolve_export_format(Path::new("a/b.csv"), None).unwrap(),
            "csv"
        );
        assert_eq!(
            resolve_export_format(Path::new("a/b"), None).unwrap(),
            "parquet"
        );
        assert_eq!(
            resolve_export_format(Path::new("a/b"), Some("csv")).unwrap(),
            "csv"
        );
        assert_eq!(
            resolve_export_format(Path::new("a/b.dat"), Some("csv")).unwrap(),
            "csv"
        );
        assert!(resolve_export_format(Path::new("a/b.parquet"), Some("csv")).is_err());
        assert!(resolve_export_format(Path::new("a/b.csv"), Some("parquet")).is_err());
        assert!(resolve_export_format(Path::new("a/b.dat"), None).is_err());

        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor",
                "export-scores",
                "1",
                "--top-k",
                "0",
                "--out",
                "x.parquet"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor",
                "export-scores",
                "1",
                "--top-k",
                "501",
                "--out",
                "x.parquet"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor",
                "export-scores",
                "1",
                "--bottom-k",
                "501",
                "--out",
                "x.parquet"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor",
                "export-scores",
                "1",
                "--top-k",
                "200",
                "--bottom-k",
                "50",
                "--out",
                "x.csv"
            ])
            .is_ok()
        );
    }

    #[test]
    fn factor_set_create_and_corr_cli_bounds() {
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor-set",
                "create",
                "--name",
                "s1",
                "--factors",
                "1,2",
                "--spec",
                "{}",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor-set",
                "create",
                "--name",
                "s2",
                "--spec",
                r#"{"combine_op":"diff","priority":"margin"}"#,
                "--wait",
            ])
            .is_ok()
        );
        assert!(validate_corr_factor_ids(&[]).is_err());
        assert!(validate_corr_factor_ids(&[0]).is_err());
        assert!(validate_corr_factor_ids(&[-1]).is_err());
        assert!(validate_corr_factor_ids(&[1, 1]).is_err());
        let too_many: Vec<i64> = (1..=201).collect();
        assert!(validate_corr_factor_ids(&too_many).is_err());
        let max_ok: Vec<i64> = (1..=200).collect();
        assert!(validate_corr_factor_ids(&max_ok).is_ok());
    }

    #[test]
    fn crypto_factor_eval_cli_flags_and_ts_daily_csv() {
        let cli = Cli::try_parse_from([
            "qsuite",
            "factor",
            "eval",
            "f1",
            "--position-mode",
            "long_only",
            "--fee-bps",
            "7.5",
            "--norm-window",
            "360",
            "--z-max",
            "2.5",
        ])
        .unwrap();
        match cli.command {
            Command::Factor(Factor::Eval {
                position_mode,
                fee_bps,
                norm_window,
                z_max,
                ..
            }) => {
                assert_eq!(position_mode.map(|v| v.as_str()), Some("long_only"));
                assert_eq!(fee_bps.as_ref().and_then(|n| n.as_f64()), Some(7.5));
                assert_eq!(norm_window, Some(360));
                assert_eq!(z_max.as_ref().and_then(|n| n.as_f64()), Some(2.5));
            }
            _ => panic!("expected factor eval command"),
        }
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "factor",
                "eval",
                "f1",
                "--position-mode",
                "invalid",
            ])
            .is_err()
        );
        assert_eq!(format_utc_date_from_ms(0), "1970-01-01");
        assert_eq!(format_utc_date_from_ms(1_709_164_800_000), "2024-02-29");
        assert_eq!(format_utc_date_from_ms(1_735_689_600_000), "2025-01-01");

        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("daily.csv");
        let missing = serde_json::Map::new();
        assert!(ts_daily_csv(out.clone(), &missing).is_err());

        let report = json!({
            "daily_curve": [
                {
                    "day_utc_ms": 1_735_689_600_000_i64,
                    "avg_position": 0.5,
                    "net_return": 0.01,
                    "gross_return": 0.012,
                    "fee_drag": 0.001,
                    "funding_drag": 0.001,
                    "turnover": 0.2,
                    "equity": 1.01,
                    "benchmark_equity": 1.005
                }
            ]
        });
        ts_daily_csv(out.clone(), report.as_object().unwrap()).unwrap();
        assert_eq!(
            fs::read_to_string(out).unwrap(),
            "day_utc_ms,day_utc,avg_position,net_return,gross_return,fee_drag,funding_drag,turnover,equity,benchmark_equity\n1735689600000,2025-01-01,0.5,0.01,0.012,0.001,0.001,0.2,1.01,1.005\n"
        );
    }

    #[test]
    fn combine_model_type_expands_and_rejects_conflicts() {
        for mt in [
            "lgbm",
            "ridge",
            "elastic_net",
            "huber",
            "equal_rank",
            "winsor_zscore",
            "ic_ir_linear",
        ] {
            let parsed = Cli::try_parse_from([
                "qsuite",
                "combine",
                "run",
                "--factor-set",
                "7",
                "--model-type",
                mt,
            ]);
            assert!(parsed.is_ok(), "expected --model-type {mt} to parse");
        }
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "combine",
                "run",
                "--factor-set",
                "7",
                "--model-type",
                "unknown_mode",
            ])
            .is_err()
        );

        let mut eq = json!({}).as_object().unwrap().clone();
        apply_combine_model_type(&mut eq, Some("equal_rank")).unwrap();
        assert_eq!(eq["linear"]["method"], "equal_rank");

        let mut wz = json!({"linear": {"clip_sigma": 2.5}})
            .as_object()
            .unwrap()
            .clone();
        apply_combine_model_type(&mut wz, Some("winsor_zscore")).unwrap();
        assert_eq!(wz["linear"]["method"], "winsor_zscore");
        assert_eq!(wz["linear"]["clip_sigma"], 2.5);

        let mut icir = json!({}).as_object().unwrap().clone();
        apply_combine_model_type(&mut icir, Some("ic_ir_linear")).unwrap();
        assert_eq!(icir["linear"]["method"], "ic_ir_linear");
        assert_eq!(icir["valid_window"], 0);

        let mut icir_explicit = json!({"valid_window": 20}).as_object().unwrap().clone();
        apply_combine_model_type(&mut icir_explicit, Some("ic_ir_linear")).unwrap();
        assert_eq!(icir_explicit["valid_window"], 20);

        let mut ridge = json!({}).as_object().unwrap().clone();
        apply_combine_model_type(&mut ridge, Some("ridge")).unwrap();
        assert_eq!(ridge["linear"]["method"], "regularized");
        assert_eq!(ridge["linear"]["loss"], "squared");
        assert_eq!(ridge["linear"]["l1_ratio"], 0.0);

        let mut enet = json!({}).as_object().unwrap().clone();
        apply_combine_model_type(&mut enet, Some("elastic_net")).unwrap();
        assert_eq!(enet["linear"]["method"], "regularized");
        assert_eq!(enet["linear"]["loss"], "squared");
        assert_eq!(enet["linear"]["l1_ratio"], 0.5);

        let mut huber = json!({}).as_object().unwrap().clone();
        apply_combine_model_type(&mut huber, Some("huber")).unwrap();
        assert_eq!(huber["linear"]["method"], "regularized");
        assert_eq!(huber["linear"]["loss"], "huber");

        let mut lgbm_conflict = json!({"linear": {}}).as_object().unwrap().clone();
        assert!(apply_combine_model_type(&mut lgbm_conflict, Some("lgbm")).is_err());

        let mut ridge_loss_conflict = json!({"linear": {"loss": "huber"}})
            .as_object()
            .unwrap()
            .clone();
        assert!(apply_combine_model_type(&mut ridge_loss_conflict, Some("ridge")).is_err());

        let mut ridge_l1_conflict = json!({"linear": {"l1_ratio": 0.5}})
            .as_object()
            .unwrap()
            .clone();
        assert!(apply_combine_model_type(&mut ridge_l1_conflict, Some("ridge")).is_err());

        let mut method_conflict = json!({"linear": {"method": "ic_ir_linear"}})
            .as_object()
            .unwrap()
            .clone();
        assert!(apply_combine_model_type(&mut method_conflict, Some("equal_rank")).is_err());

        assert!(normalize_combine_payload(&mut json!([]), Some(1)).is_err());
        assert!(normalize_combine_payload(&mut json!({"combine_config": 123}), Some(1)).is_err());
        assert!(
            normalize_combine_payload(
                &mut json!({"window_mode": "expanding", "combine_config": {"window_mode": "rolling"}}),
                Some(1)
            )
            .is_err()
        );
        let routed = normalize_combine_payload(&mut json!({"max_depht": 3}), Some(7))
            .expect("routed cleanly");
        assert_eq!(routed["factor_set_id"], 7);
        assert_eq!(routed["combine_config"]["max_depht"], 3);

        let pn_flat = normalize_combine_payload(
            &mut json!({"post_neutralize": {"style": "vol", "strength": 0.5}}),
            Some(7),
        )
        .expect("flat post_neutralize routed");
        assert_eq!(
            pn_flat["combine_config"]["post_neutralize"]["strength"],
            0.5
        );
        assert!(
            normalize_combine_payload(
                &mut json!({
                    "post_neutralize": {"style": "vol", "strength": 0.5},
                    "combine_config": {"post_neutralize": {"style": "vol", "strength": 0.6}}
                }),
                Some(7),
            )
            .is_err()
        );

        let dir = tempfile::tempdir().unwrap();
        assert!(load_json_file(&dir.path().join("missing.json")).is_err());
        let bad_json = dir.path().join("bad.json");
        fs::write(&bad_json, "{nope").unwrap();
        assert!(load_json_file(&bad_json).is_err());
        let huge = dir.path().join("huge.json");
        fs::write(&huge, vec![b'a'; (MAX_JSON_FILE_BYTES + 1) as usize]).unwrap();
        assert!(load_json_file(&huge).is_err());
        assert!(parse_json_arg("{nope").is_err());
    }

    #[test]
    fn combine_run_flattens_context_fields_and_factor_set_spec_preserves_pit_and_cost() {
        let cli = Cli::try_parse_from([
            "qsuite",
            "combine",
            "run",
            "--factor-set",
            "7",
            "--overrides",
            r#"{"extra_factor_ids":[11,12],"ts_zscore_factor_ids":[11],"ts_norm_window":120,"monotone_by_factor":{"11":1},"lgbm":{"monotone_constraints":[1,-1]}}"#,
        ])
        .unwrap();
        match cli.command {
            Command::Combine(Combine::Run {
                factor_set,
                overrides,
                ..
            }) => {
                assert_eq!(factor_set, Some(7));
                let overrides: Value = serde_json::from_str(&overrides).unwrap();
                assert_eq!(overrides["extra_factor_ids"], json!([11, 12]));
                assert_eq!(overrides["ts_zscore_factor_ids"], json!([11]));
                assert_eq!(overrides["ts_norm_window"], json!(120));
                assert_eq!(overrides["monotone_by_factor"]["11"], json!(1));
                assert_eq!(overrides["lgbm"]["monotone_constraints"], json!([1, -1]));
            }
            _ => panic!("expected combine run command"),
        }
        let cli = Cli::try_parse_from([
            "qsuite",
            "combine",
            "run",
            "--factor-set",
            "7",
            "--name",
            "ridge_custom_v1",
            "--model-type",
            "ridge",
        ])
        .unwrap();
        match cli.command {
            Command::Combine(Combine::Run {
                factor_set,
                name,
                model_type,
                ..
            }) => {
                assert_eq!(factor_set, Some(7));
                assert_eq!(name.as_deref(), Some("ridge_custom_v1"));
                assert_eq!(model_type.as_deref(), Some("ridge"));
            }
            _ => panic!("expected combine run command"),
        }
        let spec_json = r#"{"eval_start":"2018-01-02","eval_end":"2020-12-31","round_trip_cost_bps":35.0,"min_net_top5_excess_10d":0.05,"priority":"net_top5_excess_10d"}"#;
        let cli_fs = Cli::try_parse_from([
            "qsuite",
            "factor-set",
            "create",
            "--name",
            "pit-set",
            "--spec",
            spec_json,
        ])
        .unwrap();
        match cli_fs.command {
            Command::FactorSet(FactorSet::Create { name, spec, .. }) => {
                assert_eq!(name, "pit-set");
                let parsed: Value =
                    serde_json::from_str(&spec.expect("spec must be parsed")).unwrap();
                assert_eq!(parsed["eval_start"], "2018-01-02");
                assert_eq!(parsed["eval_end"], "2020-12-31");
                assert_eq!(parsed["round_trip_cost_bps"], 35.0);
                assert_eq!(parsed["min_net_top5_excess_10d"], 0.05);
                assert_eq!(parsed["priority"], "net_top5_excess_10d");
            }
            _ => panic!("expected factor-set create command"),
        }

        // Canonical net_top5_excess sort args parse on both factor list and arena factors.
        for sort_str in ["net_top5_excess_5d", "net_top5_excess_10d"] {
            let cli_list =
                Cli::try_parse_from(["qsuite", "factor", "list", "--sort", sort_str]).unwrap();
            match cli_list.command {
                Command::Factor(Factor::List { sort, .. }) => {
                    assert_eq!(sort.unwrap().as_str(), sort_str);
                }
                _ => panic!("expected factor list command"),
            }
            let cli_arena =
                Cli::try_parse_from(["qsuite", "mining-arena", "factors", "4", "--sort", sort_str])
                    .unwrap();
            let Command::MiningArena(arena) = cli_arena.command else {
                panic!("expected mining-arena command");
            };
            let MiningArena::Factors { sort, .. } = *arena else {
                panic!("expected mining-arena factors command");
            };
            assert_eq!(sort.unwrap().as_str(), sort_str);
        }

        // Factor-set create & preview help text includes the study.fee_bps > 0 round_trip_cost_bps hint.
        let mut cmd = <Cli as clap::CommandFactory>::command();
        let fs_cmd = cmd.find_subcommand_mut("factor-set").unwrap();
        for sub in ["create", "preview"] {
            let help = fs_cmd
                .find_subcommand_mut(sub)
                .unwrap()
                .render_long_help()
                .to_string();
            assert!(
                help.contains("round_trip_cost_bps") && help.contains("study.fee_bps > 0"),
                "missing round_trip_cost_bps hint in factor-set {sub} --help: {help}"
            );
        }
    }
}
