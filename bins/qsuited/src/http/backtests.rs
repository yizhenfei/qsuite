use super::{
    ApiError, ApiJson, ApiPath, ApiQuery, AuthPrincipal, Extension, JobManager, JobsError, Json,
    Router, State, StatusCode, StudyRecord, StudyStatus, Value, WaitQuery, blocking, factor_store,
    get, json, mining::LogQuery, page_limit, post, reject_wait, sanitize_error_opt,
};
use qsuite_backtest_store::{
    BacktestCompareItem, BacktestExperimentPage, BacktestExperimentSort, BacktestListFilter,
    BacktestRunDetail, BacktestRunPage, BacktestRunSort, BacktestSortOrder, BacktestStore,
    BacktestTaskRecord, BacktestTaskRequest, BacktestTaskStatus, BacktestTaskSummaryList,
    BacktestTradePage, HoldoutBacktestCandidatePage, HoldoutBacktestPairDetail,
    HoldoutBacktestPairPage, ListHoldoutBacktestsQuery, ResolvedBacktestTarget,
    UpdateBacktestMetaInput,
};
use qsuite_factor_store::PhaseKind;
use qsuite_jobs::LogChunk;
use serde::Deserialize;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/studies/{target}/backtest-tasks", get(tasks).post(submit))
        .route(
            "/studies/{target}/backtest-tasks/{task_id}",
            get(task_detail),
        )
        .route(
            "/studies/{target}/backtest-tasks/{task_id}/cancel",
            post(cancel),
        )
        .route("/studies/{target}/backtest-tasks/{task_id}/logs", get(logs))
        .route(
            "/studies/{target}/backtest-groups/{group_id}",
            get(backtest_group),
        )
        .route("/studies/{target}/backtests", get(runs))
        .route("/studies/{target}/backtests/experiments", get(experiments))
        .route(
            "/studies/{target}/backtests/resolve/{exp_target}",
            get(resolve_target),
        )
        .route(
            "/studies/{target}/backtests/compare-targets",
            get(compare_targets),
        )
        .route(
            "/studies/{target}/backtests/targets/{exp_target}/meta",
            axum::routing::patch(update_target_meta),
        )
        .route(
            "/studies/{target}/backtests/{run_id}/summary",
            get(run_summary),
        )
        .route("/studies/{target}/backtests/compare", get(compare))
        .route("/studies/{target}/backtests/summaries", get(summaries))
        .route(
            "/studies/{target}/backtests/{run_id}",
            get(detail).delete(delete),
        )
        .route("/studies/{target}/backtests/{run_id}/trades", get(trades))
        .route("/studies/{target}/backtests/{run_id}/logs", get(run_logs))
        .route("/studies/{target}/backtests/{run_id}/export", get(export))
        .route(
            "/studies/{target}/backtests/{run_id}/export/{kind}/{part}",
            get(archive_part),
        )
        .route(
            "/studies/{target}/holdout-backtest-candidates",
            get(holdout_candidates),
        )
        .route(
            "/studies/{target}/holdout-backtests",
            get(holdout_pairs).post(submit_holdout_replays),
        )
        .route(
            "/studies/{target}/holdout-backtests/{run_id}",
            get(holdout_pair_detail),
        )
}

async fn in_study<T: Send + 'static>(
    manager: JobManager,
    target: String,
    work: impl FnOnce(BacktestStore, StudyRecord) -> qsuite_jobs::Result<T> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    blocking(move || {
        let study = factor_store(&manager).resolve_study(Some(&target))?;
        work(manager.backtest_store(), study).map(Json)
    })
    .await
}

#[derive(Deserialize)]
struct ListParams {
    segment_seq: Option<i32>,
    limit: Option<usize>,
    offset: Option<usize>,
    q: Option<String>,
    tag: Option<String>,
    strategy: Option<String>,
    factor: Option<String>,
    include_archived: Option<bool>,
    sort: Option<String>,
    view: Option<String>,
    status: Option<String>,
}

fn parse_status_filter(raw: Option<&str>) -> qsuite_jobs::Result<Vec<BacktestTaskStatus>> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    if raw.is_empty() {
        return Err(JobsError::Invalid("status filter cannot be empty".into()));
    }
    let mut out = Vec::new();
    for item in raw.split(',') {
        let token = item.trim();
        let status = match token {
            "queued" => BacktestTaskStatus::Queued,
            "running" => BacktestTaskStatus::Running,
            "completed" => BacktestTaskStatus::Completed,
            "failed" => BacktestTaskStatus::Failed,
            "cancelled" => BacktestTaskStatus::Cancelled,
            "" => {
                return Err(JobsError::Invalid(
                    "status filter contains empty item".into(),
                ));
            }
            other => {
                return Err(JobsError::Invalid(format!(
                    "unknown backtest task status: {other}"
                )));
            }
        };
        if !out.contains(&status) {
            out.push(status);
        }
    }
    Ok(out)
}

impl ListParams {
    fn segment(&self, study: &StudyRecord) -> qsuite_jobs::Result<Option<i32>> {
        if self
            .segment_seq
            .is_some_and(|seq| seq > study.current_segment_seq)
        {
            return Err(JobsError::Invalid("segment is not unlocked".into()));
        }
        Ok(self.segment_seq)
    }
}

async fn tasks(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<ListParams>,
) -> Result<Json<Value>, ApiError> {
    let limit = page_limit(query.limit)?;
    match query.view.as_deref() {
        None if query.status.is_none() => {
            in_study(manager, target, move |store, study| {
                let mut items: Vec<BacktestTaskRecord> = store.list_backtest_tasks_in_study(
                    study.id,
                    study.current_segment_seq,
                    query.segment(&study)?,
                    limit,
                )?;
                for item in &mut items {
                    sanitize_error_opt(&principal, &mut item.error_message);
                }
                Ok(json!(items))
            })
            .await
        }
        Some("summary") => {
            let statuses = parse_status_filter(query.status.as_deref())?;
            in_study(manager, target, move |store, study| {
                let mut items = store.list_backtest_task_summaries_in_study(
                    study.id,
                    study.current_segment_seq,
                    query.segment(&study)?,
                    &statuses,
                    limit,
                )?;
                for item in &mut items {
                    sanitize_error_opt(&principal, &mut item.error_message);
                }
                Ok(json!(BacktestTaskSummaryList { items }))
            })
            .await
        }
        None => Err(JobsError::Invalid("status filter requires view=summary".into()).into()),
        Some(other) => Err(JobsError::Invalid(format!("unknown view: {other}")).into()),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SweepStrategy {
    strategy_id: i64,
    expected_segment_seq: i32,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StrategyTarget {
    Id(i64),
    Name(String),
    Sweep(SweepStrategy),
}

#[derive(Deserialize)]
struct SubmitBody {
    name: Option<String>,
    #[serde(alias = "strategy_id")]
    strategy: StrategyTarget,
    strategy_build_id: Option<i64>,
    request: Option<BacktestTaskRequest>,
    #[serde(flatten)]
    fields: BacktestTaskRequest,
}

// A separate envelope keeps the same study authorization. Older servers
// reject the missing top-level strategy instead of silently running one phase.
#[derive(Deserialize)]
#[serde(untagged)]
enum Submission {
    Sweep {
        phase_sweep: u8,
        experiment: SubmitBody,
    },
    Single(SubmitBody),
}

async fn submit(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    ApiJson(submission): ApiJson<Submission>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    reject_wait(query.wait)?;
    let (body, count) = match submission {
        Submission::Single(body) => (body, None),
        Submission::Sweep {
            phase_sweep,
            experiment,
        } => (experiment, Some(phase_sweep)),
    };
    let (strategy, expected_segment_seq) = match body.strategy {
        StrategyTarget::Id(id) => (id.to_string(), None),
        StrategyTarget::Name(name) => (name, None),
        StrategyTarget::Sweep(sweep) => {
            if body.strategy_build_id.is_none() {
                return Err(JobsError::Invalid(
                    "sweep submission requires strategy_build_id".into(),
                )
                .into());
            }
            if count.is_some() {
                return Err(JobsError::Invalid(
                    "sweep submission cannot combine with phase_sweep".into(),
                )
                .into());
            }
            (
                sweep.strategy_id.to_string(),
                Some(sweep.expected_segment_seq),
            )
        }
    };
    let task = manager
        .submit_backtest_tasks_for_actor(
            &principal.task_actor(),
            target,
            body.name,
            strategy,
            body.strategy_build_id,
            body.request.unwrap_or(body.fields),
            count,
            expected_segment_seq,
        )
        .await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(if count.is_some() {
            json!(task)
        } else {
            json!(task[0])
        }),
    ))
}

async fn task_detail(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<BacktestTaskRecord>, ApiError> {
    in_study(manager, target, move |store, study| {
        let mut task = store.get_backtest_task_in_study(study.id, study.current_segment_seq, id)?;
        sanitize_error_opt(&principal, &mut task.error_message);
        Ok(task)
    })
    .await
}

async fn cancel(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<BacktestTaskRecord>, ApiError> {
    let mut task = manager
        .cancel_backtest_task_in_study_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut task.error_message);
    Ok(Json(task))
}

async fn logs(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiQuery(query): ApiQuery<LogQuery>,
) -> Result<Json<LogChunk>, ApiError> {
    Ok(Json(
        manager
            .read_backtest_task_logs(target, id, query.offset, query.limit)
            .await?,
    ))
}

async fn run_logs(
    State(manager): State<JobManager>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
    ApiQuery(query): ApiQuery<LogQuery>,
) -> Result<Json<LogChunk>, ApiError> {
    Ok(Json(
        manager
            .read_backtest_run_logs(target, run_id, query.offset, query.limit)
            .await?,
    ))
}

#[expect(
    clippy::float_arithmetic,
    reason = "Population statistics of dimensionless return and risk metrics"
)]
fn phase_stat(rows: &[Value], key: &str) -> Value {
    let mut values = rows
        .iter()
        .enumerate()
        .filter_map(|(offset, row)| row["metrics"][key].as_f64().map(|v| (offset, v)));
    let Some(first) = values.next() else {
        return json!({
            "count": 0, "mean": null, "stddev": null, "min": null, "max": null,
            "min_offset": null, "max_offset": null, "spread": null
        });
    };
    let (mut low, mut high) = (first, first);
    let (mut n, mut mean, mut m2) = (1usize, first.1, 0.0);
    for pair in values {
        if pair.1 < low.1 {
            low = pair;
        }
        if pair.1 > high.1 {
            high = pair;
        }
        n += 1;
        let delta = pair.1 - mean;
        mean += delta / n as f64;
        m2 += delta * (pair.1 - mean);
    }
    json!({
        "count": n,
        "mean": mean,
        "stddev": (m2 / n as f64).sqrt(),
        "min": low.1,
        "max": high.1,
        "min_offset": low.0,
        "max_offset": high.0,
        "spread": high.1 - low.1,
    })
}

async fn backtest_group(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, group_id)): ApiPath<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    in_study(manager, target, move |store, study| {
        let entries =
            store.list_phase_group_in_study(study.id, study.current_segment_seq, &group_id)?;
        let mut task_ids = Vec::with_capacity(entries.len());
        let mut run_ids = Vec::new();
        let mut phases = Vec::with_capacity(entries.len());
        let mut all_completed = true;
        for (idx, (mut task, summary_opt)) in entries.into_iter().enumerate() {
            sanitize_error_opt(&principal, &mut task.error_message);
            task_ids.push(task.id);
            let offset = task.request.phase.as_ref().map_or(idx as u8, |p| p.offset);
            if let Some(summary) = summary_opt {
                run_ids.push(summary.id);
                phases.push(json!({
                    "offset": offset,
                    "task_id": task.id,
                    "run_id": summary.id,
                    "status": task.status,
                    "start_date": summary.start_date,
                    "end_date": summary.end_date,
                    "trading_days": summary.metrics.trading_days,
                    "metrics": summary.metrics,
                    "holdings_attribution": summary.holdings_attribution,
                }));
            } else {
                all_completed = false;
                phases.push(json!({
                    "offset": offset,
                    "task_id": task.id,
                    "run_id": task.run_id,
                    "status": task.status,
                    "error_message": task.error_message,
                }));
            }
        }
        let phase_sweep_summary = if all_completed && !phases.is_empty() {
            let mut stats = json!({});
            for key in ["cagr", "sharpe", "max_drawdown", "calmar", "turnover"] {
                stats[key] = phase_stat(&phases, key);
            }
            json!({
                "phases": phases,
                "statistics": stats,
                "best_phase": stats["cagr"]["max_offset"],
                "worst_phase": stats["cagr"]["min_offset"],
                "cagr_spread": stats["cagr"]["spread"],
                "sharpe_spread": stats["sharpe"]["spread"],
            })
        } else {
            Value::Null
        };
        Ok(json!({
            "group_id": group_id,
            "task_ids": task_ids,
            "run_ids": run_ids,
            "completed": all_completed,
            "phase_sweep_summary": phase_sweep_summary,
            "phases": phases,
        }))
    })
    .await
}

async fn run_summary(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<qsuite_backtest_store::BacktestRunSummary>, ApiError> {
    in_study(manager, target, move |store, study| {
        Ok(store.get_run_summary_in_study(study.id, study.current_segment_seq, id)?)
    })
    .await
}

async fn runs(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<ListParams>,
) -> Result<Json<BacktestRunPage>, ApiError> {
    let limit = page_limit(query.limit)?;
    let tags = qsuite_factor_types::meta::parse_tag_filter(query.tag.as_deref())
        .map_err(JobsError::Invalid)?;
    let sort = query
        .sort
        .as_deref()
        .map(|s| s.parse::<BacktestExperimentSort>())
        .transpose()
        .map_err(JobsError::Invalid)?
        .unwrap_or_default();
    let use_filtered = !tags.is_empty()
        || query.strategy.is_some()
        || query.factor.is_some()
        || query.include_archived.is_some()
        || query.sort.is_some();
    in_study(manager, target, move |store, study| {
        let segment = query.segment(&study)?;
        if use_filtered {
            let filter = BacktestListFilter {
                segment_seq: segment,
                query: query.q,
                tags,
                strategy: query.strategy,
                factor: query.factor,
                include_archived: query.include_archived.unwrap_or(false),
                sort,
            };
            Ok(store.list_runs_page_in_study_filtered(
                study.id,
                study.current_segment_seq,
                &filter,
                limit,
                query.offset.unwrap_or_default(),
            )?)
        } else {
            Ok(store.list_runs_page_in_study(
                study.id,
                study.current_segment_seq,
                segment,
                query.q.as_deref(),
                limit,
                query.offset.unwrap_or_default(),
            )?)
        }
    })
    .await
}

async fn experiments(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<ListParams>,
) -> Result<Json<BacktestExperimentPage>, ApiError> {
    let limit = page_limit(query.limit)?;
    let tags = qsuite_factor_types::meta::parse_tag_filter(query.tag.as_deref())
        .map_err(JobsError::Invalid)?;
    let sort = query
        .sort
        .as_deref()
        .map(|s| s.parse::<BacktestExperimentSort>())
        .transpose()
        .map_err(JobsError::Invalid)?
        .unwrap_or_default();
    in_study(manager, target, move |store, study| {
        let filter = BacktestListFilter {
            segment_seq: query.segment(&study)?,
            query: query.q,
            tags,
            strategy: query.strategy,
            factor: query.factor,
            include_archived: query.include_archived.unwrap_or(false),
            sort,
        };
        Ok(store.list_experiments_page_in_study(
            study.id,
            study.current_segment_seq,
            &filter,
            limit,
            query.offset.unwrap_or_default(),
        )?)
    })
    .await
}

async fn resolve_target(
    State(manager): State<JobManager>,
    ApiPath((target, exp_target)): ApiPath<(String, String)>,
) -> Result<Json<ResolvedBacktestTarget>, ApiError> {
    in_study(manager, target, move |store, study| {
        Ok(store.resolve_target_in_study(study.id, study.current_segment_seq, &exp_target)?)
    })
    .await
}

async fn update_target_meta(
    State(manager): State<JobManager>,
    ApiPath((target, exp_target)): ApiPath<(String, String)>,
    ApiJson(input): ApiJson<UpdateBacktestMetaInput>,
) -> Result<Json<ResolvedBacktestTarget>, ApiError> {
    in_study(manager, target, move |store, study| {
        Ok(store.update_target_meta_in_study(
            study.id,
            study.current_segment_seq,
            &exp_target,
            &input,
        )?)
    })
    .await
}

#[derive(Deserialize)]
struct CompareTargetsParams {
    targets: String,
    baseline: Option<String>,
    sort: Option<String>,
}

#[allow(clippy::float_arithmetic)]
fn opt_delta(base: Option<f64>, val: Option<f64>) -> Option<f64> {
    let diff = val? - base?;
    diff.is_finite().then_some(diff)
}

async fn compare_targets(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<CompareTargetsParams>,
) -> Result<Json<Value>, ApiError> {
    let raw_targets: Vec<String> = query
        .targets
        .split(',')
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();
    if !(2..=64).contains(&raw_targets.len()) {
        return Err(JobsError::Invalid("compare-targets requires 2 to 64 targets".into()).into());
    }
    let sort_field = query
        .sort
        .as_deref()
        .map(|s| s.parse::<BacktestExperimentSort>())
        .transpose()
        .map_err(JobsError::Invalid)?;
    let baseline_target = query
        .baseline
        .clone()
        .unwrap_or_else(|| raw_targets[0].clone());
    in_study(manager, target, move |store, study| {
        let mut resolved = Vec::with_capacity(raw_targets.len());
        let mut seen = std::collections::HashSet::new();
        for t in &raw_targets {
            let item = store.resolve_target_in_study(study.id, study.current_segment_seq, t)?;
            let summary = match &item {
                ResolvedBacktestTarget::Single { summary, .. }
                | ResolvedBacktestTarget::Group { summary, .. } => summary.clone(),
            };
            let canonical_key = format!("{}:{}", summary.kind, summary.id);
            if !seen.insert(canonical_key) {
                return Err(JobsError::Invalid(format!(
                    "duplicate target in compare-targets: '{t}'"
                )));
            }
            resolved.push(summary);
        }
        let base_item =
            store.resolve_target_in_study(study.id, study.current_segment_seq, &baseline_target)?;
        let base = match base_item {
            ResolvedBacktestTarget::Single { summary, .. }
            | ResolvedBacktestTarget::Group { summary, .. } => summary,
        };
        let base_key = format!("{}:{}", base.kind, base.id);
        let mut warnings = Vec::<String>::new();
        let mut rows = Vec::with_capacity(resolved.len());
        for s in resolved {
            let is_base = format!("{}:{}", s.kind, s.id) == base_key;
            let mut row_warnings = Vec::<String>::new();
            if !is_base {
                if s.segment_seq != base.segment_seq {
                    row_warnings.push(format!(
                        "segment_seq differs (baseline={:?}, target={:?})",
                        base.segment_seq, s.segment_seq
                    ));
                }
                if s.start_date != base.start_date || s.end_date != base.end_date {
                    row_warnings.push(format!(
                        "date range differs (baseline={}..{}, target={}..{})",
                        base.start_date, base.end_date, s.start_date, s.end_date
                    ));
                }
                for field in ["slippage_bps", "slippage_ticks", "risk_free_rate"] {
                    if s.config.get(field) != base.config.get(field) {
                        row_warnings.push(format!(
                            "{field} differs (baseline={}, target={})",
                            base.config.get(field).unwrap_or(&Value::Null),
                            s.config.get(field).unwrap_or(&Value::Null)
                        ));
                    }
                }
                for w in &row_warnings {
                    warnings.push(format!("{}: {w}", s.name.as_deref().unwrap_or(&s.id)));
                }
            }
            let delta = json!({
                "cagr": opt_delta(base.cagr.mean, s.cagr.mean),
                "sharpe": opt_delta(base.sharpe.mean, s.sharpe.mean),
                "max_drawdown": opt_delta(base.max_drawdown.mean, s.max_drawdown.mean),
                "calmar": opt_delta(base.calmar.mean, s.calmar.mean),
                "turnover": opt_delta(base.turnover.mean, s.turnover.mean),
            });
            rows.push(json!({
                "id": s.id,
                "kind": s.kind,
                "name": s.name,
                "tags": s.tags,
                "phases_completed": s.phases_completed,
                "phases_expected": s.phases_expected,
                "is_baseline": is_base,
                "cagr": s.cagr,
                "sharpe": s.sharpe,
                "max_drawdown": s.max_drawdown,
                "calmar": s.calmar,
                "turnover": s.turnover,
                "capacity_wan": s.capacity_wan,
                "delta": delta,
                "warnings": row_warnings,
            }));
        }
        if let Some(sf) = sort_field {
            let cmp_desc = |a: Option<f64>, b: Option<f64>| match (a, b) {
                (Some(x), Some(y)) => y.total_cmp(&x),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            let cmp_asc = |a: Option<f64>, b: Option<f64>| match (a, b) {
                (Some(x), Some(y)) => x.total_cmp(&y),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            };
            rows.sort_by(|a, b| match sf {
                BacktestExperimentSort::Created => std::cmp::Ordering::Equal,
                BacktestExperimentSort::Sharpe => {
                    cmp_desc(a["sharpe"]["mean"].as_f64(), b["sharpe"]["mean"].as_f64())
                }
                BacktestExperimentSort::Calmar => {
                    cmp_desc(a["calmar"]["mean"].as_f64(), b["calmar"]["mean"].as_f64())
                }
                BacktestExperimentSort::Cagr => {
                    cmp_desc(a["cagr"]["mean"].as_f64(), b["cagr"]["mean"].as_f64())
                }
                BacktestExperimentSort::Maxdd => cmp_asc(
                    a["max_drawdown"]["mean"].as_f64(),
                    b["max_drawdown"]["mean"].as_f64(),
                ),
            });
        }
        Ok(json!({
            "baseline_id": base.id,
            "baseline_kind": base.kind,
            "baseline_name": base.name,
            "rows": rows,
            "warnings": warnings,
        }))
    })
    .await
}

#[derive(Deserialize)]
struct CompareParams {
    ids: String,
}

async fn summaries(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<CompareParams>,
) -> Result<Json<Vec<qsuite_backtest_store::BacktestRunSummary>>, ApiError> {
    if query.ids.trim().is_empty() {
        return Err(JobsError::Invalid("invalid run IDs".into()).into());
    }
    let ids = query
        .ids
        .split(',')
        .map(|s| s.trim().parse::<i64>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| JobsError::Invalid("invalid run IDs".into()))?;
    if !(1..=257).contains(&ids.len()) {
        return Err(
            JobsError::Invalid("summary query requires 1 to 257 distinct run IDs".into()).into(),
        );
    }
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    if ids.iter().any(|id| !seen.insert(*id)) {
        return Err(JobsError::Invalid("summary query requires distinct run IDs".into()).into());
    }
    in_study(manager, target, move |store, study| {
        Ok(store.list_run_summaries_by_ids_in_study(study.id, study.current_segment_seq, &ids)?)
    })
    .await
}

async fn compare(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<CompareParams>,
) -> Result<Json<Vec<BacktestCompareItem>>, ApiError> {
    let ids = query
        .ids
        .split(',')
        .map(|s| s.trim().parse::<i64>())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| JobsError::Invalid("invalid run IDs".into()))?;
    in_study(manager, target, move |store, study| {
        Ok(store.compare_runs_in_study(study.id, study.current_segment_seq, &ids)?)
    })
    .await
}

async fn detail(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<BacktestRunDetail>, ApiError> {
    in_study(manager, target, move |store, study| {
        Ok(store.get_run_detail_in_study(study.id, study.current_segment_seq, id)?)
    })
    .await
}

#[derive(serde::Serialize)]
struct RunExport {
    #[serde(flatten)]
    detail: BacktestRunDetail,
    trades: Vec<qsuite_backtest_store::StoredBacktestTrade>,
}
async fn export(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<RunExport>, ApiError> {
    in_study(manager, target, move |store, study| {
        let detail = store.get_run_detail_in_study(study.id, study.current_segment_seq, id)?;
        let trades = store
            .list_run_trades_in_study(
                study.id,
                study.current_segment_seq,
                id,
                None,
                None,
                detail.trade_count,
                0,
            )?
            .items;
        Ok(RunExport { detail, trades })
    })
    .await
}

async fn archive_part(
    State(manager): State<JobManager>,
    ApiPath((target, id, kind, part)): ApiPath<(String, i64, String, usize)>,
) -> Result<Json<Value>, ApiError> {
    blocking(move || {
        let result = manager.read_archive_part(&target, id, &kind, part)?;
        let value = match result {
            Some((text, count)) => json!({"part":part,"count":count,"text":text}),
            None => json!({"unavailable":true}),
        };
        Ok::<_, JobsError>(Json(value))
    })
    .await
}

async fn delete(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Value>, ApiError> {
    blocking(move || {
        manager.db_pool().write_tx(|tx| {
            let study = qsuite_factor_store::FactorStore::resolve_study_in(tx, Some(&target))?;
            if study.status != StudyStatus::Active {
                return Err(JobsError::Conflict(
                    "课题已结束或已作废，不可删除回测记录".into(),
                ));
            }
            if study.phase_segment_seq(PhaseKind::HoldoutAudit) == Some(study.current_segment_seq) {
                return Err(JobsError::Conflict("样本外验收阶段禁止删除回测记录".into()));
            }
            BacktestStore::delete_run_in_study_in(tx, study.id, study.current_segment_seq, id)?;
            Ok::<_, JobsError>(())
        })?;
        Ok::<_, JobsError>(Json(json!({"deleted": true, "id": id})))
    })
    .await
}

#[derive(Deserialize)]
struct HoldoutListParams {
    q: Option<String>,
    strategy_id: Option<i64>,
    sort: Option<BacktestRunSort>,
    order: Option<BacktestSortOrder>,
    limit: Option<usize>,
    offset: Option<usize>,
}

impl HoldoutListParams {
    fn into_query(
        self,
        default_limit: usize,
    ) -> std::result::Result<ListHoldoutBacktestsQuery, ApiError> {
        let limit = match self.limit {
            Some(v) => page_limit(Some(v))?,
            None => default_limit,
        };
        Ok(ListHoldoutBacktestsQuery {
            query: self.q,
            strategy_id: self.strategy_id,
            sort: self.sort.unwrap_or_default(),
            order: self.order.unwrap_or_default(),
            limit,
            offset: self.offset.unwrap_or(0),
        })
    }
}

fn require_holdout_segments(study: &StudyRecord) -> qsuite_jobs::Result<(i32, i32)> {
    let bt_seq = study
        .phase_segment_seq(PhaseKind::StrategyBacktest)
        .ok_or_else(|| JobsError::Invalid("该课题未启用策略回测环节".into()))?;
    let holdout_seq = study
        .phase_segment_seq(PhaseKind::HoldoutAudit)
        .ok_or_else(|| JobsError::Invalid("该课题未启用样本外验收环节".into()))?;
    if study.current_segment_seq < holdout_seq {
        return Err(JobsError::Conflict("样本外验收阶段尚未开启".into()));
    }
    Ok((bt_seq, holdout_seq))
}

async fn holdout_candidates(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<HoldoutListParams>,
) -> Result<Json<HoldoutBacktestCandidatePage>, ApiError> {
    let q = params.into_query(20)?;
    in_study(manager, target, move |store, study| {
        let (bt_seq, holdout_seq) = require_holdout_segments(&study)?;
        Ok(store.list_holdout_candidates_in_study(study.id, bt_seq, holdout_seq, &q)?)
    })
    .await
}

async fn holdout_pairs(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<HoldoutListParams>,
) -> Result<Json<HoldoutBacktestPairPage>, ApiError> {
    let q = params.into_query(50)?;
    in_study(manager, target, move |store, study| {
        let (_, holdout_seq) = require_holdout_segments(&study)?;
        Ok(store.list_holdout_pairs_in_study(study.id, holdout_seq, &q)?)
    })
    .await
}

async fn holdout_pair_detail(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<HoldoutBacktestPairDetail>, ApiError> {
    in_study(manager, target, move |store, study| {
        let (_, holdout_seq) = require_holdout_segments(&study)?;
        Ok(store.get_holdout_pair_detail_in_study(study.id, holdout_seq, id)?)
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitHoldoutReplaysBody {
    source_run_ids: Vec<i64>,
}

async fn submit_holdout_replays(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<SubmitHoldoutReplaysBody>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let tasks = manager
        .submit_holdout_backtest_replays_for_actor(
            &principal.task_actor(),
            target,
            body.source_run_ids,
        )
        .await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "tasks": tasks }))))
}

#[derive(Deserialize)]
struct TradeParams {
    q: Option<String>,
    side: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn trades(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiQuery(query): ApiQuery<TradeParams>,
) -> Result<Json<BacktestTradePage>, ApiError> {
    let limit = page_limit(query.limit)?;
    in_study(manager, target, move |store, study| {
        Ok(store.list_run_trades_in_study(
            study.id,
            study.current_segment_seq,
            id,
            query.q.as_deref(),
            query.side.as_deref(),
            limit,
            query.offset.unwrap_or_default(),
        )?)
    })
    .await
}
