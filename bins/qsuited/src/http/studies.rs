use super::*;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/study-templates", get(study_templates))
        .route("/studies", get(list_studies).post(create_study))
        .route("/studies/{target}", get(get_study).put(update_study))
        .route("/studies/{target}/set-default", post(set_default_study))
        .route("/studies/{target}/advance", post(advance_study))
        .route(
            "/studies/{target}/holdout-evals",
            post(submit_holdout_evals),
        )
        .route("/studies/{target}/seed", post(seed_study))
        .route("/studies/{target}/seed-runs", get(list_seed_runs))
        .route("/studies/{target}/seed-runs/{run_id}", get(get_seed_run))
        .route(
            "/studies/{target}/seed-runs/{run_id}/cancel",
            post(cancel_seed_run),
        )
        .route(
            "/studies/{target}/seed-runs/{run_id}/retry",
            post(retry_seed_run),
        )
        .route(
            "/studies/{target}/single-factor-benchmark",
            get(single_factor_benchmark),
        )
}

async fn study_templates(
    State(manager): State<JobManager>,
) -> Result<Json<Vec<StudyTemplateRecord>>, ApiError> {
    Ok(Json(
        blocking(move || factor_service(&manager).list_study_templates()).await?,
    ))
}

#[derive(Deserialize)]
struct ListStudiesParams {
    market: Option<String>,
    status: Option<StudyStatus>,
    universe: Option<String>,
    q: Option<String>,
    sort: Option<StudySortField>,
    order: Option<FactorSortOrder>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_studies(
    State(manager): State<JobManager>,
    ApiQuery(params): ApiQuery<ListStudiesParams>,
) -> Result<Json<StudyPage>, ApiError> {
    let query = ListStudiesQuery {
        market: params
            .market
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        status: params.status,
        universe: params
            .universe
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        query: params.q.as_deref().and_then(non_blank).map(str::to_owned),
        sort: params.sort,
        order: params.order,
        limit: page_limit(params.limit)?,
        offset: params.offset.unwrap_or_default(),
    };
    Ok(Json(
        blocking(move || factor_service(&manager).list_studies_page(&query)).await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateStudyBody {
    market: Option<String>,
    bar_interval: Option<String>,
    fee_bps: Option<f64>,
    name: String,
    #[serde(default)]
    description: String,
    universe: String,
    benchmark: Option<String>,
    min_list_days: Option<i32>,
    neutralize: Option<String>,
    exec_price: Option<String>,
    segments: Vec<StudySegmentInput>,
    phases: Vec<StudyPhaseBinding>,
    #[serde(default)]
    ignore_discovery_watermark: Option<bool>,
    #[serde(default)]
    holdout_policy: Option<qsuite_factor_service::HoldoutCombinePolicy>,
    #[serde(default)]
    set_default: bool,
}

async fn create_study(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiJson(body): ApiJson<CreateStudyBody>,
) -> Result<(StatusCode, Json<StudyRecord>), ApiError> {
    auth::authorize_create_study(principal.role, body.set_default)
        .map_err(|msg| ApiError(StatusCode::FORBIDDEN, "forbidden_role", msg.into()))?;
    let study = blocking(move || {
        let market = body.market.as_deref().and_then(non_blank).unwrap_or("cn_a");
        let is_crypto = market == "crypto";
        let universe = body.universe.trim();
        let benchmark = body.benchmark.as_deref().unwrap_or_else(|| {
            if is_crypto {
                "BTCUSDT.BINANCE"
            } else if universe.parse::<qsuite_core::SecurityId>().is_ok() {
                universe
            } else {
                "000300.SH"
            }
        });
        let bar_interval = body
            .bar_interval
            .as_deref()
            .and_then(non_blank)
            .unwrap_or(if is_crypto { "1h" } else { "1d" });
        let fee_bps = body.fee_bps.unwrap_or(if is_crypto { 5.0 } else { 0.0 });
        let neutralize = body
            .neutralize
            .as_deref()
            .and_then(non_blank)
            .unwrap_or(if is_crypto { "none" } else { "market" });
        let min_list_days = body.min_list_days.unwrap_or(if is_crypto { 0 } else { 60 });
        factor_service(&manager).create_study(CreateStudyInput {
            market,
            bar_interval,
            fee_bps,
            name: &body.name,
            description: &body.description,
            universe,
            benchmark,
            min_list_days,
            neutralize,
            exec_price: body.exec_price.as_deref().unwrap_or("open"),
            segments: &body.segments,
            phases: &body.phases,
            ignore_discovery_watermark: body.ignore_discovery_watermark.unwrap_or(false),
            holdout_policy: body.holdout_policy.unwrap_or_default(),
            set_default: body.set_default,
        })
    })
    .await?;
    Ok((StatusCode::CREATED, Json(study)))
}

#[derive(Serialize)]
struct StudyDetailResponse {
    #[serde(flatten)]
    detail: StudyDetail,
    active_task_counts: BTreeMap<qsuite_storage::tasks::TaskKind, u64>,
}

fn study_detail(manager: &JobManager, target: &str) -> Result<Json<StudyDetailResponse>, ApiError> {
    let (detail, active_task_counts) = manager.study_detail_snapshot(target)?;
    Ok(Json(StudyDetailResponse {
        detail,
        active_task_counts,
    }))
}

async fn get_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    blocking(move || study_detail(&manager, &target)).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateStudyBody {
    bar_interval: Option<String>,
    fee_bps: Option<f64>,
    name: Option<String>,
    description: Option<String>,
    status: Option<StudyStatus>,
    universe: Option<String>,
    benchmark: Option<String>,
    min_list_days: Option<i32>,
    neutralize: Option<String>,
    exec_price: Option<String>,
    segments: Option<Vec<StudySegmentInput>>,
    phases: Option<Vec<StudyPhaseBinding>>,
    #[serde(default)]
    ignore_discovery_watermark: Option<bool>,
    #[serde(default)]
    holdout_policy: Option<qsuite_factor_service::HoldoutCombinePolicy>,
}

async fn update_study(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<UpdateStudyBody>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    auth::authorize_update_study(principal.role, body.status.is_some())
        .map_err(|msg| ApiError(StatusCode::FORBIDDEN, "forbidden_role", msg.into()))?;
    blocking(move || {
        let updated = manager.update_study(
            &target,
            UpdateStudyInput {
                bar_interval: body.bar_interval.as_deref(),
                fee_bps: body.fee_bps,
                name: body.name.as_deref(),
                description: body.description.as_deref(),
                status: body.status,
                universe: body.universe.as_deref(),
                benchmark: body.benchmark.as_deref(),
                min_list_days: body.min_list_days,
                neutralize: body.neutralize.as_deref(),
                exec_price: body.exec_price.as_deref(),
                segments: body.segments.as_deref(),
                phases: body.phases.as_deref(),
                ignore_discovery_watermark: body.ignore_discovery_watermark,
                holdout_policy: body.holdout_policy,
            },
        )?;
        study_detail(&manager, &updated.id.to_string())
    })
    .await
}

async fn set_default_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    blocking(move || {
        let updated = factor_service(&manager).set_default_study(&target)?;
        study_detail(&manager, &updated.id.to_string())
    })
    .await
}

async fn advance_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    blocking(move || {
        let advanced = manager.advance_study(&target)?;
        study_detail(&manager, &advanced.id.to_string())
    })
    .await
}

async fn seed_study(
    ApiQuery(query): ApiQuery<WaitQuery>,
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    DefaultJson(options): DefaultJson<StudySeedOptions>,
) -> Result<(StatusCode, Json<StudySeedRunRecord>), ApiError> {
    let wait = resolve_wait(query.wait, None)?;
    let mut run = manager
        .start_study_seed_for_actor(&principal.task_actor(), target, options, wait)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok((
        if wait {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        },
        Json(run),
    ))
}

async fn list_seed_runs(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<StudySeedRunRecord>>, ApiError> {
    let mut runs = manager.list_study_seed_runs(target).await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}

async fn get_seed_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    let mut run = manager.get_study_seed_run(target, run_id).await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

async fn cancel_seed_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    let mut run = manager
        .cancel_study_seed_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

async fn retry_seed_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    let mut run = manager
        .retry_study_seed_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

#[derive(Deserialize)]
struct BenchmarkQuery {
    segment_seq: Option<i32>,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct SubmitHoldoutEvalsBody {
    signal_role: Option<StudySignalRole>,
}

async fn submit_holdout_evals(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    DefaultJson(body): DefaultJson<SubmitHoldoutEvalsBody>,
) -> Result<(StatusCode, Json<qsuite_jobs::HoldoutEvalSubmitResult>), ApiError> {
    let actor = principal.task_actor();
    let result =
        blocking(move || manager.submit_holdout_evals_for_actor(&actor, &target, body.signal_role))
            .await?;
    Ok((StatusCode::ACCEPTED, Json(result)))
}

async fn single_factor_benchmark(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<BenchmarkQuery>,
) -> Result<Json<Option<SingleFactorBenchmark>>, ApiError> {
    let benchmark = blocking(move || {
        let store = factor_service(&manager);
        let study = store.resolve_study(Some(&target))?;
        store.study_single_factor_benchmark(study.id, query.segment_seq)
    })
    .await?;
    Ok(Json(benchmark))
}
