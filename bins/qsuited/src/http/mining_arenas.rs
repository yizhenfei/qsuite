use super::*;
use qsuite_factor_service::{
    ArenaGatePatch, ArenaImportDetail, ArenaImportOptions, ArenaImportOutcome, ArenaImportRunPage,
    ArenaImportRunRecord, CreateMiningArenaInput, FactorKind, FactorSortField, FactorSortOrder,
    GpMiningRunRecord, GruMiningAttemptRecord, GruMiningRunRecord, ListMiningArenaFactorsQuery,
    ListMiningArenasQuery, MiningArenaDetail, MiningArenaFactorOrigin, MiningArenaFactorPage,
    MiningArenaFactorStatus, MiningArenaPage, MiningArenaRecord, MiningArenaStatus,
    UpdateMiningArenaInput,
};
use qsuite_factor_types::gate::deserialize_override;
use qsuite_jobs::{
    FactorEvalJobRecord, GpMiningRunDetailResponse, StartGpRun, StartGruRun, SubmitFactorEval,
};

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/mining-arenas", get(list).post(create))
        .route("/mining-arenas/{target}", get(detail).put(update))
        .route("/mining-arenas/{target}/factors", get(list_factors))
        .route("/mining-arenas/{target}/rejections", get(list_rejections))
        .route(
            "/mining-arenas/{target}/factors/{factor}",
            put(update_factor_status),
        )
        .route("/mining-arenas/{target}/model-stats", get(model_stats))
        .route("/mining-arenas/{target}/factor-evals", post(submit_eval))
        .route(
            "/mining-arenas/{target}/factor-evals/{eval_id}",
            get(get_eval),
        )
        .route(
            "/mining-arenas/{target}/factor-evals/{eval_id}/cancel",
            post(cancel_eval),
        )
        .route(
            "/mining-arenas/{target}/gru-runs",
            get(list_gru_runs).post(start_gru_run),
        )
        .route(
            "/mining-arenas/{target}/gru-runs/{run_id}",
            get(gru_run_detail),
        )
        .route(
            "/mining-arenas/{target}/gru-runs/{run_id}/cancel",
            post(cancel_gru_run),
        )
        .route("/gru-runs", get(list_all_arena_gru_runs))
        .route("/gp-runs", get(list_all_gp_runs))
        .route(
            "/mining-arenas/{target}/gp-runs",
            get(list_gp_runs).post(start_gp_run),
        )
        .route(
            "/mining-arenas/{target}/gp-runs/{run_id}",
            get(gp_run_detail),
        )
        .route(
            "/mining-arenas/{target}/gp-runs/{run_id}/pause",
            post(pause_gp_run),
        )
        .route(
            "/mining-arenas/{target}/gp-runs/{run_id}/resume",
            post(resume_gp_run),
        )
        .route(
            "/mining-arenas/{target}/gp-runs/{run_id}/cancel",
            post(cancel_gp_run),
        )
        .route(
            "/mining-arenas/{target}/imports",
            get(list_imports).post(submit_import),
        )
        .route("/mining-arenas/{target}/imports/{run_id}", get(get_import))
        .route(
            "/mining-arenas/{target}/imports/{run_id}/cancel",
            post(cancel_import),
        )
}

#[derive(Deserialize, Default)]
struct ListRangesParams {
    market: Option<String>,
    status: Option<MiningArenaStatus>,
    universe: Option<String>,
    q: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list(
    State(manager): State<JobManager>,
    ApiQuery(params): ApiQuery<ListRangesParams>,
) -> Result<Json<MiningArenaPage>, ApiError> {
    let limit = page_limit(params.limit)?;
    let query = ListMiningArenasQuery {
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
        limit,
        offset: params.offset.unwrap_or(0),
    };
    Ok(Json(
        blocking(move || factor_service(&manager).arenas().list(&query)).await?,
    ))
}

fn default_market() -> String {
    "cn_a".into()
}
fn default_bar_interval() -> String {
    "1d".into()
}
fn default_min_list_days() -> i32 {
    60
}
fn default_neutralize() -> String {
    "sector".into()
}
fn default_exec_price() -> String {
    "open".into()
}

fn deserialize_double_option_f64<'de, D>(deserializer: D) -> Result<Option<Option<f64>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<f64>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateRangeBody {
    #[serde(default = "default_market")]
    market: String,
    #[serde(default = "default_bar_interval")]
    bar_interval: String,
    #[serde(default)]
    fee_bps: f64,
    name: String,
    #[serde(default)]
    description: String,
    universe: String,
    benchmark: String,
    #[serde(default = "default_min_list_days")]
    min_list_days: i32,
    #[serde(default = "default_neutralize")]
    neutralize: String,
    #[serde(default = "default_exec_price")]
    exec_price: String,
    start_date: String,
    end_date: String,
    #[serde(default)]
    ic_horizon: Option<u32>,
    #[serde(default)]
    max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    min_margin_bps: Option<f64>,
    #[serde(default)]
    min_rank_autocorr_1d: Option<f64>,
    #[serde(default)]
    min_rank_ic: Option<f64>,
    #[serde(default)]
    min_rank_ic_ann_ir: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_override")]
    min_ic_periods: Option<Option<usize>>,
    #[serde(default, deserialize_with = "deserialize_override")]
    min_positive_year_ratio: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_override")]
    max_single_year_pnl_share: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_override")]
    min_positive_month_ratio: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_override")]
    max_single_month_pnl_share: Option<Option<f64>>,
    #[serde(default)]
    min_corr_vol: Option<f64>,
    #[serde(default)]
    min_corr_size: Option<f64>,
    #[serde(default)]
    max_corr_vol: Option<f64>,
    #[serde(default)]
    max_abs_corr_vol: Option<f64>,
    #[serde(default)]
    max_corr_size: Option<f64>,
    #[serde(default)]
    max_abs_corr_size: Option<f64>,
}

async fn create(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<CreateRangeBody>,
) -> Result<(StatusCode, Json<MiningArenaRecord>), ApiError> {
    let record = blocking(move || {
        factor_service(&manager)
            .arenas()
            .create(CreateMiningArenaInput {
                market: &body.market,
                bar_interval: &body.bar_interval,
                fee_bps: body.fee_bps,
                name: &body.name,
                description: &body.description,
                universe: &body.universe,
                benchmark: &body.benchmark,
                min_list_days: body.min_list_days,
                neutralize: &body.neutralize,
                exec_price: &body.exec_price,
                start_date: &body.start_date,
                end_date: &body.end_date,
                ic_horizon: body.ic_horizon,
                max_two_sided_turnover: body.max_two_sided_turnover,
                min_margin_bps: body.min_margin_bps,
                min_rank_autocorr_1d: body.min_rank_autocorr_1d,
                min_rank_ic: body.min_rank_ic,
                min_rank_ic_ann_ir: body.min_rank_ic_ann_ir,
                min_ic_periods: body.min_ic_periods,
                min_positive_year_ratio: body.min_positive_year_ratio,
                max_single_year_pnl_share: body.max_single_year_pnl_share,
                min_positive_month_ratio: body.min_positive_month_ratio,
                max_single_month_pnl_share: body.max_single_month_pnl_share,
                min_corr_vol: body.min_corr_vol,
                min_corr_size: body.min_corr_size,
                max_corr_vol: body.max_corr_vol,
                max_abs_corr_vol: body.max_abs_corr_vol,
                max_corr_size: body.max_corr_size,
                max_abs_corr_size: body.max_abs_corr_size,
            })
    })
    .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn detail(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<MiningArenaDetail>, ApiError> {
    Ok(Json(
        blocking(move || factor_service(&manager).arenas().get(&target)).await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateRangeBody {
    bar_interval: Option<String>,
    fee_bps: Option<f64>,
    name: Option<String>,
    description: Option<String>,
    universe: Option<String>,
    benchmark: Option<String>,
    min_list_days: Option<i32>,
    neutralize: Option<String>,
    exec_price: Option<String>,
    start_date: Option<String>,
    end_date: Option<String>,
    ic_horizon: Option<u32>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    max_two_sided_turnover: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    min_margin_bps: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    min_rank_autocorr_1d: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    min_rank_ic: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    min_rank_ic_ann_ir: Option<Option<f64>>,
    #[serde(default)]
    min_ic_periods: ArenaGatePatch<usize>,
    #[serde(default)]
    min_positive_year_ratio: ArenaGatePatch<f64>,
    #[serde(default)]
    max_single_year_pnl_share: ArenaGatePatch<f64>,
    #[serde(default)]
    min_positive_month_ratio: ArenaGatePatch<f64>,
    #[serde(default)]
    max_single_month_pnl_share: ArenaGatePatch<f64>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    min_corr_vol: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    min_corr_size: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    max_corr_vol: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    max_abs_corr_vol: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    max_corr_size: Option<Option<f64>>,
    #[serde(default, deserialize_with = "deserialize_double_option_f64")]
    max_abs_corr_size: Option<Option<f64>>,
    status: Option<MiningArenaStatus>,
}

async fn update(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<UpdateRangeBody>,
) -> Result<Json<MiningArenaDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            manager.update_mining_arena(
                &target,
                UpdateMiningArenaInput {
                    bar_interval: body.bar_interval.as_deref(),
                    fee_bps: body.fee_bps,
                    name: body.name.as_deref(),
                    description: body.description.as_deref(),
                    universe: body.universe.as_deref(),
                    benchmark: body.benchmark.as_deref(),
                    min_list_days: body.min_list_days,
                    neutralize: body.neutralize.as_deref(),
                    exec_price: body.exec_price.as_deref(),
                    start_date: body.start_date.as_deref(),
                    end_date: body.end_date.as_deref(),
                    ic_horizon: body.ic_horizon,
                    max_two_sided_turnover: body.max_two_sided_turnover,
                    min_margin_bps: body.min_margin_bps,
                    min_rank_autocorr_1d: body.min_rank_autocorr_1d,
                    min_rank_ic: body.min_rank_ic,
                    min_rank_ic_ann_ir: body.min_rank_ic_ann_ir,
                    min_ic_periods: body.min_ic_periods,
                    min_positive_year_ratio: body.min_positive_year_ratio,
                    max_single_year_pnl_share: body.max_single_year_pnl_share,
                    min_positive_month_ratio: body.min_positive_month_ratio,
                    max_single_month_pnl_share: body.max_single_month_pnl_share,
                    min_corr_vol: body.min_corr_vol,
                    min_corr_size: body.min_corr_size,
                    max_corr_vol: body.max_corr_vol,
                    max_abs_corr_vol: body.max_abs_corr_vol,
                    max_corr_size: body.max_corr_size,
                    max_abs_corr_size: body.max_abs_corr_size,
                    status: body.status,
                },
            )
        })
        .await?,
    ))
}

#[derive(Deserialize, Default)]
struct ListRangeFactorsParams {
    kind: Option<FactorKind>,
    status: Option<MiningArenaFactorStatus>,
    origin: Option<MiningArenaFactorOrigin>,
    #[serde(alias = "job")]
    job_id: Option<i64>,
    #[serde(alias = "proposal")]
    proposal_id: Option<i64>,
    q: Option<String>,
    sort: Option<FactorSortField>,
    order: Option<FactorSortOrder>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_factors(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<ListRangeFactorsParams>,
) -> Result<Json<MiningArenaFactorPage>, ApiError> {
    let limit = page_limit(params.limit)?;
    let query = ListMiningArenaFactorsQuery {
        kind: params.kind,
        status: params.status,
        origin: params.origin,
        job_id: params.job_id,
        proposal_id: params.proposal_id,
        lineage_visibility: lineage_visibility(&principal),
        query: params.q.as_deref().and_then(non_blank).map(str::to_owned),
        sort: params.sort.unwrap_or(FactorSortField::UpdatedAt),
        order: params.order,
        limit,
        offset: params.offset.unwrap_or(0),
    };
    Ok(Json(
        blocking(move || {
            factor_service(&manager)
                .arenas()
                .list_factors(&target, &query)
        })
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateRangeFactorBody {
    status: MiningArenaFactorStatus,
    status_note: Option<String>,
}

async fn update_factor_status(
    State(manager): State<JobManager>,
    ApiPath((target, factor)): ApiPath<(String, String)>,
    ApiJson(body): ApiJson<UpdateRangeFactorBody>,
) -> Result<Json<Value>, ApiError> {
    blocking(move || {
        factor_service(&manager).arenas().update_factor_status(
            &target,
            &factor,
            body.status,
            body.status_note.as_deref(),
        )
    })
    .await?;
    Ok(Json(json!({"ok": true})))
}

#[derive(Deserialize, Default)]
struct ListRejectionsParams {
    origin: Option<qsuite_factor_service::ArenaRejectionOrigin>,
    reason: Option<qsuite_factor_service::ArenaRejectReason>,
    #[serde(alias = "job")]
    job_id: Option<i64>,
    #[serde(alias = "proposal")]
    proposal_id: Option<i64>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_rejections(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<ListRejectionsParams>,
) -> Result<Json<qsuite_factor_service::ArenaRejectionPage>, ApiError> {
    let limit = page_limit(params.limit)?;
    let query = qsuite_factor_service::ArenaRejectionQuery {
        origin: params.origin,
        reason: params.reason,
        job_id: params.job_id,
        proposal_id: params.proposal_id,
        lineage_visibility: lineage_visibility(&principal),
        limit,
        offset: params.offset.unwrap_or_default(),
    };
    Ok(Json(
        blocking(move || {
            factor_service(&manager)
                .arenas()
                .list_rejections(&target, &query)
        })
        .await?,
    ))
}

async fn model_stats(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<qsuite_jobs::store::MiningArenaModelStatsItem>>, ApiError> {
    Ok(Json(
        blocking(move || manager.list_mining_arena_model_stats(&target)).await?,
    ))
}

async fn submit_eval(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<SubmitFactorEval>,
) -> Result<(StatusCode, Json<FactorEvalJobRecord>), ApiError> {
    let job = blocking(move || manager.submit_range_factor_eval(&target, input)).await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn get_eval(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, eval_id)): ApiPath<(String, String)>,
) -> Result<Json<FactorEvalJobRecord>, ApiError> {
    let mut job = blocking(move || manager.get_range_factor_eval(&target, &eval_id)).await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

async fn cancel_eval(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, eval_id)): ApiPath<(String, String)>,
) -> Result<Json<FactorEvalJobRecord>, ApiError> {
    let mut job = manager.cancel_range_factor_eval(target, eval_id).await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

#[derive(Deserialize, Default)]
struct GruRunsQuery {
    mining_arena_id: Option<i64>,
    market: Option<String>,
}

async fn list_all_arena_gru_runs(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(query): ApiQuery<GruRunsQuery>,
) -> Result<Json<Vec<GruMiningRunRecord>>, ApiError> {
    let mut runs = blocking(move || {
        let market = query.market.as_deref().and_then(non_blank);
        factor_service(&manager)
            .list_gru_mining_runs_in_arena_filtered(query.mining_arena_id, market)
    })
    .await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}

async fn list_gru_runs(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<GruMiningRunRecord>>, ApiError> {
    let mut runs = blocking(move || {
        let store = factor_service(&manager);
        let range = store.get_mining_arena(&target)?.arena;
        store.list_gru_mining_runs_in_arena(Some(range.id))
    })
    .await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}

async fn start_gru_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<StartGruRun>,
) -> Result<(StatusCode, Json<GruMiningRunRecord>), ApiError> {
    Ok((
        StatusCode::ACCEPTED,
        Json(
            manager
                .start_range_gru_run_for_actor(&principal.task_actor(), target, body)
                .await?,
        ),
    ))
}

#[derive(Serialize)]
struct GruRunDetail {
    #[serde(flatten)]
    run: GruMiningRunRecord,
    attempts: Vec<GruMiningAttemptRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live_progress: Option<qsuite_jobs::GruLiveProgress>,
}

async fn gru_run_detail(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<GruRunDetail>, ApiError> {
    let live_progress = manager.gru_live_progress(run_id);
    let (mut run, attempts) =
        blocking(move || factor_service(&manager).gru_run_detail_in_arena(&target, run_id)).await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(GruRunDetail {
        run,
        attempts,
        live_progress,
    }))
}

async fn cancel_gru_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<GruMiningRunRecord>, ApiError> {
    let mut run = manager
        .cancel_range_gru_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

#[derive(Deserialize, Default)]
struct ListGpRunsParams {
    arena_id: Option<String>,
    market: Option<String>,
    status: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_all_gp_runs(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(params): ApiQuery<ListGpRunsParams>,
) -> Result<Json<Vec<GpMiningRunRecord>>, ApiError> {
    let limit = page_limit(params.limit)?;
    let market = params
        .market
        .as_deref()
        .and_then(non_blank)
        .map(|s| s.parse::<qsuite_core::MarketDomain>())
        .transpose()
        .map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid market".into(),
            )
        })?;
    let status = params
        .status
        .as_deref()
        .and_then(non_blank)
        .map(str::to_owned);
    if let Some(ref s) = status
        && !qsuite_jobs::gp_status_filter_valid(s)
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "invalid status filter".into(),
        ));
    }
    let arena_target = params
        .arena_id
        .as_deref()
        .and_then(non_blank)
        .map(str::to_owned);
    let mut runs = manager
        .list_gp_runs(
            arena_target,
            market,
            status,
            limit,
            params.offset.unwrap_or(0),
        )
        .await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}

async fn list_gp_runs(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<ListGpRunsParams>,
) -> Result<Json<Vec<GpMiningRunRecord>>, ApiError> {
    let limit = page_limit(params.limit)?;
    let status = params
        .status
        .as_deref()
        .and_then(non_blank)
        .map(str::to_owned);
    if let Some(ref s) = status
        && !qsuite_jobs::gp_status_filter_valid(s)
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "invalid status filter".into(),
        ));
    }
    let mut runs = manager
        .list_gp_runs(
            Some(target),
            None,
            status,
            limit,
            params.offset.unwrap_or(0),
        )
        .await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}

async fn start_gp_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    body: Result<axum::body::Bytes, axum::extract::rejection::BytesRejection>,
) -> Result<(StatusCode, Json<GpMiningRunRecord>), ApiError> {
    let bytes = body.map_err(|e| ApiError::new(e.status(), "invalid_json", e.body_text()))?;
    let body = StartGpRun::from_json(&bytes).map_err(decode_api_json_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(
            manager
                .start_range_gp_run_for_actor(&principal.task_actor(), target, body)
                .await?,
        ),
    ))
}

async fn gp_run_detail(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<GpMiningRunDetailResponse>, ApiError> {
    let mut res = manager.get_gp_run_detail(Some(target), run_id).await?;
    sanitize_error_opt(&principal, &mut res.detail.run.error_message);
    Ok(Json(res))
}

async fn pause_gp_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<GpMiningRunRecord>, ApiError> {
    let mut run = manager
        .pause_range_gp_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

async fn resume_gp_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<GpMiningRunRecord>, ApiError> {
    let mut run = manager
        .resume_range_gp_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

async fn cancel_gp_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<GpMiningRunRecord>, ApiError> {
    let mut run = manager
        .cancel_range_gp_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

fn default_import_kinds() -> Vec<FactorKind> {
    vec![FactorKind::Expr]
}

fn default_true() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SubmitImportBody {
    dry_run: bool,
    source_arena_ids: Option<Vec<String>>,
    source_study_id: Option<String>,
    factor_ids: Option<Vec<i64>>,
    #[serde(default = "default_import_kinds")]
    kinds: Vec<FactorKind>,
    exclude_sources: Vec<qsuite_factor_service::FactorSource>,
    exclude_field_groups: Vec<String>,
    max_discovery_end_date: Option<String>,
    recheck_rejected: bool,
    #[serde(default = "default_true")]
    record_rejections: bool,
    max_abs_rank_corr: Option<f64>,
}

impl Default for SubmitImportBody {
    fn default() -> Self {
        Self {
            dry_run: false,
            source_arena_ids: None,
            source_study_id: None,
            factor_ids: None,
            kinds: default_import_kinds(),
            exclude_sources: Vec::new(),
            exclude_field_groups: Vec::new(),
            max_discovery_end_date: None,
            recheck_rejected: false,
            record_rejections: true,
            max_abs_rank_corr: None,
        }
    }
}

impl SubmitImportBody {
    fn into_options(self) -> ArenaImportOptions {
        ArenaImportOptions {
            source_arena_ids: self.source_arena_ids,
            source_study_id: self.source_study_id,
            factor_ids: self.factor_ids,
            kinds: self.kinds,
            exclude_sources: self.exclude_sources,
            exclude_field_groups: self.exclude_field_groups,
            max_discovery_end_date: self.max_discovery_end_date,
            recheck_rejected: self.recheck_rejected,
            record_rejections: self.record_rejections,
            max_abs_rank_corr: self.max_abs_rank_corr,
        }
    }
}

async fn submit_import(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<SubmitImportBody>,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse;
    let dry_run = body.dry_run;
    let options = body.into_options();
    if dry_run {
        let preview = manager.preview_mining_arena_import(target, options).await?;
        Ok((StatusCode::OK, Json(preview)).into_response())
    } else {
        let mut run = manager
            .start_mining_arena_import_for_actor(&principal.task_actor(), target, options)
            .await?;
        sanitize_error_opt(&principal, &mut run.error_message);
        Ok((StatusCode::ACCEPTED, Json(run)).into_response())
    }
}

#[derive(Deserialize, Default)]
struct ListImportsParams {
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_imports(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<ListImportsParams>,
) -> Result<Json<ArenaImportRunPage>, ApiError> {
    let limit = page_limit(params.limit)?;
    let mut page = manager
        .list_mining_arena_imports(target, limit, params.offset.unwrap_or(0))
        .await?;
    for run in &mut page.items {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(page))
}

#[derive(Deserialize, Default)]
struct GetImportParams {
    outcome: Option<ArenaImportOutcome>,
    items_limit: Option<usize>,
    items_offset: Option<usize>,
}

async fn get_import(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
    ApiQuery(params): ApiQuery<GetImportParams>,
) -> Result<Json<ArenaImportDetail>, ApiError> {
    let items_limit = page_limit(params.items_limit)?;
    let mut detail = manager
        .get_mining_arena_import(
            target,
            run_id,
            params.outcome,
            items_limit,
            params.items_offset.unwrap_or(0),
        )
        .await?;
    sanitize_error_opt(&principal, &mut detail.run.error_message);
    Ok(Json(detail))
}

async fn cancel_import(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<ArenaImportRunRecord>, ApiError> {
    let mut run = manager
        .cancel_mining_arena_import_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}
