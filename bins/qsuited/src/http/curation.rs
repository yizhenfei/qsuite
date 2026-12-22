use super::*;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/curation/stats", get(curation_stats))
        .route("/curation/run", post(run_curation))
        .route("/curation/tasks/{id}", get(get_curation_task))
        .route("/curation/runs/{id}", get(get_curation_run))
        .route("/factors/{target}/curation", get(get_factor_curation))
        .route(
            "/factors/{target}/curation-override",
            put(set_curation_override),
        )
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CurationStatsQuery {
    market: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RunCurationBody {
    market: Option<String>,
    mode: Option<CurationRunMode>,
    anchor_config: Option<qsuite_factor_types::CurationAnchorConfig>,
    batch_size: Option<usize>,
    wait: Option<bool>,
}

fn parse_optional_market(raw: Option<&str>) -> Result<Option<qsuite_core::MarketDomain>, ApiError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(None),
        Some(s) => s
            .parse::<qsuite_core::MarketDomain>()
            .map(Some)
            .map_err(|e| ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", e.to_string())),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideBody {
    #[serde(rename = "override", deserialize_with = "Option::deserialize")]
    value: Option<CurationOverride>,
}

async fn curation_stats(
    State(manager): State<JobManager>,
    ApiQuery(query): ApiQuery<CurationStatsQuery>,
) -> Result<Json<CurationStats>, ApiError> {
    let market = parse_optional_market(query.market.as_deref())?;
    Ok(Json(
        blocking(move || factor_service(&manager).curation().stats_for_market(market)).await?,
    ))
}

async fn run_curation(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    DefaultJson(body): DefaultJson<RunCurationBody>,
) -> Result<(StatusCode, Json<qsuite_jobs::CurationTask>), ApiError> {
    let wait = resolve_wait(query.wait, body.wait)?;
    let market =
        parse_optional_market(body.market.as_deref())?.unwrap_or(qsuite_core::MarketDomain::CnA);
    let mut run = manager
        .trigger_curation_with_options(
            &principal.task_actor(),
            market,
            body.mode.unwrap_or(CurationRunMode::Incremental),
            body.anchor_config,
            body.batch_size,
            wait,
        )
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    let status = if wait {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status, Json(run)))
}

async fn get_curation_task(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<qsuite_jobs::CurationTask>, ApiError> {
    let mut task = blocking(move || manager.get_curation_task(id)).await?;
    sanitize_error_opt(&principal, &mut task.error_message);
    Ok(Json(task))
}

async fn get_curation_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<CurationRunRecord>, ApiError> {
    let mut run = blocking(move || factor_service(&manager).curation().get_run(id)).await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

async fn get_factor_curation(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<FactorCurationDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            factor_service(&manager)
                .curation()
                .get_factor_curation_detail(&target)
        })
        .await?,
    ))
}

async fn set_curation_override(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<OverrideBody>,
) -> Result<Json<FactorCurationRecord>, ApiError> {
    Ok(Json(
        blocking(move || {
            factor_service(&manager)
                .curation()
                .set_override(&target, body.value)
        })
        .await?,
    ))
}
