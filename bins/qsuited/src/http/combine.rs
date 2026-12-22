use super::*;
use axum::routing::patch;
use qsuite_factor_service::UpdateAssetMetaInput;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route(
            "/studies/{target}/combine-runs",
            get(list_combine_runs).post(start_combine_run),
        )
        .route(
            "/studies/{target}/combine-runs/dry-run",
            post(dry_run_combine_run),
        )
        .route(
            "/studies/{target}/combine-runs/{run_id}",
            get(get_combine_run),
        )
        .route(
            "/studies/{target}/combine-runs/{run_id}/meta",
            patch(update_combine_run_meta),
        )
        .route(
            "/studies/{target}/combine-runs/{run_id}/cancel",
            post(cancel_combine_run),
        )
}

#[derive(Deserialize)]
struct CombineRunsQuery {
    status: Option<CombineRunListFilter>,
    q: Option<String>,
    tag: Option<String>,
    include_archived: Option<bool>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_combine_runs(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<CombineRunsQuery>,
) -> Result<Json<Vec<StudyCombineRunRecord>>, ApiError> {
    let tags = qsuite_factor_types::meta::parse_tag_filter(query.tag.as_deref())
        .map_err(JobsError::Invalid)?;
    let mut runs = manager
        .list_study_combine_runs_with_meta(
            target,
            query.status,
            query.q.as_deref().and_then(non_blank).map(str::to_owned),
            tags,
            query.include_archived.unwrap_or(false),
            page_limit(query.limit)?,
            query.offset.unwrap_or(0),
        )
        .await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}

async fn dry_run_combine_run(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<CreateStudyCombineRunInput>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(manager.dry_run_study_combine(target, input).await?))
}

async fn start_combine_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    ApiJson(input): ApiJson<CreateStudyCombineRunInput>,
) -> Result<(StatusCode, Json<StudyCombineRunRecord>), ApiError> {
    let wait = resolve_wait(query.wait, None)?;
    let mut run = manager
        .start_study_combine_for_actor(&principal.task_actor(), target, input, wait)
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

async fn get_combine_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyCombineRunDetail>, ApiError> {
    let mut detail = manager.get_study_combine_run(target, run_id).await?;
    sanitize_error_opt(&principal, &mut detail.run.error_message);
    Ok(Json(detail))
}

async fn update_combine_run_meta(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
    ApiJson(input): ApiJson<UpdateAssetMetaInput>,
) -> Result<Json<StudyCombineRunRecord>, ApiError> {
    let mut run = manager
        .update_study_combine_run_meta(target, run_id, input)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}

async fn cancel_combine_run(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyCombineRunRecord>, ApiError> {
    let mut run = manager
        .cancel_study_combine_run_for_actor(&principal.task_actor(), target, run_id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}
