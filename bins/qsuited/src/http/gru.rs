use super::*;
use qsuite_factor_service::{GruMiningAttemptRecord, GruMiningRunRecord as Run};

pub(super) async fn start(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    ApiJson(body): ApiJson<qsuite_jobs::StartGruRun>,
) -> Result<(StatusCode, Json<Run>), ApiError> {
    reject_wait(query.wait)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(
            m.start_study_gru_combine_for_actor(&principal.task_actor(), target, body)
                .await?,
        ),
    ))
}
pub(super) async fn list(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<Run>>, ApiError> {
    let mut runs = blocking(move || {
        let store = factor_service(&m);
        let study = store.resolve_study(Some(&target))?;
        store.list_gru_mining_runs(Some(study.id))
    })
    .await?;
    for run in &mut runs {
        sanitize_error_opt(&principal, &mut run.error_message);
    }
    Ok(Json(runs))
}
#[derive(Serialize)]
pub(super) struct Detail {
    #[serde(flatten)]
    run: Run,
    attempts: Vec<GruMiningAttemptRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live_progress: Option<qsuite_jobs::GruLiveProgress>,
}
pub(super) async fn detail(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Detail>, ApiError> {
    let live_progress = m.gru_live_progress(id);
    let (mut run, attempts) =
        blocking(move || factor_service(&m).gru_run_detail(&target, id)).await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(Detail {
        run,
        attempts,
        live_progress,
    }))
}
pub(super) async fn cancel(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Run>, ApiError> {
    let mut run = m
        .cancel_study_gru_combine_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut run.error_message);
    Ok(Json(run))
}
