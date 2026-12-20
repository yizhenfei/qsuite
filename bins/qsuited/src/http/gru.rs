use super::*;
use qsuite_factor_store::{GruMiningAttemptRecord, GruMiningRunRecord as Run};

pub(super) async fn start(
    State(m): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<qsuite_jobs::StartGruRun>,
) -> Result<(StatusCode, Json<Run>), ApiError> {
    Ok((
        StatusCode::CREATED,
        Json(m.start_gru_run(target, body).await?),
    ))
}
pub(super) async fn list(
    State(m): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<Run>>, ApiError> {
    Ok(Json(
        blocking(move || {
            let store = factor_store(&m);
            let study = store.resolve_study(Some(&target))?;
            store.list_gru_mining_runs(Some(study.id))
        })
        .await?,
    ))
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
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Detail>, ApiError> {
    let live_progress = m.gru_live_progress(id);
    let (run, attempts) = blocking(move || factor_store(&m).gru_run_detail(&target, id)).await?;
    Ok(Json(Detail {
        run,
        attempts,
        live_progress,
    }))
}
pub(super) async fn cancel(
    State(m): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Run>, ApiError> {
    Ok(Json(m.cancel_gru_run(target, id).await?))
}
