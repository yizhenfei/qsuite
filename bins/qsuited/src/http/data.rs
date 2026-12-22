use super::*;
use axum::http::HeaderName;
use qsuite_jobs::{MarketStatsExportRecord, ScoreExportChunkRead, SubmitMarketStatsExport};
use qsuite_worker_proto::ExportScoreFormat;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/studies/{target}/data/index", get(index_data))
        .route(
            "/studies/{target}/data/market-stats",
            post(submit_market_stats),
        )
        .route(
            "/studies/{target}/data/market-stats/{job_id}",
            get(get_market_stats),
        )
        .route(
            "/studies/{target}/data/market-stats/{job_id}/cancel",
            post(cancel_market_stats),
        )
        .route(
            "/studies/{target}/data/market-stats/{job_id}/chunks/{part}",
            get(market_stats_chunk),
        )
}

#[derive(Deserialize)]
struct IndexDataQuery {
    symbols: String,
    start: String,
    end: Option<String>,
    #[serde(default = "default_format")]
    format: ExportScoreFormat,
}

fn default_format() -> ExportScoreFormat {
    ExportScoreFormat::Parquet
}

async fn index_data(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<IndexDataQuery>,
) -> Result<Response, ApiError> {
    let symbols: Vec<String> = query
        .symbols
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    let export = blocking(move || {
        manager.query_study_index_data(
            &target,
            &symbols,
            &query.start,
            query.end.as_deref(),
            query.format,
        )
    })
    .await?;
    let (content_type, fmt_str) = match export.format {
        ExportScoreFormat::Parquet => ("application/octet-stream", "parquet"),
        ExportScoreFormat::Csv => ("text/csv; charset=utf-8", "csv"),
    };
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, content_type.to_owned()),
            (
                HeaderName::from_static("x-study-id"),
                export.study_id.to_string(),
            ),
            (
                HeaderName::from_static("x-effective-end-date"),
                export.effective_end.to_string(),
            ),
            (
                HeaderName::from_static("x-unlocked-end-date"),
                export.unlocked_end_date.to_string(),
            ),
            (
                HeaderName::from_static("x-truncated-by-firewall"),
                export.truncated_by_firewall.to_string(),
            ),
            (
                HeaderName::from_static("x-row-count"),
                export.row_count.to_string(),
            ),
            (
                HeaderName::from_static("x-day-count"),
                export.day_count.to_string(),
            ),
            (HeaderName::from_static("x-file-sha256"), export.file_sha256),
            (HeaderName::from_static("x-format"), fmt_str.to_owned()),
        ],
        export.bytes,
    )
        .into_response())
}

async fn submit_market_stats(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<SubmitMarketStatsExport>,
) -> Result<(StatusCode, Json<MarketStatsExportRecord>), ApiError> {
    let actor = principal.task_actor();
    let rec =
        blocking(move || manager.submit_market_stats_export_for_actor(&actor, &target, input))
            .await?;
    let status = if rec.cache_hit {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status, Json(rec)))
}

async fn get_market_stats(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<MarketStatsExportRecord>, ApiError> {
    let mut rec = blocking(move || manager.get_market_stats_export(&target, &id)).await?;
    sanitize_error_opt(&principal, &mut rec.error);
    Ok(Json(rec))
}

async fn cancel_market_stats(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<MarketStatsExportRecord>, ApiError> {
    let mut rec = manager
        .cancel_market_stats_export_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut rec.error);
    Ok(Json(rec))
}

async fn market_stats_chunk(
    State(manager): State<JobManager>,
    ApiPath((target, id, part)): ApiPath<(String, String, usize)>,
) -> Result<Response, ApiError> {
    let res = blocking(move || manager.read_market_stats_export_chunk(&target, &id, part)).await?;
    match res {
        ScoreExportChunkRead::Ok { bytes, sha256 } => Ok((
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
                (HeaderName::from_static("x-chunk-sha256"), sha256),
            ],
            bytes,
        )
            .into_response()),
        ScoreExportChunkRead::Expired(msg) => Err(ApiError(StatusCode::GONE, "expired", msg)),
    }
}
