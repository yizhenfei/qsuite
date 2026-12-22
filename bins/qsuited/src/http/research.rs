use super::*;
use axum::Extension;
use qsuite_core::MarketDomain;
use qsuite_factor::{FactorSpec, check_factor_for_market};
use qsuite_factor_store::CreateFactorInput;
use qsuite_jobs::{
    FactorCorrRecord, FactorEvalJobRecord, FactorScoreExportRecord, ScoreExportChunkRead,
    SubmitFactorCorr, SubmitFactorEval, SubmitFactorScoreExport,
};
use qsuite_research::capabilities::{
    build_crypto_data_store_capabilities, build_data_store_capabilities,
    build_factor_dsl_capabilities_for_market,
};
use qsuite_strategy_compiler::{builtin_strategy_templates, embedded_sdk_files, sdk_fingerprint};
use qsuite_strategy_sdk::ABI_VERSION;
use sha2::{Digest, Sha256};

#[derive(Deserialize, Default)]
pub(super) struct CapabilitiesQuery {
    market: Option<String>,
}

pub(super) async fn capabilities(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(query): ApiQuery<CapabilitiesQuery>,
) -> Result<Json<Value>, ApiError> {
    let market = match query
        .market
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => Some(raw.parse::<MarketDomain>().map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "invalid_market",
                format!("invalid market {raw:?} (expected cn_a or crypto)"),
            )
        })?),
        None => None,
    };
    blocking(move || {
        let templates = builtin_strategy_templates()
            .into_iter()
            .map(|t| {
                json!({
                    "key": t.key, "name": t.name, "market": t.market,
                    "description": t.description, "is_default": t.is_default
                })
            })
            .collect::<Vec<_>>();
        let market_dir = manager.layout().market_dir();
        let mut data_store = build_data_store_capabilities(&market_dir);
        let mut crypto_data_store = build_crypto_data_store_capabilities(&market_dir);
        if !principal.task_actor().is_admin() {
            data_store.error = data_store
                .error
                .map(|e| qsuite_jobs::sanitize_public_text(&e));
            crypto_data_store.error = crypto_data_store
                .error
                .map(|e| qsuite_jobs::sanitize_public_text(&e));
        }
        Ok::<_, ApiError>(Json(json!({
            "server_version": env!("CARGO_PKG_VERSION"),
            "build_id": qsuite_worker_proto::QSUITE_BUILD_ID,
            "protocol_version": qsuite_worker_proto::PROTOCOL_VERSION,
            "auth": {"subject": principal.subject, "role": principal.role.as_str()},
            "data_store": data_store,
            "crypto_data_store": crypto_data_store,
            "factor_dsl": build_factor_dsl_capabilities_for_market(market),
            "strategy_sdk": {
                "abi_version": ABI_VERSION,
                "sdk_fingerprint": sdk_fingerprint(),
                "templates": templates
            }
        })))
    })
    .await
}

pub(super) async fn sdk() -> Json<Value> {
    let files = embedded_sdk_files()
        .iter()
        .map(|(path, content)| {
            json!({
                "path": path,
                "sha256": format!("{:x}", Sha256::digest(content.as_bytes())),
                "content": content
            })
        })
        .collect::<Vec<_>>();
    Json(json!({
        "abi_version": ABI_VERSION,
        "sdk_fingerprint": sdk_fingerprint(),
        "files": files
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    toml: String,
    #[serde(default)]
    params: BTreeMap<String, String>,
    #[serde(default)]
    market: Option<String>,
    #[serde(default)]
    study: Option<String>,
    #[serde(default, alias = "range")]
    mining_range: Option<String>,
}

pub(super) async fn check(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<Check>,
) -> Result<Json<Value>, ApiError> {
    blocking(move || {
        let market = if let Some(raw) = body
            .market
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            raw.parse::<MarketDomain>().map_err(|_| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    "invalid_market",
                    format!("invalid market {raw:?}"),
                )
            })?
        } else if let Some(target) = body
            .mining_range
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let range = manager.factor_store().get_mining_range(target)?.range;
            range.market.parse::<MarketDomain>().map_err(|_| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    "invalid_market",
                    format!("invalid mining range market {:?}", range.market),
                )
            })?
        } else if let Some(target) = body
            .study
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let study = manager.factor_store().resolve_study(Some(target))?;
            study.market.parse::<MarketDomain>().map_err(|_| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    "invalid_market",
                    format!("invalid study market {:?}", study.market),
                )
            })?
        } else {
            MarketDomain::CnA
        };
        let params = body.params.into_iter().collect::<Vec<_>>();
        let checked = FactorSpec::parse_toml(&body.toml)
            .and_then(|s| s.with_param_overrides(&params))
            .and_then(|s| check_factor_for_market(&s, market))
            .map_err(|e| {
                ApiError(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid_factor",
                    e.to_string(),
                )
            })?;
        let steps = checked
            .step_types
            .into_iter()
            .map(|(name, ty)| {
                json!({
                    "name": name,
                    "shape": ty.shape.as_str(),
                    "value_type": ty.value_type.as_str()
                })
            })
            .collect::<Vec<_>>();
        Ok::<_, ApiError>(Json(json!({
            "ok": true, "market": market.as_str(), "expr_hash": checked.expr_hash,
            "warmup_days": checked.warmup_days, "steps": steps
        })))
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Create {
    study: Option<String>,
    market: Option<String>,
    #[serde(alias = "range")]
    mining_range: Option<String>,
    #[serde(default)]
    stamp_watermark: bool,
    toml: String,
    name: Option<String>,
    description: Option<String>,
    #[serde(default)]
    parents: Vec<String>,
    source: Option<FactorSource>,
    #[serde(default)]
    is_composite: bool,
}

pub(super) async fn create(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<Create>,
) -> Result<(StatusCode, Json<qsuite_factor_store::FactorRecord>), ApiError> {
    let factor =
        blocking(move || -> Result<_, ApiError> {
            let store = manager.factor_store();
            let input = CreateFactorInput {
                expr_toml: &body.toml,
                name: body.name.as_deref(),
                description: body.description.as_deref(),
                parents: &body.parents,
                source: body.source.unwrap_or(FactorSource::Manual),
                source_model: None,
                is_composite: body.is_composite || !body.parents.is_empty(),
            };
            if let Some(study_target) = body
                .study
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Ok(store
                    .create_factor_in_study(store.resolve_study(Some(study_target))?.id, input)?);
            }
            let range = body
                .mining_range
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|target| store.get_mining_range(target).map(|d| d.range))
                .transpose()?;
            let market = if let Some(raw) = body
                .market
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                raw.parse::<MarketDomain>()
                    .map_err(|_| {
                        ApiError(
                            StatusCode::BAD_REQUEST,
                            "invalid_market",
                            format!("invalid market {raw:?}"),
                        )
                    })?
                    .as_str()
                    .to_owned()
            } else if let Some(ref r) = range {
                r.market.clone()
            } else {
                "cn_a".to_owned()
            };
            Ok(store.create_global_factor(
                &market,
                input,
                range.map(|r| r.id),
                body.stamp_watermark,
            )?)
        })
        .await?;
    Ok((StatusCode::CREATED, Json(factor)))
}

pub(super) async fn submit(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<SubmitFactorEval>,
) -> Result<(StatusCode, Json<FactorEvalJobRecord>), ApiError> {
    let actor = principal.task_actor();
    let job =
        blocking(move || manager.submit_factor_eval_for_actor(&actor, &target, input)).await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

pub(super) async fn evaluation(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<FactorEvalJobRecord>, ApiError> {
    let mut job = blocking(move || manager.get_factor_eval(&target, &id)).await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

pub(super) async fn cancel_evaluation(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<FactorEvalJobRecord>, ApiError> {
    let mut job = manager
        .cancel_factor_eval_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

pub(super) async fn submit_score_export(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<SubmitFactorScoreExport>,
) -> Result<(StatusCode, Json<FactorScoreExportRecord>), ApiError> {
    let actor = principal.task_actor();
    let job =
        blocking(move || manager.submit_factor_score_export_for_actor(&actor, &target, input))
            .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

pub(super) async fn get_score_export(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<FactorScoreExportRecord>, ApiError> {
    let mut job = blocking(move || manager.get_factor_score_export(&target, &id)).await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

pub(super) async fn cancel_score_export(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<FactorScoreExportRecord>, ApiError> {
    let mut job = manager
        .cancel_factor_score_export_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

pub(super) async fn score_export_chunk(
    State(manager): State<JobManager>,
    ApiPath((target, id, part)): ApiPath<(String, String, usize)>,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse;
    let res = blocking(move || manager.read_factor_score_export_chunk(&target, &id, part)).await?;
    match res {
        ScoreExportChunkRead::Ok { bytes, sha256 } => Ok((
            StatusCode::OK,
            [
                (
                    axum::http::header::CONTENT_TYPE,
                    "application/octet-stream".to_owned(),
                ),
                (
                    axum::http::HeaderName::from_static("x-chunk-sha256"),
                    sha256,
                ),
            ],
            bytes,
        )
            .into_response()),
        ScoreExportChunkRead::Expired(msg) => Err(ApiError(StatusCode::GONE, "expired", msg)),
    }
}

pub(super) async fn submit_factor_corr(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<SubmitFactorCorr>,
) -> Result<(StatusCode, Json<FactorCorrRecord>), ApiError> {
    let actor = principal.task_actor();
    let job =
        blocking(move || manager.submit_factor_corr_for_actor(&actor, &target, input)).await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

pub(super) async fn get_factor_corr(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<FactorCorrRecord>, ApiError> {
    let mut job = blocking(move || manager.get_factor_corr(&target, &id)).await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}

pub(super) async fn cancel_factor_corr(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, String)>,
) -> Result<Json<FactorCorrRecord>, ApiError> {
    let mut job = manager
        .cancel_factor_corr_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut job.error);
    Ok(Json(job))
}
