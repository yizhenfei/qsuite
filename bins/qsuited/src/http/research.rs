use super::*;
use axum::Extension;
use qsuite_core::MarketDomain;
use qsuite_factor::{FactorSpec, check_factor_for_market};
use qsuite_jobs::{
    FactorCorrRecord, FactorEvalJobRecord, FactorScoreExportRecord, ScoreExportChunkRead,
    SubmitFactorCorr, SubmitFactorEval, SubmitFactorScoreExport,
};
use qsuite_research::capabilities::{
    build_combine_capabilities_for_market, build_crypto_data_store_capabilities,
    build_data_store_capabilities, build_factor_dsl_capabilities_for_market,
    build_gp_mining_capabilities,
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
        data_store.error = data_store
            .error
            .map(|e| qsuite_jobs::sanitize_public_text(&e));
        crypto_data_store.error = crypto_data_store
            .error
            .map(|e| qsuite_jobs::sanitize_public_text(&e));
        let llm_models = manager.list_available_llm_models()?;
        let style_fields = match market {
            Some(MarketDomain::Crypto) => &[][..],
            _ => &qsuite_factor_types::gate::StyleGateConfig::FIELDS[..],
        };
        Ok::<_, ApiError>(Json(json!({
            "server_version": env!("CARGO_PKG_VERSION"),
            "build_id": qsuite_worker_proto::QSUITE_BUILD_ID,
            "protocol_version": qsuite_worker_proto::PROTOCOL_VERSION,
            "auth": {"subject": principal.subject, "role": principal.role.as_str()},
            "data_store": data_store,
            "crypto_data_store": crypto_data_store,
            "factor_dsl": build_factor_dsl_capabilities_for_market(market),
            "combine": build_combine_capabilities_for_market(market),
            "llm_mining": {
                "models": llm_models,
                "canonical_field_groups": qsuite_mining::canonical_field_groups(),
                "style_gate_fields": style_fields
            },
            "gp_mining": build_gp_mining_capabilities(),
            "mining_arenas": {
                "supported_ic_horizons": [1, 5],
                "default_ic_horizon": 1,
                "admission_gate_fields": ([
                    "max_two_sided_turnover", "min_margin_bps", "min_rank_autocorr_1d",
                    "ic_horizon", "min_rank_ic", "min_rank_ic_ann_ir",
                    "min_ic_periods", "min_positive_year_ratio", "max_single_year_pnl_share",
                    "min_positive_month_ratio", "max_single_month_pnl_share"
                ].into_iter().chain(style_fields.iter().copied()).collect::<Vec<_>>()),
                "rank_ic_ir_definition": "annualized (per_period_icir * sqrt(242 / ic_horizon) for cn_a)"
            },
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
    mining_arena: Option<String>,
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
            .mining_arena
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let range = manager.factor_service().get_mining_arena(target)?.arena;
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
            let study = manager.factor_service().resolve_study(Some(target))?;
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
            .and_then(|s| {
                s.reject_builtin_shadowing(market)?;
                s.with_param_overrides(&params)
            })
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
            "field_groups": checked.field_groups,
            "warmup_days": checked.warmup_days, "steps": steps
        })))
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Create {
    market: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_trade_date")]
    watermark: Option<qsuite_core::TradeDate>,
    toml: String,
    name: Option<String>,
    description: Option<String>,
    #[serde(default)]
    parents: Vec<String>,
    #[serde(default)]
    study: Option<String>,
}

fn deserialize_optional_trade_date<'de, D>(
    deserializer: D,
) -> Result<Option<qsuite_core::TradeDate>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    opt.map(|raw| {
        let trimmed = raw.trim();
        trimmed
            .parse::<qsuite_core::TradeDate>()
            .map_err(|_| serde::de::Error::custom(format!("invalid watermark date {raw:?}")))
    })
    .transpose()
}

pub(super) async fn create(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<Create>,
) -> Result<(StatusCode, Json<qsuite_factor_service::FactorRecord>), ApiError> {
    let factor = blocking(move || -> Result<_, ApiError> {
        let explicit_market = match body
            .market
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => Some(raw.parse::<MarketDomain>().map_err(|_| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    "invalid_market",
                    format!("invalid market {raw:?}"),
                )
            })?),
            None => None,
        };
        let study_target = body
            .study
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let factor = manager.db_pool().write_tx(|tx| {
            let resolved_study = match study_target {
                Some(target) => {
                    let study = FactorService::resolve_study_in(tx, Some(target))?;
                    let study_market = study.market.parse::<MarketDomain>().map_err(|_| {
                        FactorServiceError::InvalidInput(format!(
                            "invalid market {:?}",
                            study.market
                        ))
                    })?;
                    if let Some(m) = explicit_market
                        && m != study_market
                    {
                        return Err(FactorServiceError::InvalidInput(format!(
                            "factor market {m} does not match study {:?} market {study_market}",
                            study.name
                        )));
                    }
                    Some((study.id, study_market))
                }
                None => None,
            };
            let market = resolved_study
                .map(|(_, m)| m)
                .or(explicit_market)
                .unwrap_or(MarketDomain::CnA);
            let checked = qsuite_factor::compile_expr(market, &body.toml)
                .and_then(|c| {
                    c.spec.reject_builtin_shadowing(market)?;
                    Ok(c)
                })
                .map_err(FactorServiceError::Factor)?;
            let mut parent_ids = Vec::with_capacity(body.parents.len());
            for parent in &body.parents {
                parent_ids.push(FactorService::resolve_factor_id_in(tx, market, parent)?);
            }
            let outcome = FactorService::create_factor_in(
                tx,
                qsuite_factor_service::CreateFactorCmd {
                    market,
                    name: body.name.as_deref(),
                    description: body.description.as_deref(),
                    definition: qsuite_factor_service::FactorDefinition::Expr {
                        checked: &checked,
                        parents: &parent_ids,
                    },
                    origin: qsuite_factor_service::FactorCreateOrigin::Manual {
                        watermark: body.watermark,
                    },
                    on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
                },
            )?;
            let factor = match outcome {
                qsuite_factor_service::CreateFactorOutcome::Created { factor }
                | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => {
                    factor
                }
            };
            if let Some((study_id, _)) = resolved_study {
                return FactorService::attach_factor_to_study_in(
                    tx,
                    study_id,
                    factor.id,
                    qsuite_factor_service::StudyFactorOrigin::Manual,
                );
            }
            Ok(factor)
        })?;
        Ok(factor)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(factor)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AttachFactor {
    factor: String,
}

pub(super) async fn attach_to_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<AttachFactor>,
) -> Result<(StatusCode, Json<qsuite_factor_service::FactorRecord>), ApiError> {
    let rec = blocking(move || -> Result<_, ApiError> {
        let store = manager.factor_service();
        let study = store.resolve_study(Some(&target))?;
        let market = study.market.parse::<MarketDomain>().map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                "invalid_market",
                format!("invalid market {:?}", study.market),
            )
        })?;
        let factor_id = store.resolve_factor_id(market, &body.factor)?;
        let rec = store.attach_factor_to_study(
            study.id,
            factor_id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )?;
        Ok(rec)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(rec)))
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
