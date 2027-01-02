use super::*;
use qsuite_factor_service::{
    ArenaAttachReport, ArenaAttachRequest, ArenaSnapshotReport, ArenaSnapshotRequest,
};
use qsuite_jobs::{Cne5Backfill, Cne5Query};

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/factors", get(list_factors).post(research::create))
        .route("/factors/{target}", get(get_factor).put(update_factor))
        .route(
            "/studies/{target}/factors/{id}/cne5",
            get(get_factor_cne5).post(submit_factor_cne5),
        )
        .route(
            "/studies/{target}/factors/cne5-backfill",
            post(backfill_factor_cne5),
        )
        .route("/studies/{target}/factors", post(research::attach_to_study))
        .route(
            "/studies/{target}/factors/attach-from-arenas",
            post(attach_from_arenas),
        )
        .route(
            "/studies/{target}/factor-sets",
            get(list_factor_sets).post(create_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/page",
            get(list_factor_sets_page),
        )
        .route(
            "/studies/{target}/factor-sets/preview",
            post(preview_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/import",
            post(import_arena_snapshot),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/cancel",
            post(cancel_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/retry",
            post(retry_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/meta",
            axum::routing::patch(update_factor_set_meta),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/slices/{slice_seq}",
            get(get_factor_set_slice),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}",
            get(get_factor_set)
                .put(update_factor_set)
                .delete(delete_factor_set),
        )
}

async fn get_factor_cne5(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiQuery(input): ApiQuery<Cne5Query>,
) -> Result<Json<Value>, ApiError> {
    blocking(move || manager.get_factor_cne5(&target, id, input))
        .await
        .map(Json)
}

async fn submit_factor_cne5(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiJson(input): ApiJson<Cne5Query>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let actor = principal.task_actor();
    let result =
        blocking(move || manager.submit_factor_cne5_for_actor(&actor, &target, id, input)).await?;
    let status = if result["task_id"].is_i64() {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(result)))
}

async fn backfill_factor_cne5(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<Cne5Backfill>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let actor = principal.task_actor();
    let result =
        blocking(move || manager.backfill_factor_cne5_for_actor(&actor, &target, input)).await?;
    let status = if result["tasks"]
        .as_array()
        .is_some_and(|tasks| tasks.iter().any(|t| t["task_id"].is_i64()))
    {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(result)))
}

async fn attach_from_arenas(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<ArenaAttachRequest>,
) -> Result<Json<ArenaAttachReport>, ApiError> {
    let report =
        blocking(move || factor_service(&manager).attach_from_arenas(&target, &input)).await?;
    Ok(Json(report))
}

async fn import_arena_snapshot(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    ApiJson(input): ApiJson<ArenaSnapshotRequest>,
) -> Result<(StatusCode, Json<ArenaSnapshotReport>), ApiError> {
    reject_wait(query.wait)?;
    let creating = input.set_id.is_none() && !input.dry_run;
    let mut report = manager
        .import_arena_snapshot_for_actor(&principal.task_actor(), target, input)
        .await?;
    for detail in &mut report.rebuilds {
        sanitize_error_opt(&principal, &mut detail.set.error_message);
    }
    let status = if !report.rebuilds.is_empty() {
        StatusCode::ACCEPTED
    } else if creating {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(report)))
}

#[derive(Deserialize)]
struct ListFactorsParams {
    cne5_ret_kind: Option<qsuite_core::cne5::Cne5ReturnKind>,
    filter: Option<String>,
    missing_research_after: Option<i64>,
    study_id: Option<i64>,
    segment_seq: Option<i32>,
    market: Option<String>,
    #[serde(alias = "arena")]
    mining_arena_id: Option<i64>,
    #[serde(alias = "job")]
    job_id: Option<i64>,
    #[serde(alias = "proposal")]
    proposal_id: Option<i64>,
    #[serde(alias = "curation")]
    verdict: Option<String>,
    kind: Option<FactorKind>,
    kinds: Option<String>,
    signal_role: Option<StudySignalRole>,
    status: Option<FactorStatus>,
    source: Option<FactorSource>,
    #[serde(alias = "exclude_sources")]
    exclude_source: Option<String>,
    #[serde(alias = "field_groups")]
    field_group: Option<String>,
    max_discovery_end_date: Option<String>,
    universe: Option<String>,
    q: Option<String>,
    sort: Option<FactorSortField>,
    order: Option<FactorSortOrder>,
    limit: Option<usize>,
    offset: Option<usize>,
}

fn parse_csv_enum<T>(raw: Option<&str>, name: &str) -> qsuite_jobs::Result<Vec<T>>
where
    T: std::str::FromStr + PartialEq,
{
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    if raw.trim().is_empty() {
        return Err(JobsError::Invalid(format!("{name} filter cannot be empty")));
    }
    let mut out = Vec::new();
    for part in raw.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(JobsError::Invalid(format!(
                "{name} filter contains empty item"
            )));
        }
        let value: T = token
            .parse()
            .map_err(|_| JobsError::Invalid(format!("unknown {name}: {token}")))?;
        if !out.contains(&value) {
            out.push(value);
        }
    }
    Ok(out)
}

// A cold screen returns only the next batch of missing diagnostics. GET
// remains side-effect-free and no partial ranking or set is published.
fn screening_response<T: Serialize>(
    result: qsuite_jobs::Result<T>,
    status: StatusCode,
    principal: &AuthPrincipal,
) -> Result<Response, ApiError> {
    match result {
        Ok(data) => Ok((status, Json(data)).into_response()),
        Err(JobsError::Cne5Pending(pending)) => {
            if matches!(principal.task_actor(), qsuite_jobs::TaskActor::ReadOnly) {
                return Err(JobsError::Forbidden(format!(
                    "read-only actor cannot submit {} missing CNE5 diagnostics",
                    pending.missing_count
                ))
                .into());
            }
            Ok((StatusCode::ACCEPTED, Json(json!({"cne5_pending":pending}))).into_response())
        }
        Err(error) => Err(error.into()),
    }
}

async fn list_factors(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(params): ApiQuery<ListFactorsParams>,
) -> Result<Response, ApiError> {
    let limit = page_limit(params.limit)?;
    if params.study_id.is_some() && (params.job_id.is_some() || params.proposal_id.is_some()) {
        return Err(JobsError::Invalid(
            "proposal_id and job_id filters cannot be used with study_id".into(),
        )
        .into());
    }
    let mut kinds = Vec::new();
    if let Some(raw) = params.kinds.as_deref() {
        if params.kind.is_some() {
            return Err(JobsError::Invalid("cannot specify both kind and kinds".into()).into());
        }
        if raw.trim().is_empty() {
            return Err(JobsError::Invalid("kinds filter cannot be empty".into()).into());
        }
        for part in raw.split(',') {
            let token = part.trim();
            if token.is_empty() {
                return Err(JobsError::Invalid("kinds filter contains empty item".into()).into());
            }
            let k: FactorKind = token
                .parse()
                .map_err(|_| JobsError::Invalid(format!("unknown factor kind: {token}")))?;
            if !kinds.contains(&k) {
                kinds.push(k);
            }
        }
    }
    let max_discovery_end_date = params
        .max_discovery_end_date
        .as_deref()
        .map(|raw| {
            raw.parse::<qsuite_core::TradeDate>().map_err(|_| {
                JobsError::Invalid(format!(
                    "invalid max_discovery_end_date '{raw}': expected YYYY-MM-DD"
                ))
            })
        })
        .transpose()?;
    let exclude_sources: Vec<FactorSource> =
        parse_csv_enum(params.exclude_source.as_deref(), "factor source")?;
    if let Some(src) = params.source
        && exclude_sources.contains(&src)
    {
        return Err(JobsError::Invalid("source and exclude_sources cannot overlap".into()).into());
    }
    let field_groups: Vec<qsuite_factor_service::FieldGroup> =
        parse_csv_enum(params.field_group.as_deref(), "field group")?;
    let (research, cne5) = params
        .filter
        .as_deref()
        .map(serde_json::from_str::<qsuite_factor_service::ListFactorFilter>)
        .transpose()
        .map_err(|e| JobsError::Invalid(format!("invalid factor filter: {e}")))?
        .unwrap_or_default()
        .split(params.cne5_ret_kind);
    let query = ListFactorsQuery {
        missing_research_after: params.missing_research_after,
        research,
        cne5,
        study_id: params.study_id,
        segment_seq: params.segment_seq,
        market: params
            .market
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        arena_id: params.mining_arena_id,
        job_id: params.job_id,
        proposal_id: params.proposal_id,
        lineage_visibility: lineage_visibility(&principal),
        verdict: params
            .verdict
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        kind: params.kind,
        kinds,
        signal_role: params.signal_role,
        status: params.status,
        source: params.source,
        exclude_sources,
        field_groups,
        max_discovery_end_date,
        universe: params
            .universe
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        query: params.q.as_deref().and_then(non_blank).map(str::to_owned),
        sort: params.sort.unwrap_or(FactorSortField::UpdatedAt),
        order: params.order,
        limit,
        offset: params.offset.unwrap_or(0),
        ..Default::default()
    };
    if query.uses_cne5() && query.market.as_ref().is_some_and(|m| m != "cn_a") {
        return Err(JobsError::Invalid("CNE5 screening requires cn_a stocks".into()).into());
    }
    blocking(move || {
        let target = query.study_id.map(|id| id.to_string());
        let svc = manager.factor_screening_service(
            target.as_deref(),
            query.segment_seq,
            &query.cne5,
            query.sort.requires_cne5(),
        )?;
        let page: Result<FactorPage, _> = if query.study_id.is_some() {
            svc.studies().list_factors_page(&query)
        } else {
            svc.registry().list_factors(&query)
        };
        screening_response(page.map_err(Into::into), StatusCode::OK, &principal)
    })
    .await
}

#[derive(Deserialize, Default)]
struct FactorScopeParams {
    study_id: Option<i64>,
}

async fn get_factor(
    ApiQuery(params): ApiQuery<FactorScopeParams>,
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<FactorFullDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            let svc = factor_service(&manager);
            if params.study_id.is_some() {
                svc.get_factor_full_detail_in_study(params.study_id, &target)
            } else {
                svc.evals().get_factor_full_detail(&target)
            }
        })
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateFactorBody {
    study_id: Option<i64>,
    status: Option<FactorStatus>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    name: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    description: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    status_note: Option<Option<String>>,
}

fn deserialize_double_option<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

async fn update_factor(
    ApiQuery(params): ApiQuery<FactorScopeParams>,
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<UpdateFactorBody>,
) -> Result<Json<FactorFullDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            let store = factor_service(&manager);
            let input = UpdateFactorInput {
                target: &target,
                status: body.status,
                name: body
                    .name
                    .as_ref()
                    .map(|value| value.as_deref().and_then(non_blank)),
                description: body
                    .description
                    .as_ref()
                    .map(|value| value.as_deref().and_then(non_blank)),
                status_note: body
                    .status_note
                    .as_ref()
                    .map(|value| value.as_deref().and_then(non_blank)),
            };
            if let Some(id) = params.study_id.or(body.study_id) {
                let updated = store.update_factor_in_study(id, input)?;
                store.get_factor_full_detail_in_study(Some(id), &updated.id.to_string())
            } else {
                if body.status.is_some() || body.status_note.is_some() {
                    return Err(FactorServiceError::InvalidInput(
                        "global factor update only supports name and description; use mining range or study endpoints for status".into(),
                    ));
                }
                let updated = store.update_global_factor(&target, input.name, input.description)?;
                store.get_global_factor_full_detail(&updated.id.to_string())
            }
        })
        .await?,
    ))
}

#[derive(Deserialize)]
struct FactorSetsPageParams {
    status: Option<FactorSetStatus>,
    q: Option<String>,
    tag: Option<String>,
    include_archived: Option<bool>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_factor_sets_page(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<FactorSetsPageParams>,
) -> Result<Json<StudyFactorSetPage>, ApiError> {
    let limit = page_limit(params.limit)?;
    let offset = params.offset.unwrap_or(0);
    let tags =
        qsuite_core::meta::parse_tag_filter(params.tag.as_deref()).map_err(JobsError::Invalid)?;
    let include_archived = params.include_archived.unwrap_or(false);
    let mut page = blocking(move || {
        let store = factor_service(&manager);
        let study = store.resolve_study(Some(&target))?;
        store.list_study_factor_sets_page_with_meta(
            study.id,
            params.status,
            params.q.as_deref().and_then(non_blank),
            &tags,
            include_archived,
            limit,
            offset,
        )
    })
    .await?;
    for item in &mut page.items {
        sanitize_error_opt(&principal, &mut item.error_message);
    }
    Ok(Json(page))
}

#[derive(Deserialize)]
struct FactorSetsListParams {
    tag: Option<String>,
    include_archived: Option<bool>,
}

async fn list_factor_sets(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(params): ApiQuery<FactorSetsListParams>,
) -> Result<Json<Vec<StudyFactorSetRecord>>, ApiError> {
    let tags =
        qsuite_core::meta::parse_tag_filter(params.tag.as_deref()).map_err(JobsError::Invalid)?;
    let include_archived = params.include_archived.unwrap_or(false);
    let mut result = blocking(move || {
        let store = factor_service(&manager);
        store.list_study_factor_sets_with_meta(
            store.resolve_study(Some(&target))?.id,
            &tags,
            include_archived,
        )
    })
    .await?;
    for item in &mut result {
        sanitize_error_opt(&principal, &mut item.error_message);
    }
    Ok(Json(result))
}

async fn update_factor_set_meta(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiJson(input): ApiJson<qsuite_factor_service::UpdateAssetMetaInput>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let mut result = blocking(move || {
        factor_service(&manager).update_study_factor_set_meta(Some(&target), id, &input)
    })
    .await?;
    sanitize_error_opt(&principal, &mut result.set.error_message);
    Ok(Json(result))
}

struct CancelOnDrop {
    flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
    armed: bool,
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

async fn preview_factor_set(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<FactorSetFilterSpec>,
) -> Result<Response, ApiError> {
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut guard = CancelOnDrop {
        flag: stop.clone(),
        armed: true,
    };
    let result = blocking(move || {
        let store = if input.is_point_in_time() || input.is_rolling() {
            // Let the existing preview validation reject these modes before
            // attempting to resolve a segment archive.
            manager.factor_service()
        } else {
            manager.factor_screening_service(
                Some(&target),
                None,
                &input.cne5,
                input.sort_by.requires_cne5(),
            )?
        };
        let result: Result<FactorSetPreview, _> =
            store.preview_study_factor_set_cancellable(Some(&target), &input, Some(&stop));
        screening_response(result.map_err(Into::into), StatusCode::OK, &principal)
    })
    .await;
    guard.armed = false;
    result
}

async fn create_factor_set(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    ApiJson(input): ApiJson<CreateStudyFactorSetInput>,
) -> Result<Response, ApiError> {
    reject_wait(query.wait)?;
    let mut result = manager
        .create_study_factor_set_for_actor(&principal.task_actor(), target, input)
        .await;
    if let Ok(detail) = &mut result {
        sanitize_error_opt(&principal, &mut detail.set.error_message);
    }
    let status = if result
        .as_ref()
        .is_ok_and(|r| r.set.status == FactorSetStatus::Ready)
    {
        StatusCode::CREATED
    } else {
        StatusCode::ACCEPTED
    };
    screening_response(result, status, &principal)
}

async fn cancel_factor_set(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let mut result = manager
        .cancel_study_factor_set_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut result.set.error_message);
    Ok(Json(result))
}

async fn retry_factor_set(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let mut result = manager
        .retry_study_factor_set_for_actor(&principal.task_actor(), target, id)
        .await?;
    sanitize_error_opt(&principal, &mut result.set.error_message);
    Ok(Json(result))
}

async fn get_factor_set(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let mut result = blocking(move || {
        let store = factor_service(&manager);
        store.get_study_factor_set(Some(&target), id)
    })
    .await?;
    sanitize_error_opt(&principal, &mut result.set.error_message);
    Ok(Json(result))
}

async fn get_factor_set_slice(
    State(manager): State<JobManager>,
    ApiPath((target, set_id, slice_seq)): ApiPath<(String, i64, usize)>,
) -> Result<Json<FactorSetSliceDetail>, ApiError> {
    let result = blocking(move || {
        let store = factor_service(&manager);
        store.get_study_factor_set_slice(Some(&target), set_id, slice_seq)
    })
    .await?;
    Ok(Json(result))
}

async fn update_factor_set(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiJson(input): ApiJson<UpdateStudyFactorSetInput>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let mut result = blocking(move || {
        let store = factor_service(&manager);
        store.update_study_factor_set(Some(&target), id, &input)
    })
    .await?;
    sanitize_error_opt(&principal, &mut result.set.error_message);
    Ok(Json(result))
}

async fn delete_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Value>, ApiError> {
    let result = manager.delete_study_factor_set(target, id).await?;
    Ok(Json(json!({"id":id,"deleted":result})))
}
