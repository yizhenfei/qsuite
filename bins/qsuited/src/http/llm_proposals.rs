use super::*;
use qsuite_jobs::{
    ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, ListLlmMiningProposalsQuery,
    LlmMiningProposalRecord, LlmMiningProposalStatus, RejectLlmMiningProposalInput,
};

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route(
            "/mining-arenas/{target}/llm-proposals",
            post(create_proposal),
        )
        .route("/llm-proposals", get(list_proposals))
        .route("/llm-proposals/{id}", get(get_proposal))
        .route("/llm-proposals/{id}/cancel", post(cancel_proposal))
        .route("/llm-proposals/{id}/approve", post(approve_proposal))
        .route("/llm-proposals/{id}/reject", post(reject_proposal))
}

#[derive(Deserialize, Default)]
struct ListProposalsParams {
    status: Option<LlmMiningProposalStatus>,
    #[serde(alias = "mining_arena_id")]
    arena: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn create_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<CreateLlmMiningProposalInput>,
) -> Result<(StatusCode, Json<LlmMiningProposalRecord>), ApiError> {
    let actor = principal.task_actor();
    let subject = principal.subject;
    let record =
        blocking(move || manager.create_llm_mining_proposal(&actor, &subject, &target, body))
            .await?;
    Ok((StatusCode::CREATED, Json(record)))
}

async fn list_proposals(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(params): ApiQuery<ListProposalsParams>,
) -> Result<Json<Vec<LlmMiningProposalRecord>>, ApiError> {
    let limit = page_limit(params.limit)?;
    let actor = principal.task_actor();
    let query = ListLlmMiningProposalsQuery {
        status: params.status,
        arena: params
            .arena
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        limit,
        offset: params.offset.unwrap_or(0),
    };
    Ok(Json(
        blocking(move || manager.list_llm_mining_proposals(&actor, query)).await?,
    ))
}

async fn get_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let actor = principal.task_actor();
    Ok(Json(
        blocking(move || manager.get_llm_mining_proposal(&actor, id)).await?,
    ))
}

async fn cancel_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let actor = principal.task_actor();
    Ok(Json(
        blocking(move || manager.cancel_llm_mining_proposal(&actor, id)).await?,
    ))
}

async fn approve_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(body): ApiJson<ApproveLlmMiningProposalInput>,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let actor = principal.task_actor();
    let subject = principal.subject;
    Ok(Json(
        blocking(move || manager.approve_llm_mining_proposal(&actor, &subject, id, body)).await?,
    ))
}

async fn reject_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(body): ApiJson<RejectLlmMiningProposalInput>,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let actor = principal.task_actor();
    let subject = principal.subject;
    Ok(Json(
        blocking(move || manager.reject_llm_mining_proposal(&actor, &subject, id, body)).await?,
    ))
}
