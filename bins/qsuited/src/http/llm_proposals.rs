use super::*;
use qsuite_jobs::{
    ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, ListLlmMiningProposalsQuery,
    LlmMiningProposalRecord, LlmMiningProposalStatus, RejectLlmMiningProposalInput,
    parse_exact_positive_decimal,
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

const DEFAULT_MAX_CANDIDATES: usize = 48;

fn default_max_candidates() -> usize {
    DEFAULT_MAX_CANDIDATES
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateProposalHttpBody {
    #[serde(default)]
    title: Option<String>,
    topic: String,
    #[serde(default)]
    preferred_field_groups: Vec<String>,
    #[serde(default)]
    guidance_notes: Option<String>,
    #[serde(default)]
    max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    max_ast_nodes: Option<usize>,
    #[serde(default)]
    max_ast_depth: Option<usize>,
    #[serde(default = "default_max_candidates")]
    max_candidates: usize,
    #[serde(default)]
    max_rounds: Option<usize>,
    #[serde(default)]
    max_total_cost: Option<String>,
    #[serde(default)]
    max_total_output_tokens: Option<u64>,
    #[serde(default)]
    requested_model_id: Option<i64>,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct ApproveProposalHttpBody {
    model_id: Option<i64>,
    batch_size: Option<usize>,
    max_candidates: Option<usize>,
    max_rounds: Option<usize>,
    max_total_cost: Option<String>,
    max_total_output_tokens: Option<u64>,
    review_note: Option<String>,
}

async fn create_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(raw): ApiJson<CreateProposalHttpBody>,
) -> Result<(StatusCode, Json<LlmMiningProposalRecord>), ApiError> {
    let max_total_cost = raw
        .max_total_cost
        .as_deref()
        .map(|s| parse_exact_positive_decimal(s, "max_total_cost"))
        .transpose()?;
    let body = CreateLlmMiningProposalInput {
        title: raw.title,
        topic: raw.topic,
        preferred_field_groups: raw.preferred_field_groups,
        guidance_notes: raw.guidance_notes,
        max_two_sided_turnover: raw.max_two_sided_turnover,
        max_ast_nodes: raw.max_ast_nodes,
        max_ast_depth: raw.max_ast_depth,
        max_candidates: raw.max_candidates,
        max_rounds: raw.max_rounds,
        max_total_cost,
        max_total_output_tokens: raw.max_total_output_tokens,
        requested_model_id: raw.requested_model_id,
    };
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
    ApiJson(raw): ApiJson<ApproveProposalHttpBody>,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let max_total_cost = raw
        .max_total_cost
        .as_deref()
        .map(|s| parse_exact_positive_decimal(s, "max_total_cost"))
        .transpose()?;
    let body = ApproveLlmMiningProposalInput {
        model_id: raw.model_id,
        batch_size: raw.batch_size,
        max_candidates: raw.max_candidates,
        max_rounds: raw.max_rounds,
        max_total_cost,
        max_total_output_tokens: raw.max_total_output_tokens,
        review_note: raw.review_note,
    };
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
