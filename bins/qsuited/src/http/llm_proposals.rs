use super::*;
use axum::body::Bytes;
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
    excluded_field_groups: Vec<String>,
    #[serde(default)]
    guidance_notes: Option<String>,
    #[serde(default)]
    max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    max_ast_nodes: Option<usize>,
    #[serde(default)]
    max_ast_depth: Option<usize>,
    #[serde(default)]
    auto_flip_sign: Option<bool>,
    #[serde(default)]
    min_corr_vol: Option<f64>,
    #[serde(default)]
    min_corr_size: Option<f64>,
    #[serde(default)]
    max_corr_vol: Option<f64>,
    #[serde(default)]
    max_abs_corr_vol: Option<f64>,
    #[serde(default)]
    max_corr_size: Option<f64>,
    #[serde(default)]
    max_abs_corr_size: Option<f64>,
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
    #[serde(default)]
    reasoning_effort: Option<String>,
    #[serde(default)]
    temperature: Option<f64>,
    #[serde(default)]
    batch_size: Option<usize>,
}

/// Strictly parses a request body as a single JSON object with no trailing bytes or JSON values.
/// Arrays (e.g. `[]`, `["note"]`), primitives, malformed JSON, or trailing garbage all return 422.
fn parse_strict_json_object(
    bytes: &[u8],
    allow_empty: bool,
) -> Result<serde_json::Map<String, Value>, ApiError> {
    let trimmed = bytes.trim_ascii();
    if trimmed.is_empty() {
        return if allow_empty {
            Ok(serde_json::Map::new())
        } else {
            Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_json",
                "request body must be a JSON object",
            ))
        };
    }
    let mut de = serde_json::Deserializer::from_slice(trimmed);
    let value = Value::deserialize(&mut de).map_err(|_| {
        ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_json",
            "request body must be a single valid JSON object",
        )
    })?;
    de.end().map_err(|_| {
        ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_json",
            "request body contains trailing characters after JSON object",
        )
    })?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_json",
            "request body must be a JSON object",
        )),
    }
}

fn take_optional_string_field(
    map: &mut serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, ApiError> {
    match map.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => Err(ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_json",
            message: format!("invalid field \"{key}\": expected string or null"),
            field: Some(key.to_owned()),
            suggestion: None,
        }),
    }
}

fn reject_unknown_keys(map: &serde_json::Map<String, Value>) -> Result<(), ApiError> {
    if let Some(unknown) = map.keys().next() {
        return Err(ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_json",
            message: format!("invalid field \"{unknown}\": unknown field"),
            field: Some(unknown.clone()),
            suggestion: None,
        });
    }
    Ok(())
}

async fn create_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    bytes: Bytes,
) -> Result<(StatusCode, Json<LlmMiningProposalRecord>), ApiError> {
    let map = parse_strict_json_object(&bytes, false)?;
    let raw: CreateProposalHttpBody =
        serde_path_to_error::deserialize(Value::Object(map)).map_err(decode_api_json_error)?;
    let max_total_cost = raw
        .max_total_cost
        .as_deref()
        .map(|s| parse_exact_positive_decimal(s, "max_total_cost"))
        .transpose()?;
    let body = CreateLlmMiningProposalInput {
        title: raw.title,
        topic: raw.topic,
        preferred_field_groups: raw.preferred_field_groups,
        excluded_field_groups: raw.excluded_field_groups,
        guidance_notes: raw.guidance_notes,
        max_two_sided_turnover: raw.max_two_sided_turnover,
        max_ast_nodes: raw.max_ast_nodes,
        max_ast_depth: raw.max_ast_depth,
        auto_flip_sign: raw.auto_flip_sign,
        min_corr_vol: raw.min_corr_vol,
        min_corr_size: raw.min_corr_size,
        max_corr_vol: raw.max_corr_vol,
        max_abs_corr_vol: raw.max_abs_corr_vol,
        max_corr_size: raw.max_corr_size,
        max_abs_corr_size: raw.max_abs_corr_size,
        max_candidates: raw.max_candidates,
        max_rounds: raw.max_rounds,
        max_total_cost,
        max_total_output_tokens: raw.max_total_output_tokens,
        requested_model_id: raw.requested_model_id,
        reasoning_effort: raw.reasoning_effort,
        temperature: raw.temperature,
        batch_size: raw.batch_size,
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
    bytes: Bytes,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let map = parse_strict_json_object(&bytes, true)?;
    reject_unknown_keys(&map)?;
    let actor = principal.task_actor();
    Ok(Json(
        blocking(move || manager.cancel_llm_mining_proposal(&actor, id)).await?,
    ))
}

async fn approve_proposal(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
    bytes: Bytes,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let mut map = parse_strict_json_object(&bytes, true)?;
    let review_note = take_optional_string_field(&mut map, "review_note")?;
    let expected_config_hash = take_optional_string_field(&mut map, "expected_config_hash")?;
    reject_unknown_keys(&map)?;
    let body = ApproveLlmMiningProposalInput {
        review_note,
        expected_config_hash,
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
    bytes: Bytes,
) -> Result<Json<LlmMiningProposalRecord>, ApiError> {
    let mut map = parse_strict_json_object(&bytes, true)?;
    let review_note = take_optional_string_field(&mut map, "review_note")?;
    reject_unknown_keys(&map)?;
    let body = RejectLlmMiningProposalInput { review_note };
    let actor = principal.task_actor();
    let subject = principal.subject;
    Ok(Json(
        blocking(move || manager.reject_llm_mining_proposal(&actor, &subject, id, body)).await?,
    ))
}
