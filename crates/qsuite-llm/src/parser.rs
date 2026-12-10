use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::LlmError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedCandidate {
    pub hypothesis: String,
    pub expr_toml: String,
    #[serde(default)]
    pub parent_refs: Vec<String>,
}

pub fn strip_code_fence(raw: &str) -> &str {
    let raw = raw.trim();
    match raw.strip_prefix("```").and_then(|s| s.strip_suffix("```")) {
        Some(body) => body.strip_prefix("json").unwrap_or(body).trim(),
        None => raw,
    }
}

fn parse_object<T: DeserializeOwned>(raw: &str) -> Result<T, LlmError> {
    let raw = strip_code_fence(raw);
    if raw.starts_with('{')
        && let Ok(response) = serde_json::from_str(raw)
    {
        return Ok(response);
    }
    match (raw.find('{'), raw.rfind('}')) {
        (Some(start), Some(end)) if start < end => serde_json::from_str(&raw[start..=end])
            .map_err(|error| LlmError::Parse(error.to_string())),
        _ => Err(LlmError::Parse("missing response JSON object".into())),
    }
}

pub fn parse_candidates_response(raw: &str) -> Result<Vec<GeneratedCandidate>, LlmError> {
    #[derive(Deserialize)]
    struct Candidates {
        candidates: Vec<GeneratedCandidate>,
    }

    let response: Candidates = parse_object(raw)?;
    for (index, candidate) in response.candidates.iter().enumerate() {
        if candidate.expr_toml.trim().is_empty() {
            return Err(LlmError::Parse(format!(
                "candidate {} has empty expr_toml",
                index + 1
            )));
        }
    }
    Ok(response.candidates)
}

pub fn parse_repair_response(raw: &str) -> Result<String, LlmError> {
    #[derive(Deserialize)]
    struct Repair {
        expr_toml: String,
    }

    let response: Repair = parse_object(raw)?;
    if response.expr_toml.trim().is_empty() {
        return Err(LlmError::Parse("repair has empty expr_toml".into()));
    }
    Ok(response.expr_toml)
}
