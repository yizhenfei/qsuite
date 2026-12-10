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

    let response = match parse_object::<Candidates>(raw) {
        Ok(response) => response,
        Err(mut err) => {
            let salvaged = salvage_candidates(raw);
            if !salvaged.is_empty() {
                return Ok(salvaged);
            }
            if let LlmError::Parse(message) = &mut err {
                let start = raw.char_indices().rev().nth(119).map_or(0, |(i, _)| i);
                message.push_str(&format!("; response tail: {:?}", &raw[start..]));
            }
            return Err(err);
        }
    };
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

fn salvage_candidates(raw: &str) -> Vec<GeneratedCandidate> {
    let mut candidates = Vec::new();
    let Some((_, mut rest)) = strip_code_fence(raw)
        .split_once("\"candidates\"")
        .and_then(|(_, rest)| rest.split_once('['))
    else {
        return candidates;
    };

    loop {
        rest = rest.trim_start_matches(|ch: char| ch.is_whitespace() || ch == ',');
        if !rest.starts_with('{') {
            break;
        }
        let mut stream = serde_json::Deserializer::from_str(rest).into_iter::<GeneratedCandidate>();
        let Some(Ok(candidate)) = stream.next() else {
            break;
        };
        rest = &rest[stream.byte_offset()..];
        if !candidate.expr_toml.trim().is_empty() {
            candidates.push(candidate);
        }
    }
    candidates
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
