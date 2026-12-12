use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::LlmError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedCandidate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub hypothesis: String,
    pub expr_toml: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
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

fn is_step_ident(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Deterministically repairs unambiguous quoting omissions inside `[steps]`
/// when an LLM omits TOML quotes or drops a closing quote inside JSON strings.
/// Returns `Some(repaired)` only if at least one `[steps]` line was modified.
pub fn normalize_expr_toml(raw: &str) -> Option<String> {
    let mut in_steps = false;
    let mut changed = false;
    let mut out = Vec::new();

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            let header = trimmed
                .split_once('#')
                .map_or(trimmed, |(before, _)| before.trim());
            if header.ends_with(']') {
                in_steps = header == "[steps]";
                out.push(line.to_owned());
                continue;
            }
        }

        if in_steps
            && !trimmed.is_empty()
            && !trimmed.starts_with('#')
            && let Some((lhs, rhs)) = line.split_once('=')
        {
            let key = lhs.trim();
            let val = rhs.trim();
            if is_step_ident(key) && !val.is_empty() {
                if val.starts_with('"')
                    && !val.starts_with("\"\"")
                    && !val.ends_with('"')
                    && !val[1..].contains(['"', '\''])
                {
                    out.push(format!("{lhs}= {val}\""));
                    changed = true;
                    continue;
                }
                if val.starts_with('\'')
                    && !val.starts_with("''")
                    && !val.ends_with('\'')
                    && !val[1..].contains('\'')
                {
                    out.push(format!("{lhs}= {val}'"));
                    changed = true;
                    continue;
                }
                if !val.contains(['"', '\'']) && !val.starts_with(['[', '{']) {
                    out.push(format!("{lhs}= '{val}'"));
                    changed = true;
                    continue;
                }
            }
        }

        out.push(line.to_owned());
    }

    changed.then(|| out.join("\n"))
}
