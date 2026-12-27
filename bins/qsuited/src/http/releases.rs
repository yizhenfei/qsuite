use super::*;
use std::io::{Read, Seek, SeekFrom};

const DEFAULT_RELEASES_LIMIT: usize = 10;
const MAX_RELEASES_LIMIT: usize = 20;
const MAX_CURRENT_RELEASE_BYTES: u64 = 64 * 1024;
const TAIL_HISTORY_BYTES: u64 = 64 * 1024;
const STALE_AFTER_SECS: i64 = 30 * 60;

const ACTIVE_STAGES: [&str; 6] = [
    "preflight",
    "building",
    "backing_up",
    "cutting_over",
    "observing",
    "cli_updating",
];
const TERMINAL_STAGES: [&str; 3] = ["succeeded", "rolled_back", "halted"];

pub(super) fn routes() -> Router<JobManager> {
    Router::new().route("/releases", get(list_releases))
}

#[derive(Deserialize, Default)]
struct ReleasesQuery {
    limit: Option<usize>,
}

#[derive(Serialize)]
struct ReleasesResponse {
    live: LiveVersionDto,
    current_release: Option<CurrentReleaseDto>,
    history: Vec<ReleaseHistoryItemDto>,
}

#[derive(Serialize)]
struct LiveVersionDto {
    version: &'static str,
    build_id: &'static str,
    short_sha: String,
    protocol_version: u32,
}

#[derive(Deserialize, Serialize)]
struct ReleaseObservationDto {
    round: u64,
    total_rounds: u64,
    last_verdict: Option<String>,
}

#[derive(Serialize)]
struct CurrentReleaseDto {
    release_id: String,
    action: String,
    stage: String,
    target_short: Option<String>,
    target_build_id: Option<String>,
    from_short: Option<String>,
    has_migration: bool,
    started_at: String,
    updated_at: String,
    finished_at: Option<String>,
    stale: bool,
    observation: Option<ReleaseObservationDto>,
    summary: Option<String>,
}

#[derive(Deserialize)]
struct RawCurrentRelease {
    #[serde(default)]
    release_id: String,
    #[serde(default = "default_deploy_action")]
    action: String,
    stage: String,
    #[serde(default)]
    target_sha: Option<String>,
    #[serde(default)]
    target_short: Option<String>,
    #[serde(default)]
    target_build_id: Option<String>,
    #[serde(default)]
    from_sha: Option<String>,
    #[serde(default)]
    from_short: Option<String>,
    #[serde(default)]
    has_migration: bool,
    started_at: String,
    updated_at: String,
    #[serde(default)]
    finished_at: Option<String>,
    #[serde(default)]
    observation: Option<ReleaseObservationDto>,
    #[serde(default)]
    summary: Option<String>,
}

#[derive(Serialize)]
struct ReleaseHistoryItemDto {
    deployed_at: String,
    action: String,
    short_sha: String,
    build_id: Option<String>,
    prev_short: Option<String>,
    has_migration: bool,
    ci_verified: bool,
    protocol_version: Option<u32>,
    result: String,
}

#[derive(Deserialize)]
struct RawHistoryEntry {
    deployed_at: String,
    #[serde(default = "default_deploy_action")]
    action: String,
    #[serde(default)]
    target_sha: Option<String>,
    #[serde(default)]
    short_sha: Option<String>,
    #[serde(default)]
    build_id: Option<String>,
    #[serde(default)]
    prev_sha: Option<String>,
    #[serde(default)]
    has_migration: bool,
    #[serde(default)]
    ci_verified: bool,
    #[serde(default)]
    protocol_version: Option<u32>,
    result: String,
}

const SENSITIVE_KEYS: [&str; 20] = [
    "session_secret",
    "session-secret",
    "authorization",
    "private_key",
    "private-key",
    "auth_token",
    "auth-token",
    "access_key",
    "access-key",
    "credential",
    "password",
    "api_key",
    "api-key",
    "passwd",
    "secret",
    "apikey",
    "cookie",
    "token",
    "pwd",
    "dsn",
];

const SENSITIVE_ID_SUBSTRINGS: [&str; 10] = [
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "bearer",
    "private_key",
    "credential",
    "authorization",
];

fn default_deploy_action() -> String {
    "deploy".to_owned()
}

fn sanitize_hex_short(sha: Option<&str>) -> Option<String> {
    let trimmed = sha?.trim();
    if !(7..=64).contains(&trimmed.len()) || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(trimmed[..trimmed.len().min(12)].to_ascii_lowercase())
}

fn sanitize_identifier(raw: &str, max_len: usize) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > max_len || trimmed.contains("..") {
        return None;
    }
    let bytes = trimmed.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return None;
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if SENSITIVE_ID_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
    {
        return None;
    }
    Some(trimmed.to_owned())
}

fn sanitize_action(raw: &str) -> String {
    match raw.trim() {
        "deploy" => "deploy".to_owned(),
        "rollback" => "rollback".to_owned(),
        _ => "unknown".to_owned(),
    }
}

fn sanitize_history_result(raw: &str) -> String {
    match raw.trim() {
        "succeeded" => "succeeded".to_owned(),
        "failed" => "failed".to_owned(),
        _ => "unknown".to_owned(),
    }
}

fn sanitize_verdict(raw: Option<&str>) -> Option<String> {
    match raw.map(str::trim) {
        Some("healthy") => Some("healthy".to_owned()),
        Some("needs_review") => Some("needs_review".to_owned()),
        Some("hard_rollback") => Some("hard_rollback".to_owned()),
        _ => None,
    }
}

fn sanitize_rfc3339(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    DateTime::parse_from_rfc3339(trimmed)
        .ok()
        .map(|_| trimmed.to_owned())
}

fn live_short_sha(build_id: &str) -> String {
    build_id.split('-').next().unwrap_or(build_id).to_owned()
}

fn skip_secret_value(input: &str, bytes: &[u8], start: usize) -> usize {
    let mut i = start;
    if i >= bytes.len() {
        return i;
    }
    if bytes[i] == b'"' || bytes[i] == b'\'' {
        let quote = bytes[i];
        i += 1;
        while i < bytes.len() {
            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if bytes[i] == quote {
                i += 1;
                break;
            }
            i += 1;
        }
        return i;
    }
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() || matches!(bytes[i], b',' | b';' | b')' | b']' | b'}') {
            break;
        }
        let ch = input[i..].chars().next().expect("valid utf-8 boundary");
        if is_cjk_punct(ch) {
            break;
        }
        i += ch.len_utf8();
    }
    i
}

fn redact_sensitive_kv(input: &str) -> String {
    let bytes = input.as_bytes();
    let lower = input.to_ascii_lowercase();
    let lower_bytes = lower.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;

    while i < bytes.len() {
        let at_boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
        if at_boundary {
            let mut matched_auth = false;
            for scheme in ["bearer", "basic"] {
                let end = i + scheme.len();
                if lower_bytes.get(i..end) == Some(scheme.as_bytes())
                    && end < bytes.len()
                    && bytes[end].is_ascii_whitespace()
                {
                    let mut vstart = end;
                    while vstart < bytes.len() && bytes[vstart].is_ascii_whitespace() {
                        vstart += 1;
                    }
                    if vstart < bytes.len() {
                        out.push_str(&input[i..vstart]);
                        out.push_str("[REDACTED]");
                        i = skip_secret_value(input, bytes, vstart);
                        matched_auth = true;
                        break;
                    }
                }
            }
            if matched_auth {
                continue;
            }

            let mut matched_key = false;
            for key in SENSITIVE_KEYS {
                let end = i + key.len();
                if lower_bytes.get(i..end) != Some(key.as_bytes()) {
                    continue;
                }
                let mut sep = end;
                if sep < bytes.len() && matches!(bytes[sep], b'_' | b'-') {
                    while sep < bytes.len()
                        && (bytes[sep].is_ascii_alphanumeric()
                            || matches!(bytes[sep], b'_' | b'-' | b'.'))
                    {
                        sep += 1;
                    }
                }
                if sep < bytes.len() && matches!(bytes[sep], b'"' | b'\'') {
                    sep += 1;
                }
                while sep < bytes.len() && matches!(bytes[sep], b' ' | b'\t') {
                    sep += 1;
                }
                if sep < bytes.len() && matches!(bytes[sep], b':' | b'=') {
                    let mut vstart = sep + 1;
                    while vstart < bytes.len() && matches!(bytes[vstart], b' ' | b'\t') {
                        vstart += 1;
                    }
                    // Consume optional auth scheme (e.g. `Authorization: Bearer <tok>` / `Basic <cred>`)
                    // so the credential after the scheme is never left exposed.
                    let mut vend_start = vstart;
                    for scheme in ["bearer", "basic", "digest", "token"] {
                        let s_end = vstart + scheme.len();
                        if lower_bytes.get(vstart..s_end) == Some(scheme.as_bytes())
                            && s_end < bytes.len()
                            && bytes[s_end].is_ascii_whitespace()
                        {
                            let mut after_ws = s_end;
                            while after_ws < bytes.len() && bytes[after_ws].is_ascii_whitespace() {
                                after_ws += 1;
                            }
                            if after_ws < bytes.len() {
                                vend_start = after_ws;
                            }
                            break;
                        }
                    }
                    out.push_str(&input[i..vstart]);
                    out.push_str("[REDACTED]");
                    i = skip_secret_value(input, bytes, vend_start);
                    matched_key = true;
                    break;
                }
            }
            if matched_key {
                continue;
            }
        }
        let ch = input[i..].chars().next().expect("valid utf-8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

const MAX_PATH_SPAN_CHARS: usize = 4096;

fn is_cjk_punct(ch: char) -> bool {
    matches!(
        ch,
        '，' | '；'
            | '。'
            | '：'
            | '（'
            | '）'
            | '【'
            | '】'
            | '《'
            | '》'
            | '、'
            | '！'
            | '？'
            | '“'
            | '”'
            | '‘'
            | '’'
    )
}

fn is_hard_span_stop(ch: char) -> bool {
    matches!(
        ch,
        '\r' | '\n' | ',' | ';' | '"' | '\'' | '`' | '<' | '>' | '{' | '}'
    ) || is_cjk_punct(ch)
}

fn is_cjk_or_non_ascii_word(ch: char) -> bool {
    !ch.is_ascii() && !is_cjk_punct(ch)
}

fn is_invalid_path_next(ch: char) -> bool {
    matches!(
        ch,
        ' ' | '\t'
            | '\r'
            | '\n'
            | '('
            | ')'
            | '['
            | ']'
            | '{'
            | '}'
            | '\''
            | '"'
            | '`'
            | ','
            | ';'
            | '<'
            | '>'
    ) || is_cjk_punct(ch)
}

fn starts_with_ascii_ci(chars: &[char], pos: usize, needle: &str) -> bool {
    let len = needle.len();
    chars.len() >= pos + len
        && chars[pos..pos + len]
            .iter()
            .zip(needle.chars())
            .all(|(a, b)| a.to_ascii_lowercase() == b)
}

fn starts_with_exact(chars: &[char], pos: usize, needle: &str) -> bool {
    let len = needle.len();
    chars.len() >= pos + len
        && chars[pos..pos + len]
            .iter()
            .zip(needle.chars())
            .all(|(a, b)| *a == b)
}

fn is_colon_prose_delim(chars: &[char], i: usize) -> bool {
    chars[i] == ':' && (i + 1 == chars.len() || matches!(chars[i + 1], ' ' | '\t' | '\r' | '\n'))
}

fn path_prefix_len_at(chars: &[char], i: usize) -> usize {
    if i >= chars.len() {
        return 0;
    }
    if starts_with_ascii_ci(chars, i, "file://") {
        return 7;
    }
    if chars.get(i) == Some(&'~')
        && chars.get(i + 1) == Some(&'/')
        && chars.get(i + 2).is_some_and(|&c| !is_invalid_path_next(c))
    {
        return 2;
    }
    if chars.get(i).is_some_and(|c| c.is_ascii_alphabetic())
        && chars.get(i + 1) == Some(&':')
        && chars.get(i + 2).is_some_and(|&c| c == '\\' || c == '/')
        && chars.get(i + 3).is_some_and(|&c| !is_invalid_path_next(c))
    {
        return 3;
    }
    if chars.get(i) == Some(&'/')
        && chars
            .get(i + 1)
            .is_some_and(|&c| c != '/' && !is_invalid_path_next(c))
    {
        return 1;
    }
    0
}

fn is_path_start_boundary(chars: &[char], i: usize) -> bool {
    if i == 0 {
        return true;
    }
    let prev = chars[i - 1];
    !prev.is_ascii()
        || matches!(
            prev,
            ' ' | '\t'
                | '\r'
                | '\n'
                | '('
                | '['
                | '{'
                | '"'
                | '\''
                | '`'
                | '='
                | ':'
                | ','
                | ';'
                | '<'
        )
}

fn starts_next_path_or_kv_after_ws(chars: &[char], ws_pos: usize) -> bool {
    let n = chars.len();
    let mut nxt = ws_pos;
    while nxt < n && matches!(chars[nxt], ' ' | '\t') {
        nxt += 1;
    }
    if nxt >= n {
        return true;
    }
    if path_prefix_len_at(chars, nxt) > 0 {
        return true;
    }
    if starts_with_exact(chars, nxt, "[REDACTED]") {
        return true;
    }
    for conj in ["and", "or"] {
        let end_c = nxt + conj.len();
        if starts_with_ascii_ci(chars, nxt, conj) && end_c < n && matches!(chars[end_c], ' ' | '\t')
        {
            let mut after = end_c;
            while after < n && matches!(chars[after], ' ' | '\t') {
                after += 1;
            }
            if after < n && path_prefix_len_at(chars, after) > 0 {
                return true;
            }
        }
    }
    let mut t_end = nxt;
    let mut hit_colon_prose = false;
    while t_end < n
        && !matches!(
            chars[t_end],
            ' ' | '\t'
                | '\r'
                | '\n'
                | ','
                | ';'
                | '"'
                | '\''
                | '`'
                | '<'
                | '>'
                | '('
                | ')'
                | '{'
                | '}'
                | '['
                | ']'
        )
    {
        if is_colon_prose_delim(chars, t_end) {
            hit_colon_prose = true;
            break;
        }
        t_end += 1;
    }
    let tok = &chars[nxt..t_end];
    if hit_colon_prose {
        let has_path_sep = tok.contains(&'/') || tok.contains(&'\\');
        let has_ext = (1..tok.len())
            .any(|k| tok[k] == '.' && k + 1 < tok.len() && tok[k + 1].is_ascii_alphabetic());
        if !has_path_sep && !has_ext {
            return true;
        }
    }
    if tok.contains(&'=') && !tok.contains(&'?') {
        return true;
    }
    if (starts_with_ascii_ci(chars, nxt, "bearer") && t_end - nxt == 6
        || starts_with_ascii_ci(chars, nxt, "basic") && t_end - nxt == 5)
        && t_end < n
        && matches!(chars[t_end], ' ' | '\t')
    {
        let mut after = t_end;
        while after < n && matches!(chars[after], ' ' | '\t') {
            after += 1;
        }
        if starts_with_exact(chars, after, "[REDACTED]") {
            return true;
        }
    }
    false
}

fn consume_leaf_segment(chars: &[char], pos: usize, limit: usize) -> usize {
    if pos >= limit {
        return pos;
    }
    let starts_non_ascii = is_cjk_or_non_ascii_word(chars[pos]);
    let mut i = pos;
    let mut pdepth: usize = 0;
    let mut bdepth: usize = 0;
    while i < limit {
        let c = chars[i];
        if matches!(c, ' ' | '\t') || is_hard_span_stop(c) || is_colon_prose_delim(chars, i) {
            break;
        }
        if c == '(' {
            pdepth += 1;
            i += 1;
        } else if c == ')' {
            if pdepth > 0 {
                pdepth -= 1;
                i += 1;
            } else {
                break;
            }
        } else if c == '[' {
            bdepth += 1;
            i += 1;
        } else if c == ']' {
            if bdepth > 0 {
                bdepth -= 1;
                i += 1;
            } else {
                break;
            }
        } else if !starts_non_ascii && is_cjk_or_non_ascii_word(c) && pdepth == 0 && bdepth == 0 {
            break;
        } else {
            i += 1;
        }
    }
    i
}

fn match_ext_anchor_at_dot(chars: &[char], dot_pos: usize, limit: usize) -> usize {
    if dot_pos == 0 || dot_pos + 1 >= limit || chars[dot_pos] != '.' {
        return 0;
    }
    let prev = chars[dot_pos - 1];
    if matches!(
        prev,
        ' ' | '\t'
            | '\r'
            | '\n'
            | '/'
            | '\\'
            | ':'
            | ';'
            | ','
            | '\''
            | '"'
            | '`'
            | '<'
            | '>'
            | '('
            | '{'
            | '['
    ) {
        return 0;
    }
    let ext_start = dot_pos + 1;
    if !chars[ext_start].is_ascii_alphabetic() {
        return 0;
    }
    let mut ext_end = ext_start;
    while ext_end < limit && ext_end - ext_start < 10 {
        let c = chars[ext_end];
        if c.is_ascii_alphanumeric() || (c == '-' && ext_end > ext_start) {
            ext_end += 1;
        } else {
            break;
        }
    }
    while ext_end > ext_start && chars[ext_end - 1] == '-' {
        ext_end -= 1;
    }
    if ext_end == ext_start {
        return 0;
    }
    if ext_end < limit {
        let nxt = chars[ext_end];
        if nxt == '.' {
            let compound_end = match_ext_anchor_at_dot(chars, ext_end, limit);
            return compound_end;
        }
        if nxt.is_ascii_alphanumeric() || nxt == '_' {
            return 0;
        }
    }
    let mut end = ext_end;
    if end < limit && matches!(chars[end], '?' | '#') {
        end += 1;
        while end < limit {
            let c = chars[end];
            if matches!(c, ' ' | '\t' | ')' | ']')
                || is_hard_span_stop(c)
                || is_cjk_or_non_ascii_word(c)
                || is_colon_prose_delim(chars, end)
            {
                break;
            }
            end += 1;
        }
    }
    if end + 1 < limit && chars[end] == ':' && chars[end + 1].is_ascii_digit() {
        let mut c_end = end + 1;
        while c_end < limit && chars[c_end].is_ascii_digit() {
            c_end += 1;
        }
        if c_end + 1 < limit && chars[c_end] == ':' && chars[c_end + 1].is_ascii_digit() {
            c_end += 1;
            while c_end < limit && chars[c_end].is_ascii_digit() {
                c_end += 1;
            }
        }
        end = c_end;
    }
    end
}

fn is_step_ratio_slash(chars: &[char], slash_pos: usize, start: usize, limit: usize) -> bool {
    if slash_pos <= start || !chars[slash_pos - 1].is_ascii_digit() {
        return false;
    }
    let mut l = slash_pos - 1;
    while l > start && chars[l - 1].is_ascii_digit() {
        l -= 1;
    }
    if l > start {
        let before = chars[l - 1];
        if !matches!(before, ' ' | '\t' | '(') && !is_cjk_or_non_ascii_word(before) {
            return false;
        }
    }
    let mut r = slash_pos + 1;
    if r >= limit || !chars[r].is_ascii_digit() {
        return false;
    }
    while r < limit && chars[r].is_ascii_digit() {
        r += 1;
    }
    r == limit || matches!(chars[r], ' ' | '\t' | ')' | ']' | ',' | ';') || !chars[r].is_ascii()
}

fn consume_bare_path_forward_anchor(chars: &[char], start: usize, prefix_len: usize) -> usize {
    let max_limit = chars.len().min(start + MAX_PATH_SPAN_CHARS);

    let mut span_end = start + prefix_len;
    let mut pdepth: usize = 0;
    let mut bdepth: usize = 0;
    while span_end < max_limit {
        let c = chars[span_end];
        if is_hard_span_stop(c) || is_colon_prose_delim(chars, span_end) {
            break;
        }
        if c == '(' {
            pdepth += 1;
            span_end += 1;
        } else if c == ')' {
            if pdepth > 0 {
                pdepth -= 1;
                span_end += 1;
            } else {
                break;
            }
        } else if c == '[' {
            bdepth += 1;
            span_end += 1;
        } else if c == ']' {
            if bdepth > 0 {
                bdepth -= 1;
                span_end += 1;
            } else {
                break;
            }
        } else if matches!(c, ' ' | '\t') {
            if pdepth == 0 && bdepth == 0 && starts_next_path_or_kv_after_ws(chars, span_end) {
                break;
            }
            span_end += 1;
        } else {
            span_end += 1;
        }
    }

    let mut best_end = consume_leaf_segment(chars, start + prefix_len, span_end);
    let mut i = start + prefix_len;
    pdepth = 0;
    bdepth = 0;
    while i < span_end {
        let c = chars[i];
        if c == '(' {
            pdepth += 1;
            i += 1;
            continue;
        }
        if c == ')' {
            pdepth = pdepth.saturating_sub(1);
            i += 1;
            continue;
        }
        if c == '[' {
            bdepth += 1;
            i += 1;
            continue;
        }
        if c == ']' {
            bdepth = bdepth.saturating_sub(1);
            i += 1;
            continue;
        }
        if pdepth == 0 && bdepth == 0 {
            if c == '\\' || (c == '/' && !is_step_ratio_slash(chars, i, start, span_end)) {
                let leaf_end = consume_leaf_segment(chars, i + 1, span_end);
                if leaf_end > best_end {
                    best_end = leaf_end;
                }
            } else if c == '.' {
                let ext_end = match_ext_anchor_at_dot(chars, i, span_end);
                if ext_end > best_end {
                    best_end = ext_end;
                    i = ext_end;
                    continue;
                }
            }
        }
        i += 1;
    }

    best_end
}

fn redact_unix_paths(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let n = chars.len();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;

    while i < n {
        if matches!(chars[i], '"' | '\'') {
            let q = chars[i];
            if path_prefix_len_at(&chars, i + 1) > 0 {
                let mut end = i + 1;
                while end < n && chars[end] != q && !matches!(chars[end], '\r' | '\n') {
                    end += 1;
                }
                if end < n && chars[end] == q && end > i + 1 {
                    out.push(q);
                    out.push_str("<path>");
                    out.push(q);
                    i = end + 1;
                    continue;
                }
            }
        }
        let prefix_len = if is_path_start_boundary(&chars, i) {
            path_prefix_len_at(&chars, i)
        } else {
            0
        };
        if prefix_len > 0 {
            out.push_str("<path>");
            i = consume_bare_path_forward_anchor(&chars, i, prefix_len);
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

fn sanitize_release_summary(raw: &str) -> Option<String> {
    let redacted = redact_unix_paths(&redact_sensitive_kv(raw));
    let cleaned = redacted.split_whitespace().collect::<Vec<_>>().join(" ");
    if cleaned.is_empty() {
        return None;
    }
    if cleaned.chars().count() > 240 {
        let prefix: String = cleaned.chars().take(237).collect();
        Some(format!("{prefix}..."))
    } else {
        Some(cleaned)
    }
}

async fn list_releases(
    State(manager): State<JobManager>,
    ApiQuery(query): ApiQuery<ReleasesQuery>,
) -> Result<Json<ReleasesResponse>, ApiError> {
    let limit = query.limit.unwrap_or(DEFAULT_RELEASES_LIMIT);
    if !(1..=MAX_RELEASES_LIMIT).contains(&limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            format!("limit must be between 1 and {MAX_RELEASES_LIMIT}"),
        ));
    }
    let home_dir = manager.layout().home_dir.clone();
    blocking(move || {
        let now = Utc::now();
        let build_id = qsuite_worker_proto::QSUITE_BUILD_ID;
        let current_release = read_current_release(&home_dir.join("current_release.json"), now);
        let history = read_release_history_tail(&home_dir.join("release-history.jsonl"), limit);
        Ok::<_, ApiError>(Json(ReleasesResponse {
            live: LiveVersionDto {
                version: env!("CARGO_PKG_VERSION"),
                build_id,
                short_sha: live_short_sha(build_id),
                protocol_version: qsuite_worker_proto::PROTOCOL_VERSION,
            },
            current_release,
            history,
        }))
    })
    .await
}

fn read_current_release(path: &FsPath, now: DateTime<Utc>) -> Option<CurrentReleaseDto> {
    let file = match fs::File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == ErrorKind::NotFound => return None,
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "failed to open current_release.json");
            return None;
        }
    };
    let len = file.metadata().ok()?.len();
    if len > MAX_CURRENT_RELEASE_BYTES {
        tracing::warn!(
            path = %path.display(),
            len,
            max = MAX_CURRENT_RELEASE_BYTES,
            "current_release.json exceeds size limit"
        );
        return None;
    }
    let mut raw = String::new();
    if let Err(err) = file
        .take(MAX_CURRENT_RELEASE_BYTES)
        .read_to_string(&mut raw)
    {
        tracing::warn!(path = %path.display(), %err, "failed to read current_release.json");
        return None;
    }
    let parsed: RawCurrentRelease = match serde_json::from_str(&raw) {
        Ok(doc) => doc,
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "malformed current_release.json");
            return None;
        }
    };
    let is_active = ACTIVE_STAGES.contains(&parsed.stage.as_str());
    if !is_active && !TERMINAL_STAGES.contains(&parsed.stage.as_str()) {
        tracing::warn!(stage = %parsed.stage, "unknown stage in current_release.json");
        return None;
    }
    let stale = is_active
        && DateTime::parse_from_rfc3339(parsed.updated_at.trim())
            .map(|ts| (now - ts.with_timezone(&Utc)).num_seconds() > STALE_AFTER_SECS)
            .unwrap_or(true);
    let summary = parsed.summary.as_deref().and_then(sanitize_release_summary);
    let observation = parsed.observation.map(|obs| ReleaseObservationDto {
        round: obs.round,
        total_rounds: obs.total_rounds,
        last_verdict: sanitize_verdict(obs.last_verdict.as_deref()),
    });

    Some(CurrentReleaseDto {
        release_id: sanitize_identifier(&parsed.release_id, 96)
            .unwrap_or_else(|| "unknown".to_owned()),
        action: sanitize_action(&parsed.action),
        stage: parsed.stage,
        target_short: sanitize_hex_short(parsed.target_sha.as_deref())
            .or_else(|| sanitize_hex_short(parsed.target_short.as_deref())),
        target_build_id: parsed
            .target_build_id
            .as_deref()
            .and_then(|s| sanitize_identifier(s, 128)),
        from_short: sanitize_hex_short(parsed.from_sha.as_deref())
            .or_else(|| sanitize_hex_short(parsed.from_short.as_deref())),
        has_migration: parsed.has_migration,
        started_at: sanitize_rfc3339(&parsed.started_at).unwrap_or_default(),
        updated_at: sanitize_rfc3339(&parsed.updated_at).unwrap_or_default(),
        finished_at: parsed.finished_at.as_deref().and_then(sanitize_rfc3339),
        stale,
        observation,
        summary,
    })
}

fn read_release_history_tail(path: &FsPath, limit: usize) -> Vec<ReleaseHistoryItemDto> {
    let mut file = match fs::File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == ErrorKind::NotFound => return Vec::new(),
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "failed to open release-history.jsonl");
            return Vec::new();
        }
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    let file_len = meta.len();
    let start_offset = file_len.saturating_sub(TAIL_HISTORY_BYTES);
    let (drop_first_line, bytes) = if start_offset > 0 {
        if let Err(err) = file.seek(SeekFrom::Start(start_offset - 1)) {
            tracing::warn!(path = %path.display(), %err, "failed to seek release-history.jsonl");
            return Vec::new();
        }
        let mut buf = Vec::new();
        if let Err(err) = file.take(TAIL_HISTORY_BYTES + 1).read_to_end(&mut buf) {
            tracing::warn!(path = %path.display(), %err, "failed to read release-history.jsonl");
            return Vec::new();
        }
        if buf.is_empty() {
            return Vec::new();
        }
        let prev_is_newline = buf[0] == b'\n';
        (!prev_is_newline, buf[1..].to_vec())
    } else {
        let mut buf = Vec::new();
        if let Err(err) = file.take(TAIL_HISTORY_BYTES).read_to_end(&mut buf) {
            tracing::warn!(path = %path.display(), %err, "failed to read release-history.jsonl");
            return Vec::new();
        }
        (false, buf)
    };
    let slice = if drop_first_line {
        match bytes.iter().position(|&b| b == b'\n') {
            Some(pos) => &bytes[pos + 1..],
            None => return Vec::new(),
        }
    } else {
        &bytes[..]
    };
    let text = String::from_utf8_lossy(slice);
    let mut out = Vec::with_capacity(limit);
    for line in text.lines().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(raw) = serde_json::from_str::<RawHistoryEntry>(trimmed) else {
            continue;
        };
        let Some(short_sha) = sanitize_hex_short(raw.target_sha.as_deref())
            .or_else(|| sanitize_hex_short(raw.short_sha.as_deref()))
        else {
            continue;
        };
        let Some(deployed_at) = sanitize_rfc3339(&raw.deployed_at) else {
            continue;
        };
        out.push(ReleaseHistoryItemDto {
            deployed_at,
            action: sanitize_action(&raw.action),
            short_sha,
            build_id: raw
                .build_id
                .as_deref()
                .and_then(|s| sanitize_identifier(s, 128)),
            prev_short: sanitize_hex_short(raw.prev_sha.as_deref()),
            has_migration: raw.has_migration,
            ci_verified: raw.ci_verified,
            protocol_version: raw.protocol_version,
            result: sanitize_history_result(&raw.result),
        });
        if out.len() >= limit {
            break;
        }
    }
    out
}
