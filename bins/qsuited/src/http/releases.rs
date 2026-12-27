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

fn default_deploy_action() -> String {
    "deploy".to_owned()
}

fn short_prefix(sha: Option<&str>) -> Option<String> {
    sha.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(12).collect())
}

fn live_short_sha(build_id: &str) -> String {
    build_id.split('-').next().unwrap_or(build_id).to_owned()
}

fn sanitize_release_summary(raw: &str) -> Option<String> {
    let public = qsuite_jobs::sanitize_public_text(raw);
    let cleaned = public
        .split_whitespace()
        .map(|tok| {
            let trimmed =
                tok.trim_matches(|c: char| matches!(c, '(' | ')' | '"' | '\'' | ',' | ';'));
            if trimmed.starts_with('/') && trimmed.len() > 1 {
                "<path>"
            } else {
                tok
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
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

    Some(CurrentReleaseDto {
        release_id: parsed.release_id,
        action: parsed.action,
        stage: parsed.stage,
        target_short: short_prefix(
            parsed
                .target_short
                .as_deref()
                .or(parsed.target_sha.as_deref()),
        ),
        target_build_id: parsed.target_build_id.filter(|s| !s.trim().is_empty()),
        from_short: short_prefix(parsed.from_short.as_deref().or(parsed.from_sha.as_deref())),
        has_migration: parsed.has_migration,
        started_at: parsed.started_at,
        updated_at: parsed.updated_at,
        finished_at: parsed.finished_at,
        stale,
        observation: parsed.observation,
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
    let truncated_head = meta.len() > TAIL_HISTORY_BYTES;
    if truncated_head && let Err(err) = file.seek(SeekFrom::End(-(TAIL_HISTORY_BYTES as i64))) {
        tracing::warn!(path = %path.display(), %err, "failed to seek release-history.jsonl");
        return Vec::new();
    }
    let mut bytes = Vec::new();
    if let Err(err) = file.take(TAIL_HISTORY_BYTES).read_to_end(&mut bytes) {
        tracing::warn!(path = %path.display(), %err, "failed to read release-history.jsonl");
        return Vec::new();
    }
    let slice = if truncated_head {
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
        let Some(short_sha) = short_prefix(raw.short_sha.as_deref().or(raw.target_sha.as_deref()))
        else {
            continue;
        };
        out.push(ReleaseHistoryItemDto {
            deployed_at: raw.deployed_at,
            action: raw.action,
            short_sha,
            build_id: raw.build_id.filter(|s| !s.trim().is_empty()),
            prev_short: short_prefix(raw.prev_sha.as_deref()),
            has_migration: raw.has_migration,
            ci_verified: raw.ci_verified,
            protocol_version: raw.protocol_version,
            result: raw.result,
        });
        if out.len() >= limit {
            break;
        }
    }
    out
}
