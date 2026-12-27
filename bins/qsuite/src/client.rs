use crate::*;
use std::time::{Duration, Instant};

#[derive(Debug, thiserror::Error)]
#[error("HTTP {status} {code}: {message}")]
pub struct HttpError {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub field: Option<String>,
    pub suggestion: Option<String>,
}

#[derive(Debug, Clone, Serialize, thiserror::Error)]
#[error("{message}")]
pub struct CliError {
    pub code: String,
    pub message: String,
    pub status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_status: Option<String>,
    #[serde(skip)]
    pub exit_code: i32,
}

impl CliError {
    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_argument".into(),
            message: message.into(),
            status: None,
            field: None,
            suggestion: None,
            task_id: None,
            task_status: None,
            exit_code: 2,
        }
    }

    pub fn configuration(message: impl Into<String>) -> Self {
        Self {
            code: "configuration".into(),
            message: message.into(),
            status: None,
            field: None,
            suggestion: None,
            task_id: None,
            task_status: None,
            exit_code: 1,
        }
    }

    pub fn invalid_response(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_response".into(),
            message: message.into(),
            status: None,
            field: None,
            suggestion: None,
            task_id: None,
            task_status: None,
            exit_code: 1,
        }
    }

    pub fn timeout(
        message: impl Into<String>,
        task_id: Option<String>,
        task_status: Option<String>,
    ) -> Self {
        Self {
            code: "timeout".into(),
            message: message.into(),
            status: None,
            field: None,
            suggestion: None,
            task_id,
            task_status,
            exit_code: 1,
        }
    }

    pub fn task_error(
        code: &'static str,
        message: impl Into<String>,
        task_id: Option<String>,
        task_status: Option<String>,
    ) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            status: None,
            field: None,
            suggestion: None,
            task_id,
            task_status,
            exit_code: 1,
        }
    }

    pub fn from_boxed(err: &(dyn std::error::Error + 'static)) -> Self {
        if let Some(cli) = err.downcast_ref::<CliError>() {
            return cli.clone();
        }
        if let Some(http) = err.downcast_ref::<HttpError>() {
            let code = if http.code.trim().is_empty() {
                "http_error".into()
            } else {
                http.code.clone()
            };
            return Self {
                code,
                message: http.message.clone(),
                status: Some(http.status),
                field: http.field.clone(),
                suggestion: http.suggestion.clone(),
                task_id: None,
                task_status: None,
                exit_code: 1,
            };
        }
        if let Some(ue) = err.downcast_ref::<ureq::Error>() {
            return match ue {
                ureq::Error::Timeout(_) => Self::timeout(ue.to_string(), None, None),
                _ => Self {
                    code: "transport".into(),
                    message: ue.to_string(),
                    status: None,
                    field: None,
                    suggestion: None,
                    task_id: None,
                    task_status: None,
                    exit_code: 1,
                },
            };
        }
        if err.downcast_ref::<serde_json::Error>().is_some() {
            return Self::invalid_response(err.to_string());
        }
        Self {
            code: "error".into(),
            message: err.to_string(),
            status: None,
            field: None,
            suggestion: None,
            task_id: None,
            task_status: None,
            exit_code: 1,
        }
    }
}

fn decode_http_error(status: u16, bytes: &[u8]) -> HttpError {
    if let Ok(parsed) = serde_json::from_slice::<Value>(bytes) {
        let e = parsed
            .get("error")
            .filter(|v| v.is_object())
            .unwrap_or(&parsed);
        let code = e["code"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("http_error")
            .to_owned();
        let message = e["message"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("request failed with HTTP {status}"));
        let field = e["field"].as_str().map(str::to_owned);
        let suggestion = e["suggestion"].as_str().map(str::to_owned);
        HttpError {
            status,
            code,
            message,
            field,
            suggestion,
        }
    } else {
        HttpError {
            status,
            code: "http_error".into(),
            message: format!("upstream returned non-JSON HTTP {status} response"),
            field: None,
            suggestion: None,
        }
    }
}

pub fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_~".contains(&b) || (b == b'.' && s != "." && s != "..")
        {
            out.push(b as char)
        } else {
            out.push_str(&format!("%{b:02X}"))
        }
    }
    out
}
pub fn query(path: &str, fields: Value) -> String {
    let args = fields
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, v)| !v.is_null())
        .map(|(k, v)| format!("{k}={}", encode(&scalar(v))))
        .collect::<Vec<_>>();
    if args.is_empty() {
        path.into()
    } else {
        format!("{path}?{}", args.join("&"))
    }
}
pub fn scalar(v: &Value) -> String {
    v.as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| v.to_string())
}
pub fn id(v: &Value, field: &str) -> Result<String> {
    let id = &v[field];
    if !id.is_string() && !id.is_number() {
        return Err(format!("missing {field} in response").into());
    }
    Ok(encode(&scalar(id)))
}
pub struct Client {
    agent: ureq::Agent,
    pub cfg: Config,
    interval: Duration,
    limit: Option<Duration>,
}
impl Client {
    pub fn new(cfg: Config, poll: u64, limit: Option<u64>) -> Self {
        let agent = ureq::Agent::config_builder()
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::PlatformVerifier)
                    .build(),
            )
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(cfg.timeout)))
            .build()
            .into();
        Self {
            agent,
            cfg,
            interval: Duration::from_millis(poll),
            limit: limit.map(Duration::from_secs),
        }
    }
    pub fn interval(&self) -> Duration {
        self.interval
    }
    pub fn limit(&self) -> Option<Duration> {
        self.limit
    }
    pub fn get(&self, path: &str) -> Result<Value> {
        self.request("GET", path, None, None)
    }
    pub fn get_with_limit(&self, path: &str, remaining: Option<Duration>) -> Result<Value> {
        self.request("GET", path, None, remaining)
    }
    pub fn get_bytes(&self, path: &str) -> Result<(Vec<u8>, Option<String>)> {
        let (bytes, headers) = self.get_bytes_with_headers(path)?;
        Ok((bytes, headers.get("x-chunk-sha256").cloned()))
    }
    pub fn get_bytes_with_headers(
        &self,
        path: &str,
    ) -> Result<(Vec<u8>, std::collections::BTreeMap<String, String>)> {
        if self.cfg.url.is_empty() {
            return Err(
                CliError::configuration("configure a client profile or specify --url").into(),
            );
        }
        let url = format!("{}/api/{path}", self.cfg.url.trim_end_matches('/'));
        let mut req = ureq::http::Request::builder()
            .method("GET")
            .uri(url)
            .header("Accept", "application/octet-stream");
        if !self.cfg.token.is_empty() {
            req = req.header("Authorization", format!("Bearer {}", self.cfg.token));
        }
        let req = req.body(())?;
        let mut response = self.agent.run(req)?;
        let status = response.status();
        let mut headers = std::collections::BTreeMap::new();
        for (name, value) in response.headers() {
            if let Ok(text) = value.to_str() {
                headers.insert(name.as_str().to_ascii_lowercase(), text.to_owned());
            }
        }
        let bytes = response
            .body_mut()
            .with_config()
            .limit(128 * 1024 * 1024)
            .read_to_vec()?;
        if !status.is_success() {
            return Err(decode_http_error(status.as_u16(), &bytes).into());
        }
        Ok((bytes, headers))
    }
    pub fn post(&self, path: &str, body: Value) -> Result<Value> {
        self.request("POST", path, Some(body), None)
    }
    pub fn put(&self, path: &str, body: Value) -> Result<Value> {
        self.request("PUT", path, Some(body), None)
    }
    pub fn patch(&self, path: &str, body: Value) -> Result<Value> {
        self.request("PATCH", path, Some(body), None)
    }
    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        remaining: Option<Duration>,
    ) -> Result<Value> {
        if self.cfg.url.is_empty() {
            return Err(
                CliError::configuration("configure a client profile or specify --url").into(),
            );
        }
        let url = format!("{}/api/{path}", self.cfg.url.trim_end_matches('/'));
        let mut req = ureq::http::Request::builder()
            .method(method)
            .uri(url)
            .header("Accept", "application/json");
        if !self.cfg.token.is_empty() {
            req = req.header("Authorization", format!("Bearer {}", self.cfg.token));
        }
        if body.is_some() {
            req = req.header("Content-Type", "application/json");
        }
        let req = req.body(body.map(|v| v.to_string()).unwrap_or_default())?;
        let mut response = if let Some(left) = remaining {
            use ureq::RequestExt;
            req.with_agent(&self.agent)
                .configure()
                .timeout_global(Some(left.min(Duration::from_secs(self.cfg.timeout))))
                .build()
                .run()?
        } else {
            self.agent.run(req)?
        };
        let status = response.status();
        let bytes = response
            .body_mut()
            .with_config()
            .limit(512 * 1024 * 1024)
            .read_to_vec()?;
        if !status.is_success() {
            return Err(decode_http_error(status.as_u16(), &bytes).into());
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    pub fn poll_task<F>(&self, task_id: i64, final_fetch: F) -> Result<Value>
    where
        F: Fn(&Client, &Value) -> Result<Value>,
    {
        let initial = self.get_retryable(&format!("tasks/{task_id}"), Some(task_id.to_string()))?;
        let done = self.poll(&format!("tasks/{task_id}"), initial)?;
        final_fetch(self, &done)
    }

    fn get_retryable(&self, path: &str, task_id: Option<String>) -> Result<Value> {
        let start = Instant::now();
        let mut consecutive = 0u32;
        loop {
            let left = self.limit.map(|d| d.saturating_sub(start.elapsed()));
            if left == Some(Duration::ZERO) {
                let hint = task_id
                    .as_deref()
                    .map(|id| format!("; re-attach with: qsuite tasks wait {id}"))
                    .unwrap_or_default();
                return Err(CliError::timeout(
                    format!("wait timeout for {path}{hint}"),
                    task_id,
                    None,
                )
                .into());
            }
            match self.request("GET", path, None, left) {
                Ok(v) => return Ok(v),
                Err(err) if is_retryable_poll_error(err.as_ref()) => {
                    consecutive += 1;
                    if consecutive > MAX_POLL_RETRIES {
                        let hint = task_id
                            .as_deref()
                            .map(|id| format!("; re-attach with: qsuite tasks wait {id}"))
                            .unwrap_or_default();
                        return Err(CliError::task_error(
                            "poll_retries_exhausted",
                            format!(
                                "polling {path} failed {MAX_POLL_RETRIES} times in a row ({err}){hint}"
                            ),
                            task_id,
                            None,
                        )
                        .into());
                    }
                    let delay = backoff_delay(consecutive);
                    let id_label = task_id.as_deref().unwrap_or(path);
                    eprintln!(
                        "[task {id_label}] poll error ({err}); retry {consecutive}/{MAX_POLL_RETRIES} in {}s",
                        delay.as_secs()
                    );
                    let sleep_dur = left.map_or(delay, |rem| rem.min(delay));
                    std::thread::sleep(sleep_dur);
                }
                Err(err) => return Err(err),
            }
        }
    }

    pub fn poll(&self, path: &str, value: Value) -> Result<Value> {
        self.poll_with(path, value, Ok)
    }

    /// Decode each successful GET into the same record shape as the submission.
    pub fn poll_with(
        &self,
        path: &str,
        mut value: Value,
        decode_get: impl Fn(Value) -> Result<Value>,
    ) -> Result<Value> {
        let start = Instant::now();
        let mut last_emit: Option<Instant> = None;
        let mut last_sig: Option<(String, String, String)> = None;
        let mut initial = true;
        let mut consecutive_errors = 0u32;
        let extract_id = |v: &Value| {
            ["task_id", "id", "eval_id", "export_id", "corr_id"]
                .into_iter()
                .find_map(|k| {
                    v.get(k)
                        .filter(|f| f.is_string() || f.is_number())
                        .map(scalar)
                })
        };
        loop {
            let status_opt = value["status"].as_str().map(str::to_owned);
            let task_id = extract_id(&value);
            match status_opt.as_deref() {
                Some("succeeded" | "completed" | "ready") => return Ok(value),
                Some(
                    "running" | "queued" | "pending" | "compiling" | "canceling" | "cancelling"
                    | "pausing" | "submitted",
                ) => {
                    let wall_elapsed = start.elapsed();
                    let status_s = status_opt.clone().unwrap_or_default();
                    let stage_s = value["stage"].as_str().unwrap_or_default().to_owned();
                    let wait_s = value["wait_reason"].as_str().unwrap_or_default().to_owned();
                    let sig = (status_s, stage_s, wait_s);
                    let should_emit = wall_elapsed >= PROGRESS_FIRST_AFTER
                        && (last_emit.is_none_or(|t| t.elapsed() >= PROGRESS_INTERVAL)
                            || last_sig.as_ref() != Some(&sig));
                    if should_emit {
                        let id_label = task_id.as_deref().unwrap_or(path);
                        eprintln!("{}", format_progress_line(id_label, &value, wall_elapsed));
                        last_emit = Some(Instant::now());
                        last_sig = Some(sig);
                    }
                }
                None if initial => {}
                Some(st @ ("cancelled" | "canceled")) => {
                    return Err(CliError::task_error(
                        "task_cancelled",
                        format!("{path} {st}"),
                        task_id,
                        Some(st.into()),
                    )
                    .into());
                }
                Some("paused") => {
                    return Err(CliError::task_error(
                        "task_paused",
                        format!("{path} paused"),
                        task_id,
                        Some("paused".into()),
                    )
                    .into());
                }
                Some("failed") => {
                    for field in ["diagnostics", "compiler_output"] {
                        if let Some(v) = value.get(field) {
                            eprintln!("{}", scalar(v));
                        }
                    }
                    let reason = value
                        .get("error")
                        .or_else(|| value.get("error_message"))
                        .or_else(|| value.get("message"))
                        .unwrap_or(&value);
                    return Err(CliError::task_error(
                        "task_failed",
                        format!("{path} failed: {}", scalar(reason)),
                        task_id,
                        Some("failed".into()),
                    )
                    .into());
                }
                _ => {
                    return Err(CliError::invalid_response(format!(
                        "unexpected status in response from {path}"
                    ))
                    .into());
                }
            }
            initial = false;
            let left = || self.limit.map(|d| d.saturating_sub(start.elapsed()));
            let sleep_for = if consecutive_errors > 0 {
                backoff_delay(consecutive_errors)
            } else {
                self.interval
            };
            std::thread::sleep(left().map_or(sleep_for, |t| t.min(sleep_for)));
            if left() == Some(Duration::ZERO) {
                let hint = task_id
                    .as_deref()
                    .map(|id| format!("; re-attach with: qsuite tasks wait {id}"))
                    .unwrap_or_default();
                return Err(CliError::timeout(
                    format!("wait timeout for {path}{hint}"),
                    task_id,
                    status_opt,
                )
                .into());
            }
            match self.request("GET", path, None, left()) {
                Ok(next) => {
                    consecutive_errors = 0;
                    value = decode_get(next)?;
                }
                Err(err) if is_retryable_poll_error(err.as_ref()) => {
                    consecutive_errors += 1;
                    if consecutive_errors > MAX_POLL_RETRIES {
                        let hint = task_id
                            .as_deref()
                            .map(|id| format!("; re-attach with: qsuite tasks wait {id}"))
                            .unwrap_or_default();
                        return Err(CliError::task_error(
                            "poll_retries_exhausted",
                            format!(
                                "polling {path} failed {MAX_POLL_RETRIES} times in a row ({err}){hint}"
                            ),
                            task_id,
                            status_opt,
                        )
                        .into());
                    }
                    let delay = backoff_delay(consecutive_errors);
                    let id_label = task_id.as_deref().unwrap_or(path);
                    eprintln!(
                        "[task {id_label}] poll error ({err}); retry {consecutive_errors}/{MAX_POLL_RETRIES} in {}s",
                        delay.as_secs()
                    );
                }
                Err(err) => return Err(err),
            }
        }
    }
}

pub const MAX_POLL_RETRIES: u32 = 10;
const PROGRESS_FIRST_AFTER: Duration = Duration::from_secs(5);
const PROGRESS_INTERVAL: Duration = Duration::from_secs(6);

pub fn is_retryable_poll_error(err: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(http) = err.downcast_ref::<HttpError>() {
        return matches!(http.status, 502..=504);
    }
    err.downcast_ref::<ureq::Error>().is_some() || err.downcast_ref::<std::io::Error>().is_some()
}

pub fn backoff_delay(attempt: u32) -> Duration {
    let shift = attempt.min(5);
    let secs = (1u64 << shift).min(30);
    Duration::from_secs(secs)
}

pub fn format_duration(d: Duration) -> String {
    let total = d.as_secs();
    let hours = total / 3600;
    let mins = (total % 3600) / 60;
    let secs = total % 60;
    if hours > 0 {
        format!("{hours}h{mins:02}m{secs:02}s")
    } else {
        format!("{mins}m{secs:02}s")
    }
}

fn active_elapsed_for_eta(v: &Value, wall_elapsed: Duration) -> Duration {
    if let Some(started_str) = v["started_at"].as_str()
        && let Ok(started) = chrono::DateTime::parse_from_rfc3339(started_str)
    {
        let diff = chrono::Utc::now().signed_duration_since(started.with_timezone(&chrono::Utc));
        if let Ok(std_dur) = diff.to_std() {
            return std_dur;
        }
    }
    wall_elapsed
}

pub fn format_progress_line(task_id: &str, v: &Value, wall_elapsed: Duration) -> String {
    let status = v["status"].as_str().unwrap_or("running");
    let wait_suffix = v["wait_reason"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|w| format!(" (waiting: {w})"))
        .unwrap_or_default();
    let done = v["progress_done"].as_i64().unwrap_or(0);
    let total = v["progress_total"].as_i64().filter(|&n| n > 0);
    let unit = v["progress_unit"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or("");
    let stage = v["stage"].as_str().filter(|s| !s.is_empty()).unwrap_or("");
    let detail = if let Some(tot) = total {
        if unit.is_empty() {
            format!("{done}/{tot}")
        } else {
            format!("{done}/{tot} {unit}")
        }
    } else if !stage.is_empty() {
        stage.to_owned()
    } else {
        "in progress".to_owned()
    };
    let active = active_elapsed_for_eta(v, wall_elapsed);
    let elapsed_str = format_duration(active);
    let mut line =
        format!("[task {task_id}] {status}{wait_suffix} | {detail} | elapsed {elapsed_str}");
    if status == "running"
        && done > 0
        && let Some(tot) = total
        && tot > done
    {
        // Only rolling builds use 切片. Older progress responses can omit kind.
        let rolling = unit == "切片" && matches!(v["kind"].as_str(), Some("factor_set") | None);
        let remaining = if rolling {
            v["estimated_remaining_secs"]
                .as_u64()
                .filter(|&secs| secs > 0 && wait_suffix.is_empty())
        } else if active >= Duration::from_secs(5) {
            let rem_ms = active.as_millis().saturating_mul((tot - done) as u128) / done as u128;
            Some(u64::try_from(rem_ms / 1000).unwrap_or(u64::MAX))
        } else {
            None
        };
        if let Some(rem_secs) = remaining {
            line.push_str(&format!(
                " | ETA ~{}",
                format_duration(Duration::from_secs(rem_secs))
            ));
        }
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_and_retryable_classification() {
        assert_eq!(backoff_delay(1), Duration::from_secs(2));
        assert_eq!(backoff_delay(2), Duration::from_secs(4));
        assert_eq!(backoff_delay(3), Duration::from_secs(8));
        assert_eq!(backoff_delay(4), Duration::from_secs(16));
        assert_eq!(backoff_delay(5), Duration::from_secs(30));
        assert_eq!(backoff_delay(10), Duration::from_secs(30));

        for status in [502, 503, 504] {
            let err = HttpError {
                status,
                code: "gateway".into(),
                message: "bad".into(),
                field: None,
                suggestion: None,
            };
            assert!(is_retryable_poll_error(&err));
        }
        for status in [400, 404, 422, 500] {
            let err = HttpError {
                status,
                code: "err".into(),
                message: "bad".into(),
                field: None,
                suggestion: None,
            };
            assert!(!is_retryable_poll_error(&err));
        }
        let io_err = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "peer reset");
        assert!(is_retryable_poll_error(&io_err));
    }

    #[test]
    fn rolling_progress_only_uses_the_server_estimate() {
        let mut task = json!({
            "kind": "factor_set",
            "status": "running",
            "progress_done": 2,
            "progress_total": 8,
            "progress_unit": "切片",
        });
        let line = |task: &Value| format_progress_line("1712", task, Duration::from_secs(737));
        assert!(!line(&task).contains("ETA"));
        task["estimated_remaining_secs"] = json!(1260);
        assert!(line(&task).ends_with("ETA ~21m00s"));
        task["wait_reason"] = json!("worker");
        assert!(!line(&task).contains("ETA"));
        task["wait_reason"] = Value::Null;
        task["estimated_remaining_secs"] = json!(0);
        assert!(!line(&task).contains("ETA"));
        task.as_object_mut().unwrap().remove("kind");
        assert!(!line(&task).contains("ETA"));
        task["kind"] = json!("factor_set");
        task["progress_unit"] = json!("因子");
        assert!(line(&task).ends_with("ETA ~36m51s"));
    }

    #[test]
    fn progress_line_formats_eta_and_waiting_reason() {
        let line = format_progress_line(
            "801",
            &json!({
                "status": "running",
                "progress_done": 13,
                "progress_total": 21,
                "progress_unit": "folds",
            }),
            Duration::from_secs(252),
        );
        assert!(line.contains("[task 801] running"), "{line}");
        assert!(line.contains("13/21 folds"), "{line}");
        assert!(line.contains("elapsed 4m12s"), "{line}");
        assert!(line.contains("ETA ~"), "{line}");

        let waiting = format_progress_line(
            "802",
            &json!({
                "status": "queued",
                "wait_reason": "worker",
                "stage": "排队等待执行",
            }),
            Duration::from_secs(15),
        );
        assert!(waiting.contains("queued (waiting: worker)"), "{waiting}");
        assert!(waiting.contains("排队等待执行"), "{waiting}");
        assert!(!waiting.contains("ETA"), "{waiting}");

        assert_eq!(format_duration(Duration::from_secs(3665)), "1h01m05s");
        let no_unit = format_progress_line(
            "803",
            &json!({
                "status": "running",
                "progress_done": 1,
                "progress_total": 4,
                "started_at": (chrono::Utc::now() - chrono::Duration::seconds(20)).to_rfc3339(),
            }),
            Duration::from_secs(1),
        );
        assert!(no_unit.contains("1/4 |"), "{no_unit}");
        assert!(no_unit.contains("ETA ~"), "{no_unit}");
        let plain =
            format_progress_line("804", &json!({"status": "running"}), Duration::from_secs(5));
        assert!(plain.contains("in progress"), "{plain}");

        let http = CliError::from_boxed(&HttpError {
            status: 422,
            code: "invalid_json".into(),
            message: "bad field".into(),
            field: Some("lgbm.max_depht".into()),
            suggestion: Some("max_depth".into()),
        });
        assert_eq!(http.status, Some(422));
        assert_eq!(http.field.as_deref(), Some("lgbm.max_depht"));
        assert_eq!(http.suggestion.as_deref(), Some("max_depth"));
        let empty_code = CliError::from_boxed(&HttpError {
            status: 500,
            code: " ".into(),
            message: "boom".into(),
            field: None,
            suggestion: None,
        });
        assert_eq!(empty_code.code, "http_error");
        let json_err = serde_json::from_str::<Value>("{").unwrap_err();
        assert_eq!(CliError::from_boxed(&json_err).code, "invalid_response");
        let cfg = CliError::configuration("missing url");
        assert_eq!(cfg.code, "configuration");
        let decoded = decode_http_error(
            422,
            br#"{"error":{"code":"invalid_json","message":"m","field":"f","suggestion":"s"}}"#,
        );
        assert_eq!(decoded.field.as_deref(), Some("f"));
        assert_eq!(decoded.suggestion.as_deref(), Some("s"));

        // Immediate timeout in get_retryable includes task_id and re-attach hint.
        let make_cfg = |url: String| Config {
            profile: Some("test".into()),
            study: None,
            study_explicit: false,
            url,
            token: "t".into(),
            timeout: 1,
            sdk: PathBuf::from("."),
        };
        let client_to = Client::new(make_cfg("http://127.0.0.1:1".into()), 1, Some(0));
        let err = client_to
            .get_retryable("tasks/7", Some("7".into()))
            .unwrap_err();
        assert!(err.to_string().contains("qsuite tasks wait 7"), "{err}");

        // Non-retryable 404 returns immediately without retrying.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            use std::io::{Read, Write};
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf);
            let body = r#"{"error":{"code":"not_found","message":"missing"}}"#;
            let _ = write!(
                sock,
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
        });
        let client_404 = Client::new(make_cfg(format!("http://{addr}")), 1, Some(5));
        let err404 = client_404
            .get_retryable("tasks/404", Some("404".into()))
            .unwrap_err();
        srv.join().unwrap();
        assert!(err404.to_string().contains("404"), "{err404}");
    }
}
