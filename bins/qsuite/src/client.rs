use crate::*;
use std::time::{Duration, Instant};

#[derive(Debug, thiserror::Error)]
#[error("HTTP {status} {code}: {message}")]
pub struct HttpError {
    pub status: u16,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, thiserror::Error)]
#[error("{message}")]
pub struct CliError {
    pub code: String,
    pub message: String,
    pub status: Option<u16>,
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
        HttpError {
            status,
            code,
            message,
        }
    } else {
        HttpError {
            status,
            code: "http_error".into(),
            message: format!("upstream returned non-JSON HTTP {status} response"),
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
        let chunk_sha = response
            .headers()
            .get("x-chunk-sha256")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let bytes = response
            .body_mut()
            .with_config()
            .limit(128 * 1024 * 1024)
            .read_to_vec()?;
        if !status.is_success() {
            return Err(decode_http_error(status.as_u16(), &bytes).into());
        }
        Ok((bytes, chunk_sha))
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
    pub fn poll(&self, path: &str, mut value: Value) -> Result<Value> {
        let start = Instant::now();
        let mut initial = true;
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
                ) => {}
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
            std::thread::sleep(left().map_or(self.interval, |t| t.min(self.interval)));
            if left() == Some(Duration::ZERO) {
                return Err(CliError::timeout(
                    format!("wait timeout for {path}"),
                    task_id,
                    status_opt,
                )
                .into());
            }
            value = self.request("GET", path, None, left())?;
        }
    }
}
