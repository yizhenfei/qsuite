use crate::*;
use std::time::{Duration, Instant};

#[derive(Debug, thiserror::Error)]
#[error("HTTP {status} {code}: {message}")]
pub struct HttpError {
    pub status: u16,
    code: String,
    message: String,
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
            return Err("configure a client profile or specify --url".into());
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
            let e: Value = serde_json::from_slice(&bytes).unwrap_or_default();
            let e = e.get("error").filter(|v| v.is_object()).unwrap_or(&e);
            return Err(HttpError {
                status: status.as_u16(),
                code: e["code"].as_str().unwrap_or_default().into(),
                message: e["message"]
                    .as_str()
                    .map(String::from)
                    .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned()),
            }
            .into());
        }
        Ok((bytes, chunk_sha))
    }
    pub fn post(&self, path: &str, body: Value) -> Result<Value> {
        self.request("POST", path, Some(body), None)
    }
    pub fn put(&self, path: &str, body: Value) -> Result<Value> {
        self.request("PUT", path, Some(body), None)
    }
    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        remaining: Option<Duration>,
    ) -> Result<Value> {
        if self.cfg.url.is_empty() {
            return Err("configure a client profile or specify --url".into());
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
            let e: Value = serde_json::from_slice(&bytes).unwrap_or_default();
            let e = e.get("error").filter(|v| v.is_object()).unwrap_or(&e);
            return Err(HttpError {
                status: status.as_u16(),
                code: e["code"].as_str().unwrap_or_default().into(),
                message: e["message"]
                    .as_str()
                    .map(String::from)
                    .unwrap_or_else(|| String::from_utf8_lossy(&bytes).into_owned()),
            }
            .into());
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    pub fn poll(&self, path: &str, mut value: Value) -> Result<Value> {
        let start = Instant::now();
        let mut initial = true;
        loop {
            match value["status"].as_str() {
                Some("succeeded" | "completed" | "ready") => return Ok(value),
                Some(
                    "running" | "queued" | "pending" | "compiling" | "canceling" | "cancelling"
                    | "pausing" | "submitted",
                ) => {}
                None if initial => {}
                Some(status @ ("paused" | "cancelled" | "canceled")) => {
                    return Err(format!("{path} {status}").into());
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
                    return Err(format!("{path} failed: {}", scalar(reason)).into());
                }
                _ => return Err(format!("{path}: {value}").into()),
            }
            initial = false;
            let left = || self.limit.map(|d| d.saturating_sub(start.elapsed()));
            std::thread::sleep(left().map_or(self.interval, |t| t.min(self.interval)));
            if left() == Some(Duration::ZERO) {
                return Err(format!("wait timeout for {path}").into());
            }
            value = self.request("GET", path, None, left())?;
        }
    }
}
