use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ureq::Agent;

use crate::error::IngestError;

const DEFAULT_TIMEOUT_SECS: u64 = 15;
const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_BASE_BACKOFF_MS: u64 = 300;
const DEFAULT_MIN_DOMAIN_INTERVAL_MS: u64 = 200;
const DEFAULT_MAX_BODY_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (compatible; QSuite/0.1)";
const HTTP_OK_MIN: u16 = 200;
const HTTP_OK_MAX: u16 = 299;
const HTTP_TOO_MANY_REQUESTS: u16 = 429;
const HTTP_SERVER_ERROR_MIN: u16 = 500;
const MAX_BACKOFF_SHIFT: u32 = 10;

/// Configuration for [`HttpClient`] timeouts, retries, and per-domain rate limits.
#[derive(Debug, Clone)]
pub struct HttpConfig {
    pub timeout: Duration,
    pub max_retries: u32,
    pub base_backoff: Duration,
    pub min_domain_interval: Duration,
    pub max_body_bytes: u64,
    pub user_agent: String,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECS),
            max_retries: DEFAULT_MAX_RETRIES,
            base_backoff: Duration::from_millis(DEFAULT_BASE_BACKOFF_MS),
            min_domain_interval: Duration::from_millis(DEFAULT_MIN_DOMAIN_INTERVAL_MS),
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            user_agent: DEFAULT_USER_AGENT.to_owned(),
        }
    }
}

/// Raw HTTP response bytes and status metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub url: String,
    pub status: u16,
    pub body: Vec<u8>,
}

/// Low-level HTTP GET transport abstraction enabling deterministic offline tests.
pub trait HttpTransport: Send + Sync {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError>;
}

struct UreqTransport {
    agent: Agent,
    max_body_bytes: u64,
}

impl HttpTransport for UreqTransport {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let mut req = self.agent.get(url);
        for &(k, v) in headers {
            req = req.header(k, v);
        }
        let mut resp = req.call().map_err(|e| IngestError::Http {
            url: url.to_owned(),
            detail: e.to_string(),
        })?;
        let status = resp.status().as_u16();
        let body = resp
            .body_mut()
            .with_config()
            .limit(self.max_body_bytes)
            .read_to_vec()
            .map_err(|e| IngestError::Http {
                url: url.to_owned(),
                detail: e.to_string(),
            })?;
        Ok(HttpResponse {
            url: url.to_owned(),
            status,
            body,
        })
    }
}

/// Blocking HTTP client with exponential backoff retries and per-host pacing.
pub struct HttpClient {
    transport: Arc<dyn HttpTransport>,
    config: HttpConfig,
    domain_intervals: HashMap<String, Duration>,
    next_allowed: Mutex<HashMap<String, Instant>>,
}

impl HttpClient {
    /// Creates an `HttpClient` backed by `ureq`.
    pub fn new(config: HttpConfig) -> Self {
        let agent: Agent = Agent::config_builder()
            .timeout_global(Some(config.timeout))
            .http_status_as_error(false)
            .build()
            .into();
        let transport = Arc::new(UreqTransport {
            agent,
            max_body_bytes: config.max_body_bytes,
        });
        Self::with_transport(config, transport)
    }

    /// Creates an `HttpClient` using a custom [`HttpTransport`].
    pub fn with_transport(config: HttpConfig, transport: Arc<dyn HttpTransport>) -> Self {
        Self {
            transport,
            config,
            domain_intervals: HashMap::new(),
            next_allowed: Mutex::new(HashMap::new()),
        }
    }

    /// Overrides the minimum interval between requests to a specific lowercase `host`.
    pub fn with_domain_interval(mut self, host: impl Into<String>, interval: Duration) -> Self {
        self.domain_intervals
            .insert(host.into().to_ascii_lowercase(), interval);
        self
    }

    fn extract_host(url: &str) -> Result<String, IngestError> {
        let rest = url
            .strip_prefix("https://")
            .or_else(|| url.strip_prefix("http://"))
            .ok_or_else(|| IngestError::InvalidUrl(url.to_owned()))?;
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let host = authority.split(':').next().unwrap_or("");
        if host.is_empty() {
            return Err(IngestError::InvalidUrl(url.to_owned()));
        }
        Ok(host.to_ascii_lowercase())
    }

    fn wait_for_domain_slot(&self, host: &str) {
        let interval = self
            .domain_intervals
            .get(host)
            .copied()
            .unwrap_or(self.config.min_domain_interval);
        if interval.is_zero() {
            return;
        }
        let sleep_dur = {
            let mut map = self.next_allowed.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            let slot = map.get(host).copied().unwrap_or(now).max(now);
            map.insert(host.to_owned(), slot + interval);
            slot.saturating_duration_since(now)
        };
        if !sleep_dur.is_zero() {
            std::thread::sleep(sleep_dur);
        }
    }

    /// Executes an HTTP GET request with per-host pacing and retry on transient failures.
    pub fn get_bytes(
        &self,
        url: &str,
        headers: &[(&str, &str)],
    ) -> Result<HttpResponse, IngestError> {
        let host = Self::extract_host(url)?;
        let mut all_headers = Vec::with_capacity(headers.len() + 1);
        all_headers.push(("User-Agent", self.config.user_agent.as_str()));
        all_headers.extend_from_slice(headers);

        for attempt in 0..=self.config.max_retries {
            self.wait_for_domain_slot(&host);
            match self.transport.get(url, &all_headers) {
                Ok(resp) if (HTTP_OK_MIN..=HTTP_OK_MAX).contains(&resp.status) => {
                    return Ok(resp);
                }
                Ok(resp) => {
                    let retryable = resp.status == HTTP_TOO_MANY_REQUESTS
                        || resp.status >= HTTP_SERVER_ERROR_MIN;
                    if !retryable || attempt == self.config.max_retries {
                        return Err(IngestError::HttpStatus {
                            url: url.to_owned(),
                            status: resp.status,
                        });
                    }
                }
                Err(IngestError::Http {
                    url: err_url,
                    detail,
                }) => {
                    if attempt == self.config.max_retries {
                        return Err(IngestError::Http {
                            url: err_url,
                            detail,
                        });
                    }
                }
                Err(other) => return Err(other),
            }
            let factor = 1_u32 << attempt.min(MAX_BACKOFF_SHIFT);
            std::thread::sleep(self.config.base_backoff * factor);
        }
        unreachable!("retry loop always returns on final attempt")
    }
}
