use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, ErrorKind, Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use ureq::Agent;

use crate::error::IngestError;

const DEFAULT_TIMEOUT_SECS: u64 = 30;
const DEFAULT_MAX_RETRIES: u32 = 3;
const DEFAULT_BASE_BACKOFF_MS: u64 = 1000;
const DEFAULT_MIN_DOMAIN_INTERVAL_MS: u64 = 200;
const DEFAULT_MAX_BODY_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const HTTP_OK_MIN: u16 = 200;
const HTTP_OK_MAX: u16 = 299;
const RETRYABLE_HTTP_STATUSES: &[u16] = &[429, 500, 502, 503, 504];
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

/// Transfer statistics for the response body, measured in decoded bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DownloadProgress<'a> {
    pub url: &'a str,
    pub downloaded: u64,
    pub total: Option<u64>,
    pub bytes_per_sec: u64,
    pub finished: bool,
}

/// Low-level HTTP GET transport abstraction enabling deterministic offline tests.
pub trait HttpTransport: Send + Sync {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError>;

    fn get_with_progress(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        on_progress: &mut dyn FnMut(DownloadProgress<'_>),
    ) -> Result<HttpResponse, IngestError> {
        let resp = self.get(url, headers)?;
        let len = resp.body.len() as u64;
        on_progress(DownloadProgress {
            url,
            downloaded: len,
            total: Some(len),
            bytes_per_sec: 0,
            finished: true,
        });
        Ok(resp)
    }

    fn get_to_writer(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        max_bytes: u64,
        writer: &mut dyn Write,
    ) -> Result<(u16, u64), IngestError> {
        let resp = self.get(url, headers)?;
        if !(HTTP_OK_MIN..=HTTP_OK_MAX).contains(&resp.status) {
            return Ok((resp.status, 0));
        }
        let len = resp.body.len() as u64;
        if len > max_bytes {
            return Err(IngestError::Http {
                url: url.to_owned(),
                detail: format!("downloaded {len} bytes exceeds limit {max_bytes}"),
            });
        }
        writer.write_all(&resp.body)?;
        Ok((resp.status, len))
    }
}

struct HashingWriter {
    inner: BufWriter<File>,
    hasher: Sha256,
}

impl HashingWriter {
    fn new(file: File) -> Self {
        Self {
            inner: BufWriter::with_capacity(64 * 1024, file),
            hasher: Sha256::new(),
        }
    }

    fn finish(mut self) -> std::io::Result<String> {
        self.inner.flush()?;
        self.inner
            .into_inner()
            .map_err(std::io::Error::from)?
            .sync_all()?;
        Ok(format!("{:x}", self.hasher.finalize()))
    }
}

impl Write for HashingWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

fn read_body_with_progress(
    url: &str,
    mut reader: impl Read,
    mut total: Option<u64>,
    max_body_bytes: u64,
    emit_interval: Duration,
    on_progress: &mut dyn FnMut(DownloadProgress<'_>),
) -> Result<Vec<u8>, IngestError> {
    let error = |detail| IngestError::Http {
        url: url.to_owned(),
        detail,
    };
    if let Some(t) = total.filter(|&t| t > max_body_bytes) {
        return Err(error(format!(
            "content length {t} exceeds limit {max_body_bytes}"
        )));
    }
    let started = Instant::now();
    let mut last_emit = started;
    let mut window_start = started;
    let mut window_bytes = 0_u64;
    let mut downloaded = 0_u64;
    let mut buf = [0_u8; 16 * 1024];
    let mut body = Vec::new();
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(error(e.to_string())),
        };
        downloaded += n as u64;
        if downloaded > max_body_bytes {
            return Err(error(format!(
                "downloaded {downloaded} bytes exceeds limit {max_body_bytes}"
            )));
        }
        body.extend_from_slice(&buf[..n]);
        if total.is_some_and(|t| downloaded > t) {
            total = None;
        }
        window_bytes += n as u64;
        let now = Instant::now();
        if now.duration_since(last_emit) >= emit_interval {
            let elapsed_ms = now.duration_since(window_start).as_millis().max(1);
            on_progress(DownloadProgress {
                url,
                downloaded,
                total,
                bytes_per_sec: (u128::from(window_bytes) * 1000 / elapsed_ms) as u64,
                finished: false,
            });
            last_emit = now;
            if elapsed_ms >= 500 {
                window_start = now;
                window_bytes = 0;
            }
        }
    }
    let total_ms = started.elapsed().as_millis().max(1);
    on_progress(DownloadProgress {
        url,
        downloaded,
        total,
        bytes_per_sec: (u128::from(downloaded) * 1000 / total_ms) as u64,
        finished: true,
    });
    Ok(body)
}

struct UreqTransport {
    agent: Agent,
    max_body_bytes: u64,
}

impl UreqTransport {
    fn request(
        &self,
        url: &str,
        headers: &[(&str, &str)],
    ) -> Result<ureq::http::Response<ureq::Body>, IngestError> {
        let mut req = self.agent.get(url);
        for &(k, v) in headers {
            req = req.header(k, v);
        }
        req.call().map_err(|e| IngestError::Http {
            url: url.to_owned(),
            detail: e.to_string(),
        })
    }
}

impl HttpTransport for UreqTransport {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let mut resp = self.request(url, headers)?;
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

    fn get_with_progress(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        on_progress: &mut dyn FnMut(DownloadProgress<'_>),
    ) -> Result<HttpResponse, IngestError> {
        let mut resp = self.request(url, headers)?;
        let encoded = resp
            .headers()
            .get("Content-Encoding")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .is_some_and(|enc| !enc.is_empty() && !enc.eq_ignore_ascii_case("identity"));
        let total = if encoded {
            None
        } else {
            resp.headers()
                .get("Content-Length")
                .and_then(|v| v.to_str().ok()?.parse().ok())
        };
        let body = read_body_with_progress(
            url,
            resp.body_mut().as_reader(),
            total,
            self.max_body_bytes,
            Duration::from_millis(150),
            on_progress,
        )?;
        Ok(HttpResponse {
            url: url.to_owned(),
            status: resp.status().as_u16(),
            body,
        })
    }

    fn get_to_writer(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        max_bytes: u64,
        writer: &mut dyn Write,
    ) -> Result<(u16, u64), IngestError> {
        let mut resp = self.request(url, headers)?;
        let status = resp.status().as_u16();
        if !(HTTP_OK_MIN..=HTTP_OK_MAX).contains(&status) {
            return Ok((status, 0));
        }
        let encoded = resp
            .headers()
            .get("Content-Encoding")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .is_some_and(|enc| !enc.is_empty() && !enc.eq_ignore_ascii_case("identity"));
        let total: Option<u64> = if encoded {
            None
        } else {
            resp.headers()
                .get("Content-Length")
                .and_then(|v| v.to_str().ok()?.parse().ok())
        };
        let error = |detail| IngestError::Http {
            url: url.to_owned(),
            detail,
        };
        if let Some(t) = total.filter(|&t| t > max_bytes) {
            return Err(error(format!(
                "content length {t} exceeds limit {max_bytes}"
            )));
        }
        let mut reader = resp.body_mut().as_reader();
        let mut buf = [0_u8; 64 * 1024];
        let mut downloaded = 0_u64;
        loop {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(error(e.to_string())),
            };
            downloaded += n as u64;
            if downloaded > max_bytes {
                return Err(error(format!(
                    "downloaded {downloaded} bytes exceeds limit {max_bytes}"
                )));
            }
            writer.write_all(&buf[..n])?;
        }
        Ok((status, downloaded))
    }
}

type ProgressCallback = Arc<dyn Fn(DownloadProgress<'_>) + Send + Sync>;

/// Blocking HTTP client with exponential backoff retries and per-host pacing.
pub struct HttpClient {
    transport: Arc<dyn HttpTransport>,
    config: HttpConfig,
    download_progress: Option<ProgressCallback>,
    domain_intervals: HashMap<String, Duration>,
    next_allowed: Mutex<HashMap<String, Instant>>,
}

impl HttpClient {
    /// Creates an `HttpClient` backed by `ureq`.
    pub fn new(config: HttpConfig) -> Self {
        let agent: Agent = Agent::config_builder()
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::PlatformVerifier)
                    .build(),
            )
            .timeout_connect(Some(config.timeout))
            .timeout_recv_response(Some(config.timeout))
            .timeout_per_read(Some(config.timeout))
            .timeout_per_write(Some(config.timeout))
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
            download_progress: None,
            domain_intervals: HashMap::new(),
            next_allowed: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the client's base [`HttpConfig`].
    pub fn config(&self) -> &HttpConfig {
        &self.config
    }

    /// Registers a callback for download progress on each request attempt.
    pub fn with_download_progress(mut self, callback: ProgressCallback) -> Self {
        self.download_progress = Some(callback);
        self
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

    pub(crate) fn get_optional(
        &self,
        url: &str,
        optional: bool,
    ) -> Result<Option<HttpResponse>, IngestError> {
        match self.get_bytes(url, &[("Referer", url)]) {
            Err(IngestError::HttpStatus {
                status: 404 | 410, ..
            }) if optional => Ok(None),
            response => response.map(Some),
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
            let result = if let Some(cb) = &self.download_progress {
                self.transport
                    .get_with_progress(url, &all_headers, &mut |p| cb(p))
            } else {
                self.transport.get(url, &all_headers)
            };
            let extra_waf_backoff = match result {
                Ok(resp) if (HTTP_OK_MIN..=HTTP_OK_MAX).contains(&resp.status) => {
                    return Ok(resp);
                }
                Ok(resp) => {
                    let retryable = RETRYABLE_HTTP_STATUSES.contains(&resp.status);
                    if !retryable || attempt == self.config.max_retries {
                        return Err(IngestError::HttpStatus {
                            url: url.to_owned(),
                            status: resp.status,
                        });
                    }
                    if resp.status == 429 { 4 } else { 1 }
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
                    1
                }
                Err(other) => return Err(other),
            };
            let factor =
                (1_u32 << attempt.min(MAX_BACKOFF_SHIFT)).saturating_mul(extra_waf_backoff);
            std::thread::sleep(self.config.base_backoff * factor);
        }
        unreachable!("retry loop always returns on final attempt")
    }

    /// Streams an HTTP GET response directly to `dest` with O(1) RAM, computing its SHA-256 on the fly.
    ///
    /// Returns `Ok(None)` when `optional` is `true` and the server responds with `404` or `410`.
    pub fn download_to_file(
        &self,
        url: &str,
        headers: &[(&str, &str)],
        dest: &Path,
        max_bytes: u64,
        optional: bool,
    ) -> Result<Option<(u64, String)>, IngestError> {
        let host = Self::extract_host(url)?;
        let mut all_headers = Vec::with_capacity(headers.len() + 1);
        all_headers.push(("User-Agent", self.config.user_agent.as_str()));
        all_headers.extend_from_slice(headers);

        for attempt in 0..=self.config.max_retries {
            self.wait_for_domain_slot(&host);
            let file = File::create(dest)?;
            let mut hw = HashingWriter::new(file);
            let result = self
                .transport
                .get_to_writer(url, &all_headers, max_bytes, &mut hw);
            let extra_waf_backoff = match result {
                Ok((status, bytes)) if (HTTP_OK_MIN..=HTTP_OK_MAX).contains(&status) => {
                    let sha256 = hw.finish()?;
                    return Ok(Some((bytes, sha256)));
                }
                Ok((status, _)) => {
                    drop(hw);
                    let _ = std::fs::remove_file(dest);
                    if optional && matches!(status, 404 | 410) {
                        return Ok(None);
                    }
                    let retryable = RETRYABLE_HTTP_STATUSES.contains(&status);
                    if !retryable || attempt == self.config.max_retries {
                        return Err(IngestError::HttpStatus {
                            url: url.to_owned(),
                            status,
                        });
                    }
                    if status == 429 { 4 } else { 1 }
                }
                Err(IngestError::Http {
                    url: err_url,
                    detail,
                }) => {
                    drop(hw);
                    let _ = std::fs::remove_file(dest);
                    if attempt == self.config.max_retries {
                        return Err(IngestError::Http {
                            url: err_url,
                            detail,
                        });
                    }
                    1
                }
                Err(other) => {
                    drop(hw);
                    let _ = std::fs::remove_file(dest);
                    return Err(other);
                }
            };
            let factor =
                (1_u32 << attempt.min(MAX_BACKOFF_SHIFT)).saturating_mul(extra_waf_backoff);
            std::thread::sleep(self.config.base_backoff * factor);
        }
        unreachable!("retry loop always returns on final attempt")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_progress_tracks_chunks_and_downgrades_short_totals() {
        let input = vec![5; 16385];
        for (initial, final_total) in [
            (Some(16385), Some(16385)),
            (None, None),
            (Some(16384), None),
        ] {
            let mut events = Vec::new();
            let body = read_body_with_progress(
                "test",
                input.as_slice(),
                initial,
                16385,
                Duration::ZERO,
                &mut |p| {
                    assert_eq!(p.url, "test");
                    events.push((p.downloaded, p.total, p.finished));
                },
            )
            .unwrap();
            assert_eq!(body, input);
            assert_eq!(
                events,
                [
                    (16384, initial, false),
                    (16385, final_total, false),
                    (16385, final_total, true)
                ]
            );
        }
    }

    #[test]
    fn oversized_lengths_and_chunks_are_rejected() {
        for (total, detail) in [
            (Some(3), "content length 3 exceeds limit 2"),
            (None, "downloaded 3 bytes exceeds limit 2"),
        ] {
            let result =
                read_body_with_progress("test", &b"abc"[..], total, 2, Duration::ZERO, &mut |_| {
                    panic!("unexpected progress")
                });
            assert!(
                matches!(result, Err(IngestError::Http { url, detail: msg }) if url == "test" && msg == detail)
            );
        }
    }

    #[test]
    fn download_to_file_streams_retries_enforces_limits_and_cleans_up() {
        use std::io::Write as _;
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let payload = vec![b'x'; 80_000];
        let expected_sha = format!("{:x}", Sha256::digest(&payload));

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let payload_srv = payload.clone();
        let server = std::thread::spawn(move || {
            for _ in 0..7 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut req_buf = [0_u8; 1024];
                let n = stream.read(&mut req_buf).unwrap();
                let req = String::from_utf8_lossy(&req_buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                if first_line.contains(" /ok ") {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        payload_srv.len()
                    );
                    stream.write_all(hdr.as_bytes()).unwrap();
                    stream.write_all(&payload_srv).unwrap();
                } else if first_line.contains(" /missing ") {
                    stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .unwrap();
                } else if first_line.contains(" /retry ") {
                    if hits_srv.fetch_add(1, Ordering::SeqCst) == 0 {
                        stream
                            .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .unwrap();
                    } else {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                            .unwrap();
                    }
                } else if first_line.contains(" /too-big-hdr ") {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n",
                        )
                        .unwrap();
                } else if first_line.contains(" /too-big-stream ") {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n1234567890")
                        .unwrap();
                }
            }
        });

        let client = HttpClient::new(HttpConfig {
            min_domain_interval: Duration::ZERO,
            base_backoff: Duration::from_millis(1),
            max_retries: 2,
            ..Default::default()
        });
        let base = format!("http://{addr}");

        let ok_path = dir.path().join("ok.bin");
        let res = client
            .download_to_file(&format!("{base}/ok"), &[], &ok_path, 200_000, false)
            .unwrap()
            .unwrap();
        assert_eq!(res, (payload.len() as u64, expected_sha));
        assert_eq!(std::fs::read(&ok_path).unwrap(), payload);

        let miss_path = dir.path().join("miss.bin");
        assert!(
            client
                .download_to_file(&format!("{base}/missing"), &[], &miss_path, 1024, true)
                .unwrap()
                .is_none()
        );
        assert!(!miss_path.exists());

        let err_404 = client
            .download_to_file(&format!("{base}/missing"), &[], &miss_path, 1024, false)
            .unwrap_err();
        assert!(matches!(
            err_404,
            IngestError::HttpStatus { status: 404, .. }
        ));

        let retry_path = dir.path().join("retry.bin");
        let (len, sha) = client
            .download_to_file(&format!("{base}/retry"), &[], &retry_path, 1024, false)
            .unwrap()
            .unwrap();
        assert_eq!(len, 2);
        assert_eq!(sha, format!("{:x}", Sha256::digest(b"ok")));
        assert_eq!(std::fs::read(&retry_path).unwrap(), b"ok");

        // Header Content-Length check & streaming byte limit check both clean up dest.
        let big_path = dir.path().join("big.bin");
        let no_retry = HttpClient::new(HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        });
        let err_hdr = no_retry
            .download_to_file(&format!("{base}/too-big-hdr"), &[], &big_path, 10, false)
            .unwrap_err();
        assert!(err_hdr.to_string().contains("exceeds limit"));
        assert!(!big_path.exists());

        let err_stream = no_retry
            .download_to_file(&format!("{base}/too-big-stream"), &[], &big_path, 5, false)
            .unwrap_err();
        assert!(err_stream.to_string().contains("exceeds limit"));
        assert!(!big_path.exists());

        server.join().unwrap();
    }

    #[test]
    fn default_transport_get_to_writer_handles_ok_limit_and_status() {
        struct StaticTransport(u16, Vec<u8>);
        impl HttpTransport for StaticTransport {
            fn get(
                &self,
                url: &str,
                _headers: &[(&str, &str)],
            ) -> Result<HttpResponse, IngestError> {
                Ok(HttpResponse {
                    url: url.to_owned(),
                    status: self.0,
                    body: self.1.clone(),
                })
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("t.bin");

        let ok_client = HttpClient::with_transport(
            HttpConfig {
                min_domain_interval: Duration::ZERO,
                max_retries: 0,
                ..Default::default()
            },
            Arc::new(StaticTransport(200, b"hello".to_vec())),
        );
        let (len, sha) = ok_client
            .download_to_file("http://t.local/a", &[], &dest, 10, false)
            .unwrap()
            .unwrap();
        assert_eq!(len, 5);
        assert_eq!(sha, format!("{:x}", Sha256::digest(b"hello")));
        assert!(
            ok_client
                .download_to_file("http://t.local/a", &[], &dest, 3, false)
                .unwrap_err()
                .to_string()
                .contains("exceeds limit")
        );

        let nf_client = HttpClient::with_transport(
            HttpConfig {
                min_domain_interval: Duration::ZERO,
                max_retries: 0,
                ..Default::default()
            },
            Arc::new(StaticTransport(404, Vec::new())),
        );
        assert!(
            nf_client
                .download_to_file("http://t.local/a", &[], &dest, 10, true)
                .unwrap()
                .is_none()
        );
    }
}
