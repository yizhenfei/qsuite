use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::time::{Duration, Instant};

use qsuite_core::{TradeDate, TradingCalendar};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::raw_cache::atomic_write_bytes;
use crate::{AuditEvent, AuditLog, IngestError, RawCache};

const URL: &str = "https://api.tushare.pro";
pub const DEFAULT_MIN_INTERVAL_MS: u64 = 130;
pub const DEFAULT_PAGE_LIMIT: usize = 5000;
const BACKOFF_SECS: [u64; 5] = [5, 15, 30, 60, 60];
const MAX_PAGES: usize = 200;

pub struct TushareResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportError {
    Transient,
    Permanent,
}

pub trait TushareTransport {
    fn post(&mut self, request: &Value) -> Result<TushareResponse, TransportError>;
}

struct HttpTransport(ureq::Agent);

impl TushareTransport for HttpTransport {
    fn post(&mut self, request: &Value) -> Result<TushareResponse, TransportError> {
        let mut response = self
            .0
            .post(URL)
            .content_type("application/json")
            .send(request.to_string())
            .map_err(|error| match error {
                ureq::Error::Timeout(_)
                | ureq::Error::Io(_)
                | ureq::Error::ConnectionFailed
                | ureq::Error::HostNotFound => TransportError::Transient,
                _ => TransportError::Permanent,
            })?;
        let status = response.status().as_u16();
        let mut body = Vec::new();
        if (200..300).contains(&status) {
            body = response
                .body_mut()
                .with_config()
                .limit(32 * 1024 * 1024)
                .read_to_vec()
                .map_err(|error| match error {
                    ureq::Error::Timeout(_) | ureq::Error::Io(_) => TransportError::Transient,
                    _ => TransportError::Permanent,
                })?;
        }
        Ok(TushareResponse { status, body })
    }
}

pub struct TushareClient {
    transport: Box<dyn TushareTransport>,
    token: String,
    min_interval_ms: u64,
    interval_ms: u64,
    page_limit: usize,
    successes: usize,
    last_request: Option<Instant>,
    sleep: fn(Duration),
    now: fn() -> Instant,
}

#[derive(Deserialize, Serialize)]
struct Response<T> {
    code: i64,
    msg: Option<String>,
    data: Option<T>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Page {
    pub(crate) fields: Vec<String>,
    pub(crate) items: Vec<Vec<Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    has_more: Option<bool>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct Completion {
    pub pages: usize,
    pub total_rows: usize,
    pub complete: bool,
}

#[derive(Deserialize, Serialize)]
struct CacheMarker {
    #[serde(flatten)]
    completion: Completion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    end_date: Option<String>,
}

#[derive(Clone, Copy)]
pub struct FetchOptions {
    pub cutoff: TradeDate,
    pub force: bool,
    pub allow_coverage_lag: bool,
}

#[derive(Clone, Copy)]
pub struct FetchProgress {
    pub done: usize,
    pub total: usize,
    pub date: TradeDate,
    pub interval_ms: u64,
    pub total_rows: usize,
}

pub(crate) struct FetchSlice {
    pub key: String,
    pub api: &'static str,
    pub fields: &'static str,
    pub params: Map<String, Value>,
    pub date: TradeDate,
    pub frozen: bool,
}

pub(crate) fn fetch_slices(
    client: &mut TushareClient,
    cache: &RawCache,
    options: FetchOptions,
    slices: Vec<FetchSlice>,
    mut progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let mut total_rows = 0;
    let total = slices.len();
    for (idx, slice) in slices.into_iter().enumerate() {
        let cached = if slice.frozen && !options.force {
            cache_marker(cache, &slice.key)?
                .filter(|marker| {
                    !matches!(
                        slice.api,
                        "index_daily" | "index_weight" | "fut_daily" | "fut_mapping"
                    ) || marker.end_date.as_deref()
                        == slice.params.get("end_date").and_then(Value::as_str)
                })
                .map(|marker| marker.completion)
        } else {
            None
        };
        let done = match cached {
            Some(done) => done,
            None => client.fetch_key(
                cache,
                &slice.key,
                slice.api,
                slice.fields,
                slice.params,
                true,
            )?,
        };
        total_rows += done.total_rows;
        progress(FetchProgress {
            done: idx + 1,
            total,
            date: slice.date,
            interval_ms: client.interval_ms(),
            total_rows,
        });
    }
    Ok(())
}

pub(crate) fn date_range_params(start: TradeDate, end: TradeDate) -> Map<String, Value> {
    Map::from_iter([
        ("start_date".into(), json!(compact_date(start))),
        ("end_date".into(), json!(compact_date(end))),
    ])
}

#[derive(Clone, Copy)]
pub(crate) struct DailyEndpoint {
    pub name: &'static str,
    pub fields: &'static str,
    pub start: (i32, u8, u8),
    pub delayed: bool,
}

impl DailyEndpoint {
    pub(crate) fn dates(
        self,
        calendar: &TradingCalendar,
        cutoff: TradeDate,
    ) -> impl Iterator<Item = TradeDate> + use<'_> {
        let start = TradeDate::from_ymd(self.start.0, self.start.1, self.start.2).unwrap();
        calendar
            .dates()
            .iter()
            .copied()
            .filter(move |&date| date >= start && date <= cutoff)
    }

    pub(crate) fn key(self, date: TradeDate) -> String {
        format!("{}/{}/{date}", self.name, date.year())
    }

    pub(crate) fn fetch(
        self,
        client: &mut TushareClient,
        cache: &RawCache,
        calendar: &TradingCalendar,
        options: FetchOptions,
        audit: &mut AuditLog,
        mut progress: impl FnMut(FetchProgress),
    ) -> Result<(), IngestError> {
        let FetchOptions {
            cutoff,
            force,
            allow_coverage_lag,
        } = options;
        let dates: Vec<_> = self.dates(calendar, cutoff).collect();
        let mut total_rows = 0;
        let previous = self
            .delayed
            .then(|| calendar.prev_trade_date(cutoff))
            .flatten();
        for (idx, &date) in dates.iter().enumerate() {
            let key = self.key(date);
            let frozen = if !force && date < cutoff {
                completed(cache, &key)?
            } else {
                None
            };
            let done = match frozen {
                Some(done) => done,
                None => client.fetch_key(
                    cache,
                    &key,
                    self.name,
                    self.fields,
                    Map::from_iter([("trade_date".into(), json!(compact_date(date)))]),
                    false,
                )?,
            };
            if done.total_rows == 0 {
                let tail_allowed = allow_coverage_lag
                    && (date == cutoff || (self.delayed && Some(date) == previous));
                if !tail_allowed {
                    return Err(api_error(
                        self.name,
                        format!(
                            "empty data for {date} (pass --allow-coverage-lag to allow unpublished tail dates)"
                        ),
                    ));
                }
                audit.record(AuditEvent::SpecialRuleApplied {
                    entity: self.name.into(),
                    key: date.to_string(),
                    rule: "publication_pending".into(),
                    detail: "Tushare returned zero rows (allowed by --allow-coverage-lag)".into(),
                })?;
            }
            total_rows += done.total_rows;
            progress(FetchProgress {
                done: idx + 1,
                total: dates.len(),
                date,
                interval_ms: client.interval_ms(),
                total_rows,
            });
        }
        Ok(())
    }
}

impl TushareClient {
    pub fn new(
        token: String,
        min_interval_ms: u64,
        page_limit: usize,
    ) -> Result<Self, IngestError> {
        let agent = ureq::Agent::config_builder()
            .tls_config(
                ureq::tls::TlsConfig::builder()
                    .root_certs(ureq::tls::RootCerts::PlatformVerifier)
                    .build(),
            )
            .timeout_global(Some(Duration::from_secs(60)))
            .http_status_as_error(false)
            .max_redirects(0)
            .build()
            .into();
        Self::with_transport(token, min_interval_ms, page_limit, HttpTransport(agent))
    }

    pub fn with_transport(
        token: String,
        min_interval_ms: u64,
        page_limit: usize,
        transport: impl TushareTransport + 'static,
    ) -> Result<Self, IngestError> {
        if token.trim().is_empty() {
            return Err(api_error("Tushare", "set TUSHARE_TOKEN to use Tushare"));
        }
        if page_limit == 0 {
            return Err(api_error("Tushare", "page_limit must be positive"));
        }
        Ok(Self {
            transport: Box::new(transport),
            token,
            min_interval_ms,
            interval_ms: min_interval_ms,
            page_limit,
            successes: 0,
            last_request: None,
            sleep: std::thread::sleep,
            now: Instant::now,
        })
    }

    pub fn interval_ms(&self) -> u64 {
        self.interval_ms
    }

    pub fn fetch_key(
        &mut self,
        cache: &RawCache,
        key: &str,
        api: &str,
        fields: &str,
        mut params: Map<String, Value>,
        complete_empty: bool,
    ) -> Result<Completion, IngestError> {
        if key.split('/').any(|segment| {
            segment.is_empty()
                || !segment
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        }) {
            return Err(api_error("Tushare", "invalid cache key"));
        }
        params.insert("limit".into(), json!(self.page_limit));
        let lock_path = lock_path(cache, key);
        fs::create_dir_all(lock_path.parent().expect("cache lock has a parent"))?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        lock.lock()?;
        let marker = cache.data_path(&done_rel(key));
        let mut offset = 0;
        for idx in 0..MAX_PAGES {
            params.insert("offset".into(), json!(offset));
            let request =
                json!({"api_name": api, "token": self.token, "params": params, "fields": fields});
            let (status, mut response) = self.request(&request)?;
            let page = response
                .data
                .as_ref()
                .ok_or_else(|| api_error("Tushare", "response data missing"))?;
            offset += page.items.len();
            let finished = page.items.is_empty() || page.has_more == Some(false);

            self.redact(&mut response);
            if idx == 0 {
                match fs::remove_file(&marker) {
                    Ok(()) => {}
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            cache.write(
                &page_rel(key, idx),
                URL,
                status,
                &serde_json::to_vec(&response)?,
            )?;
            if finished {
                let completion = Completion {
                    pages: idx + 1,
                    total_rows: offset,
                    complete: offset != 0 || complete_empty,
                };
                if completion.complete {
                    let done = CacheMarker {
                        completion,
                        end_date: params
                            .get("end_date")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                    };
                    atomic_write_bytes(&marker, &serde_json::to_vec(&done)?)?;
                }
                return Ok(completion);
            }
        }
        Err(api_error(
            "Tushare",
            "pagination exceeded 200 pages without completion",
        ))
    }

    fn redact(&self, response: &mut Response<Page>) {
        if let Some(msg) = &mut response.msg
            && msg.contains(&self.token)
        {
            msg.clear();
        }
        if let Some(page) = &mut response.data {
            for field in &mut page.fields {
                if field.contains(&self.token) {
                    field.clear();
                }
            }
            for item in page.items.iter_mut().flatten() {
                match item {
                    Value::String(s) if s.contains(&self.token) => *item = Value::Null,
                    Value::Number(n) if n.as_str().contains(&self.token) => *item = Value::Null,
                    _ => {}
                }
            }
        }
    }

    fn request(&mut self, request: &Value) -> Result<(u16, Response<Page>), IngestError> {
        let mut backoffs = BACKOFF_SECS.into_iter();
        loop {
            if let Some(last) = self.last_request {
                let elapsed = (self.now)().saturating_duration_since(last);
                let wait = Duration::from_millis(self.interval_ms).saturating_sub(elapsed);
                if !wait.is_zero() {
                    (self.sleep)(wait);
                }
            }
            self.last_request = Some((self.now)());
            let detail = match self.transport.post(request) {
                Err(TransportError::Transient) => "transient network failure",
                Err(TransportError::Permanent) => {
                    self.successes = 0;
                    return Err(api_error("Tushare", "HTTP transport failure"));
                }
                Ok(reply) if matches!(reply.status, 429 | 500 | 502 | 503 | 504) => {
                    "transient HTTP status or rate limit"
                }
                Ok(reply) if (200..300).contains(&reply.status) => {
                    let response: Response<Value> =
                        serde_json::from_slice(&reply.body).map_err(|_| {
                            self.successes = 0;
                            api_error("Tushare", "invalid response JSON")
                        })?;
                    match response.code {
                        0 => {
                            let page = response
                                .data
                                .and_then(|data| serde_json::from_value::<Page>(data).ok())
                                .filter(|page| check_page(page).is_ok());
                            let Some(page) = page else {
                                self.successes = 0;
                                return Err(api_error(
                                    "Tushare",
                                    "invalid or missing response page",
                                ));
                            };
                            self.successes += 1;
                            if self.successes == 20 {
                                self.interval_ms = (self.interval_ms
                                    - self.interval_ms.div_ceil(10))
                                .max(self.min_interval_ms);
                                self.successes = 0;
                            }
                            return Ok((
                                reply.status,
                                Response {
                                    code: response.code,
                                    msg: response.msg,
                                    data: Some(page),
                                },
                            ));
                        }
                        40203 => {
                            self.successes = 0;
                            return Err(api_error("Tushare", "permission denied (code 40203)"));
                        }
                        _ if response.msg.as_deref().is_some_and(is_rate_limit) => "API rate limit",
                        50000..=59999
                            if !response
                                .msg
                                .as_deref()
                                .is_some_and(|msg| msg.contains("offset")) =>
                        {
                            "transient API server error"
                        }
                        code => {
                            self.successes = 0;
                            return Err(api_error("Tushare", format!("API error (code {code})")));
                        }
                    }
                }
                Ok(reply) => {
                    self.successes = 0;
                    return Err(IngestError::HttpStatus {
                        url: URL.into(),
                        status: reply.status,
                    });
                }
            };
            self.successes = 0;
            self.interval_ms = self
                .interval_ms
                .saturating_mul(2)
                .min(1000)
                .max(self.min_interval_ms);
            let Some(wait) = backoffs.next() else {
                return Err(api_error("Tushare", format!("{detail} after 5 retries")));
            };
            (self.sleep)(Duration::from_secs(wait));
        }
    }
}

fn is_rate_limit(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "rate limit",
        "rate-limit",
        "frequency",
        "too many requests",
        "频率",
        "频次",
        "限流",
        "每分钟",
        "每小时",
        "每秒",
        "每天最多",
        "访问次数",
        "调用次数",
        "过于频繁",
    ]
    .iter()
    .any(|pattern| message.contains(pattern))
}

pub(crate) fn api_error(source: &str, detail: impl Into<String>) -> IngestError {
    IngestError::Parse {
        source: source.into(),
        detail: detail.into(),
    }
}

pub(crate) fn compact_date(date: TradeDate) -> String {
    date.as_naive_date().format("%Y%m%d").to_string()
}

fn check_page(page: &Page) -> Result<(), IngestError> {
    if page.items.iter().any(|row| {
        row.len() != page.fields.len()
            || row
                .iter()
                .any(|value| matches!(value, Value::Object(_) | Value::Array(_)))
    }) {
        return Err(api_error("Tushare", "invalid page row shape"));
    }
    Ok(())
}

fn done_rel(key: &str) -> String {
    format!("tushare/{key}.done.json")
}

fn page_rel(key: &str, idx: usize) -> String {
    format!("tushare/{key}_p{idx}.json")
}

pub(crate) fn completed(cache: &RawCache, key: &str) -> Result<Option<Completion>, IngestError> {
    Ok(cache_marker(cache, key)?.map(|marker| marker.completion))
}

fn cache_marker(cache: &RawCache, key: &str) -> Result<Option<CacheMarker>, IngestError> {
    let bytes = match fs::read(cache.data_path(&done_rel(key))) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let marker: CacheMarker = serde_json::from_slice(&bytes)?;
    let done = marker.completion;
    if !done.complete || !(1..=MAX_PAGES).contains(&done.pages) {
        return Err(api_error(
            "Tushare cache",
            format!("invalid completion marker for {key}"),
        ));
    }
    Ok(Some(marker))
}

fn lock_path(cache: &RawCache, key: &str) -> std::path::PathBuf {
    cache
        .data_path(&done_rel(key))
        .with_file_name(".write.lock")
}

pub(crate) fn read_pages(
    cache: &RawCache,
    key: &str,
    mut consume: impl FnMut(Page) -> Result<(), IngestError>,
) -> Result<bool, IngestError> {
    let lock = match File::open(lock_path(cache, key)) {
        Ok(lock) => {
            lock.lock_shared()?;
            Some(lock)
        }
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let Some(done) = completed(cache, key)? else {
        return Ok(false);
    };
    let mut count = 0;
    for idx in 0..done.pages {
        let (bytes, _) = cache.read_verified(&page_rel(key, idx))?;
        let response: Response<Page> = serde_json::from_slice(&bytes)
            .map_err(|_| api_error("Tushare cache", format!("invalid page for {key}")))?;
        let page = response
            .data
            .filter(|_| response.code == 0)
            .ok_or_else(|| api_error("Tushare cache", format!("invalid page for {key}")))?;
        check_page(&page)?;
        let terminal = page.items.is_empty() || page.has_more == Some(false);
        if terminal != (idx + 1 == done.pages) {
            return Err(api_error(
                "Tushare cache",
                format!("invalid page termination for {key}"),
            ));
        }
        count += page.items.len();
        consume(page)?;
    }
    if count != done.total_rows {
        return Err(api_error(
            "Tushare cache",
            format!("row count mismatch for {key}"),
        ));
    }
    drop(lock);
    Ok(true)
}

#[cfg(test)]
#[path = "tushare_tests.rs"]
mod tests;
