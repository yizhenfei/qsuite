use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use qsuite_core::TradeDate;
use qsuite_ingest::{
    AuditEvent, AuditLog, AuditRecord, HttpClient, HttpConfig, HttpResponse, HttpTransport,
    IngestError, QuorumOutcome, QuorumPolicy, RawCache, RawMeta, SourceVote, resolve_quorum,
};

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "qsuite_ingest_test_{tag}_{}_{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn d(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn read_audit_records(path: &Path) -> Vec<AuditRecord> {
    let text = fs::read_to_string(path).unwrap();
    text.lines()
        .map(|l| serde_json::from_str::<AuditRecord>(l).unwrap())
        .collect()
}

#[test]
fn quorum_tiers_and_audit_jsonl() {
    let tmp = TempDir::new("quorum");
    let mut audit = AuditLog::create(tmp.path(), "build").unwrap();
    audit
        .record(AuditEvent::RunStarted {
            command: "build".into(),
            cutoff_date: "2026-12-04".into(),
        })
        .unwrap();

    // 3:0 unanimous -> no discrepancy event logged.
    let out = resolve_quorum(
        "TradingCalendar",
        "1990-12-19",
        vec![
            SourceVote {
                source: "sina".into(),
                value: true,
            },
            SourceVote {
                source: "eastmoney".into(),
                value: true,
            },
            SourceVote {
                source: "tencent".into(),
                value: true,
            },
        ],
        QuorumPolicy::StrictQuorum2Of3,
        None,
        Some(&mut audit),
    )
    .unwrap();
    assert!(matches!(out, QuorumOutcome::Unanimous { value: true, .. }));
    assert_eq!(read_audit_records(audit.path()).len(), 1);

    // 2:1 majority -> resolves to majority and logs DiscrepancyResolved.
    let out = resolve_quorum(
        "TradingCalendar",
        "1992-05-04",
        vec![
            SourceVote {
                source: "sina".into(),
                value: true,
            },
            SourceVote {
                source: "eastmoney".into(),
                value: true,
            },
            SourceVote {
                source: "tencent".into(),
                value: false,
            },
        ],
        QuorumPolicy::StrictQuorum2Of3,
        None,
        Some(&mut audit),
    )
    .unwrap();
    assert!(matches!(
        out,
        QuorumOutcome::Majority {
            value: true,
            ref dissenters,
            ..
        } if dissenters.len() == 1 && dissenters[0].source == "tencent"
    ));

    // 1:1:1 conflict and 2:2 tie -> QuorumFailed + QuorumError logged.
    assert!(matches!(
        resolve_quorum(
            "DailyBar",
            "600000.SH@2026-01-05",
            vec![
                SourceVote {
                    source: "a".into(),
                    value: "10.00"
                },
                SourceVote {
                    source: "b".into(),
                    value: "10.01"
                },
                SourceVote {
                    source: "c".into(),
                    value: "10.02"
                },
            ],
            QuorumPolicy::StrictQuorum2Of3,
            None,
            Some(&mut audit),
        ),
        Err(IngestError::QuorumFailed { .. })
    ));
    assert!(matches!(
        resolve_quorum(
            "DailyBar",
            "600000.SH@2026-01-06",
            vec![
                SourceVote {
                    source: "a".into(),
                    value: "10.00"
                },
                SourceVote {
                    source: "b".into(),
                    value: "10.00"
                },
                SourceVote {
                    source: "c".into(),
                    value: "10.01"
                },
                SourceVote {
                    source: "d".into(),
                    value: "10.01"
                },
            ],
            QuorumPolicy::StrictQuorum2Of3,
            None,
            Some(&mut audit),
        ),
        Err(IngestError::QuorumFailed { .. })
    ));

    // 2:0 consensus succeeds; 1:1 conflict fails.
    assert!(
        resolve_quorum(
            "SecurityInfo",
            "000001.SZ",
            vec![
                SourceVote {
                    source: "szse".into(),
                    value: "1991-04-03"
                },
                SourceVote {
                    source: "em".into(),
                    value: "1991-04-03"
                },
            ],
            QuorumPolicy::StrictQuorum2Of3,
            None,
            Some(&mut audit),
        )
        .is_ok()
    );
    assert!(
        resolve_quorum(
            "SecurityInfo",
            "000001.SZ",
            vec![
                SourceVote {
                    source: "szse".into(),
                    value: "1991-04-03"
                },
                SourceVote {
                    source: "em".into(),
                    value: "1991-04-04"
                },
            ],
            QuorumPolicy::StrictQuorum2Of3,
            None,
            Some(&mut audit),
        )
        .is_err()
    );

    // 1/1 single source: strict rejects, AllowSingleFallback logs SingleSourceFallback.
    assert!(
        resolve_quorum(
            "SecurityInfo",
            "600001.SH",
            vec![SourceVote {
                source: "sse".into(),
                value: "1992-01-01"
            }],
            QuorumPolicy::StrictQuorum2Of3,
            None,
            Some(&mut audit),
        )
        .is_err()
    );
    let fb = resolve_quorum(
        "SecurityInfo",
        "600001.SH",
        vec![SourceVote {
            source: "sse".into(),
            value: "1992-01-01",
        }],
        QuorumPolicy::AllowSingleFallback,
        Some("delisted legacy security"),
        Some(&mut audit),
    )
    .unwrap();
    assert_eq!(
        fb,
        QuorumOutcome::SingleFallback {
            value: "1992-01-01",
            source: "sse".into()
        }
    );

    let records = read_audit_records(audit.path());
    assert!(records.iter().any(|r| matches!(
        &r.event,
        AuditEvent::DiscrepancyResolved {
            chosen,
            dissenting_source,
            dissenting_value,
            ..
        } if chosen == "true" && dissenting_source == "tencent" && dissenting_value == "false"
    )));
    assert!(records.iter().any(|r| matches!(
        &r.event,
        AuditEvent::SingleSourceFallback { source, reason, .. }
            if source == "sse" && reason == "delisted legacy security"
    )));
}

#[test]
fn raw_cache_integrity_and_frozen_skip_logic() {
    let tmp = TempDir::new("raw_cache");
    let cache = RawCache::new(tmp.path());

    let rel_sina = "calendar/sina_klc_td_sh.txt";
    let meta = cache
        .write(rel_sina, "https://example.test/klc", 200, b"abc123")
        .unwrap();
    assert_eq!(
        cache.meta_path(rel_sina),
        tmp.path().join("calendar/sina_klc_td_sh.meta.json")
    );
    assert_eq!(meta.sha256.len(), 64);
    assert!(cache.is_valid(rel_sina));
    let (bytes, loaded_meta) = cache.read_verified(rel_sina).unwrap();
    assert_eq!(bytes, b"abc123");
    assert_eq!(loaded_meta, meta);

    // Frozen segment check with explicit timestamps in *.meta.json.
    let rel_1990 = "calendar/tencent_000001_sh/1990.json";
    cache
        .write(rel_1990, "https://example.test/1990", 200, b"{\"days\":[]}")
        .unwrap();
    assert_eq!(
        cache.meta_path(rel_1990),
        tmp.path().join("calendar/tencent_000001_sh/1990.meta.json")
    );

    let write_fetched_at = |ts: &str| {
        let mut m: RawMeta = cache.read_meta(rel_1990).unwrap();
        m.fetched_at = ts.to_owned();
        fs::write(
            cache.meta_path(rel_1990),
            serde_json::to_vec_pretty(&m).unwrap(),
        )
        .unwrap();
    };

    // Fetched after segment_end (2026-01-02 > 2025-12-31) -> frozen skip = true.
    write_fetched_at("2026-01-01T16:00:00Z");
    assert!(cache.is_fresh_on(rel_1990, d("2026-01-01"), false));
    assert!(cache.is_fresh_on(rel_1990, d("2026-01-02"), false));
    assert!(!cache.is_fresh_on(rel_1990, d("2026-01-03"), false));
    assert!(!cache.is_fresh_on(rel_1990, d("2026-01-02"), true));
    assert!(cache.should_skip_frozen(rel_1990, d("2025-12-31"), d("2026-12-04"), false));
    assert!(!cache.should_skip_frozen(rel_1990, d("2025-12-31"), d("2026-12-04"), true));
    assert!(!cache.should_skip_frozen(rel_1990, d("2026-12-31"), d("2026-12-04"), false));

    // Mid-year stale cache after rollover -> must NOT skip!
    write_fetched_at("2025-06-10T00:00:00Z");
    assert!(!cache.should_skip_frozen(rel_1990, d("2025-12-31"), d("2026-12-04"), false));

    // Tamper payload -> integrity check rejects.
    let mut f = OpenOptions::new()
        .append(true)
        .open(cache.data_path(rel_1990))
        .unwrap();
    f.write_all(b"x").unwrap();
    assert!(!cache.is_valid(rel_1990));
    assert!(!cache.is_fresh_on(rel_1990, d("2025-06-10"), false));
    assert!(matches!(
        cache.read_verified(rel_1990),
        Err(IngestError::RawIntegrityMismatch { .. })
    ));
}

type RecordedCall = (String, Vec<(String, String)>);

struct MockTransport {
    responses: Mutex<VecDeque<Result<HttpResponse, IngestError>>>,
    calls: Mutex<Vec<RecordedCall>>,
}

impl MockTransport {
    fn new(responses: Vec<Result<HttpResponse, IngestError>>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            calls: Mutex::new(Vec::new()),
        }
    }
}

impl HttpTransport for MockTransport {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let captured = headers
            .iter()
            .map(|&(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        self.calls.lock().unwrap().push((url.to_owned(), captured));
        self.responses.lock().unwrap().pop_front().unwrap()
    }
}

fn resp(url: &str, status: u16, body: &[u8]) -> Result<HttpResponse, IngestError> {
    Ok(HttpResponse {
        url: url.to_owned(),
        status,
        body: body.to_vec(),
    })
}

#[test]
fn http_client_retries_status_and_rate_limit() {
    let retry_url = "https://example.test/retry";
    let missing_url = "https://example.test/missing";
    let unimpl_url = "https://example.test/unimplemented";
    let transport = Arc::new(MockTransport::new(vec![
        Err(IngestError::Http {
            url: retry_url.into(),
            detail: "reset".into(),
        }),
        resp(retry_url, 503, b"busy"),
        resp(retry_url, 429, b"slow"),
        resp(retry_url, 200, b"ok"),
        resp(missing_url, 404, b"miss"),
        resp(unimpl_url, 501, b"blocked"),
    ]));

    let client = HttpClient::with_transport(
        HttpConfig {
            timeout: Duration::from_secs(2),
            max_retries: 3,
            base_backoff: Duration::from_millis(5),
            min_domain_interval: Duration::from_millis(30),
            ..HttpConfig::default()
        },
        transport.clone(),
    );

    let t0 = Instant::now();
    let ok_resp = client.get_bytes(retry_url, &[("X-Test", "1")]).unwrap();
    assert_eq!(ok_resp.status, 200);
    assert_eq!(ok_resp.body, b"ok");

    let err_404 = client.get_bytes(missing_url, &[]);
    assert!(matches!(
        err_404,
        Err(IngestError::HttpStatus { status: 404, .. })
    ));
    let err_501 = client.get_bytes(unimpl_url, &[]);
    assert!(matches!(
        err_501,
        Err(IngestError::HttpStatus { status: 501, .. })
    ));
    // 6 calls to example.test => at least 5 domain-pacing intervals (~150ms).
    assert!(t0.elapsed() >= Duration::from_millis(120));

    let calls = transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 6);
    assert!(
        calls[0]
            .1
            .iter()
            .any(|(k, v)| k == "User-Agent" && v.contains("Mozilla/5.0"))
    );
    assert!(calls[0].1.iter().any(|(k, v)| k == "X-Test" && v == "1"));
}

#[test]
fn http_client_reports_completion_for_default_mock_transport() {
    let url = "https://example.test/body";
    let mock = Arc::new(MockTransport::new(vec![resp(url, 200, b"abc")]));
    let count = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let observed = count.clone();
    let client = HttpClient::with_transport(HttpConfig::default(), mock).with_download_progress(
        Arc::new(move |p| {
            assert_eq!(
                p,
                qsuite_ingest::DownloadProgress {
                    url,
                    downloaded: 3,
                    total: Some(3),
                    bytes_per_sec: 0,
                    finished: true,
                }
            );
            observed.fetch_add(1, Ordering::Relaxed);
        }),
    );
    assert_eq!(client.get_bytes(url, &[]).unwrap().body, b"abc");
    assert_eq!(count.load(Ordering::Relaxed), 1);
}
