use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qsuite_core::TradeDate;
use qsuite_ingest::{
    AuditEvent, AuditLog, AuditRecord, HttpClient, HttpConfig, HttpResponse, HttpTransport,
    IngestError, RawCache, RawMeta, build_calendar, decode_sina_calendar, fetch_calendar_raw,
    parse_sohu_dates, parse_szse_month, parse_tencent_dates, reconcile_calendar,
};
use qsuite_store::DataStore;

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "qsuite_calendar_test_{tag}_{}_{id}",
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

struct BitWriter {
    bits: Vec<u8>,
}

impl BitWriter {
    fn new() -> Self {
        Self { bits: Vec::new() }
    }

    fn push_bit(&mut self, b: bool) {
        self.bits.push(u8::from(b));
    }

    fn push_bits(&mut self, val: u32, count: usize) {
        for i in 0..count {
            self.push_bit(((val >> i) & 1) != 0);
        }
    }

    fn finish_sina_js(&self) -> Vec<u8> {
        const ALPHA: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in self.bits.chunks(6) {
            let mut sym = 0_usize;
            for (i, &b) in chunk.iter().enumerate() {
                sym |= usize::from(b) << i;
            }
            out.push(char::from(ALPHA[sym]));
        }
        format!("var datelist=\"{out}\";\n").into_bytes()
    }
}

/// Encodes `[1990-12-19, 1990-12-20, 1990-12-21, 1990-12-24, 1990-12-26]` (skipping 1990-12-25)
/// or `[1990-12-19, 1990-12-20, 1990-12-21]` using Sina's `_139` bit-packed format.
fn encode_sina_1990_with_optional_holiday_skip(include_dec26: bool) -> Vec<u8> {
    let mut w = BitWriter::new();
    w.push_bits(139, 12); // dispatch _139
    w.push_bits(63, 6); // version 0 (63 ^ 63 == 0)
    w.push_bits(0, 18); // start at 1990-12-19 (offset 0)
    w.push_bits(if include_dec26 { 7 } else { 2 }, 18); // end offset (1990-12-26 is +7, 1990-12-21 is +2)

    // Iter 1 (1990-12-19): bump l by +1 -> l = 1 (3-bit run counts)
    w.push_bit(true); // y() = 1 -> update l
    w.push_bit(true); // unary sign = +1
    w.push_bit(false); // unary mag = 1
    // First run length: need 3 more open weekdays (12-20, 12-21, 12-24) after 12-19 => n = k - 1 = 3 -> write 4!
    w.push_bits(if include_dec26 { 4 } else { 3 }, 3);

    if include_dec26 {
        // After 12-24, 12-25 (Tue) hits n == 0 -> skipped holiday! Keep l = 1, emit run 1 (12-26).
        w.push_bit(false); // y() = 0 -> keep l = 1
        w.push_bits(1, 3); // n = 1 + 1 = 2 -> n becomes 1 -> inserts 12-26!
    }
    w.finish_sina_js()
}

struct MockTransport {
    routes: Mutex<BTreeMap<String, VecDeque<Result<HttpResponse, IngestError>>>>,
    calls: Mutex<Vec<String>>,
}

impl MockTransport {
    fn new(routes: BTreeMap<String, VecDeque<Result<HttpResponse, IngestError>>>) -> Self {
        Self {
            routes: Mutex::new(routes),
            calls: Mutex::new(Vec::new()),
        }
    }
}

impl HttpTransport for MockTransport {
    fn get(&self, url: &str, _headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        self.calls.lock().unwrap().push(url.to_owned());
        let mut map = self.routes.lock().unwrap();
        let queue = map
            .get_mut(url)
            .unwrap_or_else(|| panic!("unexpected url {url}"));
        queue
            .pop_front()
            .unwrap_or_else(|| panic!("exhausted responses for {url}"))
    }
}

fn ok_resp(url: &str, body: Vec<u8>) -> Result<HttpResponse, IngestError> {
    Ok(HttpResponse {
        url: url.to_owned(),
        status: 200,
        body,
    })
}

#[test]
fn sina_decoder_and_error_cases() {
    let bytes = encode_sina_1990_with_optional_holiday_skip(true);
    let dates = decode_sina_calendar(&bytes).unwrap();
    let expected: BTreeSet<TradeDate> = [
        d("1990-12-19"),
        d("1990-12-20"),
        d("1990-12-21"),
        d("1990-12-24"),
        d("1990-12-26"),
    ]
    .into_iter()
    .collect();
    assert_eq!(dates, expected);

    // Bad dispatch header -> Parse error.
    let mut bad_hdr = BitWriter::new();
    bad_hdr.push_bits(200, 12);
    bad_hdr.push_bits(63, 6);
    assert!(matches!(
        decode_sina_calendar(&bad_hdr.finish_sina_js()),
        Err(IngestError::Parse { .. })
    ));
    assert!(matches!(
        decode_sina_calendar(b"no assignment"),
        Err(IngestError::Parse { .. })
    ));
}

#[test]
fn sohu_tencent_szse_parsers() {
    // Sohu: descending order + GBK-like non-UTF8 bytes in trailing field.
    let mut sohu_raw =
        br#"[{"status":0,"hq":[["1990-12-20","113.1","113.5"],["1990-12-19","113.1","113.1"]],"msg":""#.to_vec();
    sohu_raw.extend_from_slice(&[0xD6, 0xD0]); // invalid UTF-8 GBK bytes
    sohu_raw.extend_from_slice(br#""}]"#);
    assert_eq!(
        parse_sohu_dates(&sohu_raw).unwrap(),
        [d("1990-12-19"), d("1990-12-20")].into_iter().collect()
    );

    // Tencent: JS prefix + qfqday fallback + extra columns.
    let tencent_raw = br#"v_kline={"code":0,"msg":"","data":{"sh000001":{"qfqday":[["1990-12-19","1","1","1","1","100",{}]]}}}"#;
    assert_eq!(
        parse_tencent_dates(tencent_raw).unwrap(),
        [d("1990-12-19")].into_iter().collect()
    );

    // SZSE: jybz 1/0 and invalid rejection.
    let szse_raw = br#"{"code":"0","data":[{"jyrq":"2005-01-03","jybz":"0"},{"jyrq":"2005-01-04","jybz":"1"}]}"#;
    let szse = parse_szse_month(szse_raw).unwrap();
    assert_eq!(szse.get(&d("2005-01-03")), Some(&false));
    assert_eq!(szse.get(&d("2005-01-04")), Some(&true));

    assert!(parse_szse_month(br#"{"data":[{"jyrq":"2005-01-04","jybz":"X"}]}"#).is_err());
}

#[test]
fn end_to_end_calendar_fetch_reconcile_cutoff_and_frozen_skip() {
    let tmp = TempDir::new("e2e");
    let store = DataStore::new(tmp.path());
    store.ensure_layout().unwrap();
    let cache = RawCache::new(store.raw_dir());

    // Sina misses Saturday 1991-01-05, but includes 1990-12-19..21 (enough via encode helper) + we test 1991-01-05 via Sohu & Tencent 2:1 vote.
    // Encode Sina with 1990-12-19..1990-12-21 only:
    let sina_bytes = encode_sina_1990_with_optional_holiday_skip(false);
    let sohu_1990 =
        br#"[{"status":0,"hq":[["1990-12-21","1"],["1990-12-20","1"],["1990-12-19","1"]]}]"#
            .to_vec();
    let tencent_1990 = br#"{"code":0,"data":{"sh000001":{"day":[["1990-12-19","1"],["1990-12-20","1"],["1990-12-21","1"]]}}}"#.to_vec();
    // 1991: includes Saturday 1991-01-05 AND Monday 1991-01-07 (> cutoff_date 1991-01-05).
    let sohu_1991 = br#"[{"status":0,"hq":[["1991-01-07","1"],["1991-01-05","1"]]}]"#.to_vec();
    let tencent_1991 =
        br#"{"code":0,"data":{"sh000001":{"day":[["1991-01-05","1"],["1991-01-07","1"]]}}}"#
            .to_vec();

    let sina_url = "https://finance.sina.com.cn/realstock/company/klc_td_sh.txt";
    let sohu_90_url = "https://q.stock.sohu.com/hisHq?code=zs_000001&start=19900101&end=19901231";
    let sohu_91_url = "https://q.stock.sohu.com/hisHq?code=zs_000001&start=19910101&end=19911231";
    let tx_90_url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get?param=sh000001,day,1990-01-01,1990-12-31,320,";
    let tx_91_url = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get?param=sh000001,day,1991-01-01,1991-12-31,320,";

    let mut routes = BTreeMap::new();
    for (u, body) in [
        (sina_url, sina_bytes),
        (sohu_90_url, sohu_1990),
        (sohu_91_url, sohu_1991),
        (tx_90_url, tencent_1990),
        (tx_91_url, tencent_1991),
    ] {
        routes.insert(
            u.to_owned(),
            VecDeque::from([
                ok_resp(u, body.clone()),
                ok_resp(u, body.clone()),
                ok_resp(u, body),
            ]),
        );
    }
    let transport = Arc::new(MockTransport::new(routes));
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..HttpConfig::default()
        },
        transport.clone(),
    );

    let cutoff = d("1991-01-05");
    let r1 = fetch_calendar_raw(&client, &cache, cutoff, false).unwrap();
    assert_eq!(r1.fetched, 5);
    assert_eq!(r1.skipped_frozen, 0);

    let mut audit = AuditLog::create(&store.logs_dir(), "build").unwrap();
    let (cal, manifest) = build_calendar(&store, cutoff, Some(&mut audit)).unwrap();
    assert_eq!(
        cal.dates(),
        &[
            d("1990-12-19"),
            d("1990-12-20"),
            d("1990-12-21"),
            d("1991-01-05"),
        ]
    );
    assert_eq!(manifest.latest_trade_date, "1991-01-05");
    assert_eq!(store.verify_trading_calendar().unwrap(), cal);

    // 1991-01-05 Saturday discrepancy must be logged as DiscrepancyResolved.
    let audit_lines = fs::read_to_string(audit.path()).unwrap();
    let records: Vec<AuditRecord> = audit_lines
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(records.iter().any(|r| matches!(
        &r.event,
        AuditEvent::DiscrepancyResolved {
            key,
            chosen,
            dissenting_source,
            dissenting_value,
            ..
        } if key == "1991-01-05" && chosen == "true" && dissenting_source == "sina" && dissenting_value == "false"
    )));

    // Verify 1990 frozen segments skip when fetched_at > 1990-12-31, and force=true refetches all.
    for rel in [
        "calendar/sohu_000001_sh/1990.json",
        "calendar/tencent_000001_sh/1990.json",
    ] {
        let mut m: RawMeta = cache.read_meta(rel).unwrap();
        m.fetched_at = "1991-01-02T00:00:00Z".into();
        fs::write(cache.meta_path(rel), serde_json::to_vec(&m).unwrap()).unwrap();
    }
    let r2 = fetch_calendar_raw(&client, &cache, cutoff, false).unwrap();
    // Sina (fetched today > 1991-01-05) + 1990 Sohu + 1990 Tencent are skipped; 1991 Sohu & Tencent refetch.
    assert_eq!(r2.skipped_frozen, 3);
    assert_eq!(r2.fetched, 2);

    let r3 = fetch_calendar_raw(&client, &cache, cutoff, true).unwrap();
    assert_eq!(r3.skipped_frozen, 0);
    assert_eq!(r3.fetched, 5);
}

#[test]
fn szse_cross_check_accepts_match_and_rejects_mismatch() {
    let tmp = TempDir::new("szse_check");
    let mut audit = AuditLog::create(tmp.path(), "build").unwrap();
    let primary: BTreeSet<TradeDate> = [d("1990-12-19"), d("2005-01-04"), d("2005-01-05")]
        .into_iter()
        .collect();
    let mut szse = BTreeMap::new();
    szse.insert(d("2005-01-03"), false);
    szse.insert(d("2005-01-04"), true);
    szse.insert(d("2005-01-05"), true);

    let ok = reconcile_calendar(
        &primary,
        &primary,
        &primary,
        Some(&szse),
        d("2005-01-05"),
        Some(&mut audit),
    )
    .unwrap();
    assert_eq!(ok.last(), d("2005-01-05"));

    // Corrupt SZSE flag -> must reject with QuorumFailed and record QuorumError.
    szse.insert(d("2005-01-05"), false);
    let err = reconcile_calendar(
        &primary,
        &primary,
        &primary,
        Some(&szse),
        d("2005-01-05"),
        Some(&mut audit),
    );
    assert!(matches!(err, Err(IngestError::QuorumFailed { .. })));
    let text = fs::read_to_string(audit.path()).unwrap();
    assert!(text.contains("quorum_error"));
}

#[test]
fn szse_current_month_reuses_same_day_cache_unless_forced() {
    let tmp = TempDir::new("szse_same_day");
    let cache = RawCache::new(tmp.path().join("raw"));
    let cutoff = d("2005-01-05");

    let mut routes = BTreeMap::new();
    let mut add = |u: String, body: Vec<u8>| {
        routes.insert(
            u.clone(),
            VecDeque::from([
                ok_resp(&u, body.clone()),
                ok_resp(&u, body.clone()),
                ok_resp(&u, body),
            ]),
        );
    };
    add(
        "https://finance.sina.com.cn/realstock/company/klc_td_sh.txt".into(),
        b"var datelist=\"\";".to_vec(),
    );
    for year in 1990..=2005 {
        add(
            format!(
                "https://q.stock.sohu.com/hisHq?code=zs_000001&start={year:04}0101&end={year:04}1231"
            ),
            br#"[{"status":0,"hq":[]}]"#.to_vec(),
        );
        add(
            format!(
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get?param=sh000001,day,{year:04}-01-01,{year:04}-12-31,320,"
            ),
            br#"{"code":0,"data":{"sh000001":{"day":[]}}}"#.to_vec(),
        );
    }
    add(
        "http://www.szse.cn/api/report/exchange/onepersistenthour/monthList?month=2005-01".into(),
        br#"{"data":[{"jyrq":"2005-01-05","jybz":"1"}]}"#.to_vec(),
    );
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(MockTransport::new(routes)),
    );

    let first = fetch_calendar_raw(&client, &cache, cutoff, false).unwrap();
    assert_eq!(first.fetched, 34);
    assert_eq!(first.skipped_frozen, 0);

    // Repeat without --force: Sina, 15 frozen years (1990..=2004), and same-day 2005-01 SZSE skip.
    let second = fetch_calendar_raw(&client, &cache, cutoff, false).unwrap();
    assert_eq!(second.skipped_frozen, 32);
    assert_eq!(second.fetched, 2);

    // Explicitly forcing still refetches everything including SZSE 2005-01.
    let forced = fetch_calendar_raw(&client, &cache, cutoff, true).unwrap();
    assert_eq!(forced.skipped_frozen, 0);
    assert_eq!(forced.fetched, 34);
}
